from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import logging
import os
import re
from tempfile import TemporaryFile

import boto3
from boto3.dynamodb.conditions import Attr
from botocore.exceptions import ClientError
from routing.ingestion_status import COMPLETE, CONTENT_REVISION, IngestionStatus, id_for, root_key
from shared_utils.ingest_helpers import INDEXING_PROCESSORS
from writer_gate import lambda_writer

PROCESSED_FILES_TABLE = os.getenv("PROCESSED_FILES_TABLE")
dynamodb = boto3.resource("dynamodb")
processed_files_table = dynamodb.Table(PROCESSED_FILES_TABLE)
logger = logging.getLogger(__name__)
PROCESSORS = {
    **dict.fromkeys(("mp4", "webm"), "process-video"),
    **dict.fromkeys(("mp3", "wav", "flac", "m4a"), "process-audio"),
    **dict.fromkeys(("txt", "vtt"), "process-text"),
    "pdf": "process-pdf",
}
PUBLICATION = re.compile(r'[0-9a-f]{0,12}-[0-9a-f]{32}')


def get_processed_files():
    return {item["s3_uri"]: item for page in dynamodb.meta.client.get_paginator("scan").paginate(
        TableName=PROCESSED_FILES_TABLE, ConsistentRead=True) for item in page["Items"]}


def list_objects(s3, bucket, prefix):
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        yield from page.get("Contents", [])


def document_rows(status, condition):
    for page in status.client.get_paginator("scan").paginate(
        TableName=status.documents.name, ConsistentRead=True, FilterExpression=condition,
    ):
        yield from page["Items"]


def extension(key):
    return key.rsplit(".", 1)[-1].lower()


def cache_success(obj, cached):
    if cached.get("processor") not in INDEXING_PROCESSORS:
        return False
    if cached.get("etag"):
        return cached["etag"] == obj["ETag"]
    return cached.get("timestamp", 0) >= int(obj["LastModified"].timestamp())


def file_id(key):
    return hashlib.sha1(key.encode()).hexdigest()[:20]


def read_manifest(s3, bucket, key):
    try:
        response = s3.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('AccessDenied', '403'):
            raise
        listed = s3.list_objects_v2(Bucket=bucket, Prefix=key, MaxKeys=1)
        if any(obj['Key'] == key for obj in listed.get('Contents', [])):
            raise
        return None
    with response['Body'] as body:
        return json.load(body)


def resolve_files(s3, bucket, scraper_prefix, metadata_bucket, store_key):
    record = read_manifest(s3, metadata_bucket, f"{scraper_prefix}{store_key}.metadata.json")
    if record is None:
        raise FileNotFoundError(store_key)
    if not isinstance(record, dict) or record.get("key") != store_key:
        raise ValueError(f"Unexpected scraper record for {store_key}")
    files = record.get("files")
    if not isinstance(files, list) or any(not isinstance(name, str) or not name.startswith(store_key + "/") for name in files):
        raise ValueError(f"Invalid file names for {store_key}")
    known = {scraper_prefix + name for name in files if extension(name) in PROCESSORS}
    prefix = f"{scraper_prefix}{store_key}/"
    present, quarantined, parts, checked = {}, set(), defaultdict(dict), set()
    missing = False
    for obj in (*list_objects(s3, bucket, prefix), *list_objects(s3, bucket, "quarantine/" + prefix)):
        key = obj["Key"]
        if extension(key) not in PROCESSORS:
            continue
        original = key.removeprefix("quarantine/")
        is_quarantined = original != key
        try:
            metadata = s3.head_object(Bucket=bucket, Key=key, IfMatch=obj["ETag"]).get("Metadata", {})
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("404", "412", "NoSuchKey", "PreconditionFailed"):
                raise
            checked.add(original)
            missing = missing or original in known
            continue
        if metadata.get("scraper-key") != store_key or metadata.get("scraper-file-id") != file_id(original):
            continue
        checked.add(original)
        if original in known:
            if is_quarantined:
                quarantined.add(original)
            else:
                present[original] = obj
        elif parent := metadata.get("scraper-parent-file-id"):
            old = parts[parent].get(original)
            if old is None or not is_quarantined:
                parts[parent][original] = (None if is_quarantined else obj, metadata.get("scraper-parent-parts"))
    for key in known - present.keys():
        generated = parts[file_id(key)]
        expected = {int(count) for _, count in generated.values() if count}
        if key in quarantined or not generated or (expected and expected != {len(generated)}):
            missing = True
        for part, _ in generated.values():
            if part:
                present[part["Key"]] = part
            else:
                missing = True
    error = "One or more stored documents are missing or quarantined." if missing else None
    return record.get("content_sha256"), present, error, checked


def source_work(s3, bucket, prefix, execution, cached):
    status = IngestionStatus()
    roots = {row["item_url"]: row for row in document_rows(status, Attr("list_key").eq("ROOT"))
             if row.get("item_status") != "crawl_in_progress" and row.get("delete_status") not in ("queued", "deleting")}
    scraper_prefix = os.environ["SCRAPER_PREFIX"]
    metadata_bucket = os.environ["SCRAPER_METADATA_BUCKET"]
    groups = defaultdict(list)
    eligible = set()
    managed = set()
    for row in document_rows(status, Attr("store_key").exists()):
        store_key = row["store_key"]
        managed.add(store_key)
        root_url = row.get("root_url", row["item_url"])
        if root_url in roots:
            groups[store_key].append((root_url, row))
            location = f"{scraper_prefix}{store_key}/"
            if location.startswith(prefix) or prefix.startswith(location):
                eligible.add(root_url)
    relevant = {key: included for key, rows in groups.items()
                if (included := [(url, row) for url, row in rows if url in eligible])}
    pending, checked = {}, set()
    root_work = defaultdict(dict)
    blocked = {}

    def read_record(store_key):
        try:
            return resolve_files(s3, bucket, scraper_prefix, metadata_bucket, store_key)
        except FileNotFoundError:
            error = "A stored content manifest is missing."
        except (ValueError, KeyError, TypeError):
            logger.exception("Invalid manifest for scraper key %s", store_key)
            error = "A stored content manifest is invalid."
        except ClientError as exc:
            code = exc.response["Error"]["Code"]
            if code in ("404", "NoSuchKey"):
                error = "A stored content manifest is missing."
            elif code in ("AccessDenied", "403"):
                logger.exception("Access denied while resolving scraper key %s", store_key)
                error = "Ingestion does not have permission to read all stored content."
            else:
                raise
        return None, {}, error, set()

    with ThreadPoolExecutor(max_workers=12) as pool:
        for associations, (content_hash, objects, error, associated) in zip(relevant.values(), pool.map(read_record, relevant)):
            checked.update(associated)
            for root_url, row in associations:
                work = root_work[root_url]
                if error:
                    blocked.setdefault(root_url, error)
                if row.get("item_status") == "crawl_in_progress" or row.get("delete_status") in ("queued", "deleting"):
                    blocked.setdefault(root_url, "Documents are still being crawled or deleted.")
                    continue
                if row.get("content_sha256") != content_hash:
                    blocked.setdefault(root_url, "Stored content changed before it could be indexed.")
                    continue
                for key, obj in objects.items():
                    uri = f"s3://{bucket}/{key}"
                    if cache_success(obj, cached.get(uri, {})):
                        continue
                    if not key.startswith(prefix):
                        blocked.setdefault(root_url, "Some documents are outside this ingestion prefix.")
                        continue
                    work[key] = (obj, row)
    for url, work in root_work.items():
        root = roots[url]
        error = blocked.get(url)
        if (not work and not error and root.get("ingestion_status") == COMPLETE
                and root.get("ingestion_display_revision") == root.get(CONTENT_REVISION, "0")):
            continue
        members = {id_for(f"s3://{bucket}/{key}"): row for key, (_, row) in work.items()}
        if status.start(execution, root, members, error):
            if not work:
                status.finish(root_key(execution, url))
            pending.update({key: obj for key, (obj, _) in work.items()})
    return pending, checked, managed


def reset_processed_files():
    try:
        response = processed_files_table.scan()

        with processed_files_table.batch_writer() as batch:
            for item in response['Items']:
                batch.delete_item(Key={'s3_uri': item['s3_uri']})

        while 'LastEvaluatedKey' in response:
            response = processed_files_table.scan(
                ExclusiveStartKey=response['LastEvaluatedKey']
            )
            with processed_files_table.batch_writer() as batch:
                for item in response['Items']:
                    batch.delete_item(Key={'s3_uri': item['s3_uri']})
        
        print("Processed files table has been reset (emptied)")
        return {"status": "success", "message": "Processed files table has been reset"}
    except Exception as e:
        print(f"Error resetting processed files table: {str(e)}")
        return {
            "status": "error",
            "message": f"Failed to reset processed files table: {str(e)}",
        }


@lambda_writer
def lambda_handler(event, context):
    """Route unprocessed objects under Bucket/Prefix or clear the cache on a reset request."""

    s3 = boto3.client("s3")
    execution = event.get("execution")
    if "input" in event:
        event = event["input"]

    if not event or (
        not event.get("Bucket")
        and not event.get("Prefix")
        and not event.get("cache")
    ):
        bucket = os.environ.get("DEFAULT_BUCKET")
        if not bucket:
            raise ValueError(
                "No bucket specified in event and DEFAULT_BUCKET environment variable not set"
            )
        prefix = ""
        print(f"Using default bucket: {bucket} with root directory")
    elif event.get("Bucket"):
        bucket = event["Bucket"]
        prefix = event.get("Prefix", "")
    else:
        # For cache operations, still need to determine bucket
        bucket = os.environ.get("DEFAULT_BUCKET")
        if not bucket:
            raise ValueError(
                "No bucket specified in event and DEFAULT_BUCKET environment variable not set"
            )
        prefix = ""

    if event.get("cache") == "reset":
        result = reset_processed_files()
        if not execution:
            return result
        if result["status"] != "success":
            raise RuntimeError(result["message"])
        return write_work_manifest(s3, execution, ())

    cached = get_processed_files()
    pending, checked, managed = {}, set(), set()
    tracked_sources = execution and bucket == os.environ.get("DEFAULT_BUCKET") and os.environ.get("DOCUMENTS_TABLE")
    if tracked_sources:
        pending, checked, managed = source_work(s3, bucket, prefix, execution, cached)
    items = routed_items(s3, bucket, prefix, context.aws_request_id, pending, checked, cached, managed, tracked_sources)
    if not execution:
        return list(items)
    return write_work_manifest(s3, execution, items)


def routed_items(s3, bucket, prefix, request_id, pending, checked, cached, managed, tracked_sources):
    scraper_prefix = (os.environ.get('SCRAPER_PREFIX') or 'i2cc-scraper').rstrip('/') + '/'
    for obj in list_objects(s3, bucket, prefix):
        key = obj["Key"]
        processor = PROCESSORS.get(extension(key))
        if not processor or key.startswith("quarantine/"):
            continue
        uri = f"s3://{bucket}/{key}"
        tracked = pending.get(key)
        if not tracked and (key in checked or uri in cached):
            continue
        if not tracked and tracked_sources and key.startswith(scraper_prefix):
            parts = key[len(scraper_prefix):].split('/', 3)
            if len(parts) == 4 and ("/".join(parts[:2]) in managed or PUBLICATION.fullmatch(parts[2])):
                continue
        yield {
            "bucket": bucket, "key": key, "lambda_name": processor, "s3_uri": uri,
            "data_type": extension(key), "timestamp": request_id,
            "etag": (tracked or obj).get("ETag", "") if tracked or key.startswith(scraper_prefix) else "",
        }


def write_work_manifest(s3, execution, items):
    key = f"manifests/{id_for(execution)}.json"
    count = 0
    with TemporaryFile() as manifest:
        manifest.write(b'[')
        for item in items:
            if count:
                manifest.write(b',')
            manifest.write(json.dumps(item, separators=(',', ':')).encode())
            count += 1
        manifest.write(b']')
        manifest.seek(0)
        s3.upload_fileobj(manifest, os.environ['INGEST_MANIFEST_BUCKET'], key,
                          ExtraArgs={'ContentType': 'application/json'})
    logger.info("Routed %d files for %s", count, execution)
    return {"manifest_key": key, "count": count}

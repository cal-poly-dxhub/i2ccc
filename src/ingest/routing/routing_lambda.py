from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import logging
import os

import boto3
from boto3.dynamodb.conditions import Attr
from botocore.exceptions import ClientError
from routing.ingestion_status import IngestionStatus, id_for
from shared_utils.ingest_helpers import INDEXING_PROCESSORS
from writer_gate import lambda_writer

# Get DynamoDB table name from environment variable
PROCESSED_FILES_TABLE = os.getenv("PROCESSED_FILES_TABLE")

# Initialize DynamoDB client
dynamodb = boto3.resource("dynamodb")
processed_files_table = dynamodb.Table(PROCESSED_FILES_TABLE)
logger = logging.getLogger(__name__)
PROCESSORS = {
    **dict.fromkeys(("mp4", "webm"), "process-video"),
    **dict.fromkeys(("mp3", "wav", "flac", "m4a"), "process-audio"),
    **dict.fromkeys(("txt", "vtt"), "process-text"),
    "pdf": "process-pdf",
}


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


def resolve_files(s3, bucket, scraper_prefix, metadata_bucket, store_key):
    with s3.get_object(Bucket=metadata_bucket, Key=f"{scraper_prefix}{store_key}.metadata.json")["Body"] as body:
        record = json.load(body)
    if record.get("key") != store_key:
        raise ValueError(f"Unexpected scraper record for {store_key}")
    known = {scraper_prefix + name for name in record["files"] if extension(name) in PROCESSORS}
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
            missing = True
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
    return record.get("content_sha256"), present, missing, checked


def source_work(s3, bucket, prefix, execution, cached):
    status = IngestionStatus()
    roots = {row["item_url"]: row for row in document_rows(status, Attr("list_key").eq("ROOT"))}
    scraper_prefix = os.environ["SCRAPER_PREFIX"]
    metadata_bucket = os.environ["SCRAPER_METADATA_BUCKET"]
    groups = defaultdict(list)
    for row in document_rows(status, Attr("store_key").exists()):
        root_url = row.get("root_url", row["item_url"])
        if root_url in roots:
            groups[row["store_key"]].append((root_url, row))
    pending, checked = {}, set()
    root_work = defaultdict(dict)
    blocked = set()

    def read_record(store_key):
        try:
            return resolve_files(s3, bucket, scraper_prefix, metadata_bucket, store_key)
        except (ValueError, KeyError, TypeError):
            logger.exception("Invalid manifest for scraper key %s", store_key)
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "AccessDenied":
                # A GetObject-only role can receive 403 when a record is absent.
                logger.warning("Could not read the scraper manifest for %s: %s", store_key, exc)
            elif exc.response["Error"]["Code"] not in ("404", "NoSuchKey"):
                raise
        return None, {}, True, set()

    with ThreadPoolExecutor(max_workers=12) as pool:
        for associations, (content_hash, objects, missing, associated) in zip(groups.values(), pool.map(read_record, groups)):
            checked.update(associated)
            for root_url, row in associations:
                root = roots[root_url]
                if root.get("item_status") == "crawl_in_progress" or root.get("delete_status") in ("queued", "deleting"):
                    continue
                if missing or row.get("item_status") == "crawl_in_progress" or row.get("delete_status") in ("queued", "deleting"):
                    blocked.add(root_url)
                if row.get("content_sha256") != content_hash:
                    blocked.add(root_url)
                    continue
                for key, obj in objects.items():
                    uri = f"s3://{bucket}/{key}"
                    if cache_success(obj, cached.get(uri, {})):
                        continue
                    if not key.startswith(prefix):
                        blocked.add(root_url)
                        continue
                    root_work[root_url][key] = (obj, row)
    for url, work in root_work.items():
        members = {id_for(f"s3://{bucket}/{key}"): row for key, (_, row) in work.items()}
        if status.start(execution, roots[url], members, url in blocked):
            pending.update({key: obj for key, (obj, _) in work.items()})
    return pending, checked


def reset_processed_files():
    """
    Reset the processed files by clearing the DynamoDB table.
    """
    try:
        # Scan the table to get all items
        response = processed_files_table.scan()
        
        # Delete all items
        with processed_files_table.batch_writer() as batch:
            for item in response['Items']:
                batch.delete_item(Key={'s3_uri': item['s3_uri']})
        
        # Handle pagination if there are more items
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
    """
    Takes in a bucket and folder name and returns
    a list of objects and their metadata.

    Example event:
    {
        "Bucket": "media-processing-bucket",
        "Prefix": "input-folder/"
    }

    If event is empty, uses DEFAULT_BUCKET from environment variables
    with root directory as prefix.

    Special event for cache reset:
    {
        "cache": "reset"
    }
    """

    s3 = boto3.client("s3")
    execution = event.get("execution")
    if "input" in event:
        event = event["input"]

    # Handle empty event by using environment variables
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
        prefix = ""  # Use root directory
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

    # Handle cache reset event
    if event.get("cache") == "reset":
        return reset_processed_files()

    cached = get_processed_files()
    pending, checked = {}, set()
    if execution and bucket == os.environ.get("DEFAULT_BUCKET") and os.environ.get("DOCUMENTS_TABLE"):
        pending, checked = source_work(s3, bucket, prefix, execution, cached)

    results = []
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
        results.append({
            "bucket": bucket, "key": key, "lambda_name": processor, "s3_uri": uri,
            "data_type": extension(key), "timestamp": context.aws_request_id,
            "etag": (tracked or obj).get("ETag", "") if tracked or key.startswith(scraper_prefix) else "",
        })

    print(f"Found {len(results)} new files to process")

    return results

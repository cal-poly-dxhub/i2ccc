from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import hashlib
from itertools import chain
import json
import logging
import os
from tempfile import TemporaryFile
from time import time

import boto3
from boto3.dynamodb.conditions import Attr
from boto3.dynamodb.types import TypeSerializer
from botocore.exceptions import ClientError
from deletion_gate import (OWNERSHIP_FIELDS, DeletionInProgress, WriteScope, admitted_transaction,
                           condition_check, snapshot_expression)
from routing.ingestion_status import COMPLETE, CONTENT_REVISION, ROOT_FIELDS, IngestionStatus, id_for, root_key, snapshot
from shared_utils.ingest_helpers import INDEXING_PROCESSORS
from shared_utils.video_parts import has_complete_video_parts
from writer_gate import source_key_for_uri, writer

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
SOURCE_EXCLUSIONS = ("restricted_drive", "retired", "unsupported_format")
SAVED_FIELDS = ("store_key", "content_sha256", "source_version")


@dataclass(frozen=True)
class Publication:
    content_hash: str | None
    objects: dict[str, dict]
    error: str | None = None
    exclusion: str | None = None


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


def blocked_for_ingestion(row, now):
    return row.get("item_status") == "crawl_in_progress" or (
        row.get("delete_status") in ("queued", "deleting")
        and max(row.get("delete_deadline", 0), row.get("delete_recovery_until", 0)) > now
    )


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
    content_hash = record.get("content_sha256")
    if record.get("deleted"):
        if record["deleted"] is not True or files:
            raise ValueError(f"Invalid retired record for {store_key}")
        return Publication(content_hash, {}, exclusion="retired")
    if store_key.startswith("google_drive/") and record.get("drive_visibility") != "public":
        exclusion = "restricted_drive" if record.get("drive_visibility") == "restricted" else None
        return Publication(content_hash, {}, "Public access to this Drive document could not be verified.", exclusion)
    if not files:
        return Publication(content_hash, {}, "The content manifest has no valid publication.")
    known = {scraper_prefix + name for name in files if extension(name) in PROCESSORS}
    if not known:
        return Publication(content_hash, {}, exclusion="unsupported_format")
    prefix = f"{scraper_prefix}{store_key}/"
    present, quarantined, parts = {}, set(), defaultdict(dict)
    missing = False
    unverified_parts = False
    for obj in chain(list_objects(s3, bucket, prefix), list_objects(s3, bucket, "quarantine/" + prefix)):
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
            missing = missing or original in known
            continue
        if metadata.get("scraper-key") != store_key or metadata.get("scraper-file-id") != file_id(original):
            continue
        if store_key.startswith("google_drive/") and metadata.get("scraper-visibility") != "public":
            continue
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
        if key in quarantined or not generated:
            missing = True
        if generated and not has_complete_video_parts(key, {name: count for name, (_, count) in generated.items()}):
            unverified_parts = True
        for part, _ in generated.values():
            if part:
                present[part["Key"]] = part
            else:
                missing = True
    error = "One or more stored documents are missing or quarantined." if missing else None
    if unverified_parts:
        error = "The split video parts could not be verified. Restore the original video and rerun ingestion."
    return Publication(content_hash, present, error)


def source_work(s3, bucket, prefix, execution, cached, scraper_prefix, coverage, *, cache_started_ms):
    status = IngestionStatus()
    now = int(time())
    has_publication = Attr("published_indexable_content").eq(True)
    for field in SAVED_FIELDS:
        has_publication |= Attr(field).exists()
    rows = list(document_rows(status, Attr("list_key").eq("ROOT") | has_publication))
    roots = {row["item_url"]: row for row in rows
             if row.get("list_key") == "ROOT" and not blocked_for_ingestion(row, now)}
    metadata_bucket = os.environ["SCRAPER_METADATA_BUCKET"]
    groups = defaultdict(list)
    eligible = set()
    for row in rows:
        if row.get("published_indexable_content") is not True and not any(field in row for field in SAVED_FIELDS):
            continue
        store_key = row.get("store_key")
        if not isinstance(store_key, str) or not store_key:
            if not prefix:
                coverage["expected"] += 1
                coverage["failed"] += 1
                logger.warning("A saved source has no valid storage key: %s", id_for(row["item_url"]))
            continue
        root_url = row.get("root_url", row["item_url"])
        groups[store_key].append((root_url, row))
        location = f"{scraper_prefix}{store_key}/"
        if location.startswith(prefix) or prefix.startswith(location):
            eligible.add(root_url)
    relevant = {}
    for key, associations in groups.items():
        intended = [(url, row) for url, row in associations if url in eligible]
        coverage["expected"] += len(intended)
        available = [(url, row) for url, row in intended if url in roots]
        unavailable = len(intended) - len(available)
        if unavailable:
            coverage["failed"] += unavailable
            logger.warning("A source root is missing or busy for %s", key)
        if available:
            relevant[key] = available
    root_work = defaultdict(dict)
    root_coverage = defaultdict(Counter)
    blocked = {}
    client = boto3.client("dynamodb")
    serialize = TypeSerializer().serialize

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
        return Publication(None, {}, error)

    def publication_available(store_key, row):
        url = row["item_url"]
        fields = (*OWNERSHIP_FIELDS, "item_status", *SAVED_FIELDS, "delete_operation_id", "delete_status",
                  "delete_deadline", "delete_recovery_until")
        saved = {field: serialize(row[field]) for field in fields if field in row}
        key = {"item_url": serialize(url)}
        scope = WriteScope(client, status.documents.name)
        scope.rows[url] = {**key, **saved}
        try:
            scope.subject(url, (store_key,))
            condition, values = snapshot_expression(scope.rows[url], fields)
            admitted_transaction(client, status.lock_table, scope, cache_started_ms, [
                *scope.documents_checks(excluding=url), condition_check(scope.documents, key, condition, values),
            ])
        except DeletionInProgress:
            return False
        return True

    def read_source(source):
        store_key, associations = source
        publication = read_record(store_key)
        checked = []
        for root_url, row in associations:
            busy = blocked_for_ingestion(row, now)
            if not busy and publication.objects and row.get("content_sha256") == publication.content_hash:
                busy = not publication_available(store_key, row)
            checked.append((root_url, row, busy))
        return publication, checked

    with ThreadPoolExecutor(max_workers=12) as pool:
        for publication, associations in pool.map(read_source, relevant.items()):
            for root_url, row, busy in associations:
                work = root_work[root_url]
                outcomes = root_coverage[root_url]
                if publication.error:
                    blocked.setdefault(root_url, publication.error)
                if busy:
                    blocked.setdefault(root_url, "Documents are still being crawled or deleted.")
                    outcomes["failed"] += 1
                    continue
                if publication.exclusion != "retired" and row.get("content_sha256") != publication.content_hash:
                    blocked.setdefault(root_url, "Stored content changed before it could be indexed.")
                    outcomes["failed"] += 1
                    continue
                if publication.exclusion:
                    outcomes[publication.exclusion] += 1
                    continue
                failed = bool(publication.error)
                for key, obj in publication.objects.items():
                    uri = f"s3://{bucket}/{key}"
                    if cache_success(obj, cached.get(uri, {})):
                        continue
                    if not key.startswith(prefix):
                        blocked.setdefault(root_url, "Some documents are outside this ingestion prefix.")
                        failed = True
                        continue
                    work[key] = (obj, row)
                outcomes["failed" if failed else "covered"] += 1
    emitted = set()
    for url, work in root_work.items():
        root = roots[url]
        error = blocked.get(url)
        if (not work and not error and root.get("ingestion_status") == COMPLETE
                and root.get("ingestion_display_revision") == root.get(CONTENT_REVISION, "0")):
            fields = (*ROOT_FIELDS, "ingestion_status", "ingestion_display_revision")
            if snapshot(status.document(url) or {}, fields) == snapshot(root, fields):
                coverage.update(root_coverage[url])
            else:
                coverage["failed"] += sum(root_coverage[url].values())
            continue
        members = {id_for(f"s3://{bucket}/{key}"): row for key, (_, row) in work.items()}
        if status.start(execution, root, members, error):
            coverage.update(root_coverage[url])
            if not work:
                status.finish(root_key(execution, url))
            for key, (obj, _) in work.items():
                if key not in emitted:
                    emitted.add(key)
                    yield obj
        else:
            coverage["failed"] += sum(root_coverage[url].values())


def reset_processed_files(remaining_seconds):
    try:
        prefix = (os.getenv('SCRAPER_PREFIX') or 'i2cc-scraper').rstrip('/') + '/'
        response = processed_files_table.scan()
        while True:
            with processed_files_table.batch_writer() as batch:
                for item in response['Items']:
                    uri = item['s3_uri']
                    if source_key_for_uri(uri, prefix):
                        with writer(remaining_seconds, uri, cache_only=True):
                            processed_files_table.delete_item(Key={'s3_uri': uri})
                    else:
                        batch.delete_item(Key={'s3_uri': uri})
            if 'LastEvaluatedKey' not in response:
                break
            response = processed_files_table.scan(ExclusiveStartKey=response['LastEvaluatedKey'])
        
        print("Processed files table has been reset (emptied)")
        return {"status": "success", "message": "Processed files table has been reset"}
    except Exception as e:
        print(f"Error resetting processed files table: {str(e)}")
        return {
            "status": "error",
            "message": f"Failed to reset processed files table: {str(e)}",
        }


def lambda_handler(event, context):
    """Route unprocessed objects under Bucket/Prefix or clear the cache on a reset request."""
    s3 = boto3.client("s3")
    execution = (event or {}).get("execution")
    request = (event or {}).get("input", event) or {}
    default_bucket = os.environ.get("DEFAULT_BUCKET")
    bucket = request.get("Bucket") or default_bucket
    if not bucket:
        raise ValueError("No bucket specified in event and DEFAULT_BUCKET environment variable not set")
    prefix = request.get("Prefix") or ""

    if request.get("cache") == "reset":
        result = reset_processed_files(context.get_remaining_time_in_millis() // 1000)
        if not execution:
            return result
        if result["status"] != "success":
            raise RuntimeError(result["message"])
        return write_work_manifest(s3, execution, ())

    # A deletion can finish before the cache scan returns its older results.
    cache_started_ms = int(time() * 1000)
    cached = get_processed_files()
    scraper_prefix = (os.environ.get("SCRAPER_PREFIX") or "i2cc-scraper").rstrip("/") + "/"
    coverage = Counter()
    managed = ()
    scan_sources = (execution and bucket == default_bucket and os.environ.get("DOCUMENTS_TABLE")
                    and (scraper_prefix.startswith(prefix) or prefix.startswith(scraper_prefix)))
    if scan_sources:
        managed = source_work(s3, bucket, prefix, execution, cached, scraper_prefix, coverage,
                              cache_started_ms=cache_started_ms)
    items = routed_items(s3, bucket, prefix, context.aws_request_id, managed, cached, scraper_prefix)
    if not execution:
        return list(items)
    return write_work_manifest(s3, execution, items, coverage, full_inventory=bool(scan_sources and not prefix))


def routed_item(bucket, key, request_id, etag=""):
    data_type = extension(key)
    return {
        "bucket": bucket, "key": key, "lambda_name": PROCESSORS[data_type],
        "s3_uri": f"s3://{bucket}/{key}", "data_type": data_type, "timestamp": request_id, "etag": etag,
    }


def routed_items(s3, bucket, prefix, request_id, managed, cached, scraper_prefix):
    for obj in managed:
        yield routed_item(bucket, obj["Key"], request_id, obj["ETag"])

    reserved = (scraper_prefix, "quarantine/")
    if prefix.startswith(reserved):
        return
    for obj in list_objects(s3, bucket, prefix):
        key = obj["Key"]
        if not key.startswith(reserved) and extension(key) in PROCESSORS and f"s3://{bucket}/{key}" not in cached:
            yield routed_item(bucket, key, request_id)


def write_work_manifest(s3, execution, items, coverage=None, *, full_inventory=False):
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
    coverage = coverage if coverage is not None else Counter()
    summary = {
        "complete": full_inventory,
        "expected": coverage["expected"], "covered": coverage["covered"], "failed": coverage["failed"],
        "excluded": {reason: coverage[reason] for reason in SOURCE_EXCLUSIONS if coverage[reason]},
    }
    logger.info("Routed %d files for %s with source inventory %s", count, execution, summary)
    return {"manifest_key": key, "count": count, "source_coverage": summary}

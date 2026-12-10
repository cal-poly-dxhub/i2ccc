"""Helpers shared by the ingest processors (text, pdf, audio, video, video_chunker).

Each processor's Dockerfile copies this file next to its own code, so
processors import it as a top-level module:
``from ingest_helpers import parse_s3_uri``.
"""

import logging
import os
import time

import boto3
from botocore.exceptions import BotoCoreError, ClientError

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
SCRAPER_PREFIX = (os.getenv("SCRAPER_PREFIX") or "i2cc-scraper").rstrip("/") + "/"
INDEXING_PROCESSORS = {"audio_main", "pdf_processor", "text_lambda", "video_processor"}


def parse_s3_uri(s3_uri):
    """Split ``s3://bucket/key`` into (bucket, key).

    URIs always carry the ``s3://`` prefix (the routing Lambda builds them),
    so no validation is done here.
    """
    bucket, _, key = s3_uri.removeprefix("s3://").partition("/")
    return bucket, key


def get_bucket_from_s3_uri(s3_uri):
    """Return the bucket name from an S3 URI."""
    return parse_s3_uri(s3_uri)[0]


def validate_scraper_metadata(s3_uri, metadata):
    """Require both indexed identifiers for scraper objects."""
    _, key = parse_s3_uri(s3_uri)
    scraper_key = metadata.get("scraper-key")
    file_id = metadata.get("scraper-file-id")
    parent_file_id = metadata.get("scraper-parent-file-id")
    if (key.startswith(SCRAPER_PREFIX) or scraper_key or file_id or parent_file_id) and not (scraper_key and file_id):
        raise ValueError(f"Missing scraper identifiers for {s3_uri}")


def get_s3_metadata(s3_uri, s3_client=None, *, etag=""):
    """Keep scraper metadata exact and normalize legacy metadata."""
    s3_client = s3_client or boto3.client("s3")
    bucket, key = parse_s3_uri(s3_uri)

    try:
        condition = {"IfMatch": etag} if etag else {}
        metadata = s3_client.head_object(Bucket=bucket, Key=key, **condition).get("Metadata", {})
    except (BotoCoreError, ClientError) as exc:
        if etag or key.startswith(SCRAPER_PREFIX):
            raise
        logger.error("Error fetching S3 metadata for %s: %s", s3_uri, exc)
        return {}

    validate_scraper_metadata(s3_uri, metadata)
    if metadata.get("scraper-key"):
        return metadata
    return {
        k.removeprefix("x-amz-meta-"): v.replace("=", "-").replace("?", "") if isinstance(v, str) else v
        for k, v in metadata.items()
    }


def is_file_processed(table, s3_uri, etag=""):
    """Return True when the processed-files table still records success for s3_uri.

    Returns False on lookup errors, so the file is processed again.
    """
    try:
        item = table.get_item(Key={"s3_uri": s3_uri}, ConsistentRead=bool(etag)).get("Item")
        if not item or item.get("invalidated_by_deletion"):
            return False
        return not etag or (item.get("etag") == etag and item.get("processor") in INDEXING_PROCESSORS)
    except Exception as e:
        logger.error(f"Error checking if file is processed: {str(e)}")
        return False


def mark_file_processed(table, s3_uri, processor, etag=""):
    """Record successful ingestion in the processed-files table.

    With an ETag, verify the current object version and propagate cache write failures.
    Legacy calls log cache write failures.
    """
    if etag:
        bucket, key = parse_s3_uri(s3_uri)
        boto3.client("s3").head_object(Bucket=bucket, Key=key, IfMatch=etag)
    try:
        table.put_item(
            Item={
                "s3_uri": s3_uri,
                "timestamp": int(time.time()),
                "processor": processor,
                **({"etag": etag} if etag else {}),
            }
        )
        logger.info(f"Marked {s3_uri} as processed in DynamoDB")
    except Exception as e:
        if etag:
            raise
        logger.error(f"Error marking file as processed: {str(e)}")

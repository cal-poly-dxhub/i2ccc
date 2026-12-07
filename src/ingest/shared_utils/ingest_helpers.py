"""Helpers shared by the ingest processors (text, pdf, audio, video, video_chunker).

Each processor's Dockerfile copies this file next to its own code, so
processors import it as a top-level module:
``from ingest_helpers import parse_s3_uri``.
"""

import logging
import time

import boto3

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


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


def get_s3_metadata(s3_uri, s3_client=None):
    """Return the custom (x-amz-meta-*) metadata of an S3 object, or {} on error.

    String values are sanitized: "=" becomes "-" and "?" is removed.
    """
    s3_client = s3_client or boto3.client("s3")
    bucket, key = parse_s3_uri(s3_uri)

    try:
        response = s3_client.head_object(Bucket=bucket, Key=key)
        return {
            k.replace("x-amz-meta-", ""): v.replace("=", "-").replace("?", "")
            if isinstance(v, str)
            else v
            for k, v in response.get("Metadata", {}).items()
        }
    except Exception as e:
        logger.error(f"Error fetching S3 metadata for {s3_uri}: {str(e)}")
        return {}


def is_file_processed(table, s3_uri):
    """Return True if s3_uri is recorded in the processed-files DynamoDB table.

    Returns False on lookup errors, so the file is processed again.
    """
    try:
        response = table.get_item(Key={"s3_uri": s3_uri})
        return "Item" in response
    except Exception as e:
        logger.error(f"Error checking if file is processed: {str(e)}")
        return False


def mark_file_processed(table, s3_uri, processor):
    """Record s3_uri in the processed-files DynamoDB table.

    ``processor`` names the component that handled the file. Errors are
    logged and swallowed.
    """
    try:
        table.put_item(
            Item={
                "s3_uri": s3_uri,
                "timestamp": int(time.time()),
                "processor": processor,
            }
        )
        logger.info(f"Marked {s3_uri} as processed in DynamoDB")
    except Exception as e:
        logger.error(f"Error marking file as processed: {str(e)}")

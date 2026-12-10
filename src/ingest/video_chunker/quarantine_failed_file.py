import json
import logging
import os
import boto3
from botocore.exceptions import ClientError
from ingest_helpers import mark_file_processed, parse_s3_uri
from writer_gate import lambda_writer

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

s3_client = boto3.client("s3")

# Get DynamoDB table name from environment variable
PROCESSED_FILES_TABLE = os.getenv("PROCESSED_FILES_TABLE")

# Initialize DynamoDB client
dynamodb = boto3.resource("dynamodb")
processed_files_table = dynamodb.Table(PROCESSED_FILES_TABLE) if PROCESSED_FILES_TABLE else None


@lambda_writer
def lambda_handler(event, context):
    """
    Move a failed file to quarantine folder in S3.

    Input event format:
    {
        "s3_uri": "s3://bucket/data/video.mp4",
        "error": "The data in your input media file isn't valid",
        "cause": "Transcription job failed",
        ...other fields
    }

    Output:
    {
        "original_s3_uri": "s3://bucket/data/video.mp4",
        "quarantine_s3_uri": "s3://bucket/quarantine/video.mp4",
        "status": "quarantined",
        "error": "The data in your input media file isn't valid"
    }
    """
    try:
        s3_uri = event.get("s3_uri")
        etag = event.get("original_data", {}).get("etag", "")
        if not s3_uri:
            raise ValueError("Missing 's3_uri' in event")

        logger.info(f"Quarantining failed file: {s3_uri}")

        # Parse S3 URI
        bucket, key = parse_s3_uri(s3_uri)

        # Construct quarantine path
        # If key is "data/video.mp4", move to "quarantine/video.mp4"
        if key.startswith("data/"):
            quarantine_key = key.replace("data/", "quarantine/", 1)
        else:
            # If not in data folder, just prefix with quarantine/
            quarantine_key = f"quarantine/{key}"

        logger.info(f"Moving {key} -> {quarantine_key}")

        # Copy to quarantine location
        copy_source = {"Bucket": bucket, "Key": key}
        s3_client.copy_object(
            CopySource=copy_source,
            Bucket=bucket,
            Key=quarantine_key,
            **({"CopySourceIfMatch": etag} if etag else {}),
        )
        logger.info(f"Copied to quarantine: {quarantine_key}")

        # Delete original file
        s3_client.delete_object(Bucket=bucket, Key=key, **({"IfMatch": etag} if etag else {}))
        logger.info(f"Deleted original file: {key}")

        quarantine_s3_uri = f"s3://{bucket}/{quarantine_key}"

        # Mark original file as quarantined in DynamoDB to prevent reprocessing
        if processed_files_table:
            mark_file_processed(
                processed_files_table, s3_uri, "quarantine_lambda"
            )
        else:
            logger.warning(
                "PROCESSED_FILES_TABLE not configured, skipping DynamoDB update"
            )

        result = {
            "original_s3_uri": s3_uri,
            "quarantine_s3_uri": quarantine_s3_uri,
            "status": "quarantined",
            "error": event.get("error", "Unknown error"),
            "cause": event.get("cause", "Processing failed")
        }

        logger.info(f"Successfully quarantined file: {s3_uri} -> {quarantine_s3_uri}")
        return result

    except ClientError as e:
        error_msg = f"AWS Client Error while quarantining file: {str(e)}"
        logger.error(error_msg)
        raise Exception(error_msg)
    except Exception as e:
        error_msg = f"Error quarantining file: {str(e)}"
        logger.error(error_msg)
        raise Exception(error_msg)

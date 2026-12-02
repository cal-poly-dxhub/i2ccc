"""Unlocks ingestion after an eventbridge rule fires at a terminal state, and sets the run row to expire."""
import logging
import os
import time

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

table = boto3.resource("dynamodb").Table(os.environ["TABLE_NAME"])
run_table = boto3.resource("dynamodb").Table(os.environ["RUN_TABLE_NAME"])
LOCK_KEY = os.environ.get("LOCK_KEY", "ingest-lock")
RUN_RETENTION_SECONDS = 30 * 24 * 60 * 60


def expire_run_row(detail):
    """Sets the TTL on the run row, counted from when the execution stopped."""
    stopped_ms = detail.get("stopDate")
    stopped = int(stopped_ms) // 1000 if stopped_ms else int(time.time())
    try:
        run_table.update_item(
            Key={"execution_arn": detail["executionArn"]},
            UpdateExpression="SET expires_at = :e",
            # A rejected execution has no row, and must not get one
            ConditionExpression="attribute_exists(execution_arn)",
            ExpressionAttributeValues={":e": stopped + RUN_RETENTION_SECONDS},
        )
    except ClientError as e:
        if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise


def handler(event, context):
    detail = event["detail"]
    execution_arn = detail["executionArn"]
    status = detail["status"]

    try:
        table.delete_item(
            Key={"PK": LOCK_KEY},
            # Only release a lock held by the execution that just ended
            ConditionExpression="execution_arn = :arn",
            ExpressionAttributeValues={":arn": execution_arn},
        )
        logger.info(f"Released {LOCK_KEY} for {execution_arn} ({status})")
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            # Lock is already gone or held by another execution
            logger.info(f"Lock not held by {execution_arn}; nothing to release")
        else:
            raise

    # After the lock, so a failure here can't keep ingestion locked
    expire_run_row(detail)

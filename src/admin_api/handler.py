"""Admin API for the admin frontend: sources, their documents, rerun, delete and ingest."""

import json
import logging
from typing import Any, Annotated
import boto3
from botocore.exceptions import BotoCoreError, ClientError
from datetime import datetime, UTC

from aws_lambda_powertools.event_handler.openapi.params import Query
from aws_lambda_powertools.event_handler import (
    APIGatewayRestResolver,
    CORSConfig,
    Response,
    content_types,
)
from aws_lambda_powertools.utilities.typing import LambdaContext
import os

logger = logging.getLogger()
logger.setLevel(logging.INFO)

sfn = boto3.client("stepfunctions")
ddb = boto3.client("dynamodb")
paginator = ddb.get_paginator("query")

STATE_MACHINE_ARN = os.environ["STATE_MACHINE_ARN"]
DOCUMENTS_TABLE = os.environ["DOCUMENTS_TABLE"]
LOCK_TABLE = os.environ["LOCK_TABLE"]
RUN_TABLE = os.environ["RUN_TABLE"]
ROOT_QUERY_GSI_NAME = os.environ["ROOT_QUERY_GSI_NAME"]
# Same key the ingestion state machine writes and the unlock lambda deletes
LOCK_KEY = os.environ.get("LOCK_KEY", "ingest-lock")

# TODO: build from the ALLOWED_ORIGINS environment variable
cors_config = CORSConfig(allow_origin="*")

app = APIGatewayRestResolver(
    cors=cors_config,
    serializer=lambda body: json.dumps(body, default=str),
    enable_validation=True,
)


def ingest_lock_held():
    """Returns True if the lock is held, False otherwise"""
    lock = ddb.get_item(
        TableName=LOCK_TABLE,
        Key={"PK": {"S": LOCK_KEY}},
        ConsistentRead=True,
    ).get("Item")
    return True if lock else False


@app.post("/ingest")
def start_ingest():
    """Starts ingestion of all pending documents."""
    if ingest_lock_held():
        return {"message": "Ingestion already running, try again later"}, 409

    response = sfn.start_execution(stateMachineArn=STATE_MACHINE_ARN)
    return {
        "executionArn": response["executionArn"],
        "message": "Ingestion started successfully",
    }, 202

@app.get("/ingest/status")
def ingest_status():
    """Reports whether an ingestion is running via the lock."""
    running = ingest_lock_held()
    return {"running": running}

@app.get("/ingest/progress")
def ingest_progress():
    """Progress of the running ingestion: how many documents it found, completed and failed."""
    lock = ddb.get_item(
        TableName=LOCK_TABLE,
        Key={"PK": {"S": LOCK_KEY}},
        ConsistentRead=True,
    ).get("Item")
    if not lock:
        return {"running": False, "progress": None}

    row = ddb.get_item(
        TableName=RUN_TABLE,
        Key={"execution_arn": lock["execution_arn"]},
        ConsistentRead=True,
    ).get("Item")
    if not row:
        # The run holds the lock but has not written its first counter yet
        return {"running": True, "progress": None}

    def count(name):
        return int(row[name]["N"]) if name in row else 0

    return {
        "running": True,
        "progress": {
            "total": int(row["total"]["N"]) if "total" in row else None,
            "completed": count("completed"),
            "failed": count("failed"),
        },
    }

@app.get("/sources")
def list_sources(
    limit: Annotated[int, Query(ge=1, le=50)] = 10,
    page_token: str | None = None,
):
    """Lists the sources that are available."""

    # MaxItems: total items returned by build_full_result() per API request
    # PageSize: number of items returned per DynamoDB query call
    # DynamoDB pages are added together to build up to MaxItems
    # This forms the page we return from this API
    config = {"MaxItems": limit, "PageSize": limit}
    if page_token:
        config["StartingToken"] = page_token

    result = (
        paginator.paginate(
            TableName=DOCUMENTS_TABLE,
            IndexName=ROOT_QUERY_GSI_NAME,
            KeyConditionExpression="list_key = :lk",
            ExpressionAttributeValues={":lk": {"S": "ROOT"}},
            ScanIndexForward=False,
            PaginationConfig=config,
        ).build_full_result()
    )  # Iterate through all dynamo results and construct complete result

    return {
        "items": result["Items"],
        "next_token": result.get("NextToken"),
    }


def lambda_handler(event: dict[str, Any], context: LambdaContext) -> dict[str, Any]:
    return app.resolve(event, context)

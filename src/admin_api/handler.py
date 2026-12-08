"""Admin API for the admin frontend: sources, their documents, rerun, delete and ingest."""

import json
import uuid
from concurrent.futures import ThreadPoolExecutor
import logging
from time import sleep
from typing import Any, Annotated
import boto3
from botocore.exceptions import BotoCoreError, ClientError, ParamValidationError
from datetime import datetime, UTC
from urllib.parse import urlparse

from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, StringConstraints, field_validator, model_validator

from aws_lambda_powertools.event_handler.openapi.params import Body, Query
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
SCRAPER_MACHINE_ARN = os.environ["SCRAPER_MACHINE_ARN"]
DOCUMENTS_TABLE = os.environ["DOCUMENTS_TABLE"]
LOCK_TABLE = os.environ["LOCK_TABLE"]
RUN_TABLE = os.environ["RUN_TABLE"]
ROOT_QUERY_GSI_NAME = os.environ["ROOT_QUERY_GSI_NAME"]
# Children of a root, keyed on root_url and sorted by crawl_ts (docs/admin-table-design.md)
CHILDREN_GSI_NAME = os.environ.get("CHILDREN_GSI_NAME", "sort_children_within_root")
# Children returned per root. A deep crawl can find thousands, and up to 50 roots share one
# response, which Lambda caps at 6 MB
MAX_CHILDREN = 200
CHILD_QUERY_WORKERS = 10
MAX_CRAWL_DEPTH = 3
MAX_URL_LENGTH = 2048
CRAWL_IN_PROGRESS = "crawl_in_progress"
CRAWL_FAILED = "crawl_failed"
MAX_RETRY_ITEMS = 100
BATCH_GET_LIMIT = 100
DEFAULT_CRAWL_DEPTH = 1
# Same key the ingestion state machine writes and the unlock lambda deletes
LOCK_KEY = os.environ.get("LOCK_KEY", "ingest-lock")

# TODO: build from the ALLOWED_ORIGINS environment variable
cors_config = CORSConfig(allow_origin="*")

app = APIGatewayRestResolver(
    cors=cors_config,
    serializer=lambda body: json.dumps(body, default=str),
    enable_validation=True,
)


def audit(action: str, outcome: str, **details) -> None:
    """One JSON log line per write request: who (from the token the Cognito authorizer verified),
    what, on which source, and how it ended. Search the function's logs for "audit"."""
    claims = app.current_event.request_context.authorizer.claims or {}
    logger.info(json.dumps({
        "audit": action,
        "outcome": outcome,
        "user": claims.get("email"),
        "sub": claims.get("sub"),
        **details,
    }, default=str))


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
        audit("start_ingest", "already_running")
        return {"message": "Ingestion already running, try again later"}, 409

    response = sfn.start_execution(stateMachineArn=STATE_MACHINE_ARN)
    audit("start_ingest", "started", execution_arn=response["executionArn"])
    return {
        "executionArn": response["executionArn"],
        "message": "Ingestion started successfully",
    }, 202

class CrawlRequest(BaseModel):
    """Body of POST /crawl."""

    model_config = ConfigDict(extra="forbid")

    url: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=MAX_URL_LENGTH)]
    # StrictInt: true, 1.0 and "2" are refused rather than coerced
    depth: Annotated[StrictInt, Field(ge=0, le=MAX_CRAWL_DEPTH)] = 1

    @field_validator("url")
    @classmethod
    def http_url(cls, url: str) -> str:
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError("url must be an http:// or https:// address")
        return url


class RetryRequest(BaseModel):
    """Body of POST /sources/retry."""

    model_config = ConfigDict(extra="forbid")

    url: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=MAX_URL_LENGTH)]
    # Specific failed children to fetch again; omit to retry the whole root
    items: Annotated[
        list[Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=MAX_URL_LENGTH)]],
        Field(min_length=1, max_length=MAX_RETRY_ITEMS),
    ] | None = None
    # Re-crawl the whole root at its depth, even if some children failed
    recrawl: StrictBool = False

    @model_validator(mode="after")
    def one_kind_of_retry(self):
        if self.recrawl and self.items:
            raise ValueError("pass items or recrawl, not both")
        return self


def crawl_in_progress(url: str) -> bool:
    item = ddb.get_item(
        TableName=DOCUMENTS_TABLE,
        Key={"item_url": {"S": url}},
        ConsistentRead=True,
    ).get("Item")
    return bool(item) and item.get("item_status", {}).get("S") == CRAWL_IN_PROGRESS


@app.post("/crawl")
def start_crawl(request: Annotated[CrawlRequest, Body()]):
    if crawl_in_progress(request.url):
        audit("start_crawl", "already_running", url=request.url, depth=request.depth)
        return {"message": "A crawl of this URL is already running"}, 409

    # The execution's generated name (a UUID) becomes the scraper's run ID
    response = sfn.start_execution(
        stateMachineArn=SCRAPER_MACHINE_ARN,
        input=json.dumps({"url": request.url, "depth": request.depth}),
    )
    audit("start_crawl", "started", url=request.url, depth=request.depth,
          execution_arn=response["executionArn"])
    return {
        "executionArn": response["executionArn"],
        "message": "Crawl started successfully",
    }, 202


@app.post("/sources/retry")
def retry_source(request: Annotated[RetryRequest, Body()]):
    """Runs a root's crawl again, or just some of its failed items.

    With recrawl: re-crawls the root as deep as it was crawled, whatever failed.
    With items: fetches those children again, keeping them under the root, whatever their status
    (a successful one is fetched afresh; unchanged content isn't stored again). Each must be this
    root's child; others are ignored.
    Without items: if the root has failed children, retries them (up to MAX_RETRY_ITEMS; the
    response says how many are left). Otherwise re-crawls the root as deep as it was crawled.
    """
    root = ddb.get_item(
        TableName=DOCUMENTS_TABLE,
        Key={"item_url": {"S": request.url}},
        ConsistentRead=True,
    ).get("Item")
    asked = {"url": request.url, "items": request.items, "recrawl": request.recrawl}
    if not root or root.get("list_key", {}).get("S") != "ROOT":
        audit("retry_source", "not_found", **asked)
        return {"message": "No source with this URL"}, 404
    if root.get("item_status", {}).get("S") == CRAWL_IN_PROGRESS:
        audit("retry_source", "already_running", **asked)
        return {"message": "This source is already being crawled"}, 409

    if request.items:
        retry = child_items(request.url, list(dict.fromkeys(request.items)))
        if not retry:
            audit("retry_source", "no_items", **asked)
            return {"message": "None of these items are under this source"}, 409
        children, remaining = [], 0
    elif request.recrawl:
        children, retry, remaining = list(all_children(request.url)), [], 0
    else:
        children = list(all_children(request.url))
        failed = [c["item_url"]["S"] for c in children if c.get("item_status", {}).get("S") == CRAWL_FAILED]
        retry, remaining = failed[:MAX_RETRY_ITEMS], max(0, len(failed) - MAX_RETRY_ITEMS)

    if retry:
        execution_input = {"url": request.url, "retry": retry}
        result = {"mode": "retry", "items": len(retry), "remaining": remaining}
    else:
        depth = crawl_depth(root, children)
        execution_input = {"url": request.url, "depth": depth}
        result = {"mode": "recrawl", "depth": depth}

    # Claim the root for the run before starting it, under the run ID the execution will have, so
    # the list shows it crawling at once and two retries can't both start. The scraper's own claim
    # accepts a claim by its run ID. If the execution never starts, the claim is undone below,
    # or failing that, the scraper's reconciler fails the root once it sees no such execution.
    run_id = str(uuid.uuid4())
    if not claim_for_run(request.url, run_id):
        audit("retry_source", "already_running", **asked)
        return {"message": "This source is already being crawled"}, 409
    try:
        response = sfn.start_execution(
            stateMachineArn=SCRAPER_MACHINE_ARN, name=run_id, input=json.dumps(execution_input)
        )
    except Exception:
        release_claim(request.url, run_id, root)
        audit("retry_source", "start_failed", **asked)
        raise
    audit("retry_source", "started", **asked, result=result, execution_arn=response["executionArn"])
    return {"executionArn": response["executionArn"], **result}, 202


def now_iso() -> str:
    """The scraper's timestamp format: ISO 8601 UTC with milliseconds."""
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def claim_for_run(url: str, run_id: str) -> bool:
    """Mark the root crawling for run_id, unless a crawl of it already runs. False if one does."""
    try:
        ddb.update_item(
            TableName=DOCUMENTS_TABLE,
            Key={"item_url": {"S": url}},
            UpdateExpression="SET item_status = :busy, run_id = :run, updated_at = :now",
            ConditionExpression="list_key = :root AND item_status <> :busy",
            ExpressionAttributeValues={
                ":busy": {"S": CRAWL_IN_PROGRESS},
                ":run": {"S": run_id},
                ":now": {"S": now_iso()},
                ":root": {"S": "ROOT"},
            },
        )
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise


def release_claim(url: str, run_id: str, before: dict) -> None:
    """Put the root back as it was, if run_id still holds it. Best effort: the reconciler is the backstop."""
    sets = {"item_status": before["item_status"]}
    if "run_id" in before:
        sets["run_id"] = before["run_id"]
    names = {f"#a{i}": k for i, k in enumerate(sets)}
    values = {f":v{i}": v for i, v in enumerate(sets.values())}
    try:
        ddb.update_item(
            TableName=DOCUMENTS_TABLE,
            Key={"item_url": {"S": url}},
            UpdateExpression="SET " + ", ".join(f"#a{i} = :v{i}" for i in range(len(sets)))
            + ("" if "run_id" in before else " REMOVE run_id"),
            ConditionExpression="run_id = :run AND item_status = :busy",
            ExpressionAttributeNames=names,
            ExpressionAttributeValues={**values, ":run": {"S": run_id}, ":busy": {"S": CRAWL_IN_PROGRESS}},
        )
    except (ClientError, BotoCoreError):
        logger.exception("Could not release the claim on %s for run %s", url, run_id)


def child_items(root_url: str, urls: list[str]) -> list[str]:
    """The urls that are root_url's children, in the order given."""
    found = document_items(urls, "item_url, root_url", consistent=True)
    return [u for u in urls if u in found and found[u].get("root_url", {}).get("S") == root_url]


def document_items(urls: list[str], projection: str, *, consistent: bool = False) -> dict[str, dict]:
    """Get projected documents from the base table, keyed by URL."""
    found: dict[str, dict] = {}
    for start in range(0, len(urls), BATCH_GET_LIMIT):
        keys = [{"item_url": {"S": url}} for url in urls[start:start + BATCH_GET_LIMIT]]
        for delay in (0, 0.025, 0.05, 0.1, 0.2, 0.4):
            if delay:
                sleep(delay)
            response = ddb.batch_get_item(
                RequestItems={DOCUMENTS_TABLE: {
                    "Keys": keys,
                    "ConsistentRead": consistent,
                    "ProjectionExpression": projection,
                }}
            )
            for row in response.get("Responses", {}).get(DOCUMENTS_TABLE, []):
                found[row["item_url"]["S"]] = row
            keys = response.get("UnprocessedKeys", {}).get(DOCUMENTS_TABLE, {}).get("Keys", [])
            if not keys:
                break
        if keys:
            raise RuntimeError("DynamoDB did not process all document keys")
    return found


def all_children(root_url: str):
    """Every child of root_url, from the children index (title, status, type and level)."""
    kwargs = {
        "TableName": DOCUMENTS_TABLE,
        "IndexName": CHILDREN_GSI_NAME,
        "KeyConditionExpression": "root_url = :root",
        "ExpressionAttributeValues": {":root": {"S": root_url}},
    }
    while True:
        page = ddb.query(**kwargs)
        yield from page["Items"]
        if "LastEvaluatedKey" not in page:
            return
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def crawl_depth(root: dict, children: list[dict]) -> int:
    """The depth the root was crawled to. Roots crawled before the scraper saved it fall back to
    the deepest child's level, a lower bound, or DEFAULT_CRAWL_DEPTH without children."""
    if "crawl_depth" in root:
        depth = int(root["crawl_depth"]["N"])
    else:
        levels = [int(c["level"]["N"]) for c in children if "level" in c]
        depth = max(levels) if levels else DEFAULT_CRAWL_DEPTH
    return min(max(depth, 0), MAX_CRAWL_DEPTH)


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

    try:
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
    except (ParamValidationError, ClientError) as exc:
        # A token botocore can't decode fails its parameter check before any request; one that
        # decodes to a key this index doesn't have is DynamoDB's ValidationException. Either
        # way the client sent a bad token, so say so rather than fail with a 500.
        bad_token = isinstance(exc, ParamValidationError) or (
            exc.response["Error"]["Code"] == "ValidationException"
        )
        if page_token and bad_token:
            return {"message": "Invalid page_token"}, 400
        raise

    roots = result["Items"]
    # The root index orders runs by time. The configured depth lives on the base item.
    run_details = document_items([root["item_url"]["S"] for root in roots],
                                 "item_url, list_key, crawl_ts, crawl_depth")
    with ThreadPoolExecutor(max_workers=CHILD_QUERY_WORKERS) as pool:
        for root, (children, truncated) in zip(roots, pool.map(root_children, roots)):
            details = run_details.get(root["item_url"]["S"], {})
            if ("crawl_depth" in details and details.get("list_key") == root.get("list_key")
                    and details.get("crawl_ts") == root.get("crawl_ts")):
                root["crawl_depth"] = details["crawl_depth"]
            root["children"] = children
            root["children_truncated"] = truncated

    return {
        "items": roots,
        "next_token": result.get("NextToken"),
    }


def root_children(root: dict) -> tuple[list[dict], bool]:
    """A root's children in discovery order, at most MAX_CHILDREN, and whether there were more.

    Every child that names this root as its root_url, including ones an earlier crawl found and
    the latest did not: their content is still stored and ingested.
    """
    kwargs = {
        "TableName": DOCUMENTS_TABLE,
        "IndexName": CHILDREN_GSI_NAME,
        "KeyConditionExpression": "root_url = :root",
        "ExpressionAttributeValues": {":root": root["item_url"]},
        "ScanIndexForward": True,
    }
    children: list[dict] = []
    while True:
        # One extra item tells whether the list was cut short
        page = ddb.query(**kwargs, Limit=MAX_CHILDREN + 1 - len(children))
        children += page["Items"]
        if len(children) > MAX_CHILDREN or "LastEvaluatedKey" not in page:
            break
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    truncated = len(children) > MAX_CHILDREN
    children = children[:MAX_CHILDREN]
    # The existing GSI gives order and depth. Read parent links from the base table.
    deeper = {child["item_url"]["S"]: child for child in children
              if int(child.get("level", {}).get("N", "1")) > 1}
    for url, item in document_items(list(deeper), "item_url, root_url, crawl_ts, parent_url").items():
        child = deeper[url]
        # The GSI can lag a recrawl or promotion to a new root.
        if ("parent_url" in item and item.get("root_url") == child.get("root_url")
                and item.get("crawl_ts") == child.get("crawl_ts")):
            child["parent_url"] = item["parent_url"]
    return children, truncated


def lambda_handler(event: dict[str, Any], context: LambdaContext) -> dict[str, Any]:
    return app.resolve(event, context)

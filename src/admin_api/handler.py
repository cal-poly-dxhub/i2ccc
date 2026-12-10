"""Admin API for the admin frontend: sources, their documents, rerun, delete and ingest."""

import base64
import binascii
import hashlib
import json
import uuid
from concurrent.futures import ThreadPoolExecutor
import logging
from time import sleep, time
from typing import Any, Annotated, Literal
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
DELETIONS_TABLE = os.environ.get("DELETIONS_TABLE")
SOURCE_SCOPED_DELETION = os.environ.get("SOURCE_SCOPED_DELETION") == "enabled"
INGESTION_STATUS_TABLE = os.environ.get("INGESTION_STATUS_TABLE")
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
CRAWL_START_FAILED = "The crawl could not be started. Please try again."
MAX_RETRY_ITEMS = 100
BATCH_GET_LIMIT = 100
DEFAULT_CRAWL_DEPTH = 1
# Same key the ingestion state machine writes and the unlock lambda deletes
LOCK_KEY = os.environ.get("LOCK_KEY", "ingest-lock")
DELETE_QUEUE_SECONDS = 3600
DELETE_RETENTION_SECONDS = 7 * 86400
DELETE_ACTIVE = ("queued", "deleting")
DELETE_FIELDS = ("delete_operation_id", "delete_status", "delete_message", "delete_deadline", "delete_recovery_until")
INGESTION_FIELDS = ("ingestion_status", "ingestion_error", "ingestion_display_revision",
                    "ingestion_content_revision", "ingestion_snapshot", "ingestion_revision")
DELETE_GENERATION = ("run_id", "crawl_ts", "updated_at", "list_key", "root_url", "item_status")
DELETE_REVISION_FIELDS = (*DELETE_GENERATION, "parent_url", "store_key", "content_sha256", "source_version")
MAX_DELETE_ITEMS = 25
DELETE_NOT_FOUND = "This crawl document was not found."
DELETE_CHANGED = "The document changed since it was displayed. Refresh and try again."
DELETE_STOPPED = "Deletion stopped before it could be verified. Try again."
DELETE_QUEUE_BUSY = "An ingestion or parent deletion is in progress. Try again when it finishes."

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
    return bool(lock and "delete_owner" not in lock)


def deletion_lock_held():
    if not DELETIONS_TABLE:
        return False
    lock = ddb.get_item(TableName=LOCK_TABLE, Key={"PK": {"S": LOCK_KEY}}, ConsistentRead=True).get("Item", {})
    return "delete_owner" in lock and int(lock.get("expires_at", {}).get("N", "0")) > int(time())


@app.post("/ingest")
def start_ingest():
    """Starts ingestion of all pending documents."""
    if deletion_lock_held():
        audit("start_ingest", "deletion_running")
        return {"message": "Document deletion is in progress. Try again when it finishes."}, 409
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


@app.post("/crawl")
def start_crawl(request: Annotated[CrawlRequest, Body()]):
    url, depth = request.url, request.depth
    current = ddb.get_item(TableName=DOCUMENTS_TABLE, Key={"item_url": {"S": url}},
                           ConsistentRead=True).get("Item", {})
    if deletion_lock_held() or deletion_active(current):
        audit("start_crawl", "deletion_running", url=request.url)
        return {"message": "Document deletion is in progress. Try again when it finishes."}, 409
    if current.get("item_status", {}).get("S") == CRAWL_IN_PROGRESS:
        audit("start_crawl", "already_running", url=url, depth=depth)
        return {"message": "A crawl of this URL is already running"}, 409

    run_id = str(uuid.uuid4())
    added = reserve_new_source(url, depth, run_id) if not current else None
    existing_root = current.get("list_key") == {"S": "ROOT"}
    if (not current and added is None) or (existing_root and not claim_for_run(url, run_id, current)):
        audit("start_crawl", "already_running", url=url, depth=depth)
        return {"message": "A crawl of this URL is already running"}, 409

    result = {"message": "Crawl started successfully"}
    if added:
        result["source"] = added
    return launch_crawl(run_id, {"url": url, "depth": depth}, current, result,
                        action="start_crawl", audit_details={"url": url, "depth": depth})


def launch_crawl(run_id: str, execution_input: dict, before: dict, result: dict, *,
                 action: str, audit_details: dict):
    url = execution_input["url"]
    try:
        response = sfn.start_execution(stateMachineArn=SCRAPER_MACHINE_ARN, name=run_id,
                                       input=json.dumps(execution_input))
    except (ClientError, BotoCoreError) as exc:
        metadata = exc.response.get("ResponseMetadata", {}) if isinstance(exc, ClientError) else {}
        rejected = (isinstance(exc, ClientError)
                    and 400 <= metadata.get("HTTPStatusCode", 0) < 500
                    and not metadata.get("RetryAttempts")
                    and exc.response["Error"]["Code"] != "ExecutionAlreadyExists")
        if rejected:
            if not before:
                fail_new_source(url, run_id)
            elif before.get("list_key") == {"S": "ROOT"}:
                release_claim(url, run_id, before)
        audit(action, "start_failed" if rejected else "start_unconfirmed", **audit_details)
        logger.exception("Could not start crawl execution %s", run_id)
        if rejected:
            return {"message": CRAWL_START_FAILED}, 502
        return {"message": "Could not confirm that the crawl started. Check the Sources list."}, 503

    audit(action, "started", **audit_details, execution_arn=response["executionArn"])
    return {"executionArn": response["executionArn"], **result}, 202


def reserve_new_source(url: str, depth: int, run_id: str) -> dict | None:
    now = now_iso()
    fields = {
        "list_key": {"S": "ROOT"}, "level": {"N": "0"}, "title": {"S": url},
        "item_type": {"S": "page"}, "item_status": {"S": CRAWL_IN_PROGRESS},
        "crawl_ts": {"S": now}, "updated_at": {"S": now}, "crawl_depth": {"N": str(depth)},
        "run_id": {"S": run_id}, "tracked_with_ingest_ids": {"BOOL": True},
    }
    if os.environ.get("TRACK_INDEX_WRITES") == "true":
        fields["tracked_with_index_journal"] = {"BOOL": True}
        fields["published_indexable_content"] = {"BOOL": False}
    key = {"item_url": {"S": url}}
    try:
        ddb.update_item(
            TableName=DOCUMENTS_TABLE, Key=key, ConditionExpression="attribute_not_exists(item_url)",
            UpdateExpression="SET " + ", ".join(f"#{field} = :{field}" for field in fields),
            ExpressionAttributeNames={f"#{field}": field for field in fields},
            ExpressionAttributeValues={f":{field}": value for field, value in fields.items()},
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return None
        raise
    return {**key, **fields}


def fail_new_source(url: str, run_id: str) -> None:
    try:
        ddb.update_item(
            TableName=DOCUMENTS_TABLE, Key={"item_url": {"S": url}},
            ConditionExpression="run_id = :run AND item_status = :busy",
            UpdateExpression="SET item_status = :failed, error_reason = :reason, error_message = :message, "
                             "finished_at = :now, updated_at = :now, last_crawl = :last_crawl",
            ExpressionAttributeValues={
                ":run": {"S": run_id}, ":busy": {"S": CRAWL_IN_PROGRESS}, ":failed": {"S": CRAWL_FAILED},
                ":reason": {"S": "start_failed"}, ":message": {"S": CRAWL_START_FAILED}, ":now": {"S": now_iso()},
                ":last_crawl": {"M": {"run_id": {"S": run_id}, "outcome": {"S": "failed"}, "failed_documents": {"N": "0"}}},
            },
        )
    except (ClientError, BotoCoreError):
        logger.exception("Could not mark crawl %s as failed", run_id)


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
    if deletion_lock_held() or deletion_active(root):
        audit("retry_source", "deletion_running", **asked)
        return {"message": "Document deletion is in progress. Try again when it finishes."}, 409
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

    run_id = str(uuid.uuid4())
    if not claim_for_run(request.url, run_id, root):
        audit("retry_source", "already_running", **asked)
        return {"message": "This source is already being crawled"}, 409
    return launch_crawl(run_id, execution_input, root, result, action="retry_source",
                        audit_details={**asked, "result": result})


def now_iso() -> str:
    """The scraper's timestamp format: ISO 8601 UTC with milliseconds."""
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def claim_for_run(url: str, run_id: str, before: dict) -> bool:
    checks, names, values = snapshot_conditions(before, ("run_id", "updated_at", "item_status"))
    condition = "list_key = :root AND item_status <> :busy AND " + checks
    if DELETIONS_TABLE:
        condition += (" AND (attribute_not_exists(delete_deadline) OR delete_status = :failed OR "
                      "(delete_deadline <= :epoch AND (attribute_not_exists(delete_recovery_until) "
                      "OR delete_recovery_until <= :epoch)))")
        values.update({":epoch": {"N": str(int(time()))}, ":failed": {"S": "delete_failed"}})
    try:
        ddb.update_item(
            TableName=DOCUMENTS_TABLE,
            Key={"item_url": {"S": url}},
            UpdateExpression="SET item_status = :busy, run_id = :run, updated_at = :now",
            ConditionExpression=condition,
            ExpressionAttributeNames=names,
            ExpressionAttributeValues={
                ":busy": {"S": CRAWL_IN_PROGRESS},
                ":run": {"S": run_id},
                ":now": {"S": now_iso()},
                ":root": {"S": "ROOT"},
                **values,
            },
        )
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise


def release_claim(url: str, run_id: str, before: dict) -> None:
    """Put the root back as it was, if run_id still holds it. Best effort: the reconciler is the backstop."""
    fields = ("item_status", "run_id", "updated_at")
    sets = {name: before[name] for name in fields if name in before}
    removed = [name for name in fields if name not in before]
    names = {f"#a{i}": k for i, k in enumerate(sets)}
    values = {f":v{i}": v for i, v in enumerate(sets.values())}
    try:
        ddb.update_item(
            TableName=DOCUMENTS_TABLE,
            Key={"item_url": {"S": url}},
            UpdateExpression="SET " + ", ".join(f"#a{i} = :v{i}" for i in range(len(sets)))
            + (" REMOVE " + ", ".join(removed) if removed else ""),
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


@app.get("/ingest/completions")
def ingestion_completions(cursor: Annotated[str | None, Query(pattern=r"^\d{1,38}$")] = None):
    if not INGESTION_STATUS_TABLE:
        return {"events": [], "cursor": cursor or "0", "has_more": False}
    feed = {"S": "completions"}
    if cursor is None:
        head = ddb.get_item(
            TableName=INGESTION_STATUS_TABLE, Key={"pk": feed, "sk": {"S": "HEAD"}}, ConsistentRead=True,
        ).get("Item", {})
        return {"events": [], "cursor": head.get("sequence", {}).get("N", "0"), "has_more": False}
    sequence = int(cursor)
    if sequence == 10**38 - 1:
        return {"events": [], "cursor": cursor, "has_more": False}
    page = ddb.query(
        TableName=INGESTION_STATUS_TABLE, ConsistentRead=True, Limit=50,
        KeyConditionExpression="pk = :feed AND sk BETWEEN :next AND :end",
        ExpressionAttributeValues={":feed": feed, ":next": {"S": f"EVENT#{sequence + 1:038d}"},
                                   ":end": {"S": "EVENT#" + "9" * 38}},
    )
    events = [{"id": str(int(item["sk"]["S"].removeprefix("EVENT#"))),
               "url": item["url"]["S"], "title": item["title"]["S"],
               "completed_at": item["completed_at"]["S"]} for item in page["Items"]]
    return {"events": events, "cursor": events[-1]["id"] if events else cursor,
            "has_more": bool(page.get("LastEvaluatedKey"))}


@app.get("/ingest/progress")
def ingest_progress():
    """Progress of the running ingestion: how many documents it found, completed and failed."""
    lock = ddb.get_item(
        TableName=LOCK_TABLE,
        Key={"PK": {"S": LOCK_KEY}},
        ConsistentRead=True,
    ).get("Item")
    if not lock or "delete_owner" in lock:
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


class DeleteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    url: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=MAX_URL_LENGTH)]
    root_url: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=MAX_URL_LENGTH)] | None = None
    crawl_ts: Annotated[str, StringConstraints(min_length=1, max_length=64)] | None = None
    revision: Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")] | None = None

    @field_validator("url", "root_url")
    @classmethod
    def http_url(cls, url: str | None) -> str | None:
        if url is not None:
            if len(url.encode("utf-8")) > MAX_URL_LENGTH:
                raise ValueError(f"URL exceeds {MAX_URL_LENGTH} bytes")
            return CrawlRequest.http_url(url)
        return None


class VersionedDeleteRequest(DeleteRequest):
    revision: Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]


class GroupDeleteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: Annotated[list[VersionedDeleteRequest], Field(min_length=1, max_length=MAX_DELETE_ITEMS)]
    request_id: uuid.UUID | None = None

    @field_validator("items")
    @classmethod
    def unique_urls(cls, items: list[VersionedDeleteRequest]) -> list[VersionedDeleteRequest]:
        if len({item.url for item in items}) != len(items):
            raise ValueError("Each URL can be selected only once")
        return items


class BranchDeleteRequest(VersionedDeleteRequest):
    include_descendants: Literal[True]
    request_id: uuid.UUID


def deletion_active(row: dict) -> bool:
    return (row.get("delete_status", {}).get("S") in DELETE_ACTIVE
            and max(int(row.get(field, {}).get("N", "0"))
                    for field in ("delete_deadline", "delete_recovery_until")) > int(time()))


def operation_get(operation_id: str) -> dict:
    return ddb.get_item(TableName=DELETIONS_TABLE, Key={"operation_id": {"S": operation_id}},
                        ConsistentRead=True).get("Item", {})


def operation_response(operation: dict) -> dict:
    result = {field: operation[field]["S"] for field in ("operation_id", "url", "root_url", "status", "message")
              if field in operation}
    if "branch_generation" in operation:
        result["include_descendants"] = True
    expired = result["status"] in DELETE_ACTIVE and max(
        int(operation[field]["N"]) for field in ("deadline", "recovery_until") if field in operation
    ) <= int(time())
    if "url" not in operation:
        result["items"] = []
        for entry in operation["members"]["L"]:
            member = entry["M"]
            response = {field: member[field]["S"] for field in
                        ("url", "root_url", "status", "message", "existing_operation_id") if field in member}
            if expired and response["status"] in DELETE_ACTIVE:
                response.update(status="delete_failed", message=DELETE_STOPPED)
            result["items"].append(response)
        statuses = {item["status"] for item in result["items"]}
        if statuses.isdisjoint(DELETE_ACTIVE):
            result["status"] = "deleted" if statuses == {"deleted"} else "delete_failed"
    elif expired:
        result.update(status="delete_failed", message=DELETE_STOPPED)
    if result["status"] == "deleting" and (progress := operation.get("progress", {}).get("M")):
        result["progress"] = {"phase": progress["phase"]["S"]}
        if "total" in progress:
            result["progress"].update(total=int(progress["total"]["N"]), removed=int(progress["removed"]["N"]))
    return result


def delete_snapshot_error(request: DeleteRequest, row: dict) -> tuple[str, int] | None:
    if not row or (request.root_url is None and row.get("list_key") != {"S": "ROOT"}) or (
        request.root_url is not None and row.get("root_url") != {"S": request.root_url}
    ):
        return DELETE_NOT_FOUND, 404
    if request.crawl_ts is not None and row.get("crawl_ts") != {"S": request.crawl_ts}:
        return DELETE_CHANGED, 409
    if request.revision is not None and request.revision != delete_revision(row):
        return DELETE_CHANGED, 409
    return None


def delete_generation(row: dict) -> dict:
    return {field: row[field] for field in DELETE_GENERATION if field in row}


def delete_hash(value) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def delete_revision(row: dict) -> str:
    return delete_hash({field: row[field] for field in ("item_url", *DELETE_REVISION_FIELDS) if field in row})


def snapshot_conditions(row: dict, fields: tuple[str, ...]) -> tuple[str, dict, dict]:
    names = {f"#g{i}": field for i, field in enumerate(fields)}
    values, checks = {}, []
    for i, (name, field) in enumerate(names.items()):
        if field in row:
            values[f":g{i}"] = row[field]
            checks.append(f"{name} = :g{i}")
        else:
            checks.append(f"attribute_not_exists({name})")
    return " AND ".join(checks), names, values


def reserve_document(url: str, row: dict, operation: dict) -> dict:
    fields = (*DELETE_REVISION_FIELDS, "delete_operation_id", "delete_status", "delete_deadline", "delete_recovery_until")
    checks, names, values = snapshot_conditions(row, fields)
    values.update({":operation": operation["operation_id"], ":queued": {"S": "queued"},
                   ":deadline": operation["deadline"]})
    return {"Update": {"TableName": DOCUMENTS_TABLE, "Key": {"item_url": {"S": url}},
                       "UpdateExpression": "SET delete_operation_id = :operation, delete_status = :queued, "
                                           "delete_deadline = :deadline REMOVE delete_message, delete_recovery_until",
                       "ConditionExpression": "attribute_exists(item_url) AND " + checks, "ExpressionAttributeNames": names,
                       "ExpressionAttributeValues": values}}


def put_operation(operation: dict) -> dict:
    return {"Put": {"TableName": DELETIONS_TABLE, "Item": operation,
                    "ConditionExpression": "attribute_not_exists(operation_id)"}}


def source_lease_key(row: dict) -> str:
    if SOURCE_SCOPED_DELETION and all(row.get(field) == {"BOOL": True} for field in (
        "source_scope_safe", "tracked_with_ingest_ids", "ingest_identity_since_creation",
    )):
        return row.get("store_key", {}).get("S", "")
    return ""


def deletion_queue_condition(*, allow_ingest=False) -> dict:
    condition = "(attribute_not_exists(branch_delete) OR expires_at <= :now)"
    if not allow_ingest:
        condition = "attribute_not_exists(execution_arn) AND " + condition
    return {"ConditionCheck": {"TableName": LOCK_TABLE, "Key": {"PK": {"S": LOCK_KEY}},
                               "ConditionExpression": condition,
                               "ExpressionAttributeValues": {":now": {"N": str(int(time()))}}}}


def deletion_queue_busy(exc) -> bool:
    reasons = exc.response.get("CancellationReasons", [])
    return bool(reasons and reasons[0].get("Code") == "ConditionalCheckFailed")


def delete_operation(operation_id: str) -> dict:
    now = int(time())
    return {"operation_id": {"S": operation_id}, "status": {"S": "queued"},
            "deadline": {"N": str(now + DELETE_QUEUE_SECONDS)},
            "expires_at": {"N": str(now + DELETE_RETENTION_SECONDS)}}


def request_single_delete(request: DeleteRequest):
    key = {"item_url": {"S": request.url}}
    row = ddb.get_item(TableName=DOCUMENTS_TABLE, Key=key, ConsistentRead=True).get("Item", {})
    if error := delete_snapshot_error(request, row):
        message, code = error
        return {"message": message}, code
    if deletion_active(row):
        operation_id = row["delete_operation_id"]["S"]
        return {"operation_id": operation_id, "status": row["delete_status"]["S"]}, 202
    source_scope = source_lease_key(row)
    allow_ingest = bool(source_scope)
    if row.get("item_status", {}).get("S") == CRAWL_IN_PROGRESS or (not allow_ingest and ingest_lock_held()):
        audit("delete_document", "busy", url=request.url, root_url=request.root_url)
        return {"message": "A crawl or ingestion is active. Try again when it finishes."}, 409

    operation_id = str(uuid.uuid4())
    operation = delete_operation(operation_id)
    operation.update(url={"S": request.url}, generation={"M": delete_generation(row)}, source_scope={"S": source_scope})
    if request.revision:
        operation["confirmed_revision"] = {"S": request.revision}
    if request.root_url is not None:
        operation["root_url"] = {"S": request.root_url}
    try:
        ddb.transact_write_items(TransactItems=[deletion_queue_condition(allow_ingest=allow_ingest),
                                                 reserve_document(request.url, row, operation),
                                                 put_operation(operation)])
    except ddb.exceptions.TransactionCanceledException as exc:
        if deletion_queue_busy(exc):
            return {"message": DELETE_QUEUE_BUSY}, 409
        latest = ddb.get_item(TableName=DOCUMENTS_TABLE, Key=key, ConsistentRead=True).get("Item", {})
        if deletion_active(latest) and delete_revision(latest) == delete_revision(row):
            return {"operation_id": latest["delete_operation_id"]["S"], "status": latest["delete_status"]["S"]}, 202
        return {"message": "The document changed before deletion started. Refresh and try again."}, 409
    audit("delete_document", "queued", url=request.url, root_url=request.root_url, operation_id=operation_id)
    return {"operation_id": operation_id, "status": "queued"}, 202


def group_delete_member(request: DeleteRequest, before: dict, current: dict) -> dict:
    member = {"url": {"S": request.url}}
    if request.root_url is not None:
        member["root_url"] = {"S": request.root_url}
    error = delete_snapshot_error(request, before)
    generation = delete_generation(current)
    if error:
        message = error[0]
    elif not current or delete_revision(current) != delete_revision(before):
        message = DELETE_CHANGED
    elif deletion_active(current):
        message = "This document already has a deletion in progress."
        member["existing_operation_id"] = current["delete_operation_id"]
    elif current.get("item_status") == {"S": CRAWL_IN_PROGRESS}:
        message = "This document is being crawled. Try again when it finishes."
    else:
        return {**member, "status": {"S": "queued"}, "generation_hash": {"S": delete_hash(generation)},
                "confirmed_revision": {"S": request.revision}}
    return {**member, "status": {"S": "delete_failed"}, "message": {"S": message}}


def replay_delete(operation: dict, request_hash: str):
    if operation.get("request_hash") != {"S": request_hash}:
        return {"message": "This request ID has already been used for a different selection."}, 409
    return operation_response(operation), 202


def request_branch_delete(request: BranchDeleteRequest):
    operation_id = str(request.request_id)
    request_hash = delete_hash(request.model_dump(exclude={"request_id"}, exclude_none=True))
    if saved := operation_get(operation_id):
        return replay_delete(saved, request_hash)
    row = ddb.get_item(TableName=DOCUMENTS_TABLE, Key={"item_url": {"S": request.url}},
                       ConsistentRead=True).get("Item", {})
    if error := delete_snapshot_error(request, row):
        message, code = error
        return {"message": message}, code
    if deletion_active(row) or row.get("item_status") == {"S": CRAWL_IN_PROGRESS}:
        return {"message": "This item is being crawled or deleted. Try again when it finishes."}, 409

    operation = delete_operation(operation_id)
    # Only the parent is reserved at submission. The worker discovers its descendants
    # under the writer lock, independent of the dashboard's pagination.
    operation.update(url={"S": request.url}, branch_generation={"M": delete_generation(row)},
                     request_hash={"S": request_hash}, confirmed_revision={"S": request.revision})
    if request.root_url is not None:
        operation["root_url"] = {"S": request.root_url}
    try:
        ddb.transact_write_items(TransactItems=[deletion_queue_condition(), reserve_document(request.url, row, operation),
                                                 put_operation(operation)])
    except ddb.exceptions.TransactionCanceledException as exc:
        if saved := operation_get(operation_id):
            return replay_delete(saved, request_hash)
        if deletion_queue_busy(exc):
            return {"message": DELETE_QUEUE_BUSY}, 409
        return {"message": "The parent changed before deletion started. Refresh and try again."}, 409
    audit("delete_branch", "queued", url=request.url, root_url=request.root_url, operation_id=operation_id)
    return operation_response(operation), 202


def request_group_delete(request: GroupDeleteRequest):
    operation_id = str(request.request_id or uuid.uuid4())
    request_hash = delete_hash([item.model_dump(exclude_none=True) for item in request.items])
    if request.request_id and (saved := operation_get(operation_id)):
        return replay_delete(saved, request_hash)

    urls = [item.url for item in request.items]
    fields = ("item_url", *DELETE_REVISION_FIELDS, *DELETE_FIELDS)
    if SOURCE_SCOPED_DELETION and len(urls) == 1:
        fields += ("tracked_with_ingest_ids", "ingest_identity_since_creation", "source_scope_safe")
    projection = ", ".join(fields)
    snapshots = rows = document_items(urls, projection, consistent=True)
    operation = delete_operation(operation_id)
    operation["request_hash"] = {"S": request_hash}
    for attempt in range(3):
        members = [group_delete_member(item, snapshots.get(item.url, {}), rows.get(item.url, {}))
                   for item in request.items]
        reservations = [reserve_document(url, rows[url], operation)
                        for url, member in zip(urls, members) if member["status"] == {"S": "queued"}]
        operation["members"] = {"L": [{"M": member} for member in members]}
        operation["status"] = {"S": "queued" if reservations else "delete_failed"}
        source_scope = source_lease_key(rows.get(urls[0], {})) if len(urls) == 1 and reservations else ""
        operation["source_scope"] = {"S": source_scope}
        try:
            ddb.transact_write_items(TransactItems=[deletion_queue_condition(allow_ingest=bool(source_scope)),
                                                     put_operation(operation), *reservations])
        except ddb.exceptions.TransactionCanceledException as exc:
            if saved := operation_get(operation_id):
                return replay_delete(saved, request_hash)
            if deletion_queue_busy(exc):
                return {"message": DELETE_QUEUE_BUSY}, 409
            if any(reason.get("Code") not in (None, "None", "ConditionalCheckFailed", "TransactionConflict")
                   for reason in exc.response.get("CancellationReasons", [])):
                raise
            if attempt < 2:
                # Retry unchanged snapshots and report any members that lost their reservation race.
                rows = document_items(urls, projection, consistent=True)
            continue
        audit("delete_documents", operation["status"]["S"], operation_id=operation_id, urls=urls)
        return operation_response(operation), 202
    return {"message": "The documents changed while queuing deletion. Refresh and try again."}, 409


@app.post("/sources/delete")
def request_delete(request: Annotated[BranchDeleteRequest | DeleteRequest | GroupDeleteRequest, Body()]):
    """Reserve the selected documents atomically with their operation record."""
    if isinstance(request, BranchDeleteRequest):
        return request_branch_delete(request)
    if isinstance(request, GroupDeleteRequest):
        return request_group_delete(request)
    return request_single_delete(request)


@app.get("/sources/delete/status")
def deletion_status(operation_id: Annotated[str, Query(pattern=r"^[0-9a-f-]{36}$")]):
    operation = operation_get(operation_id)
    if not operation:
        return {"message": "This deletion operation was not found."}, 404
    return operation_response(operation)

@app.get("/sources")
def list_sources(
    limit: Annotated[int, Query(ge=1, le=50)] = 10,
    page_token: str | None = None,
):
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
        )
    except (ParamValidationError, ClientError) as exc:
        # Malformed cursors can fail local validation or the DynamoDB query.
        bad_token = isinstance(exc, ParamValidationError) or (
            exc.response["Error"]["Code"] == "ValidationException"
        )
        if page_token and bad_token:
            return {"message": "Invalid page_token"}, 400
        raise

    roots = result["Items"]
    # The root index orders runs by time. The configured depth lives on the base item.
    base_fields = ("item_url", "list_key", "crawl_ts", "crawl_depth", "item_status", "item_type", "title",
                   "run_id", "last_crawl", *DELETE_FIELDS)
    if DELETIONS_TABLE:
        base_fields += DELETE_REVISION_FIELDS
    if INGESTION_STATUS_TABLE:
        base_fields += (*INGESTION_FIELDS, "run_id", "updated_at", "store_key",
                        "content_sha256", "source_version")
    run_details = document_items([root["item_url"]["S"] for root in roots], ", ".join(dict.fromkeys(base_fields)),
                                 consistent=bool(DELETIONS_TABLE or INGESTION_STATUS_TABLE))
    if DELETIONS_TABLE:
        roots = [root for root in roots if run_details.get(root["item_url"]["S"], {}).get("list_key") == {"S": "ROOT"}]
    with ThreadPoolExecutor(max_workers=CHILD_QUERY_WORKERS) as pool:
        for root, (children, truncated, continuation) in zip(roots, pool.map(root_children, roots)):
            details = run_details.get(root["item_url"]["S"], {})
            if details.get("list_key") == root.get("list_key") and details.get("crawl_ts") == root.get("crawl_ts"):
                for field in ("crawl_depth", "item_status", "item_type", "title", "run_id", "last_crawl"):
                    if field in details:
                        root[field] = details[field]
                add_delete_fields(root, details)
                add_ingestion_fields(root, details)
            root["children"] = children
            root["children_truncated"] = truncated
            if continuation:
                root["children_next_token"] = continuation

    return {
        "items": roots,
        "next_token": result.get("NextToken"),
    }


class CrawlStatusRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    urls: Annotated[list[Annotated[str, StringConstraints(min_length=1, max_length=MAX_URL_LENGTH)]],
                    Field(min_length=1, max_length=50)]


@app.post("/sources/crawl-status")
def crawl_status(request: Annotated[CrawlStatusRequest, Body()]):
    rows = document_items(list(dict.fromkeys(request.urls)), "item_url, list_key, item_status, run_id, last_crawl",
                          consistent=True)
    items = []
    for url, row in rows.items():
        if row.get("list_key") != {"S": "ROOT"}:
            continue
        current = {"url": url, "run_id": row.get("run_id", {}).get("S"), "status": row["item_status"]["S"]}
        if last := row.get("last_crawl", {}).get("M"):
            current["last_crawl"] = {"run_id": last["run_id"]["S"], "outcome": last["outcome"]["S"],
                                     "failed_documents": int(last["failed_documents"]["N"])}
        items.append(current)
    return {"items": items}


def add_ingestion_fields(root, details):
    status = details.get("ingestion_status", {}).get("S")
    if details.get("item_status") == {"S": CRAWL_IN_PROGRESS}:
        return
    if status == "in_progress":
        saved = details.get("ingestion_snapshot", {}).get("M", {})
        fields = ("list_key", "run_id", "crawl_ts", "updated_at", "item_status", "store_key",
                  "content_sha256", "source_version", "delete_operation_id", "delete_status",
                  "ingestion_revision", "ingestion_content_revision")
        if all(saved.get(key) == details.get(key) for key in fields):
            root["ingestion_status"] = {"S": status}
        return
    revision = details.get("ingestion_content_revision", {"S": "0"})
    if revision == details.get("ingestion_display_revision"):
        if status == "completed":
            root["ingestion_status"] = {"S": status}
        if status == "failed" and "ingestion_error" in details:
            root["ingestion_error"] = details["ingestion_error"]


def root_children(root: dict) -> tuple[list[dict], bool, str | None]:
    """A root's children in discovery order, at most MAX_CHILDREN, and whether there were more.

    Every child that names this root as its root_url, including ones an earlier crawl found and
    the latest did not: their content is still stored and ingested.
    """
    return children_page(root["item_url"]["S"], MAX_CHILDREN)


CHILD_CURSOR_FIELDS = ("item_url", "root_url", "crawl_ts")


def child_cursor(row: dict) -> str | None:
    if not all(field in row for field in CHILD_CURSOR_FIELDS):
        return None
    cursor = {field: row[field]["S"] for field in CHILD_CURSOR_FIELDS}
    encoded = json.dumps(cursor, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(encoded).decode().rstrip("=")


def decode_child_cursor(token: str, url: str) -> dict:
    try:
        decoded = base64.b64decode(token + "=" * (-len(token) % 4), altchars=b"-_", validate=True)
        data = json.loads(decoded)
        if (not isinstance(data, dict) or set(data) != set(CHILD_CURSOR_FIELDS) or data.get("root_url") != url
                or not all(isinstance(value, str) and value for value in data.values())):
            raise ValueError("Invalid page token")
        return {field: {"S": value} for field, value in data.items()}
    except (binascii.Error, UnicodeError, ValueError) as exc:
        raise ValueError("Invalid page token") from exc


def add_delete_fields(row: dict, details: dict) -> None:
    row.update({field: details[field] for field in DELETE_FIELDS if field in details})
    if DELETIONS_TABLE and "item_url" in details:
        row["delete_revision"] = {"S": delete_revision(details)}
    if row.get("delete_status", {}).get("S") in DELETE_ACTIVE and not deletion_active(row):
        row["delete_status"] = {"S": "delete_failed"}
        row["delete_message"] = {"S": DELETE_STOPPED}


def children_page(url: str, limit: int, cursor: dict | None = None) -> tuple[list[dict], bool, str | None]:
    kwargs = {
        "TableName": DOCUMENTS_TABLE,
        "IndexName": CHILDREN_GSI_NAME,
        "KeyConditionExpression": "root_url = :root",
        "ExpressionAttributeValues": {":root": {"S": url}},
        "ScanIndexForward": True,
    }
    if cursor:
        kwargs["ExclusiveStartKey"] = cursor
    children: list[dict] = []
    while True:
        # One extra item tells whether the list was cut short
        page = ddb.query(**kwargs, Limit=limit + 1 - len(children))
        children += page["Items"]
        if len(children) > limit or "LastEvaluatedKey" not in page:
            break
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    truncated = len(children) > limit
    children = children[:limit]
    continuation = child_cursor(children[-1]) if truncated else None
    needs_base = {child["item_url"]["S"]: child for child in children
                  if DELETIONS_TABLE or int(child.get("level", {}).get("N", "1")) > 1}
    fields = ("item_url", "root_url", "crawl_ts", "parent_url", *DELETE_FIELDS)
    if DELETIONS_TABLE:
        fields += (*DELETE_REVISION_FIELDS, "item_type", "title")
    details = document_items(list(needs_base), ", ".join(dict.fromkeys(fields)),
                             consistent=bool(DELETIONS_TABLE))
    for child_url, item in details.items():
        child = needs_base[child_url]
        # The GSI can lag a recrawl or promotion to a new root.
        if item.get("root_url") == child.get("root_url") and item.get("crawl_ts") == child.get("crawl_ts"):
            for field in ("parent_url", "item_status", "item_type", "title"):
                if field in item:
                    child[field] = item[field]
            add_delete_fields(child, item)
    if DELETIONS_TABLE:
        children = [child for child in children
                    if details.get(child["item_url"]["S"], {}).get("root_url") == {"S": url}]
    return children, truncated, continuation


@app.get("/sources/children")
def list_children(url: Annotated[str, Query(min_length=1, max_length=MAX_URL_LENGTH)],
                  limit: Annotated[int, Query(ge=1, le=MAX_CHILDREN)] = MAX_CHILDREN,
                  page_token: Annotated[str, Query(max_length=12_000)] | None = None):
    try:
        cursor = decode_child_cursor(page_token, url) if page_token else None
    except ValueError:
        return {"message": "Invalid page_token"}, 400
    root = ddb.get_item(TableName=DOCUMENTS_TABLE, Key={"item_url": {"S": url}}, ConsistentRead=True).get("Item", {})
    if root.get("list_key") != {"S": "ROOT"}:
        return {"message": "This crawl root was not found."}, 404
    children, _, continuation = children_page(url, limit, cursor)
    return {"items": children, "next_token": continuation}


def lambda_handler(event: dict[str, Any], context: LambdaContext) -> dict[str, Any]:
    return app.resolve(event, context)

from copy import deepcopy
import hashlib
import logging
import os
import time
from datetime import datetime, timezone
from uuid import uuid4

import boto3
from boto3.dynamodb.conditions import Key
from shared_utils.ingest_helpers import INDEXING_PROCESSORS
from deletion_gate import idle_expression, item_id

logger = logging.getLogger(__name__)

RETENTION_SECONDS = 30 * 86400
ROOT_VERSION = "ingestion_revision"
DOCUMENT_GENERATION = ("list_key", "root_url", "run_id", "crawl_ts", "updated_at", "item_status",
                       "store_key", "content_sha256", "source_version")
CONTENT_REVISION = "ingestion_content_revision"
ROOT_GENERATION = (*DOCUMENT_GENERATION, ROOT_VERSION, CONTENT_REVISION)
DELETE_FIELDS = ("delete_operation_id", "delete_status")
ROW_FIELDS = (*DOCUMENT_GENERATION, *DELETE_FIELDS)
ROOT_FIELDS = (*ROOT_GENERATION, *DELETE_FIELDS)
FEED = "completions"
HEAD = "HEAD"
FINALIZATIONS = "pending-finalizations"
PENDING = "in_progress"
COMPLETE = "completed"
FAILED = "failed"


def id_for(value):
    return hashlib.sha256(value.encode()).hexdigest()


def event_key(sequence):
    return f"EVENT#{sequence:038d}"


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def expires_at():
    return int(time.time()) + RETENTION_SECONDS


def snapshot(row, fields):
    return {field: row[field] for field in fields if field in row}


def exact(saved, fields):
    checks = ["attribute_exists(item_url)"]
    names, values = {}, {}
    for index, field in enumerate(fields):
        name = f"#field{index}"
        names[name] = field
        if field in saved:
            value = f":field{index}"
            values[value] = saved[field]
            checks.append(f"{name} = {value}")
        else:
            checks.append(f"attribute_not_exists({name})")
    return {"ConditionExpression": " AND ".join(checks),
            "ExpressionAttributeNames": names, "ExpressionAttributeValues": values}


def document_key(url):
    return {"item_url": url}


def tracker_key(scope, entry):
    return {"pk": scope, "sk": entry}


def root_key(execution, url):
    return tracker_key(execution, "ROOT#" + id_for(url))


class IngestionStatus:
    def __init__(self):
        resource = boto3.resource("dynamodb")
        self.client = resource.meta.client
        self.documents = resource.Table(os.environ["DOCUMENTS_TABLE"])
        self.tracker = resource.Table(os.environ["INGESTION_STATUS_TABLE"])
        self.lock_table = os.environ["LOCK_TABLE"]

    def get(self, key):
        return self.tracker.get_item(Key=key, ConsistentRead=True).get("Item")

    def document(self, url):
        return self.documents.get_item(Key=document_key(url), ConsistentRead=True).get("Item")

    def transact(self, *actions):
        try:
            self.client.transact_write_items(TransactItems=deepcopy(list(actions)))
        except self.client.exceptions.TransactionCanceledException as exc:
            codes = {r.get("Code") for r in exc.response.get("CancellationReasons", [])}
            if codes - {"None", "ConditionalCheckFailed", "TransactionConflict", "TransactionInProgress"}:
                raise
            return False
        return True

    def active_run(self, execution):
        return (
            {"ConditionCheck": {"TableName": self.lock_table, "Key": {"PK": "ingest-lock"},
                                   "ConditionExpression": "execution_arn = :execution",
                                   "ExpressionAttributeValues": {":execution": execution}}},
            {"ConditionCheck": {"TableName": self.tracker.name, "Key": tracker_key(execution, "ENDED"),
                                "ConditionExpression": "attribute_not_exists(pk)"}},
        )

    def editable_root(self, url):
        return {"ConditionCheck": {"TableName": self.lock_table, "Key": {"PK": item_id(url)},
                                   "ConditionExpression": idle_expression(),
                                   "ExpressionAttributeValues": {":now": int(time.time())}}}

    def deleting_root(self, url):
        lease = self.client.get_item(TableName=self.lock_table, Key={"PK": item_id(url)},
                                     ConsistentRead=True).get("Item", {})
        now = time.time()
        return lease.get("delete_until", 0) > now or lease.get("delete_recovery_until", 0) > now

    def start(self, execution, root, work, blocked_error):
        url = root["item_url"]
        key = root_key(execution, url)
        saved = snapshot(root, ROOT_FIELDS)
        existing = self.get(key)
        if existing:
            return existing["snapshot"] == saved
        reservation = uuid4().hex
        for work_id, member in work.items():
            self.tracker.put_item(Item={
                **tracker_key(execution, f"WORK#{work_id}#{reservation}"), "root": key["sk"],
                "reservation": reservation, "url": member["item_url"],
                "snapshot": snapshot(member, ROW_FIELDS), "expires_at": expires_at(),
            })
        condition = exact(saved, ROOT_FIELDS)
        condition["ExpressionAttributeValues"].update({
            ":execution": execution, ":status": PENDING, ":snapshot": saved,
        })
        entry = {**key, "url": url, "title": root.get("title") or url, "snapshot": saved,
                 "reservation": reservation, "remaining": len(work), "failed": int(bool(blocked_error)),
                 "expires_at": expires_at()}
        if blocked_error:
            entry["blocked_error"] = blocked_error
        transaction = (
            *self.active_run(execution), self.editable_root(url),
            {"Put": {"TableName": self.tracker.name, "Item": entry,
                     "ConditionExpression": "attribute_not_exists(pk)"}},
            {"Update": {"TableName": self.documents.name, "Key": document_key(url),
                        **condition, "UpdateExpression": "SET ingestion_status = :status, "
                        "ingestion_execution = :execution, ingestion_snapshot = :snapshot REMOVE ingestion_error"}},
        )
        for attempt in range(6):
            if self.transact(*transaction):
                return True
            existing = self.get(key)
            if existing:
                return existing["snapshot"] == saved
            current = self.document(url) or {}
            if (snapshot(current, ROOT_FIELDS) != saved or self.get(tracker_key(execution, "ENDED"))
                    or self.deleting_root(url)):
                return False
            time.sleep(0.025 * (attempt + 1))
        raise RuntimeError(f"Could not start ingestion status for {url}")

    def report(self, execution, work_id, success):
        for work in self.entries(execution, f"WORK#{work_id}#"):
            self.report_work(execution, work, success)

    def report_work(self, execution, work, success):
        key = tracker_key(execution, work["sk"])
        root_key = tracker_key(execution, work["root"])
        for attempt in range(12):
            root = self.get(root_key)
            if not root or root.get("finalized") or root["reservation"] != work["reservation"]:
                return
            if work.get("outcome"):
                break
            member = snapshot(self.document(work["url"]) or {}, ROW_FIELDS)
            matches = snapshot(member, DOCUMENT_GENERATION) == snapshot(work["snapshot"], DOCUMENT_GENERATION)
            succeeded = success and matches
            actions = [
                *self.active_run(execution),
                {"Update": {"TableName": self.tracker.name, "Key": key,
                            "UpdateExpression": "SET outcome = :outcome",
                            "ConditionExpression": "attribute_exists(pk) AND attribute_not_exists(outcome)",
                            "ExpressionAttributeValues": {":outcome": COMPLETE if succeeded else FAILED}}},
                {"Update": {"TableName": self.tracker.name, "Key": root_key,
                            "UpdateExpression": "ADD remaining :minus_one, failed :failed",
                            "ConditionExpression": "remaining > :zero AND attribute_not_exists(finalized)",
                            "ExpressionAttributeValues": {":minus_one": -1, ":failed": int(not succeeded),
                                                          ":zero": 0}}},
            ]
            if succeeded:
                actions.append({"ConditionCheck": {"TableName": self.documents.name,
                                                "Key": document_key(work["url"]),
                                                **exact(member, ROW_FIELDS)}})
            if self.transact(*actions):
                break
            work = self.get(key)
            if not work or self.get(tracker_key(execution, "ENDED")):
                return
            time.sleep(0.02 * (attempt + 1))
        else:
            raise RuntimeError(f"Could not record ingestion outcome for {key['sk']}")
        self.finish(root_key)

    def finish(self, key, terminal_status=None):
        """Return whether the outcome is settled or a different root state takes precedence."""
        for attempt in range(16):
            root = self.get(key)
            if not root or root.get("finalized"):
                return True
            if root["remaining"] and terminal_status is None:
                return False
            execution = key["pk"]
            current = self.document(root["url"]) or {}
            if (current.get("list_key") != "ROOT" or current.get("ingestion_execution") != execution
                    or current.get("ingestion_status") != PENDING):
                return True
            current_snapshot = snapshot(current, ROOT_FIELDS)
            error = None
            if snapshot(current_snapshot, ROOT_GENERATION) != snapshot(root["snapshot"], ROOT_GENERATION):
                error = "Source content changed during ingestion."
            elif terminal_status is not None and terminal_status != "SUCCEEDED":
                outcome = terminal_status.lower().replace('_', ' ')
                error = (f"Ingestion {outcome} before all documents were indexed."
                         if root["remaining"] else f"Ingestion {outcome}.")
            elif root.get("blocked_error"):
                error = root["blocked_error"]
            elif root["remaining"]:
                error = "Ingestion ended before all documents were indexed."
            elif root["failed"]:
                error = "One or more documents could not be indexed."
            status = FAILED if error else COMPLETE
            condition = exact(current_snapshot, ROOT_FIELDS)
            condition["ConditionExpression"] += " AND ingestion_execution = :execution AND ingestion_status = :pending"
            condition["ExpressionAttributeValues"].update({
                ":execution": execution, ":pending": PENDING, ":status": status, ":snapshot": current_snapshot,
            })
            condition["ExpressionAttributeValues"][":revision"] = current.get(CONTENT_REVISION, "0")
            update = ("SET ingestion_status = :status, ingestion_snapshot = :snapshot, "
                      "ingestion_display_revision = :revision")
            if error:
                condition["ExpressionAttributeValues"][":error"] = error
                update += ", ingestion_error = :error"
            actions = [
                self.editable_root(root["url"]),
                {"Update": {"TableName": self.tracker.name, "Key": key,
                            "UpdateExpression": "SET finalized = :finalized",
                            "ConditionExpression": "attribute_not_exists(finalized) AND remaining = :remaining",
                            "ExpressionAttributeValues": {":finalized": status, ":remaining": root["remaining"]}}},
                {"Update": {"TableName": self.documents.name, "Key": document_key(root["url"]),
                            "UpdateExpression": update, **condition}},
            ]
            ended = tracker_key(execution, "ENDED")
            if terminal_status is not None:
                actions.append({"ConditionCheck": {"TableName": self.tracker.name, "Key": ended,
                                                    "ConditionExpression": "terminal_status = :terminal",
                                                    "ExpressionAttributeValues": {":terminal": terminal_status}}})
            if status == COMPLETE:
                if terminal_status is None:
                    actions.extend(self.active_run(execution))
                head_key = tracker_key(FEED, HEAD)
                previous = int((self.get(head_key) or {}).get("sequence", 0))
                sequence = previous + 1
                actions.extend((
                    {"Update": {"TableName": self.tracker.name, "Key": head_key,
                                "UpdateExpression": "SET #n = :sequence",
                                "ConditionExpression": "attribute_not_exists(#n) OR #n = :previous",
                                "ExpressionAttributeNames": {"#n": "sequence"},
                                "ExpressionAttributeValues": {":sequence": sequence, ":previous": previous}}},
                    {"Put": {"TableName": self.tracker.name, "ConditionExpression": "attribute_not_exists(pk)",
                             "Item": {**tracker_key(FEED, event_key(sequence)), "url": root["url"],
                                      "title": root["title"], "completed_at": now_iso(),
                                      "expires_at": expires_at()}}},
                ))
            if self.transact(*actions):
                return True
            if self.deleting_root(root["url"]) or (terminal_status is None and self.get(ended)):
                return False
            time.sleep(0.025 * (attempt + 1))
        raise RuntimeError(f"Could not finalize ingestion status for {root['url']}")

    def end(self, execution, status):
        ended = tracker_key(execution, "ENDED")
        pending = tracker_key(FINALIZATIONS, execution)
        outcome = {"terminal_status": status, "expires_at": expires_at()}
        job = {**pending, **outcome}
        if not self.transact(
            {"Put": {"TableName": self.tracker.name, "Item": {**ended, **outcome},
                     "ConditionExpression": "attribute_not_exists(terminal_status)"}},
            {"Put": {"TableName": self.tracker.name, "Item": job}},
        ):
            if not (self.get(ended) or {}).get("terminal_status"):
                raise RuntimeError(f"Could not record terminal ingestion status for {execution}")
            job = self.get(pending)
        if job:
            self.finish_execution(job)

    def finish_execution(self, job):
        execution = job["sk"]
        status = job["terminal_status"]
        settled = True
        for root in self.entries(execution, "ROOT#"):
            if not root.get("finalized") and not self.finish(tracker_key(execution, root["sk"]), status):
                settled = False
        if settled:
            self.tracker.delete_item(Key=tracker_key(FINALIZATIONS, execution))

    def reconcile(self):
        for job in self.entries(FINALIZATIONS):
            try:
                self.finish_execution(job)
            except Exception:
                logger.exception("Could not reconcile ingestion status for %s", job["sk"])

    def entries(self, scope, prefix=None):
        condition = Key("pk").eq(scope)
        if prefix is not None:
            condition &= Key("sk").begins_with(prefix)
        for page in self.client.get_paginator("query").paginate(
            TableName=self.tracker.name, KeyConditionExpression=condition, ConsistentRead=True,
        ):
            yield from page["Items"]


def handler(event, context):
    if event.get("verify"):
        cache = boto3.resource("dynamodb").Table(os.environ["PROCESSED_FILES_TABLE"])
        item = cache.get_item(Key={"s3_uri": event["s3_uri"]}, ConsistentRead=True).get("Item", {})
        return (item.get("processor") in INDEXING_PROCESSORS and
                (not event["etag"] or event["etag"] == item.get("etag")))
    if not os.environ.get("DOCUMENTS_TABLE"):
        return
    status = IngestionStatus()
    if event.get("reconcile"):
        status.reconcile()
        return
    if "detail" in event:
        detail = event["detail"]
        status.end(detail["executionArn"], detail["status"])
        return
    status.report(event["execution"], id_for(event["s3_uri"]), event["success"])

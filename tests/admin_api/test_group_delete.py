import hashlib
import json
from unittest.mock import Mock
from uuid import uuid4

import boto3
from botocore.exceptions import ReadTimeoutError
from moto import mock_aws
import pytest

import handler


ROOT = "https://example.org/source"
CHILD = ROOT + "/child"
SIBLING = ROOT + "/sibling"
TIMESTAMP = "2026-11-14T10:52:00Z"


@pytest.fixture
def delete_api(monkeypatch):
    with mock_aws():
        ddb = boto3.client("dynamodb", region_name="us-east-1")
        monkeypatch.setattr(handler, "ddb", ddb)
        monkeypatch.setattr(handler, "DELETIONS_TABLE", "test-deletions")
        monkeypatch.setattr(handler, "time", lambda: 1_800_000_000)
        for table, field in ((handler.DOCUMENTS_TABLE, "item_url"), (handler.DELETIONS_TABLE, "operation_id"),
                             (handler.LOCK_TABLE, "PK")):
            ddb.create_table(TableName=table, BillingMode="PAY_PER_REQUEST",
                             KeySchema=[{"AttributeName": field, "KeyType": "HASH"}],
                             AttributeDefinitions=[{"AttributeName": field, "AttributeType": "S"}])

        def request(body=None, *, operation_id=None, path="/sources/delete"):
            response = handler.lambda_handler({
                "httpMethod": "GET" if operation_id else "POST",
                "path": "/sources/delete/status" if operation_id else path,
                "headers": {"Content-Type": "application/json"},
                "requestContext": {"stage": "prod", "authorizer": {"claims": {"sub": "admin"}}},
                "body": json.dumps(body) if body is not None else None,
                "queryStringParameters": {"operation_id": operation_id} if operation_id else None,
                "isBase64Encoded": False,
            }, None)
            return response["statusCode"], json.loads(response["body"])

        put_document(ddb, ROOT, root=True)
        put_document(ddb, CHILD)
        put_document(ddb, SIBLING)
        yield ddb, request


def put_document(ddb, url, *, root=False, **fields):
    row = {"item_url": {"S": url}, "crawl_ts": {"S": TIMESTAMP}, "item_status": {"S": "crawl_success"}}
    row.update({"list_key": {"S": "ROOT"}} if root else {"root_url": {"S": ROOT}})
    row.update(fields)
    ddb.put_item(TableName=handler.DOCUMENTS_TABLE, Item=row)
    return row


def read_document(ddb, url):
    return ddb.get_item(TableName=handler.DOCUMENTS_TABLE, Key={"item_url": {"S": url}}).get("Item")


def read_operation(ddb, operation_id):
    return ddb.get_item(TableName=handler.DELETIONS_TABLE, Key={"operation_id": {"S": operation_id}})["Item"]


def selection(ddb, url, **details):
    row = read_document(ddb, url) or {}
    root = row.get("root_url", {}).get("S")
    return {"url": url, **({"root_url": root} if root else {}), "revision": handler.delete_revision(row), **details}


def test_retry_retains_its_claim_when_the_start_response_is_lost(delete_api, monkeypatch):
    ddb, request = delete_api
    sfn = Mock()
    sfn.start_execution.side_effect = ReadTimeoutError(endpoint_url="https://states.example")
    monkeypatch.setattr(handler, "sfn", sfn)
    body = {"url": ROOT, "items": [CHILD]}

    assert request(body, path="/sources/retry")[0] == 503
    claimed = read_document(ddb, ROOT)
    assert claimed["run_id"] == {"S": sfn.start_execution.call_args.kwargs["name"]}
    assert claimed["item_status"] == {"S": "crawl_in_progress"}
    assert request(body, path="/sources/retry")[0] == 409


def test_branch_confirmation_rejects_a_new_run_with_the_same_crawl_timestamp(delete_api):
    ddb, request = delete_api
    old = put_document(ddb, ROOT, root=True, run_id={"S": "previous"})
    displayed = {}
    handler.add_delete_fields(displayed, old)
    revision = displayed["delete_revision"]["S"]
    latest = put_document(ddb, ROOT, root=True, run_id={"S": "retried"})

    code, _ = request({"url": ROOT, "revision": revision, "include_descendants": True, "request_id": str(uuid4())})

    assert code == 409
    assert read_document(ddb, ROOT) == latest


def test_group_reserves_valid_rows_once_and_reports_members_in_input_order(delete_api):
    ddb, request = delete_api
    before = read_document(ddb, SIBLING)
    existing = str(uuid4())
    put_document(ddb, CHILD, delete_operation_id={"S": existing}, delete_status={"S": "deleting"},
                 delete_deadline={"N": "2000000000"})
    ddb.put_item(TableName=handler.LOCK_TABLE, Item={"PK": {"S": handler.LOCK_KEY},
                                                    "delete_owner": {"S": "other-worker"},
                                                    "expires_at": {"N": "2000000000"}})
    operation_id = str(uuid4())
    missing = ROOT + "/missing"
    code, result = request({"request_id": operation_id, "items": [
        selection(ddb, missing, root_url=ROOT), selection(ddb, SIBLING),
        selection(ddb, CHILD), selection(ddb, ROOT, revision="0" * 64),
    ]})
    assert code == 202 and result["operation_id"] == operation_id and result["status"] == "queued"
    assert [item["url"] for item in result["items"]] == [missing, SIBLING, CHILD, ROOT]
    assert [item["status"] for item in result["items"]] == ["delete_failed", "queued", "delete_failed", "delete_failed"]
    assert result["items"][2]["existing_operation_id"] == existing
    assert request(operation_id=operation_id) == (200, result)
    assert read_document(ddb, SIBLING)["delete_operation_id"] == {"S": operation_id}
    assert read_document(ddb, CHILD)["delete_operation_id"] == {"S": existing}
    assert "delete_operation_id" not in read_document(ddb, ROOT)
    assert read_document(ddb, missing) is None

    operation = read_operation(ddb, operation_id)
    assert ddb.scan(TableName=handler.DELETIONS_TABLE)["Count"] == 1
    generation = {field: before[field] for field in handler.DELETE_GENERATION if field in before}
    expected_hash = hashlib.sha256(json.dumps(generation, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    assert operation["members"]["L"][1]["M"]["generation_hash"] == {"S": expected_hash}
    assert "generation_hash" not in result["items"][1]


def test_group_accepts_twenty_five_documents_as_one_operation(delete_api):
    ddb, request = delete_api
    urls = [f"{ROOT}/{i:02}" for i in range(25)]
    for url in urls:
        put_document(ddb, url)

    code, result = request({"items": [selection(ddb, url) for url in urls]})
    assert code == 202 and result["status"] == "queued"
    assert result["items"] == [{"url": url, "root_url": ROOT, "status": "queued"} for url in urls]
    assert ddb.scan(TableName=handler.DELETIONS_TABLE)["Count"] == 1
    assert all(read_document(ddb, url)["delete_operation_id"]["S"] == result["operation_id"] for url in urls)


def test_lost_group_response_replays_the_saved_outcome_after_the_document_is_recrawled(delete_api, monkeypatch):
    ddb, request = delete_api
    operation_id = str(uuid4())
    body = {"request_id": operation_id, "items": [selection(ddb, CHILD)]}
    transact = ddb.transact_write_items

    def lose_response(**kwargs):
        transact(**kwargs)
        raise ReadTimeoutError(endpoint_url="https://dynamodb.us-east-1.amazonaws.com")

    monkeypatch.setattr(ddb, "transact_write_items", lose_response)
    with pytest.raises(ReadTimeoutError):
        request(body)

    saved = read_operation(ddb, operation_id)
    saved["status"] = {"S": "deleted"}
    saved["members"]["L"][0]["M"].update(status={"S": "deleted"}, message={"S": "Verified."})
    ddb.put_item(TableName=handler.DELETIONS_TABLE, Item=saved)
    recreated = put_document(ddb, CHILD, crawl_ts={"S": "2026-11-15T10:52:00Z"})

    assert request(body) == (202, {"operation_id": operation_id, "status": "deleted", "items": [
        {"url": CHILD, "root_url": ROOT, "status": "deleted", "message": "Verified."},
    ]})
    assert request({**body, "items": [selection(ddb, SIBLING)]})[0] == 409
    assert read_document(ddb, CHILD) == recreated
    assert "delete_operation_id" not in read_document(ddb, SIBLING)


def test_group_retries_uncontested_reservations_after_a_generation_changes(delete_api, monkeypatch):
    ddb, request = delete_api
    transact = ddb.transact_write_items
    attempts = 0

    def change_document_before_reservation(**kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            put_document(ddb, CHILD, crawl_ts={"S": "2026-11-15T10:52:00Z"})
        return transact(**kwargs)

    monkeypatch.setattr(ddb, "transact_write_items", change_document_before_reservation)
    code, result = request({"items": [selection(ddb, CHILD), selection(ddb, SIBLING)]})
    assert code == 202 and attempts == 2
    assert [item["status"] for item in result["items"]] == ["delete_failed", "queued"]
    assert ddb.scan(TableName=handler.DELETIONS_TABLE)["Count"] == 1
    assert "delete_operation_id" not in read_document(ddb, CHILD)
    assert read_document(ddb, SIBLING)["delete_operation_id"]["S"] == result["operation_id"]


def test_expiration_reports_only_unverified_group_members_as_failed(delete_api):
    ddb, request = delete_api
    _, result = request({"items": [selection(ddb, CHILD), selection(ddb, SIBLING)]})
    operation_id = result["operation_id"]
    saved = read_operation(ddb, operation_id)
    saved["status"] = {"S": "deleting"}
    saved["deadline"] = {"N": "1"}
    saved["members"]["L"][0]["M"]["status"] = {"S": "deleted"}
    ddb.put_item(TableName=handler.DELETIONS_TABLE, Item=saved)

    code, status = request(operation_id=operation_id)
    assert code == 200 and status["status"] == "delete_failed"
    assert status["items"] == [
        {"url": CHILD, "root_url": ROOT, "status": "deleted"},
        {"url": SIBLING, "root_url": ROOT, "status": "delete_failed", "message": handler.DELETE_STOPPED},
    ]


def test_status_reflects_verified_members_if_group_finalization_stopped(delete_api):
    ddb, request = delete_api
    _, result = request({"items": [selection(ddb, CHILD), selection(ddb, SIBLING)]})
    operation_id = result["operation_id"]
    saved = read_operation(ddb, operation_id)
    saved["status"] = {"S": "deleting"}
    saved["deadline"] = {"N": "1"}
    for member in saved["members"]["L"]:
        member["M"]["status"] = {"S": "deleted"}
    ddb.put_item(TableName=handler.DELETIONS_TABLE, Item=saved)

    code, status = request(operation_id=operation_id)
    assert code == 200 and status["status"] == "deleted"
    assert [item["status"] for item in status["items"]] == ["deleted", "deleted"]


@pytest.mark.parametrize("body", [
    {"items": []},
    {"items": [{"url": ROOT + f"/{i}", "revision": "0" * 64} for i in range(26)]},
    {"items": [{"url": CHILD, "revision": "0" * 64}, {"url": f" {CHILD} ", "revision": "0" * 64}]},
    {"items": [{"url": CHILD, "revision": "0" * 64}], "request_id": "not-a-uuid"},
    {"items": [{"url": "https://example.net/" + "é" * 1200, "revision": "0" * 64}]},
    {"items": [{"url": CHILD, "revision": "0" * 64}], "url": ROOT},
    {"items": [{"url": CHILD, "root_url": ROOT, "crawl_ts": TIMESTAMP}]},
    {"url": ROOT, "include_descendants": True, "crawl_ts": TIMESTAMP, "request_id": str(uuid4())},
])
def test_invalid_group_requests_leave_no_operations(delete_api, body):
    ddb, request = delete_api
    assert request(body)[0] == 422
    assert ddb.scan(TableName=handler.DELETIONS_TABLE)["Count"] == 0


def test_legacy_single_can_queue_while_an_unrelated_deletion_is_running(delete_api):
    ddb, request = delete_api
    ddb.put_item(TableName=handler.LOCK_TABLE, Item={"PK": {"S": handler.LOCK_KEY},
                                                    "delete_owner": {"S": "other-worker"},
                                                    "expires_at": {"N": "2000000000"}})
    code, result = request({"url": CHILD, "root_url": ROOT})
    assert code == 202 and result["status"] == "queued"
    operation_id = result["operation_id"]
    assert set(result) == {"operation_id", "status"}
    assert request(operation_id=operation_id) == (200, {**result, "url": CHILD, "root_url": ROOT})

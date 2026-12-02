from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError, ConnectTimeoutError
import json

import handler  # env vars and sys.path are set in conftest.py


def post_ingest():
    event = {
        "httpMethod": "POST",
        "path": "/ingest",
        "headers": {},
        "requestContext": {"stage": "prod"},
        "body": None,
        "isBase64Encoded": False,
    }
    return handler.lambda_handler(event, None)

def test_202_on_success():
    with patch.object(handler, "sfn") as sfn, patch.object(handler, "ddb") as ddb:
        ddb.get_item.return_value = {}
        sfn.start_execution.return_value = {"executionArn": "arn:aws:states:us-east-1:123456789012:execution:test:abc"}

        resp = post_ingest()

    assert resp["statusCode"] == 202
    assert json.loads(resp["body"])["executionArn"] == "arn:aws:states:us-east-1:123456789012:execution:test:abc"
    sfn.start_execution.assert_called_once_with(stateMachineArn=handler.STATE_MACHINE_ARN)


def test_409_when_ingest_running():
    with patch.object(handler, "sfn") as sfn, patch.object(handler, "ddb") as ddb:
        ddb.get_item.return_value = {"Item": {"PK": {"S": handler.LOCK_KEY}}}

        resp = post_ingest()

    assert resp["statusCode"] == 409
    sfn.start_execution.assert_not_called()


@pytest.mark.parametrize("lock_item, expected", [({"Item": {"PK": {"S": "ingest-lock"}}}, True), ({}, False)])
def test_ingest_lock_held(lock_item, expected):
    with patch.object(handler, "ddb") as ddb:
        ddb.get_item.return_value = lock_item

        assert handler.ingest_lock_held() is expected

    ddb.get_item.assert_called_once_with(
        TableName=handler.LOCK_TABLE,
        Key={"PK": {"S": handler.LOCK_KEY}},
        ConsistentRead=True,
    )


def get_progress():
    event = {
        "httpMethod": "GET",
        "path": "/ingest/progress",
        "headers": {},
        "requestContext": {"stage": "prod"},
        "body": None,
        "isBase64Encoded": False,
    }
    resp = handler.lambda_handler(event, None)
    return resp["statusCode"], json.loads(resp["body"])


def fake_get_item(lock=None, row=None):
    """get_item that answers per table, like DynamoDB would."""

    def get_item(TableName, **kwargs):
        item = lock if TableName == handler.LOCK_TABLE else row
        return {"Item": item} if item else {}

    return get_item


ARN = "arn:aws:states:us-east-1:123456789012:execution:test:abc"
HELD = {"PK": {"S": "ingest-lock"}, "execution_arn": {"S": ARN}}


def test_progress_not_running():
    with patch.object(handler, "ddb") as ddb:
        ddb.get_item.side_effect = fake_get_item()
        assert get_progress() == (200, {"running": False, "progress": None})


def test_progress_before_first_counter():
    with patch.object(handler, "ddb") as ddb:
        ddb.get_item.side_effect = fake_get_item(lock=HELD)
        assert get_progress() == (200, {"running": True, "progress": None})


def test_progress_total_not_yet_known():
    row = {"execution_arn": {"S": ARN}, "completed": {"N": "1"}}
    with patch.object(handler, "ddb") as ddb:
        ddb.get_item.side_effect = fake_get_item(lock=HELD, row=row)
        _, body = get_progress()
    assert body["progress"] == {"total": None, "completed": 1, "failed": 0}


def test_progress_counts_and_run_row_is_read_for_the_lock_holder():
    row = {"total": {"N": "12"}, "completed": {"N": "9"}, "failed": {"N": "2"}}
    with patch.object(handler, "ddb") as ddb:
        ddb.get_item.side_effect = fake_get_item(lock=HELD, row=row)
        _, body = get_progress()

    assert body == {"running": True, "progress": {"total": 12, "completed": 9, "failed": 2}}
    ddb.get_item.assert_called_with(
        TableName=handler.RUN_TABLE,
        Key={"execution_arn": {"S": ARN}},
        ConsistentRead=True,
    )


def get_sources(query=None):
    event = {
        "httpMethod": "GET",
        "path": "/sources",
        "headers": {},
        "queryStringParameters": query,
        "multiValueQueryStringParameters": {k: [v] for k, v in (query or {}).items()} or None,
        "requestContext": {"stage": "prod"},
        "body": None,
        "isBase64Encoded": False,
    }
    return handler.lambda_handler(event, None)


def item(url):
    return {"item_url": {"S": url}}


class FakePaginator:
    """Behaves like boto3's query paginator over a fixed list of items.

    NextToken is the index of the next item, as a string. It mirrors the parts
    of the real paginator the handler depends on: MaxItems, StartingToken and
    NextToken in build_full_result().
    """

    def __init__(self, items):
        self.items = items
        self.calls = []

    def paginate(self, **kwargs):
        self.calls.append(kwargs)
        config = kwargs["PaginationConfig"]
        start = int(config.get("StartingToken", 0))
        end = start + config["MaxItems"]
        result = {"Items": self.items[start:end]}
        if end < len(self.items):
            result["NextToken"] = str(end)
        return MagicMock(build_full_result=lambda: result)


def test_sources_empty():
    paginator = FakePaginator([])
    with patch.object(handler, "paginator", paginator):
        resp = get_sources()

    assert resp["statusCode"] == 200
    assert json.loads(resp["body"]) == {"items": [], "next_token": None}


def test_sources_single_page_has_no_next_token():
    items = [item("a"), item("b")]
    with patch.object(handler, "paginator", FakePaginator(items)):
        resp = get_sources({"limit": "10"})

    body = json.loads(resp["body"])
    assert resp["statusCode"] == 200
    assert body["items"] == items
    assert body["next_token"] is None


def test_sources_returns_next_token_when_more_results():
    items = [item(str(i)) for i in range(5)]
    with patch.object(handler, "paginator", FakePaginator(items)):
        resp = get_sources({"limit": "2"})

    body = json.loads(resp["body"])
    assert body["items"] == items[:2]
    assert body["next_token"] == "2"


def test_sources_pagination_walks_every_item_once():
    items = [item(str(i)) for i in range(5)]
    seen, token, pages = [], None, 0
    with patch.object(handler, "paginator", FakePaginator(items)):
        while True:
            query = {"limit": "2"}
            if token:
                query["page_token"] = token
            body = json.loads(get_sources(query)["body"])
            seen += body["items"]
            pages += 1
            token = body["next_token"]
            if token is None:
                break

    assert seen == items
    assert pages == 3


def test_sources_forwards_limit_token_and_query_args():
    paginator = FakePaginator([item("a")])
    with patch.object(handler, "paginator", paginator):
        get_sources({"limit": "7", "page_token": "0"})

    (call,) = paginator.calls
    assert call["PaginationConfig"] == {"MaxItems": 7, "PageSize": 7, "StartingToken": "0"}
    assert call["TableName"] == handler.DOCUMENTS_TABLE
    assert call["IndexName"] == handler.ROOT_QUERY_GSI_NAME
    assert call["ExpressionAttributeValues"] == {":lk": {"S": "ROOT"}}
    assert call["ScanIndexForward"] is False


def test_sources_omits_starting_token_on_first_page():
    paginator = FakePaginator([])
    with patch.object(handler, "paginator", paginator):
        get_sources()

    assert "StartingToken" not in paginator.calls[0]["PaginationConfig"]


@pytest.mark.parametrize("limit", ["0", "51", "-1"])
def test_sources_rejects_out_of_range_limit(limit):
    paginator = FakePaginator([])
    with patch.object(handler, "paginator", paginator):
        resp = get_sources({"limit": limit})

    assert resp["statusCode"] == 422
    assert paginator.calls == []

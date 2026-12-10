from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError, ConnectTimeoutError, ParamValidationError
import json

import handler  # loaded with isolated settings by conftest.py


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


class FakeChildren:
    """ddb.query over the children index: children maps a root URL to its child items.

    Pages hold at most page_size items and carry LastEvaluatedKey while more remain, like DynamoDB.
    """

    def __init__(self, children=None, page_size=1000):
        self.children = children or {}
        self.page_size = page_size
        self.calls = []
        self.returned = 0

    def query(self, **kwargs):
        self.calls.append(kwargs)
        rows = self.children.get(kwargs["ExpressionAttributeValues"][":root"]["S"], [])
        start = kwargs.get("ExclusiveStartKey", {}).get("offset", 0)
        end = start + min(kwargs["Limit"], self.page_size)
        page = {"Items": rows[start:end]}
        self.returned += len(page["Items"])
        if end < len(rows):
            page["LastEvaluatedKey"] = {"offset": end}
        return page

    def batch_get_item(self, RequestItems):
        return {"Responses": {}}


def get_sources(query=None, children=None):
    fake = children if isinstance(children, FakeChildren) else FakeChildren(children)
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
    with patch.object(handler, "ddb", fake):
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


def with_children(url, children=(), truncated=False):
    return {**item(url), "children": list(children), "children_truncated": truncated}


def test_sources_single_page_has_no_next_token():
    items = [item("a"), item("b")]
    with patch.object(handler, "paginator", FakePaginator(items)):
        resp = get_sources({"limit": "10"})

    body = json.loads(resp["body"])
    assert resp["statusCode"] == 200
    assert body["items"] == [with_children("a"), with_children("b")]
    assert body["next_token"] is None


def test_sources_returns_next_token_when_more_results():
    items = [item(str(i)) for i in range(5)]
    with patch.object(handler, "paginator", FakePaginator(items)):
        resp = get_sources({"limit": "2"})

    body = json.loads(resp["body"])
    assert body["items"] == [with_children("0"), with_children("1")]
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

    assert [s["item_url"]["S"] for s in seen] == ["0", "1", "2", "3", "4"]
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


def child(url, root):
    return {"item_url": {"S": url}, "root_url": {"S": root}, "level": {"N": "1"}}


def test_sources_include_each_roots_children():
    a_kids = [child("a/1", "a"), child("a/2", "a")]
    with patch.object(handler, "paginator", FakePaginator([item("a"), item("b")])):
        body = json.loads(get_sources(children={"a": a_kids})["body"])

    assert body["items"] == [with_children("a", a_kids), with_children("b")]


def test_sources_include_the_configured_depth_for_the_indexed_run():
    root = {**item("a"), "list_key": {"S": "ROOT"}, "crawl_ts": {"S": "now"}}
    legacy = {**root, **item("legacy")}
    stale = {**root, **item("stale")}
    rows = [
        {**root, "crawl_depth": {"N": "0"}},
        legacy,
        {**stale, "crawl_ts": {"S": "later"}, "crawl_depth": {"N": "3"}},
    ]
    fake = FakeChildren()
    fake.batch_get_item = MagicMock(return_value={"Responses": {handler.DOCUMENTS_TABLE: rows}})
    with patch.object(handler, "paginator", FakePaginator([root.copy(), legacy.copy(), stale.copy()])):
        body = json.loads(get_sources(children=fake)["body"])

    assert body["items"][0]["crawl_depth"] == {"N": "0"}
    assert all("crawl_depth" not in entry for entry in body["items"][1:])
    fake.batch_get_item.assert_called_once()


def test_sources_add_saved_parents_to_deep_children_without_reordering_them():
    direct = child("a/1", "a")
    deep = {**child("a/2", "a"), "level": {"N": "2"}, "crawl_ts": {"S": "now"}}
    legacy = {**deep, "item_url": {"S": "a/legacy"}}
    stale = {**deep, "item_url": {"S": "a/stale"}}
    kids = [direct, deep, legacy, stale]
    linked = {**deep, "parent_url": direct["item_url"]}
    updated = {**stale, "crawl_ts": {"S": "later"}, "parent_url": direct["item_url"]}
    fake = FakeChildren({"a": [row.copy() for row in kids]})
    fake.batch_get_item = MagicMock(side_effect=[
        {"Responses": {}},
        {"Responses": {handler.DOCUMENTS_TABLE: [updated, legacy, linked]}},
    ])
    with patch.object(handler, "paginator", FakePaginator([item("a")])):
        body = json.loads(get_sources(children=fake)["body"])

    assert body["items"] == [with_children("a", [direct, linked, legacy, stale])]
    request = fake.batch_get_item.call_args.kwargs["RequestItems"][handler.DOCUMENTS_TABLE]
    assert request["Keys"] == [{"item_url": row["item_url"]} for row in kids[1:]]


def test_children_query_uses_the_root_url_index_in_discovery_order():
    fake = FakeChildren()
    with patch.object(handler, "paginator", FakePaginator([item("a")])):
        get_sources(children=fake)

    (call,) = fake.calls
    assert call["TableName"] == handler.DOCUMENTS_TABLE
    assert call["IndexName"] == handler.CHILDREN_GSI_NAME == "sort_children_within_root"
    assert call["KeyConditionExpression"] == "root_url = :root"
    assert call["ExpressionAttributeValues"] == {":root": {"S": "a"}}
    assert call["ScanIndexForward"] is True


def test_children_across_query_pages_are_all_returned():
    kids = [child(f"a/{i}", "a") for i in range(7)]
    with patch.object(handler, "paginator", FakePaginator([item("a")])):
        body = json.loads(get_sources(children=FakeChildren({"a": kids}, page_size=3))["body"])

    assert body["items"] == [with_children("a", kids)]


@pytest.mark.parametrize("count, truncated", [(handler.MAX_CHILDREN, False), (handler.MAX_CHILDREN + 1, True), (handler.MAX_CHILDREN + 50, True)])
def test_children_are_capped_per_root(count, truncated):
    kids = [child(f"a/{i}", "a") for i in range(count)]
    fake = FakeChildren({"a": kids}, page_size=64)
    with patch.object(handler, "paginator", FakePaginator([item("a")])):
        body = json.loads(get_sources(children=fake)["body"])

    (root,) = body["items"]
    assert root["children"] == kids[: handler.MAX_CHILDREN]
    assert root["children_truncated"] is truncated
    # Never reads more than one item past the cap
    assert fake.returned <= handler.MAX_CHILDREN + 1


@pytest.mark.parametrize("limit", ["0", "51", "-1"])
def test_sources_rejects_out_of_range_limit(limit):
    paginator = FakePaginator([])
    with patch.object(handler, "paginator", paginator):
        resp = get_sources({"limit": limit})

    assert resp["statusCode"] == 422
    assert paginator.calls == []


# --- POST /crawl ----------------------------------------------------------------------------------

CRAWL_ARN = "arn:aws:states:us-east-1:123456789012:execution:scraper:abc"


def post_crawl(body):
    event = {
        "httpMethod": "POST",
        "path": "/crawl",
        "headers": {"Content-Type": "application/json"},
        "requestContext": {"stage": "prod"},
        "body": body if isinstance(body, str) or body is None else json.dumps(body),
        "isBase64Encoded": False,
    }
    return handler.lambda_handler(event, None)


@pytest.mark.parametrize("body, depth", [({"url": "https://internet2.edu/a"}, 1), ({"url": "https://internet2.edu/a", "depth": 3}, 3), ({"url": "  https://internet2.edu/a ", "depth": 0}, 0)])
def test_crawl_starts_the_scraper(body, depth, monkeypatch):
    monkeypatch.setenv("TRACK_INDEX_WRITES", "true")
    with patch.object(handler, "sfn") as sfn, patch.object(handler, "ddb") as ddb:
        ddb.get_item.return_value = {}

        def start_execution(**kwargs):
            ddb.update_item.assert_called_once()
            write = ddb.update_item.call_args.kwargs
            assert write["ConditionExpression"] == "attribute_not_exists(item_url)"
            assert write["ExpressionAttributeValues"][":run_id"] == {"S": kwargs["name"]}
            assert write["ExpressionAttributeValues"][":published_indexable_content"] == {"BOOL": False}
            return {"executionArn": CRAWL_ARN}

        sfn.start_execution.side_effect = start_execution

        resp = post_crawl(body)

    assert resp["statusCode"] == 202
    result = json.loads(resp["body"])
    assert result["executionArn"] == CRAWL_ARN
    assert result["source"]["item_url"] == {"S": "https://internet2.edu/a"}
    assert result["source"]["item_status"] == {"S": "crawl_in_progress"}
    assert result["source"]["crawl_depth"] == {"N": str(depth)}
    sfn.start_execution.assert_called_once()
    kwargs = sfn.start_execution.call_args.kwargs
    assert kwargs["stateMachineArn"] == handler.SCRAPER_MACHINE_ARN
    # Stripped, and depth always explicit
    assert json.loads(kwargs["input"]) == {"url": "https://internet2.edu/a", "depth": depth}


@pytest.mark.parametrize("rejected", [True, False])
def test_failed_start_of_a_new_crawl_only_marks_definite_rejections(rejected):
    error = (ClientError({"Error": {"Code": "StateMachineDoesNotExist"},
                          "ResponseMetadata": {"HTTPStatusCode": 400}}, "StartExecution")
             if rejected else ConnectTimeoutError(endpoint_url="https://states.example"))
    with patch.object(handler, "sfn") as sfn, patch.object(handler, "ddb") as ddb:
        ddb.get_item.return_value = {}
        sfn.start_execution.side_effect = error
        resp = post_crawl({"url": "https://internet2.edu/a"})

    assert resp["statusCode"] == (502 if rejected else 503)
    assert ddb.update_item.call_count == (2 if rejected else 1)
    if rejected:
        write = ddb.update_item.call_args.kwargs
        assert write["ConditionExpression"] == "run_id = :run AND item_status = :busy"
        assert write["ExpressionAttributeValues"][":run"] == {"S": sfn.start_execution.call_args.kwargs["name"]}
        assert write["ExpressionAttributeValues"][":failed"] == {"S": "crawl_failed"}


@pytest.mark.parametrize("status", ["crawl_complete", "crawl_failed", "ingestion_complete"])
def test_crawl_of_a_finished_root_starts(status):
    with patch.object(handler, "sfn") as sfn, patch.object(handler, "ddb") as ddb:
        ddb.get_item.return_value = {"Item": {"item_url": {"S": "https://internet2.edu/a"}, "item_status": {"S": status}}}
        sfn.start_execution.return_value = {"executionArn": CRAWL_ARN}

        resp = post_crawl({"url": "https://internet2.edu/a"})

    assert resp["statusCode"] == 202


def test_409_when_root_is_already_crawling():
    with patch.object(handler, "sfn") as sfn, patch.object(handler, "ddb") as ddb:
        ddb.get_item.return_value = {"Item": {"item_url": {"S": "https://internet2.edu/a"}, "item_status": {"S": "crawl_in_progress"}}}

        resp = post_crawl({"url": "https://internet2.edu/a"})

    assert resp["statusCode"] == 409
    ddb.get_item.assert_called_once_with(
        TableName=handler.DOCUMENTS_TABLE, Key={"item_url": {"S": "https://internet2.edu/a"}}, ConsistentRead=True
    )
    sfn.start_execution.assert_not_called()


@pytest.mark.parametrize(
    "body",
    [
        None,
        "not json",
        {},
        {"url": ""},
        {"url": "   "},
        {"url": "internet2.edu/a"},
        {"url": "ftp://internet2.edu/a"},
        {"url": "https://" + "a" * 2048},
        {"url": "https://internet2.edu/a", "depth": 4},
        {"url": "https://internet2.edu/a", "depth": -1},
        {"url": "https://internet2.edu/a", "depth": True},
        {"url": "https://internet2.edu/a", "depth": "2"},
        {"url": "https://internet2.edu/a", "depth": 1.5},
        {"url": "https://internet2.edu/a", "extra": 1},
    ],
)
def test_crawl_rejects_bad_bodies(body):
    with patch.object(handler, "sfn") as sfn, patch.object(handler, "ddb") as ddb:
        resp = post_crawl(body)

    assert resp["statusCode"] == 422
    ddb.get_item.assert_not_called()
    sfn.start_execution.assert_not_called()


# --- POST /sources/retry --------------------------------------------------------------------------

ROOT_URL = "https://internet2.edu/forum/"
RETRY_ARN = "arn:aws:states:us-east-1:123456789012:execution:scraper:retry"


def root_row(status="crawl_complete", depth=None):
    row = {"item_url": {"S": ROOT_URL}, "list_key": {"S": "ROOT"}, "item_status": {"S": status}}
    if depth is not None:
        row["crawl_depth"] = {"N": str(depth)}
    return row


def kid(url, status, level=1, root=ROOT_URL):
    return {"item_url": {"S": url}, "root_url": {"S": root}, "item_status": {"S": status}, "level": {"N": str(level)}}


class FakeDdb:
    """get_item for the root, batch_get_item for named items, query for the children index."""

    def __init__(self, root=None, children=(), others=(), claim_taken=False):
        self.root = root
        self.rows = {r["item_url"]["S"]: r for r in [*children, *others]}
        self.children = list(children)
        self.batch_calls = []
        self.updates = []
        # Another retry claims the root between our read and our claim
        self.claim_taken = claim_taken

    def update_item(self, **kwargs):
        self.updates.append(kwargs)
        if self.claim_taken and "list_key = :root" in kwargs["ConditionExpression"]:
            raise ClientError({"Error": {"Code": "ConditionalCheckFailedException"}}, "UpdateItem")
        return {}

    def get_item(self, **kwargs):
        return {"Item": self.root} if self.root and kwargs["Key"]["item_url"]["S"] == ROOT_URL else {}

    def batch_get_item(self, RequestItems):
        (table, request), = RequestItems.items()
        self.batch_calls.append(request)
        rows = [self.rows[k["item_url"]["S"]] for k in request["Keys"] if k["item_url"]["S"] in self.rows]
        return {"Responses": {table: rows}}

    def query(self, **kwargs):
        assert kwargs["IndexName"] == handler.CHILDREN_GSI_NAME
        assert kwargs["ExpressionAttributeValues"] == {":root": {"S": ROOT_URL}}
        return {"Items": self.children}


def post_retry(body, ddb, start_error=None):
    event = {
        "httpMethod": "POST",
        "path": "/sources/retry",
        "headers": {"Content-Type": "application/json"},
        "requestContext": {"stage": "prod"},
        "body": json.dumps(body),
        "isBase64Encoded": False,
    }
    with patch.object(handler, "ddb", ddb), patch.object(handler, "sfn") as sfn:
        sfn.start_execution.return_value = {"executionArn": RETRY_ARN}
        sfn.start_execution.side_effect = start_error
        resp = handler.lambda_handler(event, None)
    if sfn.start_execution.called:
        # The root was claimed, under the execution's name, before the execution started
        (claim, *_) = ddb.updates
        name = sfn.start_execution.call_args.kwargs["name"]
        assert claim["ExpressionAttributeValues"][":run"] == {"S": name}
        assert claim["ExpressionAttributeValues"][":busy"] == {"S": "crawl_in_progress"}
    started = json.loads(sfn.start_execution.call_args.kwargs["input"]) if sfn.start_execution.called else None
    if started is not None:
        assert sfn.start_execution.call_args.kwargs["stateMachineArn"] == handler.SCRAPER_MACHINE_ARN
    return resp, json.loads(resp["body"]), started


def test_retrying_one_failed_item_starts_a_retry_of_just_it():
    ddb = FakeDdb(root_row(), children=[kid("a", "crawl_failed"), kid("b", "crawl_failed")])
    resp, body, started = post_retry({"url": ROOT_URL, "items": ["a"]}, ddb)
    assert resp["statusCode"] == 202
    assert started == {"url": ROOT_URL, "retry": ["a"]}
    assert body == {"executionArn": RETRY_ARN, "mode": "retry", "items": 1, "remaining": 0}
    assert ddb.batch_calls[0]["ConsistentRead"] is True


@pytest.mark.parametrize("status", ["crawl_success", "crawl_failed", "ingestion_success", "ingestion_failed"])
def test_any_child_can_be_retried_whatever_its_status(status):
    ddb = FakeDdb(root_row(), children=[kid("a", status)])
    resp, _, started = post_retry({"url": ROOT_URL, "items": ["a"]}, ddb)
    assert resp["statusCode"] == 202 and started == {"url": ROOT_URL, "retry": ["a"]}


def test_named_items_that_belong_elsewhere_or_do_not_exist_are_dropped():
    ddb = FakeDdb(root_row(), children=[kid("ok", "crawl_success"), kid("bad", "crawl_failed")],
                  others=[kid("theirs", "crawl_failed", root="https://internet2.edu/other/")])
    _, _, started = post_retry({"url": ROOT_URL, "items": ["ok", "theirs", "bad", "missing", "bad"]}, ddb)
    assert started == {"url": ROOT_URL, "retry": ["ok", "bad"]}


def test_409_when_none_of_the_named_items_are_under_the_source():
    ddb = FakeDdb(root_row(), others=[kid("theirs", "crawl_failed", root="https://internet2.edu/other/")])
    resp, _, started = post_retry({"url": ROOT_URL, "items": ["theirs", "missing"]}, ddb)
    assert resp["statusCode"] == 409 and started is None


def test_retrying_the_run_retries_every_failed_child():
    children = [kid("a", "crawl_failed"), kid("b", "crawl_success"), kid("c", "crawl_failed"), kid("d", "ingestion_failed")]
    _, body, started = post_retry({"url": ROOT_URL}, FakeDdb(root_row(depth=2), children=children))
    assert started == {"url": ROOT_URL, "retry": ["a", "c"]}
    assert body["mode"] == "retry" and body["items"] == 2


def test_a_run_with_more_failures_than_one_retry_takes_reports_what_is_left():
    children = [kid(f"u{i}", "crawl_failed") for i in range(handler.MAX_RETRY_ITEMS + 7)]
    _, body, started = post_retry({"url": ROOT_URL}, FakeDdb(root_row(), children=children))
    assert len(started["retry"]) == handler.MAX_RETRY_ITEMS
    assert (body["items"], body["remaining"]) == (handler.MAX_RETRY_ITEMS, 7)


@pytest.mark.parametrize("status", ["crawl_complete", "crawl_failed", "ingestion_complete"])
def test_a_run_without_failed_children_is_recrawled_at_its_saved_depth(status):
    ddb = FakeDdb(root_row(status, depth=3), children=[kid("a", "crawl_success")])
    _, body, started = post_retry({"url": ROOT_URL}, ddb)
    assert started == {"url": ROOT_URL, "depth": 3}
    assert body == {"executionArn": RETRY_ARN, "mode": "recrawl", "depth": 3}


@pytest.mark.parametrize("children, depth", [([kid("a", "crawl_success", 1), kid("b", "crawl_success", 2)], 2), ([], 1)])
def test_roots_without_a_saved_depth_are_recrawled_to_their_deepest_child(children, depth):
    _, _, started = post_retry({"url": ROOT_URL}, FakeDdb(root_row(), children=children))
    assert started == {"url": ROOT_URL, "depth": depth}


def test_404_for_a_url_that_is_not_a_source():
    child_row = kid(ROOT_URL, "crawl_failed", root="https://internet2.edu/other/")
    for ddb in (FakeDdb(None), FakeDdb(child_row)):
        resp, _, started = post_retry({"url": ROOT_URL}, ddb)
        assert resp["statusCode"] == 404 and started is None


def test_409_while_the_source_is_crawling():
    resp, _, started = post_retry({"url": ROOT_URL}, FakeDdb(root_row("crawl_in_progress"), children=[kid("a", "crawl_failed")]))
    assert resp["statusCode"] == 409 and started is None


@pytest.mark.parametrize("body", [{}, {"url": ""}, {"url": ROOT_URL, "items": []}, {"url": ROOT_URL, "items": [""]},
                                  {"url": ROOT_URL, "items": "a"}, {"url": ROOT_URL, "extra": 1},
                                  {"url": ROOT_URL, "items": [f"u{i}" for i in range(handler.MAX_RETRY_ITEMS + 1)]}])
def test_retry_rejects_bad_bodies(body):
    resp, _, started = post_retry(body, FakeDdb(root_row()))
    assert resp["statusCode"] == 422 and started is None


def test_a_retry_claims_the_root_as_crawling_for_its_run_before_starting_it():
    ddb = FakeDdb(root_row(), children=[kid("a", "crawl_failed")])
    resp, _, started = post_retry({"url": ROOT_URL}, ddb)
    assert resp["statusCode"] == 202 and started == {"url": ROOT_URL, "retry": ["a"]}
    (claim,) = ddb.updates
    assert claim["Key"] == {"item_url": {"S": ROOT_URL}}
    assert "attribute_not_exists(#g0)" in claim["ConditionExpression"]
    assert claim["ExpressionAttributeNames"]["#g0"] == "run_id"


def test_409_when_another_retry_claims_the_root_first():
    ddb = FakeDdb(root_row(), children=[kid("a", "crawl_failed")], claim_taken=True)
    resp, _, started = post_retry({"url": ROOT_URL}, ddb)
    assert resp["statusCode"] == 409 and started is None


@pytest.mark.parametrize("before, restore, removes", [
    (root_row("crawl_complete"), {":v0": {"S": "crawl_complete"}}, True),
    ({**root_row("crawl_failed"), "run_id": {"S": "old-run"}}, {":v0": {"S": "crawl_failed"}, ":v1": {"S": "old-run"}}, False),
])
def test_a_claim_is_undone_if_the_execution_does_not_start(before, restore, removes):
    ddb = FakeDdb(before, children=[kid("a", "crawl_failed")])
    response, _, _ = post_retry({"url": ROOT_URL}, ddb, start_error=ClientError({
        "Error": {"Code": "ThrottlingException"}, "ResponseMetadata": {"HTTPStatusCode": 429},
    }, "StartExecution"))
    assert response["statusCode"] == 502
    claim, release = ddb.updates
    run = claim["ExpressionAttributeValues"][":run"]
    assert release["ConditionExpression"] == "run_id = :run AND item_status = :busy"
    assert release["ExpressionAttributeValues"] == {**restore, ":run": run, ":busy": {"S": "crawl_in_progress"}}
    removed = release["UpdateExpression"].split(" REMOVE ")[1].split(", ")
    assert removed == (["run_id", "updated_at"] if removes else ["updated_at"])


def test_recrawl_re_crawls_the_root_even_with_failed_children():
    ddb = FakeDdb(root_row(depth=2), children=[kid("a", "crawl_failed"), kid("b", "crawl_success")])
    resp, body, started = post_retry({"url": ROOT_URL, "recrawl": True}, ddb)
    assert resp["statusCode"] == 202
    assert started == {"url": ROOT_URL, "depth": 2}
    assert body["mode"] == "recrawl"


@pytest.mark.parametrize("body", [{"url": ROOT_URL, "recrawl": True, "items": ["a"]}, {"url": ROOT_URL, "recrawl": "yes"}])
def test_recrawl_rejects_bad_combinations(body):
    resp, _, started = post_retry(body, FakeDdb(root_row(), children=[kid("a", "crawl_failed")]))
    assert resp["statusCode"] == 422 and started is None


# --- audit log --------------------------------------------------------------------------------------

CLAIMS = {"email": "admin@internet2.edu", "sub": "user-123"}


def call(method, path, body=None, claims=CLAIMS):
    event = {
        "httpMethod": method,
        "path": path,
        "headers": {"Content-Type": "application/json"},
        "requestContext": {"stage": "prod", "authorizer": {"claims": claims}},
        "body": None if body is None else json.dumps(body),
        "isBase64Encoded": False,
    }
    return handler.lambda_handler(event, None)


def audit_lines(caplog):
    lines = []
    for record in caplog.records:
        try:
            entry = json.loads(record.getMessage())
        except ValueError:
            continue
        if isinstance(entry, dict) and "audit" in entry:
            lines.append(entry)
    return lines


def test_a_started_crawl_is_audited_with_who_started_it(caplog):
    caplog.set_level("INFO")
    with patch.object(handler, "sfn") as sfn, patch.object(handler, "ddb") as ddb:
        ddb.get_item.return_value = {}
        sfn.start_execution.return_value = {"executionArn": CRAWL_ARN}
        assert call("POST", "/crawl", {"url": "https://internet2.edu/a", "depth": 2})["statusCode"] == 202
    assert audit_lines(caplog) == [{
        "audit": "start_crawl", "outcome": "started", "user": "admin@internet2.edu", "sub": "user-123",
        "url": "https://internet2.edu/a", "depth": 2, "execution_arn": CRAWL_ARN,
    }]


def test_a_started_retry_is_audited_with_what_it_covers(caplog):
    caplog.set_level("INFO")
    ddb = FakeDdb(root_row(), children=[kid("a", "crawl_failed")])
    with patch.object(handler, "ddb", ddb), patch.object(handler, "sfn") as sfn:
        sfn.start_execution.return_value = {"executionArn": RETRY_ARN}
        assert call("POST", "/sources/retry", {"url": ROOT_URL, "items": ["a"]})["statusCode"] == 202
    (line,) = audit_lines(caplog)
    assert (line["audit"], line["outcome"], line["user"], line["sub"]) == (
        "retry_source", "started", "admin@internet2.edu", "user-123")
    assert (line["url"], line["items"], line["recrawl"]) == (ROOT_URL, ["a"], False)
    assert line["result"] == {"mode": "retry", "items": 1, "remaining": 0}
    assert line["execution_arn"] == RETRY_ARN


@pytest.mark.parametrize("path, body, setup, outcome", [
    ("/ingest", None, lambda ddb: setattr(ddb.get_item, "return_value", {"Item": {"PK": {"S": "ingest-lock"}}}), "already_running"),
    ("/sources/retry", {"url": ROOT_URL}, lambda ddb: setattr(ddb.get_item, "return_value", {}), "not_found"),
])
def test_refused_requests_are_audited_too(caplog, path, body, setup, outcome):
    caplog.set_level("INFO")
    with patch.object(handler, "sfn") as sfn, patch.object(handler, "ddb") as ddb:
        setup(ddb)
        call("POST", path, body)
    (line,) = audit_lines(caplog)
    assert (line["outcome"], line["user"]) == (outcome, "admin@internet2.edu")
    sfn.start_execution.assert_not_called()


def test_a_retry_that_fails_to_start_is_audited(caplog):
    caplog.set_level("INFO")
    ddb = FakeDdb(root_row(), children=[kid("a", "crawl_failed")])
    with patch.object(handler, "ddb", ddb), patch.object(handler, "sfn") as sfn:
        sfn.start_execution.side_effect = ClientError({
            "Error": {"Code": "ThrottlingException"}, "ResponseMetadata": {"HTTPStatusCode": 429},
        }, "StartExecution")
        assert call("POST", "/sources/retry", {"url": ROOT_URL})["statusCode"] == 502
    assert [line["outcome"] for line in audit_lines(caplog)] == ["start_failed"]


# --- GET /sources with a bad page_token -----------------------------------------------------------------

class RaisingPaginator:
    def __init__(self, error):
        self.error = error

    def paginate(self, **kwargs):
        error = self.error
        def build_full_result():
            raise error
        return MagicMock(build_full_result=build_full_result)


VALIDATION = ClientError({"Error": {"Code": "ValidationException", "Message": "bad key"}}, "Query")


@pytest.mark.parametrize("error", [ParamValidationError(report="Invalid type for parameter ExclusiveStartKey"), VALIDATION])
def test_a_bad_page_token_is_a_400(error):
    with patch.object(handler, "paginator", RaisingPaginator(error)):
        resp = get_sources({"limit": "10", "page_token": "garbage"})
    assert resp["statusCode"] == 400
    assert json.loads(resp["body"]) == {"message": "Invalid page_token"}


def test_a_real_bad_token_from_botocore_is_a_400():
    """botocore's own token decoding and parameter check. Stubber checks call order before
    parameters are validated, so it needs a queued response; validation rejects the call
    before that response is used, and nothing reaches the network."""
    from botocore.stub import Stubber
    with Stubber(handler.ddb) as stub:
        stub.add_response("query", {"Items": []})
        resp = get_sources({"limit": "10", "page_token": "not-a-token!!"})
    assert resp["statusCode"] == 400


@pytest.mark.parametrize("query, error", [
    ({"limit": "10"}, VALIDATION),                                      # no token: not the client's fault
    ({"limit": "10", "page_token": "t"}, ClientError({"Error": {"Code": "ProvisionedThroughputExceededException"}}, "Query")),
])
def test_other_query_errors_are_not_reported_as_bad_tokens(query, error):
    with patch.object(handler, "paginator", RaisingPaginator(error)):
        with pytest.raises(ClientError):
            get_sources(query)

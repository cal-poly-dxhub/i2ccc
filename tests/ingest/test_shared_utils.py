"""Tests for src/ingest/shared_utils (ingest_helpers and opensearch_utils)."""

import boto3
import ingest_helpers
import opensearch_utils
import pytest
from moto import mock_aws


@pytest.fixture
def aws():
    with mock_aws():
        yield


@pytest.fixture
def table(aws):
    ddb = boto3.resource("dynamodb", region_name="us-east-1")
    return ddb.create_table(
        TableName="processed-files",
        KeySchema=[{"AttributeName": "s3_uri", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "s3_uri", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )


# --- parse_s3_uri / get_bucket_from_s3_uri -------------------------------------


def test_parse_s3_uri_splits_bucket_and_key():
    assert ingest_helpers.parse_s3_uri("s3://bkt/data/a/b.mp4") == (
        "bkt",
        "data/a/b.mp4",
    )


def test_parse_s3_uri_bucket_only_has_empty_key():
    assert ingest_helpers.parse_s3_uri("s3://bkt") == ("bkt", "")


def test_get_bucket_from_s3_uri():
    assert ingest_helpers.get_bucket_from_s3_uri("s3://bkt/k") == "bkt"


# --- get_s3_metadata ------------------------------------------------------------


def test_get_s3_metadata_returns_custom_metadata_sanitized(aws):
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="bkt")
    s3.put_object(
        Bucket="bkt",
        Key="data/doc.txt",
        Body=b"x",
        Metadata={"source-url": "https://e.com/p?id=1", "member-content": "true"},
    )

    metadata = ingest_helpers.get_s3_metadata("s3://bkt/data/doc.txt")

    # "=" becomes "-" and "?" is removed
    assert metadata == {
        "source-url": "https://e.com/pid-1",
        "member-content": "true",
    }


def test_get_s3_metadata_returns_empty_dict_on_error(aws):
    # Bucket does not exist, so head_object raises
    assert ingest_helpers.get_s3_metadata("s3://missing/key") == {}


# --- is_file_processed / mark_file_processed -------------------------------------


def test_is_file_processed_false_then_true_after_mark(table):
    uri = "s3://bkt/data/doc.txt"
    assert ingest_helpers.is_file_processed(table, uri) is False

    ingest_helpers.mark_file_processed(table, uri, "text_lambda")

    assert ingest_helpers.is_file_processed(table, uri) is True


def test_mark_file_processed_records_processor_and_timestamp(table):
    uri = "s3://bkt/data/doc.pdf"
    ingest_helpers.mark_file_processed(table, uri, "pdf_processor")

    item = table.get_item(Key={"s3_uri": uri})["Item"]
    assert item["processor"] == "pdf_processor"
    assert int(item["timestamp"]) > 0


def test_is_file_processed_false_on_lookup_error(aws):
    class Broken:
        def get_item(self, **_):
            raise RuntimeError("boom")

    assert ingest_helpers.is_file_processed(Broken(), "s3://bkt/k") is False


def test_mark_file_processed_swallows_errors(aws):
    class Broken:
        def put_item(self, **_):
            raise RuntimeError("boom")

    ingest_helpers.mark_file_processed(Broken(), "s3://bkt/k", "x")  # no raise


# --- opensearch_utils ------------------------------------------------------------


class FakeClient:
    def __init__(self, response=None, error=None):
        self.response = response if response is not None else {"errors": False}
        self.error = error
        self.calls = []

    def bulk(self, **kwargs):
        self.calls.append(kwargs)
        if self.error:
            raise self.error
        return self.response


def _docs(n=2):
    return [
        opensearch_utils.create_document(f"p{i}", [0.1, 0.2], "text", {"k": "v"})
        for i in range(n)
    ]


def test_create_document_shape():
    assert opensearch_utils.create_document("p", [1.0], "text", {"a": "b"}) == {
        "passage": "p",
        "embedding": [1.0],
        "type": "text",
        "metadata": {"a": "b"},
    }


def test_bulk_add_sends_action_document_pairs(monkeypatch):
    client = FakeClient()
    monkeypatch.setattr(opensearch_utils, "initialize_opensearch", lambda: client)
    docs = _docs(2)

    assert opensearch_utils.bulk_add_to_opensearch(docs) is True

    (call,) = client.calls
    assert call["body"] == [
        {"index": {"_index": "test-index"}},
        docs[0],
        {"index": {"_index": "test-index"}},
        docs[1],
    ]


def test_bulk_add_empty_returns_false_without_calling_opensearch(monkeypatch):
    def fail():
        raise AssertionError("client should not be created")

    monkeypatch.setattr(opensearch_utils, "initialize_opensearch", fail)

    assert opensearch_utils.bulk_add_to_opensearch([]) is False


def test_bulk_add_returns_false_on_item_errors(monkeypatch):
    client = FakeClient(response={"errors": True, "items": []})
    monkeypatch.setattr(opensearch_utils, "initialize_opensearch", lambda: client)

    assert opensearch_utils.bulk_add_to_opensearch(_docs()) is False


def test_bulk_add_returns_false_when_request_raises(monkeypatch):
    client = FakeClient(error=RuntimeError("connection reset"))
    monkeypatch.setattr(opensearch_utils, "initialize_opensearch", lambda: client)

    assert opensearch_utils.bulk_add_to_opensearch(_docs()) is False

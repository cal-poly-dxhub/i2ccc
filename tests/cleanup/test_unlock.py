"""Lock semantics: the acquire put (as written in the state machine) and the unlock handler."""
import importlib.util
import os
import sys
from pathlib import Path

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

HANDLER = Path(__file__).resolve().parents[2] / "src" / "cleanup" / "handler.py"
LOCK_KEY = "ingest-lock"
ARN_A = "arn:aws:states:us-east-1:123456789012:execution:sm:A"
ARN_B = "arn:aws:states:us-east-1:123456789012:execution:sm:B"


@pytest.fixture
def lock(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("TABLE_NAME", "lock")
    monkeypatch.setenv("LOCK_KEY", LOCK_KEY)
    monkeypatch.setenv("RUN_TABLE_NAME", "runs")
    with mock_aws():
        ddb = boto3.resource("dynamodb")
        table = ddb.create_table(
            TableName="lock",
            KeySchema=[{"AttributeName": "PK", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "PK", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        ddb.create_table(
            TableName="runs",
            KeySchema=[{"AttributeName": "execution_arn", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "execution_arn", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        # Load the handler fresh so it binds to the mocked table
        spec = importlib.util.spec_from_file_location("unlock_handler", HANDLER)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        yield table, mod


def acquire(table, arn):
    """Same write the acquire-lock state performs."""
    table.put_item(
        Item={"PK": LOCK_KEY, "execution_arn": arn},
        ConditionExpression="attribute_not_exists(PK)",
    )


def end_event(arn, status="SUCCEEDED"):
    return {"detail": {"executionArn": arn, "status": status}}


def held(table):
    return table.get_item(Key={"PK": LOCK_KEY}).get("Item")


def test_second_acquire_is_rejected(lock):
    table, _ = lock
    acquire(table, ARN_A)
    with pytest.raises(ClientError) as e:
        acquire(table, ARN_B)
    assert e.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    assert held(table)["execution_arn"] == ARN_A


def test_owner_end_releases_lock(lock):
    table, mod = lock
    acquire(table, ARN_A)
    mod.handler(end_event(ARN_A), None)
    assert held(table) is None


@pytest.mark.parametrize("status", ["SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED"])
def test_release_on_every_terminal_status(lock, status):
    table, mod = lock
    acquire(table, ARN_A)
    mod.handler(end_event(ARN_A, status), None)
    assert held(table) is None


def test_rejected_execution_end_does_not_release(lock):
    """B was rejected by the put; its end event must leave A's lock alone."""
    table, mod = lock
    acquire(table, ARN_A)
    mod.handler(end_event(ARN_B, "FAILED"), None)
    assert held(table)["execution_arn"] == ARN_A


def test_unlock_when_no_lock_is_noop(lock):
    table, mod = lock
    mod.handler(end_event(ARN_A), None)  # must not raise
    assert held(table) is None


def test_duplicate_end_event_is_idempotent(lock):
    table, mod = lock
    acquire(table, ARN_A)
    mod.handler(end_event(ARN_A), None)
    mod.handler(end_event(ARN_A), None)  # EventBridge can deliver twice
    assert held(table) is None


def test_lock_reacquirable_after_release(lock):
    table, mod = lock
    acquire(table, ARN_A)
    mod.handler(end_event(ARN_A), None)
    acquire(table, ARN_B)
    assert held(table)["execution_arn"] == ARN_B


def test_stale_end_event_does_not_release_new_owner(lock):
    """A's late/duplicate end event arrives after B has taken the lock."""
    table, mod = lock
    acquire(table, ARN_A)
    mod.handler(end_event(ARN_A), None)
    acquire(table, ARN_B)
    mod.handler(end_event(ARN_A), None)
    assert held(table)["execution_arn"] == ARN_B


THIRTY_DAYS = 30 * 24 * 60 * 60


def run_row(arn):
    return boto3.resource("dynamodb").Table("runs").get_item(Key={"execution_arn": arn}).get("Item")


def test_run_row_expires_30_days_after_stop(lock):
    table, mod = lock
    boto3.resource("dynamodb").Table("runs").put_item(
        Item={"execution_arn": ARN_A, "total": 3, "completed": 2, "failed": 1}
    )
    acquire(table, ARN_A)
    event = end_event(ARN_A)
    event["detail"]["stopDate"] = 1_700_000_000_000  # EventBridge sends epoch milliseconds
    mod.handler(event, None)
    row = run_row(ARN_A)
    assert row["expires_at"] == 1_700_000_000 + THIRTY_DAYS
    assert (row["total"], row["completed"], row["failed"]) == (3, 2, 1)


def test_run_row_expiry_is_set_even_when_lock_is_held_by_another(lock):
    table, mod = lock
    boto3.resource("dynamodb").Table("runs").put_item(Item={"execution_arn": ARN_A})
    acquire(table, ARN_B)
    mod.handler(end_event(ARN_A), None)
    assert "expires_at" in run_row(ARN_A)
    assert held(table)["execution_arn"] == ARN_B


def test_rejected_execution_does_not_create_a_run_row(lock):
    """B was rejected before writing any counters, so its end event must not make a row."""
    table, mod = lock
    acquire(table, ARN_A)
    mod.handler(end_event(ARN_B, "FAILED"), None)
    assert run_row(ARN_B) is None

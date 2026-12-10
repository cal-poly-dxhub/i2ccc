"""Register actual ingestion writers so they remain fenced after a workflow stops."""
import math
import os
import signal
import time
import uuid
from contextlib import contextmanager
from functools import wraps

import boto3


@contextmanager
def writer(max_seconds):
    table = os.environ.get('LOCK_TABLE')
    if not table:
        yield
        return
    client = boto3.client('dynamodb')
    now = int(time.time())
    lease_key = {'PK': {'S': 'writer#ingest#' + uuid.uuid4().hex}}
    client.transact_write_items(TransactItems=[
        {'ConditionCheck': {'TableName': table, 'Key': {'PK': {'S': 'ingest-lock'}},
                            'ConditionExpression': 'attribute_not_exists(delete_owner) OR expires_at <= :now',
                            'ExpressionAttributeValues': {':now': {'N': str(now)}}}},
        {'Put': {'TableName': table, 'Item': {**lease_key, 'expires_at': {'N': str(now + max_seconds + 120)}},
                 'ConditionExpression': 'attribute_not_exists(PK)'}},
    ])
    try:
        yield
    finally:
        client.delete_item(TableName=table, Key=lease_key)


def lambda_writer(handler):
    @wraps(handler)
    def invoke(event, context):
        if not os.environ.get('LOCK_TABLE'):
            return handler(event, context)
        remaining = math.ceil(context.get_remaining_time_in_millis() / 1000)
        with writer(remaining):
            return handler(event, context)
    return invoke


@contextmanager
def media_writer():
    if not os.environ.get('LOCK_TABLE'):
        yield
        return
    # The lock survives an ECS task outliving its Step Functions execution. Bound that
    # lifetime with the deployment's existing ingestion workflow timeout.
    limit = int(os.environ['MEDIA_RUNTIME_SECONDS'])
    signal.alarm(limit)
    try:
        with writer(limit):
            yield
    finally:
        signal.alarm(0)

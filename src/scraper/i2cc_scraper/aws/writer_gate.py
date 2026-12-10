"""DynamoDB writer admissions for direct and dashboard-started scraper workflows."""
import os
import time
from contextlib import contextmanager

import boto3

from ..downloader.errors import TransientError

RUN_LIFETIME = 6 * 3600 + 120


@contextmanager
def scraper_writer(context, run_id=None, *, start=False):
    table = os.environ.get('LOCK_TABLE')
    if not table:
        yield
        return
    client = boto3.client('dynamodb')
    now = int(time.time())
    key = {'PK': {'S': 'writer#scraper#' + context.aws_request_id}}
    expires_at = now + (context.get_remaining_time_in_millis() + 999) // 1000 + 120
    actions = [
        {'ConditionCheck': {'TableName': table, 'Key': {'PK': {'S': 'ingest-lock'}},
                            'ConditionExpression': 'attribute_not_exists(delete_owner) OR expires_at <= :now',
                            'ExpressionAttributeValues': {':now': {'N': str(now)}}}},
        {'Put': {'TableName': table, 'Item': {**key, 'expires_at': {'N': str(expires_at)}},
                 'ConditionExpression': 'attribute_not_exists(PK)'}},
    ]
    if run_id:
        run_key = {'PK': {'S': 'scraper-run#' + run_id}}
        if start:
            actions.append({'Update': {'TableName': table, 'Key': run_key,
                                       'UpdateExpression': 'SET expires_at = if_not_exists(expires_at, :deadline)',
                                       'ConditionExpression': 'attribute_not_exists(closed_at) AND '
                                                              '(attribute_not_exists(PK) OR expires_at > :now)',
                                       'ExpressionAttributeValues': {':deadline': {'N': str(now + RUN_LIFETIME)},
                                                                     ':now': {'N': str(now)}}}})
        else:
            actions.append({'ConditionCheck': {'TableName': table, 'Key': run_key,
                                               'ConditionExpression': 'expires_at > :now AND attribute_not_exists(closed_at)',
                                               'ExpressionAttributeValues': {':now': {'N': str(now)}}}})
    try:
        client.transact_write_items(TransactItems=actions)
    except client.exceptions.TransactionCanceledException as exc:
        raise TransientError('Document deletion is active or the crawl is no longer active') from exc
    try:
        yield
    finally:
        client.delete_item(TableName=table, Key=key)


def scraper_run_finished(run_id):
    table = os.environ.get('LOCK_TABLE')
    if table and run_id:
        now = int(time.time())
        boto3.client('dynamodb').update_item(
            TableName=table, Key={'PK': {'S': 'scraper-run#' + run_id}},
            UpdateExpression='SET closed_at = :now, expires_at = :deadline',
            ExpressionAttributeValues={':now': {'N': str(now)}, ':deadline': {'N': str(now + RUN_LIFETIME)}},
        )

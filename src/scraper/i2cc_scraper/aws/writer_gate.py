"""DynamoDB writer admissions for direct and dashboard-started scraper workflows."""
import os
import time
import uuid
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps

import boto3

from ..downloader.errors import TransientError

RUN_LIFETIME = 6 * 3600 + 120
SOURCE_DELETE_PREFIX = 'source-delete#'
_writer = ContextVar('scraper_writer', default=None)
_held_sources = ContextVar('scraper_sources', default=frozenset())


class SourceDeletionInProgress(TransientError):
    """The source is being deleted or was deleted after this crawl started."""


def source_lock_key(store_key):
    return {'PK': {'S': SOURCE_DELETE_PREFIX + store_key}}


def has_ingest_readers(store_key):
    table = os.environ.get('LOCK_TABLE')
    if not table:
        return False
    admission = _writer.get()
    client = admission[0] if admission else boto3.client('dynamodb')
    lock = client.get_item(TableName=table, Key={'PK': {'S': 'ingest-lock'}}, ConsistentRead=True,
                           ProjectionExpression='execution_arn').get('Item', {})
    if 'execution_arn' in lock:
        return True
    # Media tasks can continue after their parent releases the workflow lock.
    active = client.get_paginator('scan').paginate(
        TableName=table, ConsistentRead=True, ProjectionExpression='PK',
        FilterExpression='begins_with(PK, :writer) AND expires_at > :now AND '
                         '(attribute_not_exists(scope_safe) OR scope_safe = :unsafe OR contains(source_keys, :key))',
        ExpressionAttributeValues={':writer': {'S': 'writer#ingest#'}, ':now': {'N': str(int(time.time()))},
                                   ':unsafe': {'BOOL': False}, ':key': {'S': store_key}},
    )
    return any(page.get('Items') for page in active)


@contextmanager
def source_writer(store_keys):
    admission = _writer.get()
    held = _held_sources.get()
    keys = sorted(set(store_keys) - held)
    if not admission or not keys:
        yield
        return
    client, table, started_ms, expires_at = admission
    now = {'N': str(int(time.time()))}
    writer_key = {'PK': {'S': 'writer#scraper#' + uuid.uuid4().hex}}
    checks = [{'ConditionCheck': {
        'TableName': table, 'Key': source_lock_key(key),
        'ConditionExpression': '(attribute_not_exists(delete_owner) OR delete_until <= :now) AND '
                               '(attribute_not_exists(crawl_after_ms) OR crawl_after_ms < :started)',
        'ExpressionAttributeValues': {':now': now, ':started': started_ms},
    }} for key in keys]
    # The enclosing invocation also registers as a writer for exclusive branch deletion.
    try:
        client.transact_write_items(TransactItems=[*checks, {'Put': {
            'TableName': table,
            'Item': {**writer_key, 'expires_at': expires_at, 'scope_safe': {'BOOL': True},
                     'source_keys': {'SS': keys}},
            'ConditionExpression': 'attribute_not_exists(PK)',
        }}])
    except client.exceptions.TransactionCanceledException as exc:
        reasons = exc.response.get('CancellationReasons', ())
        if any(reason.get('Code') == 'ConditionalCheckFailed' for reason in reasons[:len(keys)]):
            raise SourceDeletionInProgress('This source is being deleted or changed after the crawl started') from exc
        raise
    token = _held_sources.set(held.union(keys))
    try:
        yield
    finally:
        _held_sources.reset(token)
        client.delete_item(TableName=table, Key=writer_key)


def source_mutation(method):
    @wraps(method)
    def write(store, *args, **kwargs):
        subject = args[0] if args else kwargs.get('record', kwargs.get('key'))
        with source_writer((getattr(subject, 'key', subject),)):
            return method(store, *args, **kwargs)
    return write


@contextmanager
def scraper_writer(context, run_id=None, *, start=False):
    table = os.environ.get('LOCK_TABLE')
    if not table:
        yield
        return
    client = boto3.client('dynamodb')
    now = int(time.time())
    started_ms = {'N': str(int(time.time() * 1000))}
    key = {'PK': {'S': 'writer#scraper#' + context.aws_request_id}}
    expires_at = {'N': str(now + (context.get_remaining_time_in_millis() + 999) // 1000 + 120)}
    actions = [
        {'ConditionCheck': {'TableName': table, 'Key': {'PK': {'S': 'ingest-lock'}},
                            'ConditionExpression': 'attribute_not_exists(delete_owner) OR expires_at <= :now',
                            'ExpressionAttributeValues': {':now': {'N': str(now)}}}},
        {'Put': {'TableName': table, 'Item': {**key, 'expires_at': expires_at, 'scope_safe': {'BOOL': True}},
                 'ConditionExpression': 'attribute_not_exists(PK)'}},
    ]
    if run_id:
        run_key = {'PK': {'S': 'scraper-run#' + run_id}}
        if start:
            actions.append({'Update': {'TableName': table, 'Key': run_key,
                                       'UpdateExpression': 'SET expires_at = if_not_exists(expires_at, :deadline), '
                                                           'started_ms = if_not_exists(started_ms, :started), '
                                                           'scope_safe = :scoped',
                                       'ConditionExpression': 'attribute_not_exists(closed_at) AND '
                                                              '(attribute_not_exists(PK) OR expires_at > :now)',
                                       'ExpressionAttributeValues': {':deadline': {'N': str(now + RUN_LIFETIME)},
                                                                     ':started': started_ms, ':scoped': {'BOOL': True},
                                                                     ':now': {'N': str(now)}}}})
        else:
            actions.append({'ConditionCheck': {'TableName': table, 'Key': run_key,
                                               'ConditionExpression': 'expires_at > :now AND attribute_not_exists(closed_at)',
                                               'ExpressionAttributeValues': {':now': {'N': str(now)}}}})
    try:
        client.transact_write_items(TransactItems=actions)
    except client.exceptions.TransactionCanceledException as exc:
        raise TransientError('Document deletion is active or the crawl is no longer active') from exc
    token = None
    try:
        if run_id:
            run = client.get_item(TableName=table, Key=run_key, ConsistentRead=True)['Item']
            started_ms = run.get('started_ms', {'N': '0'})
        token = _writer.set((client, table, started_ms, expires_at))
        yield
    finally:
        if token is not None:
            _writer.reset(token)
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

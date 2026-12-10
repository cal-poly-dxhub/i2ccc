"""Register crawler mutations while dashboard deletion fences their ownership path."""
import os
import time
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime
from functools import wraps

import boto3

from ..downloader.errors import TransientError
from .deletion_gate import (DeletionInProgress, WriteScope, condition_check, identity_ids, lock_key, number,
                            register_writer)

RUN_LIFETIME = 6 * 3600 + 120
_writer = ContextVar('scraper_writer', default=None)
_held = ContextVar('scraper_held', default=(frozenset(),) * 3)


class SourceDeletionInProgress(TransientError):
    """This crawl cannot write a document covered by deletion."""


def has_ingest_readers(store_key):
    table = os.environ.get('LOCK_TABLE')
    if not table:
        return False
    admission = _writer.get()
    client = admission[0] if admission else boto3.client('dynamodb')
    identity, = identity_ids(store_keys=(store_key,))
    pages = client.get_paginator('scan').paginate(
        TableName=table, ConsistentRead=True, ProjectionExpression='PK',
        FilterExpression='begins_with(PK, :writer) AND expires_at > :now AND '
                         '(contains(writer_identities, :identity) OR contains(source_keys, :key))',
        ExpressionAttributeValues={':writer': {'S': 'writer#ingest#'}, ':now': number(time.time()),
                                   ':identity': {'S': identity}, ':key': {'S': store_key}},
    )
    return any(page.get('Items') for page in pages)


@contextmanager
def source_writer(store_keys=(), *, url='', next_root=None, next_parent=None):
    admission = _writer.get()
    if not admission:
        yield None
        return
    client, table, started_ms, expires_at, run_key, crawl_root = admission
    try:
        scope = WriteScope(client, os.environ.get('DOCUMENTS_TABLE'))
        scope.subject(url, store_keys, next_root=next_root or (crawl_root if next_parent else None),
                      next_parent=next_parent)
        if crawl_root and crawl_root != url:
            scope.ancestor(crawl_root)
        held = _held.get()
        coverage = (scope.subjects, scope.ancestors, scope.identities | scope.ancestor_identities)
        if all(wanted <= previous for wanted, previous in zip(coverage, held)):
            yield scope
            return
        run_check = [] if not run_key else [condition_check(
            table, run_key, 'expires_at > :now AND attribute_not_exists(closed_at)', {':now': number(time.time())},
        )]
        with register_writer(client, table, kind='scraper', scope=scope, started_ms=started_ms,
                             expires_at=expires_at, extra_checks=run_check):
            token = _held.set(tuple(previous | wanted for wanted, previous in zip(coverage, held)))
            try:
                yield scope
            finally:
                _held.reset(token)
    except DeletionInProgress as exc:
        raise SourceDeletionInProgress(str(exc)) from exc


def source_mutation(method):
    @wraps(method)
    def write(store, *args, **kwargs):
        subject = args[0] if args else kwargs.get('record', kwargs.get('key'))
        key = getattr(subject, 'key', subject)
        record = subject if hasattr(subject, 'source_url') else None
        if record is None and _writer.get():
            record = store._manifest(key)
        with source_writer((key,), url=record.source_url if record else ''):
            return method(store, *args, **kwargs)
    return write


@contextmanager
def scraper_writer(context, run_id=None, *, start=False, execution_start=None, requested_at=None, root_url=''):
    table = os.environ.get('LOCK_TABLE')
    if not table:
        yield
        return
    client = boto3.client('dynamodb')
    now = time.time()
    starts = [now, *(datetime.fromisoformat(value).timestamp() for value in (execution_start, requested_at) if value)]
    started_ms = int(min(starts) * 1000)
    run_key = lock_key('scraper-run#' + run_id) if run_id else None
    expires_at = int(now) + (context.get_remaining_time_in_millis() + 999) // 1000 + 120
    if run_key:
        if start:
            try:
                client.update_item(
                    TableName=table, Key=run_key,
                    UpdateExpression='SET expires_at = if_not_exists(expires_at, :deadline), '
                                     'started_ms = if_not_exists(started_ms, :started)',
                    ConditionExpression='attribute_not_exists(closed_at) AND '
                                        '(attribute_not_exists(PK) OR expires_at > :now)',
                    ExpressionAttributeValues={':deadline': number(now + RUN_LIFETIME),
                                               ':started': number(started_ms), ':now': number(now)},
                )
            except client.exceptions.ConditionalCheckFailedException as exc:
                raise TransientError('The crawl is no longer active') from exc
        run = client.get_item(TableName=table, Key=run_key, ConsistentRead=True).get('Item', {})
        if 'closed_at' in run or int(run.get('expires_at', {}).get('N', 0)) <= now:
            raise TransientError('The crawl is no longer active')
        started_ms = int(run.get('started_ms', {}).get('N', '0'))
    token = _writer.set((client, table, started_ms, expires_at, run_key, root_url))
    try:
        yield
    finally:
        _writer.reset(token)


def scraper_run_finished(run_id):
    table = os.environ.get('LOCK_TABLE')
    if table and run_id:
        now = time.time()
        boto3.client('dynamodb').update_item(
            TableName=table, Key=lock_key('scraper-run#' + run_id),
            UpdateExpression='SET closed_at = :now, expires_at = :deadline',
            ExpressionAttributeValues={':now': number(now), ':deadline': number(now + RUN_LIFETIME)},
        )

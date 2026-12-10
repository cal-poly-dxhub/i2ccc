"""Register actual ingestion writers so they remain fenced after a workflow stops."""
import hashlib
import json
import math
import os
import random
import re
import signal
import time
import uuid
from contextlib import contextmanager
from functools import wraps

import boto3

SOURCE_DELETE_PREFIX = 'source-delete#'
ADMISSION_ATTEMPTS = 6


def source_key_for_uri(uri, prefix):
    """All original, split and quarantined objects under a scraper source share its key."""
    _, _, key = uri.removeprefix('s3://').partition('/')
    relative = key.removeprefix('quarantine/').removeprefix(prefix)
    if relative == key.removeprefix('quarantine/'):
        return None
    kind, sep, suffix = relative.partition('/')
    identity, _, filename = suffix.partition('/')
    if sep and kind in ('pages', 'files', 'google_drive', 'youtube', 'panopto') and identity and filename:
        return f'{kind}/{identity}'
    return None


def require_current_publication(s3, metadata_bucket, prefix, source, key, metadata):
    with s3.get_object(Bucket=metadata_bucket, Key=f'{prefix}{source}.metadata.json')['Body'] as body:
        record = json.load(body)
    if source.startswith('google_drive/') and (
        record.get('drive_visibility') != 'public' or metadata.get('scraper-visibility') != 'public'
    ):
        raise RuntimeError('Public access to this Drive publication could not be verified')
    canonical = key.removeprefix('quarantine/')
    if (record.get('key') == source and not record.get('deleted')
            and metadata.get('scraper-file-id') == hashlib.sha1(canonical.encode()).hexdigest()[:20]):
        for name in record['files']:
            if not name.startswith(source + '/'):
                continue
            original = prefix + name
            if canonical == original:
                return
            stem, _, suffix = original.rpartition('.')
            if (suffix.lower() in ('mp4', 'webm')
                    and metadata.get('scraper-parent-file-id') == hashlib.sha1(original.encode()).hexdigest()[:20]
                    and re.fullmatch(re.escape(stem) + r'(?:_chunk_[0-9]{3,})+\.' + re.escape(suffix), canonical)):
                return
    raise RuntimeError('This file is no longer part of the current scraper publication')


@contextmanager
def writer(max_seconds, uri='', etag='', *, global_write=False):
    table = os.environ.get('LOCK_TABLE')
    if not table:
        yield
        return
    client = boto3.client('dynamodb')
    now = int(time.time())
    lease_key = {'PK': {'S': 'writer#ingest#' + uuid.uuid4().hex}}
    prefix = (os.getenv('SCRAPER_PREFIX') or 'i2cc-scraper').rstrip('/') + '/'
    path_source = source_key_for_uri(uri, prefix) if uri else None
    source, expected_etag = path_source, etag
    if uri:
        bucket, _, key = uri.removeprefix('s3://').partition('/')
        s3 = boto3.client('s3')
        if not source:
            snapshot = s3.head_object(Bucket=bucket, Key=key, **({'IfMatch': etag} if etag else {}))
            source = snapshot.get('Metadata', {}).get('scraper-key')
            expected_etag = etag or snapshot['ETag']
    item = {**lease_key, 'expires_at': {'N': str(now + max_seconds + 120)},
            'scope_safe': {'BOOL': not global_write}}
    actions = [
        {'ConditionCheck': {'TableName': table, 'Key': {'PK': {'S': 'ingest-lock'}},
                            'ConditionExpression': 'attribute_not_exists(delete_owner) OR expires_at <= :now',
                            'ExpressionAttributeValues': {':now': {'N': str(now)}}}},
        {'Put': {'TableName': table, 'Item': item, 'ConditionExpression': 'attribute_not_exists(PK)'}},
    ]
    if source:
        item['source_keys'] = {'SS': [source]}
        condition = '(attribute_not_exists(delete_owner) OR delete_until <= :now)'
        if not etag:
            condition += ' AND attribute_not_exists(crawl_after_ms)'
        actions.append({'ConditionCheck': {'TableName': table, 'Key': {'PK': {'S': SOURCE_DELETE_PREFIX + source}},
                                           'ConditionExpression': condition,
                                           'ExpressionAttributeValues': {':now': {'N': str(now)}}}})
    for attempt in range(ADMISSION_ATTEMPTS):
        try:
            client.transact_write_items(TransactItems=actions)
            break
        except client.exceptions.TransactionCanceledException as exc:
            reasons = {r.get('Code') for r in exc.response.get('CancellationReasons', [])}
            if reasons - {'None'} != {'TransactionConflict'} or attempt + 1 == ADMISSION_ATTEMPTS:
                raise
            time.sleep(random.uniform(0, 0.05 * 2 ** attempt))
    try:
        if source:
            # A queued task can outlive its object. Validate its input while publication is fenced.
            snapshot = s3.head_object(Bucket=bucket, Key=key, **({'IfMatch': expected_etag} if expected_etag else {}))
            metadata = snapshot.get('Metadata', {})
            if metadata.get('scraper-key', path_source) != source:
                raise RuntimeError('The scraper source identity changed before ingestion')
            if path_source and bucket == os.getenv('SCRAPER_CONTENT_BUCKET'):
                require_current_publication(s3, os.environ['SCRAPER_METADATA_BUCKET'], prefix, source, key, metadata)
        if global_write:
            pages = client.get_paginator('scan').paginate(
                TableName=table, ConsistentRead=True, ProjectionExpression='PK',
                FilterExpression='begins_with(PK, :source) AND attribute_exists(delete_owner) AND delete_until > :now',
                ExpressionAttributeValues={':source': {'S': SOURCE_DELETE_PREFIX}, ':now': {'N': str(now)}},
            )
            if any(page['Items'] for page in pages):
                raise RuntimeError('Try the cache reset again after document deletion finishes')
        yield
    finally:
        client.delete_item(TableName=table, Key=lease_key)


def lambda_writer(handler):
    @wraps(handler)
    def invoke(event, context):
        if not os.environ.get('LOCK_TABLE'):
            return handler(event, context)
        remaining = math.ceil(context.get_remaining_time_in_millis() / 1000)
        payload = event.get('input', event) or {}
        etag = payload.get('etag') or payload.get('original_data', {}).get('etag', '')
        with writer(remaining, payload.get('s3_uri') or '', etag, global_write=payload.get('cache') == 'reset'):
            return handler(event, context)
    return invoke


@contextmanager
def media_writer(uri='', etag=''):
    if not os.environ.get('LOCK_TABLE'):
        yield
        return
    # The lock survives an ECS task outliving its Step Functions execution. Bound that
    # lifetime with the deployment's existing ingestion workflow timeout.
    limit = int(os.environ['MEDIA_RUNTIME_SECONDS'])
    signal.alarm(limit)
    try:
        with writer(limit, uri, etag):
            yield
    finally:
        signal.alarm(0)

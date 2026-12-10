"""Register actual ingestion writers so they remain fenced after a workflow stops."""
import hashlib
import json
import math
import os
import re
import signal
import time
from contextlib import contextmanager
from datetime import datetime
from functools import wraps

import boto3

if __package__:
    from .deletion_gate import WriteScope, register_writer
else:
    from deletion_gate import WriteScope, register_writer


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


def publication(s3, metadata_bucket, prefix, source):
    with s3.get_object(Bucket=metadata_bucket, Key=f'{prefix}{source}.metadata.json')['Body'] as body:
        return json.load(body)


def require_current_publication(record, prefix, source, key, metadata):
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
def writer(max_seconds, uri='', etag='', *, execution_start=None, cache_only=False):
    table = os.environ.get('LOCK_TABLE')
    if not table or not uri:
        yield
        return
    prefix = (os.getenv('SCRAPER_PREFIX') or 'i2cc-scraper').rstrip('/') + '/'
    path_source = source_key_for_uri(uri, prefix)
    bucket, _, key = uri.removeprefix('s3://').partition('/')
    s3 = boto3.client('s3')
    etag_condition = {'IfMatch': etag} if etag else {}
    metadata_bucket = os.getenv('SCRAPER_METADATA_BUCKET')
    managed = not cache_only and path_source and bucket == os.getenv('SCRAPER_CONTENT_BUCKET')
    if cache_only:
        if not path_source:
            yield
            return
        source = path_source
        url = ''
    else:
        record = publication(s3, metadata_bucket, prefix, path_source) if managed else {}
        if managed and path_source.startswith('google_drive/') and record.get('drive_visibility') != 'public':
            raise RuntimeError('Public access to this Drive publication could not be verified')
        snapshot = s3.head_object(Bucket=bucket, Key=key, **etag_condition)
        metadata = snapshot.get('Metadata', {})
        source = path_source or metadata.get('scraper-key')
        if not source:
            yield
            return
        url = record.get('source_url') or metadata.get('source-url', '')
        etag_condition = {'IfMatch': etag or snapshot['ETag']}

    client = boto3.client('dynamodb')
    scope = WriteScope(client, os.getenv('DOCUMENTS_TABLE'))
    scope.subject(url, (source,))
    now = time.time()
    # Current executions carry their start timestamp through delayed Lambda/ECS work.
    # Older managed tasks without that timestamp must pass any established cutoff.
    started_ms = int(datetime.fromisoformat(execution_start).timestamp() * 1000) if execution_start else 0
    if cache_only:
        started_ms = int(now * 1000)
    with register_writer(client, table, kind='ingest', scope=scope, started_ms=started_ms,
                         expires_at=int(now) + max_seconds + 120):
        if not cache_only:
            snapshot = s3.head_object(Bucket=bucket, Key=key, **etag_condition)
            metadata = snapshot.get('Metadata', {})
            if metadata.get('scraper-key', path_source) != source:
                raise RuntimeError('The scraper source identity changed before ingestion')
            if managed:
                record = publication(s3, metadata_bucket, prefix, source)
                if record.get('source_url') and record['source_url'] != url:
                    raise RuntimeError('The scraper source URL changed before ingestion')
                require_current_publication(record, prefix, source, key, metadata)
        yield


def lambda_writer(handler):
    @wraps(handler)
    def invoke(event, context):
        if not os.environ.get('LOCK_TABLE'):
            return handler(event, context)
        remaining = math.ceil(context.get_remaining_time_in_millis() / 1000)
        payload = event.get('input', event) or {}
        original = payload.get('original_data', {})
        etag = payload.get('etag') or original.get('etag', '')
        started = payload.get('execution_start') or original.get('execution_start')
        with writer(remaining, payload.get('s3_uri') or '', etag, execution_start=started):
            return handler(event, context)
    return invoke


@contextmanager
def media_writer(uri='', etag='', execution_start=None):
    if not os.environ.get('LOCK_TABLE'):
        yield
        return
    # The lock survives an ECS task outliving its Step Functions execution. Bound that
    # lifetime with the deployment's existing ingestion workflow timeout.
    limit = int(os.environ['MEDIA_RUNTIME_SECONDS'])
    signal.alarm(limit)
    try:
        with writer(limit, uri, etag, execution_start=execution_start):
            yield
    finally:
        signal.alarm(0)

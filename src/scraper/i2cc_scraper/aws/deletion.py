"""Remove a single document's scraper storage and verify that its ingestion state is gone."""
import time
from dataclasses import dataclass
from typing import Callable, Iterable
from urllib.parse import urlsplit, urlunsplit

from requests.utils import requote_uri

from ..downloader.commit import store_keys_for_url
from ..scraper import url_key
from ..store import Record
from ..url_classifier import asset_id
from .invalidate import IDENTITY_FIELDS, VISIBILITY_DELAY, IngestInvalidator, identity_query, wait_for_visibility
from .s3store import S3Store, VIDEO_SUFFIXES, _ascii, file_id

AUDIO_SUFFIXES = ('.mp3', '.wav', '.m4a', '.flac')
PAST_TYPES = {'page': {'text'}, 'pdf': {'pdf'}, 'video': {'video', 'text'}, 'audio': {'podcast'}}
SOURCE_FIELDS = ('metadata.source-url', 'metadata.url.source-url', 'metadata.url')


class DeletionConflict(RuntimeError):
    """The current information does not identify a single independent storage target."""


class LegacyVideoUnresolved(DeletionConflict):
    """Legacy video vectors may belong to the document but lack an exact storage identity."""


class LegacyContentUnresolved(DeletionConflict):
    """Legacy vectors may belong to the document but lack an exact storage identity."""


@dataclass
class Target:
    key: str
    record: Record | None
    objects: set[str]  # stored originals, parts and quarantined copies
    names: set[str]    # canonical object keys, including absent files from Record/cache
    recorded_names: set[str]  # canonical keys that a retry can recover after object removal
    processed: set[str]


def _collect(store: S3Store, invalidator: IngestInvalidator, key: str, *,
             check: Callable[[], None]) -> Target:
    check()
    record = store.get(key)
    prefix = store.document_prefix(key)
    if record is not None and (
        record.key != key or key not in store_keys_for_url(record.source_url)
        or any(not name.startswith(key + '/') for name in record.files)
    ):
        raise DeletionConflict('The scraper record does not match its storage identity')
    objects = {obj['Key'] for quarantine in (False, True)
               for obj in store._objects_under(key, quarantine=quarantine, check=check)}
    bucket_uri = f's3://{store.bucket}/'
    prefixes = (bucket_uri + prefix, bucket_uri + 'quarantine/' + prefix)
    cache = invalidator.processed_uris(prefixes, check=check)
    recorded_names = {store.object_key(name) for name in (record.files if record else [])}
    recorded_names.update(uri.removeprefix(bucket_uri).removeprefix('quarantine/') for uri in cache)
    names = recorded_names | {name.removeprefix('quarantine/') for name in objects}
    return Target(key, record, objects, names, recorded_names, cache)


def _resolve(store: S3Store, invalidator: IngestInvalidator, row: dict, *,
             paths: dict[str, str], check: Callable[[], None]) -> Target | None:
    keys = store_keys_for_url(row['item_url'])
    known = row.get('store_key')
    if known and known not in keys:
        raise DeletionConflict('The document has an invalid storage identity')
    targets = []
    for key in keys:
        target = _collect(store, invalidator, key, check=check)
        if (key == known or target.record is not None or target.objects or target.processed
                or invalidator.search_ids(identity_query(store_key=key, paths=paths))):
            targets.append(target)
    if len(targets) > 1:
        raise DeletionConflict('Both a page and a file match this document')
    return targets[0] if targets else None


def _check_alias(target: Target, row: dict, other_rows: Iterable[dict], *, check: Callable[[], None]) -> None:
    for other in other_rows:
        check()
        url = other.get('item_url')
        if not url or url == row['item_url']:
            continue
        possible = store_keys_for_url(url)
        known = other.get('store_key')
        if target.key in ((known,) if known in possible else possible):
            raise DeletionConflict('Another dashboard document shares this stored content')


def _legacy_source_filter(url: str, record: Record | None, paths: dict[str, str]) -> dict:
    fields = [paths[name] for name in SOURCE_FIELDS if name in paths]
    if not fields:
        return {'match_all': {}}
    candidates = {url, url_key(url)}
    if record:
        candidates.add(record.source_url)
    normalized = urlsplit(url_key(url))
    if normalized.netloc:
        for host in (normalized.netloc, 'www.' + normalized.netloc):
            for path in (normalized.path, normalized.path.rstrip('/') + '/'):
                candidates.add(urlunsplit((normalized.scheme, host, path, normalized.query, '')))
    encoded = {_ascii(requote_uri(value)) for value in candidates}
    candidates.update(encoded)
    candidates.update(value.replace('=', '-').replace('?', '') for value in encoded)
    criteria = [{'bool': {'must_not': [{'exists': {'field': field}} for field in fields]}}]
    criteria += [{'terms': {field: sorted(candidates)}} for field in fields]
    identity = asset_id(url)
    if identity:
        # Older citations can use a different URL for the same service's asset ID.
        ident = identity.split(':', 1)[1]
        criteria += [{'wildcard': {field: {'value': f'*{ident}*', 'case_insensitive': True}}}
                     for field in fields]
    return {'bool': {'should': criteria, 'minimum_should_match': 1}}


def _check_legacy(invalidator: IngestInvalidator, row: dict, target: Target | None, *,
                  paths: dict[str, str], check: Callable[[], None]) -> None:
    # Both creation markers are required: a legacy row can outlive the loss of its Record.
    if row.get('tracked_with_ingest_ids') and target is not None and (
        (target.record and target.record.ingest_identity_since_creation)
        or (target.key == row.get('store_key') and row.get('ingest_identity_since_creation'))
    ):
        return
    if not store_keys_for_url(row['item_url']):
        return
    if 'type' not in paths:
        if invalidator.search_ids({'match_all': {}}):
            raise RuntimeError('Cannot verify legacy entries without a searchable search document type')
        return
    names = target.names if target else set()
    kinds = set(PAST_TYPES.get(row.get('item_type'), ()))
    for kind, suffixes in (('video', VIDEO_SUFFIXES), ('pdf', ('.pdf',)),
                           ('text', ('.txt', '.vtt')), ('podcast', AUDIO_SUFFIXES)):
        if any(name.lower().endswith(suffixes) for name in names):
            kinds.add(kind)
    candidates = (target.key,) if target else store_keys_for_url(row['item_url'])
    # Drive and HTTP file identities survive a replacement with a different media type.
    if any(key.startswith(('google_drive/', 'files/')) for key in candidates) and (
        target is not None or row.get('content_sha256') or row.get('item_type') != 'page'
    ):
        kinds.update(('video', 'pdf', 'text', 'podcast'))
    if not kinds and (target is not None or row.get('content_sha256')):
        kinds.update(('video', 'pdf', 'text', 'podcast'))
    # Pre-fix search entries can lack IDs and even have a historical name no longer in
    # the dashboard, store or cache. Their type is evidence to block a claim of deletion.
    source = _legacy_source_filter(row['item_url'], target.record if target else None, paths)
    for kind in sorted(kinds):
        check()
        query = {'bool': {'filter': [{'term': {paths['type']: kind}}, source],
                          'must_not': [{'exists': {'field': field}} for field in IDENTITY_FIELDS]}}
        if invalidator.search_ids(query):
            error = LegacyVideoUnresolved if kind == 'video' else LegacyContentUnresolved
            raise error('Legacy search entries may belong to this document and require reconciliation')


def delete_document(store: S3Store, invalidator: IngestInvalidator, row: dict, *,
                    other_rows: Iterable[dict], check: Callable[[], None],
                    settle_seconds: float = VISIBILITY_DELAY,
                    clock: Callable[[], float] = time.monotonic,
                    sleep: Callable[[float], None] = time.sleep) -> str | None:
    """Delete the owned artifacts, leaving the dashboard row for the caller to finalize.

    The caller excludes scraper and ingestion writes from before it reads `row` until it
    finalizes the row. `other_rows` is a strongly consistent scan under those locks; `check`
    raises if time or ownership has run out. Repeating the operation after a failure is safe.
    """
    if not store.prefix or not invalidator.table or invalidator.opensearch is None or not invalidator.index:
        raise ValueError('Document deletion requires a scraper prefix, processed table and search index')

    # An ingestion that just released its lock may still have unpublished writes.
    wait_for_visibility(settle_seconds, check=check, clock=clock, sleep=sleep)
    paths = invalidator.exact_paths(('type', *SOURCE_FIELDS), require_identity=True)
    target = _resolve(store, invalidator, row, paths=paths, check=check)
    if target is not None:
        _check_alias(target, row, other_rows, check=check)
    _check_legacy(invalidator, row, target, paths=paths, check=check)
    if target is None:
        return None

    query = identity_query((file_id(name) for name in target.names), store_key=target.key, paths=paths)
    acknowledged = invalidator.delete_verified(query, check=check, sleep=sleep)

    # Keep every file identity discoverable through the final search. For some old files,
    # the object itself is the only record of its exact identity.
    deferred = []
    for key in sorted(target.objects):
        if key.removeprefix('quarantine/') not in target.recorded_names:
            deferred.append(key)
            continue
        check()
        store.client.delete_object(Bucket=store.bucket, Key=key)
    invalidator.delete_verified(query, check=check, sleep=sleep, acknowledged=acknowledged)
    for key in deferred:
        check()
        store.client.delete_object(Bucket=store.bucket, Key=key)
    invalidator.clear_processed(target.processed, check=check)
    remaining = _collect(store, invalidator, target.key, check=check)
    if remaining.objects or remaining.processed:
        raise RuntimeError('Stored objects or processed-file entries remain after deletion')
    if remaining.record is not None:
        check()
        if target.record is None or remaining.record.etag != target.record.etag:
            raise DeletionConflict('The scraper record changed during deletion')
        store.client.delete_object(Bucket=store.metadata_bucket, Key=store._record_key(target.key),
                                   IfMatch=remaining.record.etag)
    check()
    if store.get(target.key) is not None:
        raise RuntimeError('The scraper record remains after deletion')
    return target.key

"""Remove a single document's scraper storage and verify that its ingestion state is gone."""
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Iterable
from urllib.parse import urlsplit, urlunsplit

from requests.utils import requote_uri

from ..downloader.commit import store_keys_for_url
from ..scraper import url_key
from ..store import Record
from ..url_classifier import asset_id
from .invalidate import (IDENTITY_FIELDS, STORE_KEY_FIELDS, VISIBILITY_DELAY, IngestInvalidator,
                         identity_query, wait_for_visibility)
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


@dataclass
class PreparedDeletion:
    row: dict
    target: Target | None
    acknowledged: set[str]
    first_empty: bool
    verified_empty: bool = False


def processed_prefixes(store: S3Store, key: str) -> tuple[str, str]:
    prefix = store.document_prefix(key)
    return f's3://{store.bucket}/{prefix}', f's3://{store.bucket}/quarantine/{prefix}'


def _collect(store: S3Store, invalidator: IngestInvalidator, key: str, *,
             check: Callable[[], None], inventory: set[str] | None = None) -> Target:
    check()
    record = store.get(key)
    if record is not None and (
        record.key != key or key not in store_keys_for_url(record.source_url)
        or any(not name.startswith(key + '/') for name in record.files)
    ):
        raise DeletionConflict('The scraper record does not match its storage identity')
    objects = {obj['Key'] for quarantine in (False, True)
               for obj in store._objects_under(key, quarantine=quarantine, check=check)}
    bucket_uri = f's3://{store.bucket}/'
    prefixes = processed_prefixes(store, key)
    cache = (invalidator.processed_uris(prefixes, check=check) if inventory is None
             else {uri for uri in inventory if uri.startswith(prefixes)})
    recorded_names = {store.object_key(name) for name in (record.files if record else [])}
    recorded_names.update(uri.removeprefix(bucket_uri).removeprefix('quarantine/') for uri in cache)
    names = recorded_names | {name.removeprefix('quarantine/') for name in objects}
    return Target(key, record, objects, names, recorded_names, cache)


def _resolve(store: S3Store, invalidator: IngestInvalidator, row: dict, *,
             paths: dict[str, str], check: Callable[[], None], inventory: set[str] | None) -> Target | None:
    keys = store_keys_for_url(row['item_url'])
    known = row.get('store_key')
    if known and known not in keys:
        raise DeletionConflict('The document has an invalid storage identity')
    targets = []
    for key in keys:
        target = _collect(store, invalidator, key, check=check, inventory=inventory)
        if (key == known or target.record is not None or target.objects or target.processed
                or (any(field in paths for field in STORE_KEY_FIELDS)
                    and invalidator.search_ids(identity_query(store_key=key, paths=paths)))):
            targets.append(target)
    if len(targets) > 1:
        raise DeletionConflict('Both a page and a file match this document')
    return targets[0] if targets else None


def _has_alias(keys: set[str], row: dict, other_rows: Iterable[dict], *, check: Callable[[], None]) -> bool:
    for other in other_rows:
        check()
        url = other.get('item_url')
        if not url or url == row['item_url']:
            continue
        possible = store_keys_for_url(url)
        known = other.get('store_key')
        if keys.intersection((known,) if known in possible else possible):
            return True
    return False


def _legacy_source_filter(url: str, record: Record | None, paths: dict[str, str], *, include_unknown: bool = True) -> dict:
    fields = [paths[name] for name in SOURCE_FIELDS if name in paths]
    if not fields:
        return {'match_all' if include_unknown else 'match_none': {}}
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
    criteria = [{'terms': {field: sorted(candidates)}} for field in fields]
    if include_unknown:
        criteria.append({'bool': {'must_not': [{'exists': {'field': field}} for field in fields]}})
    identity = asset_id(url)
    if identity:
        # Older citations can use a different URL for the same service's asset ID.
        ident = identity.split(':', 1)[1]
        criteria += [{'wildcard': {field: {'value': f'*{ident}*', 'case_insensitive': True}}}
                     for field in fields]
    return {'bool': {'should': criteria, 'minimum_should_match': 1}}


def _tracked_since_creation(row: dict, target: Target | None) -> bool:
    # Both creation markers are required: a legacy row can outlive the loss of its Record.
    return bool(row.get('tracked_with_ingest_ids') and target is not None and (
        (target.record and target.record.ingest_identity_since_creation)
        or (target.key == row.get('store_key') and row.get('ingest_identity_since_creation'))
    ))


def _check_legacy(invalidator: IngestInvalidator, row: dict, target: Target | None, *,
                  paths: dict[str, str], check: Callable[[], None], allow_unpublished: bool = False) -> None:
    if _tracked_since_creation(row, target):
        return
    if not store_keys_for_url(row['item_url']):
        return
    if 'type' not in paths:
        if allow_unpublished:
            return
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


def _failed_without_recorded_save(row: dict) -> bool:
    return row.get('item_status') == 'crawl_failed' and not any(
        field in row for field in ('store_key', 'content_sha256', 'ingest_identity_since_creation', 'source_version')
    )


def _settled_fetch_failure(row: dict, now: float) -> bool:
    if (not _failed_without_recorded_save(row) or not row.get('tracked_with_ingest_ids')
            or row.get('error_reason') not in ('fetch_error', 'limit')):
        return False
    # These failures happen before saving, so an earlier write had the normal
    # visibility window to become searchable by the time we check this row.
    try:
        failed_at = datetime.fromisoformat(row.get('updated_at', ''))
    except (TypeError, ValueError):
        return False
    return failed_at.utcoffset() is not None and failed_at <= datetime.fromtimestamp(now - VISIBILITY_DELAY, timezone.utc)


def _lookup(store: S3Store, invalidator: IngestInvalidator, row: dict, *, other_rows: Iterable[dict],
            check: Callable[[], None], allow_unpublished: bool,
            inventory: set[str] | None) -> tuple[Target | None, dict[str, str] | None]:
    from opensearchpy.exceptions import NotFoundError

    check()
    no_recorded_save = _failed_without_recorded_save(row)
    try:
        paths = invalidator.exact_paths(('type', *SOURCE_FIELDS), require_identity=True)
    except NotFoundError as exc:
        if no_recorded_save and exc.error == 'index_not_found_exception':
            if _resolve(store, invalidator, row, paths={}, check=check, inventory=inventory) is None:
                return None, None  # The index is absent and storage has no evidence of a save.
        raise
    target = _resolve(store, invalidator, row, paths=paths, check=check, inventory=inventory)
    if target is None and no_recorded_save and row.get('tracked_with_ingest_ids'):
        # This row has never reported a save. Both candidate keys were checked for
        # records, files, processed entries and passages. Still respect a matching
        # citation, including one from before the dashboard row existed.
        source = _legacy_source_filter(row['item_url'], None, paths, include_unknown=False)
        if any(field in paths for field in SOURCE_FIELDS) and invalidator.search_ids(source):
            raise DeletionConflict('Search entries cite this failed document and require reconciliation')
        return None, paths
    if (not allow_unpublished and not set(IDENTITY_FIELDS).intersection(paths)
            and invalidator.search_ids({'match_all': {}})):
        raise RuntimeError('The populated index has no searchable scraper identity fields')
    if target is not None and _has_alias({target.key}, row, other_rows, check=check):
        raise DeletionConflict('Another dashboard document shares this stored content')
    _check_legacy(invalidator, row, target, paths=paths, check=check, allow_unpublished=allow_unpublished)
    return target, paths


def prepare_document(store: S3Store, invalidator: IngestInvalidator, row: dict, *,
                     other_rows: Iterable[dict], check: Callable[[], None],
                     inventory: set[str] | None = None, now: float | None = None,
                     branch_alias_keys: frozenset[str] = frozenset(),
                     before_delete: Callable[[], None] = lambda: None,
                     before_target: Callable[[Target], None] = lambda _: None) -> PreparedDeletion:
    """Discover a fenced document and submit one window of known-safe deletes without waiting."""
    if not store.prefix or not invalidator.table or invalidator.opensearch is None or not invalidator.index:
        raise ValueError('Document deletion requires a scraper prefix, processed table and search index')
    target, paths = _lookup(store, invalidator, row, other_rows=other_rows, check=check,
                            allow_unpublished=True, inventory=inventory)
    if target is None:
        keys = set(store_keys_for_url(row['item_url']))
        # A branch may already have removed some aliases from other_rows.
        if paths is None or (
            _settled_fetch_failure(row, time.time() if now is None else now)
            and keys.isdisjoint(branch_alias_keys) and not _has_alias(keys, row, other_rows, check=check)
        ):
            target, paths = _lookup(store, invalidator, row, other_rows=other_rows, check=check,
                                    allow_unpublished=False, inventory=inventory)
            if target is None:
                return PreparedDeletion(row, None, set(), first_empty=True, verified_empty=True)
        else:
            return PreparedDeletion(row, None, set(), first_empty=True)

    before_target(target)
    query = identity_query((file_id(name) for name in target.names), store_key=target.key, paths=paths or {})
    if _tracked_since_creation(row, target) and len(store_keys_for_url(row['item_url'])) == 1:
        before_delete()
        acknowledged = invalidator.submit_visible(query, check=check)
        return PreparedDeletion(row, target, acknowledged, not acknowledged)

    # Legacy ownership or evidence for an extensionless URL's alternate key may be unpublished.
    # Observe what is visible now and defer mutation until strict discovery can run.
    check()
    return PreparedDeletion(row, target, set(), not invalidator.search_ids(query))


def resolve_document(store: S3Store, invalidator: IngestInvalidator, prepared: PreparedDeletion, *,
                     other_rows: Iterable[dict], check: Callable[[], None],
                     inventory: set[str] | None = None) -> tuple[Target | None, dict]:
    """Resolve both candidate keys again after the visibility deadline, including late mappings."""
    if prepared.verified_empty:
        check()
        return None, {}
    refreshed, paths = _lookup(store, invalidator, prepared.row, other_rows=other_rows, check=check,
                               allow_unpublished=False, inventory=inventory)
    if prepared.target and refreshed:
        if prepared.target.key != refreshed.key:
            raise DeletionConflict('Both a page and a file match this document')
        refreshed.names.update(prepared.target.names)
    target = refreshed or prepared.target
    if target is None:
        return None, {}
    return target, identity_query((file_id(name) for name in target.names), store_key=target.key, paths=paths or {})


def finish_steps(store: S3Store, invalidator: IngestInvalidator, prepared: PreparedDeletion, *,
                 resolved: tuple[Target | None, dict], check: Callable[[], None],
                 fenced_inventory: bool = False) -> Iterable[float]:
    """Run cleanup through verification, yielding only while OpenSearch is still refreshing."""
    target, query = resolved
    if target is None:
        return
    yield from invalidator.verify_deletion(query, check=check, acknowledged=prepared.acknowledged)
    # Keep every file identity discoverable through the final search. For some old files,
    # the object itself is the only record of its exact identity.
    deferred = []
    for key in sorted(target.objects):
        if key.removeprefix('quarantine/') not in target.recorded_names:
            deferred.append(key)
            continue
        check()
        store.client.delete_object(Bucket=store.bucket, Key=key)
    yield from invalidator.verify_deletion(query, check=check, acknowledged=prepared.acknowledged)
    for key in deferred:
        check()
        store.client.delete_object(Bucket=store.bucket, Key=key)
    invalidator.clear_processed(target.processed, check=check)
    # The group snapshot is complete under the writer fence. Read its deleted keys
    # strongly before claiming success; the original snapshot cannot verify a delete.
    verified = invalidator.existing_processed(target.processed, check=check) if fenced_inventory else None
    remaining = _collect(store, invalidator, target.key, check=check, inventory=verified)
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


def finish_document(store: S3Store, invalidator: IngestInvalidator, prepared: PreparedDeletion, *,
                    other_rows: Iterable[dict], check: Callable[[], None],
                    sleep: Callable[[float], None] = time.sleep) -> str | None:
    resolved = resolve_document(store, invalidator, prepared, other_rows=other_rows, check=check)
    for interval in finish_steps(store, invalidator, prepared, resolved=resolved, check=check):
        sleep(interval)
    target, _ = resolved
    return target.key if target else None


def delete_document(store: S3Store, invalidator: IngestInvalidator, row: dict, *,
                    other_rows: Iterable[dict], check: Callable[[], None],
                    settle_seconds: float = VISIBILITY_DELAY, visibility_deadline: float | None = None,
                    on_recheck: Callable[[bool], None] = lambda waiting: None,
                    on_empty_confirmed: Callable[[], None] = lambda: None,
                    clock: Callable[[], float] = time.monotonic,
                    sleep: Callable[[float], None] = time.sleep) -> str | None:
    """Delete one document under the caller's writer fence, leaving the dashboard row to finalize.

    The caller holds the fence through both passes, supplies a strongly consistent `other_rows`
    scan, and checks lease ownership and time with `check`. A supplied monotonic deadline starts
    when the fence is acquired and may be shared by multiple documents.
    """
    if visibility_deadline is None:
        visibility_deadline = clock() + settle_seconds
    other_rows = tuple(other_rows)
    prepared = prepare_document(store, invalidator, row, other_rows=other_rows, check=check)
    if not prepared.verified_empty:
        if prepared.first_empty:
            check()
            on_recheck(True)
        wait_for_visibility(max(0, visibility_deadline - clock()), check=check, clock=clock, sleep=sleep)
        if prepared.first_empty:
            on_recheck(False)
    result = finish_document(store, invalidator, prepared, other_rows=other_rows, check=check, sleep=sleep)
    if prepared.first_empty and not prepared.acknowledged:
        on_empty_confirmed()
    return result

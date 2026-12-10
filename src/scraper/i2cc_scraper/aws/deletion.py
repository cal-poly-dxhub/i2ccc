"""Remove a single document's scraper storage and verify that its ingestion state is gone."""
import time
from collections.abc import Generator
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Iterable
from urllib.parse import urlsplit, urlunsplit

from requests.utils import requote_uri

from ..downloader.commit import store_keys_for_url
from ..scraper import url_key
from ..store import Record
from ..url_classifier import asset_id
from .documents import PUBLISHED_INDEXABLE_CONTENT
from .invalidate import (IDENTITY_FIELDS, STORE_KEY_FIELDS, VERIFICATION_INTERVAL, VISIBILITY_DELAY,
                         IngestInvalidator, Reconciliation, identity_query)
from .s3store import S3Store, VIDEO_SUFFIXES, _ascii, file_id

AUDIO_SUFFIXES = ('.mp3', '.wav', '.m4a', '.flac')
PAST_TYPES = {'page': {'text'}, 'pdf': {'pdf'}, 'video': {'video', 'text'}, 'audio': {'podcast'}}
SOURCE_FIELDS = ('metadata.source-url', 'metadata.url.source-url', 'metadata.url')


class DeletionConflict(RuntimeError):
    """The current information does not identify a single independent storage target."""


class DeletionNeedsRepair(DeletionConflict):
    pass


class LegacyVideoUnresolved(DeletionConflict):
    """Legacy video vectors may belong to the document but lack an exact storage identity."""


class LegacyContentUnresolved(DeletionConflict):
    """Legacy vectors may belong to the document but lack an exact storage identity."""


@dataclass
class Target:
    key: str
    record: Record | None
    objects: set[str]  # stored originals, parts and quarantined copies
    textract_outputs: set[str]
    names: set[str]    # canonical object keys, including absent files from Record/cache
    recorded_names: set[str]  # canonical keys that a retry can recover after object removal
    processed: set[str]


@dataclass(frozen=True)
class SearchWait:
    seconds: float
    rechecking_empty: bool = False


@dataclass(frozen=True)
class DeletionResult:
    storage_key: str | None
    empty_confirmed: bool


def processed_prefixes(store: S3Store, key: str) -> tuple[str, str]:
    prefix = store.document_prefix(key)
    return f's3://{store.bucket}/{prefix}', f's3://{store.bucket}/quarantine/{prefix}'


def _collect(store: S3Store, invalidator: IngestInvalidator, key: str, *,
             check: Callable[[], None], inventory: set[str] | None = None) -> Target:
    check()
    record = store._manifest(key)
    names_from_record = record.files + record.retired_files if record else []
    if record is not None and (
        record.key != key or key not in store_keys_for_url(record.source_url)
        or any(not name.startswith(key + '/') for name in names_from_record)
    ):
        raise DeletionConflict('The scraper record does not match its storage identity')
    objects, textract_outputs = set(), set()
    for quarantine in (False, True):
        prefix = store.document_prefix(key, quarantine=quarantine)
        objects.update(obj['Key'] for obj in store._list_objects(prefix, check=check))
        # Textractor stripped the URI scheme but kept the input bucket in the output prefix.
        textract_prefix = f'textract-output/{store.bucket}/{prefix}'
        textract_outputs.update(obj['Key'] for obj in store._list_objects(textract_prefix, check=check))
    bucket_uri = f's3://{store.bucket}/'
    prefixes = processed_prefixes(store, key)
    cache = (invalidator.processed_uris(prefixes, check=check) if inventory is None
             else {uri for uri in inventory if uri.startswith(prefixes)})
    recorded_names = {store.object_key(name) for name in names_from_record}
    recorded_names.update(uri.removeprefix(bucket_uri).removeprefix('quarantine/') for uri in cache)
    names = recorded_names | {name.removeprefix('quarantine/') for name in objects}
    return Target(key, record, objects=objects, textract_outputs=textract_outputs, names=names,
                  recorded_names=recorded_names, processed=cache)


def _resolve(store: S3Store, invalidator: IngestInvalidator, row: dict, *,
             paths: dict[str, str], check: Callable[[], None], inventory: set[str] | None) -> Target | None:
    keys = store_keys_for_url(row['item_url'])
    known = row.get('store_key')
    if known and known not in keys:
        raise DeletionConflict('The document has an invalid storage identity')
    targets = []
    for key in keys:
        target = _collect(store, invalidator, key, check=check, inventory=inventory)
        if (key == known or target.record is not None or target.objects or target.textract_outputs or target.processed
                or (invalidator.index_writes_table and invalidator.has_index_writes(key, check=check))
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


def _check_citations(invalidator: IngestInvalidator, row: dict, target: Target | None, *,
                     paths: dict[str, str], check: Callable[[], None]) -> None:
    if not any(field in paths for field in SOURCE_FIELDS):
        return
    query = _legacy_source_filter(row['item_url'], target.record if target else None, paths, include_unknown=False)
    if target is not None:
        query = {'bool': {'filter': [query], 'must_not': [{'exists': {'field': field}} for field in IDENTITY_FIELDS]}}
    check()
    if invalidator.search_ids(query):
        raise DeletionConflict('Search entries cite this document and require reconciliation')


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


def _recorded_publication(row: dict) -> bool:
    return row.get(PUBLISHED_INDEXABLE_CONTENT) is True or any(
        field in row for field in ('store_key', 'content_sha256', 'ingest_identity_since_creation',
                                   'index_journal_since_creation', 'source_version')
    )


def _failed_without_recorded_save(row: dict) -> bool:
    return row.get('item_status') == 'crawl_failed' and not _recorded_publication(row)


def _journalled_unpublished(row: dict) -> bool:
    if row.get('tracked_with_index_journal') is not True:
        return False
    if PUBLISHED_INDEXABLE_CONTENT in row:
        return row[PUBLISHED_INDEXABLE_CONTENT] is False and not _recorded_publication(row)
    return _failed_without_recorded_save(row)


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
            inventory: set[str] | None, history_rebuilt: bool) -> tuple[Target | None, dict[str, str] | None]:
    from opensearchpy.exceptions import NotFoundError

    check()
    no_recorded_save = _failed_without_recorded_save(row) or (
        invalidator.index_writes_table and _journalled_unpublished(row)
    )
    try:
        paths = invalidator.exact_paths(('type', *SOURCE_FIELDS), require_identity=True)
    except NotFoundError as exc:
        if (exc.error != 'index_not_found_exception' or history_rebuilt
                or not (invalidator.index_writes_table or no_recorded_save)):
            raise
        target = _resolve(store, invalidator, row, paths={}, check=check, inventory=inventory)
        if not invalidator.index_writes_table:
            if target is not None:
                raise
            return None, None
        _require_index_history(row, target)
        paths = None
    else:
        target = _resolve(store, invalidator, row, paths=paths, check=check, inventory=inventory)

    if target is not None and _has_alias({target.key}, row, other_rows, check=check):
        raise DeletionConflict('Another dashboard document shares this stored content')
    if paths is None:
        return target, None
    if target is None and no_recorded_save and row.get('tracked_with_ingest_ids'):
        _check_citations(invalidator, row, None, paths=paths, check=check)
        return None, paths
    identity_fields = STORE_KEY_FIELDS if history_rebuilt and target is None else IDENTITY_FIELDS
    if (not allow_unpublished and not set(identity_fields).intersection(paths)
            and invalidator.search_ids({'match_all': {}})):
        raise RuntimeError('The populated index has no searchable scraper identity fields')
    if history_rebuilt:
        _check_citations(invalidator, row, target, paths=paths, check=check)
    else:
        _check_legacy(invalidator, row, target, paths=paths, check=check, allow_unpublished=allow_unpublished)
    return target, paths


def document_deletion_steps(
    store: S3Store, invalidator: IngestInvalidator, row: dict, *,
    other_rows: Iterable[dict], check: Callable[[], None], visibility_deadline: float,
    clock: Callable[[], float] = time.monotonic, now: float | None = None,
    inventory: set[str] | None = None, branch_alias_keys: frozenset[str] = frozenset(),
    history_rebuilt: bool | None = None,
    checkpoint: Callable[[Target], None] = lambda _: None,
    before_delete: Callable[[Target | None], None] = lambda _: None,
) -> Generator[SearchWait, None, DeletionResult]:
    """Remove a fenced document, yielding each wait required to verify search visibility."""
    if not store.prefix or not invalidator.table or invalidator.opensearch is None or not invalidator.index:
        raise ValueError('Document deletion requires a scraper prefix, processed table and search index')
    keys = store_keys_for_url(row['item_url'])
    if inventory is None:
        inventory = invalidator.processed_uris(
            (prefix for key in keys for prefix in processed_prefixes(store, key)), check=check,
        )
    journal = bool(invalidator.index_writes_table)
    if history_rebuilt is None:
        history_rebuilt = invalidator.index_history_rebuilt(check=check)
    target, paths = _lookup(store, invalidator, row, other_rows=other_rows, check=check,
                            allow_unpublished=True, inventory=inventory, history_rebuilt=history_rebuilt)

    def refresh(previous: Target | None) -> tuple[Target | None, dict[str, str] | None]:
        current, paths = _lookup(store, invalidator, row, other_rows=other_rows, check=check,
                                 allow_unpublished=False, inventory=inventory, history_rebuilt=history_rebuilt)
        if previous is not None and current is not None:
            if previous.key != current.key:
                raise DeletionConflict('Both a page and a file match this document')
            current.names.update(previous.names)
        return current or previous, paths

    known_empty = target is None and (paths is None or (
        ((journal and _journalled_unpublished(row)) or _settled_fetch_failure(row, time.time() if now is None else now))
        and branch_alias_keys.isdisjoint(keys) and not _has_alias(set(keys), row, other_rows, check=check)
    ))
    acknowledged = set()
    first_empty = True
    if target is not None:
        checkpoint(target)
        if paths is not None:
            query = identity_query((file_id(name) for name in target.names), store_key=target.key, paths=paths)
            if not journal and _tracked_since_creation(row, target) and len(keys) == 1:
                before_delete(target)
                acknowledged = invalidator.submit_visible(query, check=check)
                first_empty = not acknowledged
            else:
                check()
                first_empty = not invalidator.search_ids(query)
    if not known_empty:
        yield SearchWait(max(0.0, visibility_deadline - clock()), rechecking_empty=first_empty)

    target, paths = refresh(target)
    if journal and not history_rebuilt:
        _require_index_history(row, target)
    if target is None:
        before_delete(None)
        return DeletionResult(None, first_empty)

    checkpoint(target)
    before_delete(target)
    if journal:
        while (outcome := invalidator.reconcile_writes(target.key, check=check)) is not Reconciliation.VERIFIED:
            if outcome is Reconciliation.NEEDS_REPAIR:
                raise DeletionNeedsRepair('This document’s index writes need repair before deletion can be verified.')
            yield SearchWait(VERIFICATION_INTERVAL)
        if paths is None:
            target, paths = refresh(target)
            checkpoint(target)
    query = None
    if paths is not None:
        query = identity_query((file_id(name) for name in target.names), store_key=target.key, paths=paths)
        acknowledged.update(invalidator.submit_visible(query, check=check, acknowledged=acknowledged))
    for seconds in _remove_target(store, invalidator, target, query, check=check, acknowledged=acknowledged):
        yield SearchWait(seconds)
    return DeletionResult(target.key, first_empty and not acknowledged and not journal)


def _require_index_history(row: dict, target: Target | None) -> None:
    if target is None:
        complete = _journalled_unpublished(row)
    elif target.record:
        complete = target.record.index_journal_since_creation is True
    else:
        complete = target.key == row.get('store_key') and row.get('index_journal_since_creation') is True
    if not complete:
        raise DeletionConflict('This document’s index history needs reconciliation before deletion can be verified.')


def _remove_target(store: S3Store, invalidator: IngestInvalidator, target: Target, query: dict | None, *,
                   check: Callable[[], None], acknowledged: set[str]) -> Iterable[float]:
    if query is not None:
        yield from invalidator.verify_deletion(query, check=check, acknowledged=acknowledged)
    # Keep every file identity discoverable through the final search. For some old files,
    # the object itself is the only record of its exact identity.
    deferred = set(target.textract_outputs)
    for key in sorted(target.objects):
        if key.removeprefix('quarantine/') not in target.recorded_names:
            deferred.add(key)
            continue
        check()
        store.client.delete_object(Bucket=store.bucket, Key=key)
    if query is not None:
        yield from invalidator.verify_deletion(query, check=check, acknowledged=acknowledged)
    for key in sorted(deferred):
        check()
        store.client.delete_object(Bucket=store.bucket, Key=key)
    invalidator.clear_processed(target.processed, check=check)
    # The group snapshot is complete under the writer fence. Read its deleted keys
    # strongly before claiming success; the original snapshot cannot verify a delete.
    verified = invalidator.existing_processed(target.processed, check=check)
    remaining = _collect(store, invalidator, target.key, check=check, inventory=verified)
    if remaining.objects or remaining.textract_outputs or remaining.processed:
        raise RuntimeError('Stored objects or processed-file entries remain after deletion')
    if remaining.record is not None:
        check()
        if target.record is None or remaining.record.etag != target.record.etag:
            raise DeletionConflict('The scraper record changed during deletion')
        store.client.delete_object(Bucket=store.metadata_bucket, Key=store._record_key(target.key),
                                   IfMatch=remaining.record.etag)
    check()
    if store._manifest(target.key) is not None:
        raise RuntimeError('The scraper record remains after deletion')

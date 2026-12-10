"""The admin dashboard's documents table (docs/admin-table-design.md): one row per URL.

    root   item_url, title, crawl_ts, item_status, item_type, level=0, list_key="ROOT"
    child  item_url, title, crawl_ts, item_status, item_type, level, root_url, parent_url

Every row also carries what the scraper needs to stay correct and to skip unchanged work:
run_id (the crawl that last owned it), store_key (its storage identity), content_sha256 and
source_version (the stored file's hash and the source's cheap change marker), error details, and
updated_at. All users share one dashboard, so nothing here is per user.

Ownership. item_url is the only key, so a URL has one row and one root. A root's crawl owns the
rows it creates and refreshes them on every crawl (status, crawl_ts, level). A row that belongs
to another root keeps its root_url, level, and crawl_ts; this crawl writes to it only when the
content it fetched turned out to be new, updated, or failed, and never while that row's own
crawl has it in progress. Drive folders have no rows: their files sit at the folder's level, one
below the page that linked it.

Fencing. Writes to owned rows are conditioned on run_id, so a late task from an earlier crawl
can't overwrite a newer one, and only one crawl of a root runs at a time (claim_root).
"""
from copy import deepcopy
import os
import time
import uuid
from datetime import datetime, timezone
from functools import wraps

import boto3
from boto3.dynamodb.types import TypeDeserializer
from botocore.exceptions import ClientError

from ..downloader.commit import store_keys_for_url
from ..url_classifier import (FILE, GOOGLE_DRIVE, PANOPTO, YOUTUBE, classify_url,
                              file_extension)
from .deletion_gate import OWNERSHIP_FIELDS, snapshot_expression
from .writer_gate import SourceDeletionInProgress, source_writer

ROOT = 'ROOT'
IN_PROGRESS = 'crawl_in_progress'
ROOT_COMPLETE, ROOT_FAILED = 'crawl_complete', 'crawl_failed'
CHILD_SUCCESS, CHILD_FAILED = 'crawl_success', 'crawl_failed'
ROOTS_INDEX = 'query_all_roots'
CHILDREN_INDEX = 'sort_children_within_root'
PROJECTED = ['title', 'item_status', 'item_type', 'level']

PAGE_KINDS = ('page', 'page_text')
VIDEO_EXTENSIONS = {'mp4', 'm4v', 'mov', 'webm', 'mkv', 'avi'}
AUDIO_EXTENSIONS = {'mp3', 'm4a', 'wav', 'flac', 'aac', 'ogg'}
CHANGED = ('new', 'updated')
STORED = (*CHANGED, 'unchanged')
MESSAGE_LIMIT = 500
INGESTION_REVISION = 'ingestion_revision'
PUBLISHED_INDEXABLE_CONTENT = 'published_indexable_content'
STORAGE_IDENTITY_FIELDS = ('store_key', 'ingest_identity_since_creation', 'index_journal_since_creation',
                           PUBLISHED_INDEXABLE_CONTENT)
INGESTION_CONTENT_REVISION = 'ingestion_content_revision'


def timestamp(epoch: float) -> str:
    """ISO 8601 UTC with milliseconds: what crawl_ts holds, and how the indexes sort."""
    moment = datetime.fromtimestamp(epoch, timezone.utc)
    return moment.isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def table_definition(name: str) -> dict:
    """The design doc's table, for test setup. Production resources are owned by CDK."""
    def index(name, key):
        return {'IndexName': name,
                'KeySchema': [{'AttributeName': key, 'KeyType': 'HASH'},
                              {'AttributeName': 'crawl_ts', 'KeyType': 'RANGE'}],
                'Projection': {'ProjectionType': 'INCLUDE', 'NonKeyAttributes': PROJECTED}}
    return {
        'TableName': name, 'BillingMode': 'PAY_PER_REQUEST',
        'KeySchema': [{'AttributeName': 'item_url', 'KeyType': 'HASH'}],
        'AttributeDefinitions': [{'AttributeName': a, 'AttributeType': 'S'}
                                 for a in ('item_url', 'list_key', 'root_url', 'crawl_ts')],
        'GlobalSecondaryIndexes': [index(ROOTS_INDEX, 'list_key'),
                                   index(CHILDREN_INDEX, 'root_url')],
    }


def is_folder_url(url: str) -> bool:
    """A Drive folder link that is a folder by its address alone (an /open?id= link isn't
    known to be one until it is listed)."""
    return classify_url(url) == GOOGLE_DRIVE and '/folders/' in url


def item_type(kind: str, url: str, files: list[str] | None = None) -> str:
    """page, pdf, document, video, or audio. The stored main file decides once there is one;
    before that, the link: Docs/Slides export to PDF, recordings are videos, files go by
    extension."""
    if kind in PAGE_KINDS:
        return 'page'
    if files:
        extension = file_extension(files[0])
        if extension == 'pdf':
            return 'pdf'
        if extension in VIDEO_EXTENSIONS:
            return 'video'
        if extension in AUDIO_EXTENSIONS:
            return 'audio'
        if extension == 'txt':
            return 'page'
        return 'document'
    kind = kind or classify_url(url) or ''
    if kind in (YOUTUBE, PANOPTO):
        return 'video'
    if kind == GOOGLE_DRIVE:
        return 'pdf' if '/presentation/' in url or '/document/' in url else 'document'
    if kind == FILE or not kind:
        extension = file_extension(url)
        if extension == 'pdf':
            return 'pdf'
        if extension in VIDEO_EXTENSIONS:
            return 'video'
        if extension in AUDIO_EXTENSIONS:
            return 'audio'
        return 'document' if kind == FILE else 'page'
    return 'document'


class CrawlInProgress(RuntimeError):
    """Another crawl of this root has not finished."""

    def __init__(self, url: str, run_id: str):
        super().__init__(f'A crawl of {url} is already in progress ({run_id})')
        self.url, self.run_id = url, run_id


def _failed_check(exc: ClientError) -> bool:
    return exc.response.get('Error', {}).get('Code') == 'ConditionalCheckFailedException'


def source_row_write(method):
    @wraps(method)
    def update(self, url, *args, **kwargs):
        sets = args[0] if args else kwargs.get('sets', {})
        remove = kwargs.get('remove', ())
        next_root = url if 'root_url' in remove else sets.get('root_url')
        next_parent = '' if 'parent_url' in remove else sets.get('parent_url')
        try:
            with source_writer(store_keys_for_url(url), url=url, next_root=next_root, next_parent=next_parent) as scope:
                return method(self, url, *args, **kwargs, scope=scope)
        except SourceDeletionInProgress:
            return False  # The crawl can continue with its other sources.
    return update


class DocumentsStore:
    def __init__(self, table_name: str, *, table=None, clock=time.time):
        self.table = table if table is not None else boto3.resource('dynamodb').Table(table_name)
        self.clock = clock

    def now(self) -> str:
        return timestamp(self.clock())

    def get(self, url: str) -> dict | None:
        return self.table.get_item(Key={'item_url': url}, ConsistentRead=True).get('Item')

    @source_row_write
    def _update(self, url: str, sets: dict, *, condition: str, values: dict | None = None,
                remove: tuple[str, ...] = (), names: dict | None = None,
                track_new: bool = False, content_changed: bool = False, scope=None) -> bool:
        """Write the row and any affected root revisions atomically under the ownership fence.

        Tracked rows record their ingestion coverage on creation. Return False if a write
        condition fails so the caller can respect the current owner's state.
        """
        names = dict(names or {})
        values = dict(values or {})
        before = None
        parents = set()
        track_ingestion = os.environ.get('TRACK_SOURCE_INGESTION') == 'true'
        ingestion_fields = ('root_url', 'run_id', 'item_status', 'store_key', 'content_sha256', 'source_version')
        revision = uuid.uuid4().hex if track_ingestion and (
            content_changed or any(field in sets or field in remove for field in ingestion_fields)
        ) else None
        if revision:
            before = self.get(url) or {}
            old_parent = before.get('root_url')
            new_parent = sets.get('root_url', old_parent) if 'root_url' not in remove else None
            parent_changed = old_parent != new_parent
            parents = {parent for parent in (old_parent, new_parent) if parent and parent != url}
            parents = {parent for parent in parents if (self.get(parent) or {}).get('list_key') == ROOT}
            content_changed = content_changed or parent_changed or any(
                field in sets and sets[field] != before.get(field) for field in ('content_sha256', 'store_key')
            )
            if sets.get('list_key', before.get('list_key')) == ROOT:
                sets = {**sets, INGESTION_REVISION: revision}
                if content_changed:
                    sets[INGESTION_CONTENT_REVISION] = revision
            condition = f'({condition})'
            for field in OWNERSHIP_FIELDS:
                alias = '#previous_' + field
                names[alias] = field
                if field in before:
                    values[f':{field}'] = before[field]
                    condition += f' AND {alias} = :{field}'
                else:
                    condition += f' AND attribute_not_exists({alias})'
        # Keep the path used for admission valid through a discovery or move. A writer
        # admitted before a deletion may finish under its original coverage.
        structural = scope is not None and any(field in sets or field in remove for field in OWNERSHIP_FIELDS)
        decoder = TypeDeserializer()
        if structural:
            saved = scope.read(url)
            if before is None:
                before = saved
            watch, expected = snapshot_expression(saved)
            condition = f'({condition}) AND {watch}'
            values.update({name: decoder.deserialize(value) for name, value in expected.items()})
        if track_new:
            if before is None:
                before = self.get(url)
            presence = 'attribute_exists(item_url)' if before else 'attribute_not_exists(item_url)'
            condition = f'({condition}) AND {presence}'
            if not before:
                sets = {**sets, 'tracked_with_ingest_ids': True}
                if os.environ.get('INDEX_WRITES_TABLE'):
                    sets['tracked_with_index_journal'] = True
                    sets.setdefault(PUBLISHED_INDEXABLE_CONTENT, False)
        assignments = []
        for i, (attribute, value) in enumerate(sets.items()):
            names[f'#a{i}'] = attribute
            if isinstance(value, tuple) and value[0] == 'if_not_exists':
                assignments.append(f'#a{i} = if_not_exists(#a{i}, :v{i})')
                value = value[1]
            else:
                assignments.append(f'#a{i} = :v{i}')
            values[f':v{i}'] = value
        expression = 'SET ' + ', '.join(assignments)
        if remove:
            for j, attribute in enumerate(remove):
                names[f'#r{j}'] = attribute
            expression += ' REMOVE ' + ', '.join(f'#r{j}' for j in range(len(remove)))
        try:
            request = dict(Key={'item_url': url}, UpdateExpression=expression, ConditionExpression=condition,
                           ExpressionAttributeNames=names, ExpressionAttributeValues=values)
            if parents or structural:
                parent_update = 'SET ingestion_revision = :revision'
                if content_changed:
                    parent_update += ', ingestion_content_revision = :revision'
                actions = [{'Update': {'TableName': self.table.name, **request}}]
                for parent in sorted(parents):
                    parent_condition = 'list_key = :root'
                    parent_values = {':revision': revision, ':root': ROOT}
                    if structural:
                        watch, expected = snapshot_expression(scope.read(parent))
                        parent_condition += ' AND ' + watch
                        parent_values.update({name: decoder.deserialize(value) for name, value in expected.items()})
                    actions.append({'Update': {'TableName': self.table.name, 'Key': {'item_url': parent},
                                               'UpdateExpression': parent_update, 'ConditionExpression': parent_condition,
                                               'ExpressionAttributeValues': parent_values}})
                if structural:
                    for ancestor, saved in scope.rows.items():
                        if ancestor == url or ancestor in parents:
                            continue
                        watch, expected = snapshot_expression(saved)
                        check = {'TableName': self.table.name, 'Key': {'item_url': ancestor},
                                 'ConditionExpression': watch}
                        if expected:
                            check['ExpressionAttributeValues'] = {name: decoder.deserialize(value)
                                                                  for name, value in expected.items()}
                        actions.append({'ConditionCheck': check})
                client = self.table.meta.client
                for attempt in range(8):
                    try:
                        client.transact_write_items(TransactItems=deepcopy(actions))
                        break
                    except client.exceptions.TransactionCanceledException as exc:
                        reasons = {reason.get('Code') for reason in exc.response.get('CancellationReasons', [])}
                        if reasons - {'None', 'TransactionConflict'} or attempt == 7:
                            raise
                        time.sleep(0.02 * (attempt + 1))
            else:
                self.table.update_item(**request)
        except ClientError as exc:
            if _failed_check(exc):
                return False
            if exc.response.get('Error', {}).get('Code') == 'TransactionCanceledException' and any(
                reason.get('Code') == 'ConditionalCheckFailed' for reason in exc.response.get('CancellationReasons', [])
            ):
                return False
            raise
        return True

    # --- a crawl's root ------------------------------------------------------------------------

    def claim_root(self, url: str, run_id: str, *, kind: str = '', depth: int | None = None,
                   restamp: bool = True) -> dict:
        """Mark url as a root whose crawl `run_id` is in progress. Refused, with
        CrawlInProgress, while another crawl of it is; repeating the same run's claim is fine.

        depth is saved as crawl_depth, so the crawl can be repeated the same way; a retry of
        some of its items passes None and keeps it. restamp=False keeps crawl_ts too, so a
        retry doesn't move the root in the newest-first listing.

        A URL that was another root's child becomes a root of its own: it leaves that root's
        listing."""
        now = self.now()
        sets = {'list_key': ROOT, 'level': 0, 'item_status': IN_PROGRESS,
                'run_id': run_id, 'updated_at': now, 'item_type': item_type(kind, url),
                'title': ('if_not_exists', url),
                'crawl_ts': now if restamp else ('if_not_exists', now)}
        if depth is not None:
            sets['crawl_depth'] = depth
        claimed = self._update(
            url, sets,
            remove=('root_url', 'parent_url', 'error_reason', 'error_message', 'finished_at'),
            condition='attribute_not_exists(item_url) OR item_status <> :busy OR run_id = :run',
            values={':busy': IN_PROGRESS, ':run': run_id}, track_new=True)
        if not claimed:
            raise CrawlInProgress(url, (self.get(url) or {}).get('run_id', ''))
        return self.get(url)

    def finish(self, root_url: str, run_id: str, *, failed: bool = False,
               reason: str = '', error: str = '', failed_documents: int = 0) -> None:
        """Close this run: anything it left in progress failed, then the root completes (or fails,
        if the run did or the root's own page did). Safe to repeat, and harmless for a run that
        no longer owns the root."""
        now = self.now()
        reason = reason or 'incomplete'
        message = (error or 'The crawl ended before this item finished.')[:MESSAGE_LIMIT]
        for child in self.children(root_url, status=IN_PROGRESS):
            self._update(child['item_url'],
                         {'item_status': CHILD_FAILED, 'error_reason': reason,
                          'error_message': message, 'updated_at': now},
                         condition='run_id = :run AND item_status = :busy',
                         values={':run': run_id, ':busy': IN_PROGRESS})
        root = self.get(root_url)
        if root is None or root.get('run_id') != run_id:
            return
        own_failure = bool(root.get('error_reason'))
        root_failed = failed or own_failure
        outcome = 'failed' if root_failed else 'partial' if failed_documents else 'completed'
        sets = {'item_status': ROOT_FAILED if root_failed else ROOT_COMPLETE,
                'finished_at': now, 'updated_at': now,
                'last_crawl': {'run_id': run_id, 'outcome': outcome, 'failed_documents': failed_documents}}
        if failed and not own_failure:
            sets.update(error_reason=reason, error_message=message)
        self._update(root_url, sets, condition='run_id = :run AND item_status = :busy',
                     values={':run': run_id, ':busy': IN_PROGRESS})

    # --- queries -------------------------------------------------------------------------------

    def roots(self, *, status: str | None = None):
        """Every root, newest crawl first (the index's projection, plus its keys)."""
        yield from self._query(ROOTS_INDEX, 'list_key', ROOT, status)

    def children(self, root_url: str, *, status: str | None = None):
        yield from self._query(CHILDREN_INDEX, 'root_url', root_url, status)

    def _query(self, index, key, value, status):
        kwargs = {'IndexName': index, 'ScanIndexForward': False,
                  'KeyConditionExpression': '#k = :k', 'ExpressionAttributeNames': {'#k': key},
                  'ExpressionAttributeValues': {':k': value}}
        if status:
            kwargs['FilterExpression'] = 'item_status = :s'
            kwargs['ExpressionAttributeValues'][':s'] = status
        while True:
            response = self.table.query(**kwargs)
            yield from response.get('Items', [])
            if 'LastEvaluatedKey' not in response:
                return
            kwargs['ExclusiveStartKey'] = response['LastEvaluatedKey']

    def reporter(self, root_url: str, run_id: str) -> 'DocumentsProgress':
        return DocumentsProgress(self, root_url, run_id)


class DocumentsProgress:
    """The crawler's and downloaders' Progress, writing one crawl's rows.

    One instance per Lambda invocation. It remembers the levels it learned (crawl depths,
    folders) for the items discovered after them in the same invocation; plan() seeds the
    levels of the assets it expands with note_level()."""

    def __init__(self, store: DocumentsStore, root_url: str, run_id: str):
        self.store, self.root, self.run = store, root_url, run_id
        self.levels: dict[str, int] = {root_url: 0}
        self.parents: dict[str, str] = {}
        self.folders: set[str] = set()
        # Added to the depths the crawler reports, which count from where that crawl started:
        # a retry crawls from a child, whose level under the root this is
        self.depth_offset = 0

    def note_level(self, url: str, level: int, *, parent: str = '') -> None:
        self.levels.setdefault(url, int(level))
        if parent:
            self.parents.setdefault(url, parent)

    # --- discovery -----------------------------------------------------------------------------

    def discovered(self, url, kind, *, parent='', title='', context='', depth=None):
        if url == self.root:
            if title or kind:
                self._own(url, {'item_type': item_type(kind, url), **({'title': title} if title else {})})
            return
        level = self._level(url, parent, depth)
        # Folders have no rows, so their files attach to the page that linked the folder.
        if parent in self.folders:
            parent = self.parents.get(parent, '')
        self.note_level(url, level, parent=parent)
        if kind == 'folder' or is_folder_url(url):
            self.folders.add(url)
            self._forget_folder(url)
            return
        now = self.store.now()
        sets = {'root_url': self.root, 'level': self.levels[url], 'crawl_ts': now,
                'item_status': IN_PROGRESS, 'item_type': item_type(kind, url),
                'run_id': self.run, 'updated_at': now, 'title': title or url}
        # A retry starts at the child without a referrer. Keep its saved parent in that case.
        if url in self.parents:
            sets['parent_url'] = self.parents[url]
        created = self.store._update(
            url, sets,
            remove=('error_reason', 'error_message'),
            # New to the table, or this root's own row from an earlier crawl.
            condition='attribute_not_exists(item_url) OR (root_url = :root AND run_id <> :run)',
            values={':root': self.root, ':run': self.run}, track_new=True)
        if not created and title:
            self._own(url, {'title': title})   # already this crawl's: just a better title

    def _level(self, url, parent, depth) -> int:
        if depth is not None:
            return int(depth) + self.depth_offset
        if url in self.levels:
            return self.levels[url]
        if parent in self.folders:          # a folder's files share its level
            return self.levels.get(parent, 1)
        if parent in self.levels:
            return self.levels[parent] + 1
        row = self.store.get(parent) if parent else None
        if row and row.get('root_url') == self.root and 'level' in row:
            return int(row['level']) + 1
        return 1

    @source_row_write
    def _forget_folder(self, url, *, scope=None):
        """A link the crawl stored as a file turned out to be a folder: drop the row it made."""
        try:
            self.store.table.delete_item(
                Key={'item_url': url},
                ConditionExpression='root_url = :root AND run_id = :run',
                ExpressionAttributeValues={':root': self.root, ':run': self.run})
        except ClientError as exc:
            if not _failed_check(exc):
                raise

    def discovery(self, url, status, *, error='', reason=''):
        """A page that couldn't be fetched, or wasn't reached before the crawl's limit, failed.
        Other discovery steps leave the row in progress until its content is known."""
        if url in self.folders or status not in ('failed', 'deferred'):
            return
        self._outcome(url, failed=True, reason=reason or ('limit' if status == 'deferred' else 'error'),
                      error=error)

    # --- content -------------------------------------------------------------------------------

    def content(self, url, status, *, result=None, error='', reason=''):
        if url in self.folders or status in ('checking', 'downloading', 'retrying', 'queued',
                                             'not_applicable'):
            return
        if status == 'stored':
            self._outcome(url, failed=False, result=result or {})
        elif status == 'skipped':                 # no text, or nothing downloadable: not an error
            self._outcome(url, failed=False, result=result or {}, note=reason)
        elif status in ('failed', 'deferred'):
            self._outcome(url, failed=True, result=result,
                          reason=reason or ('timeout' if status == 'deferred' else 'error'),
                          error=error)

    def _outcome(self, url, *, failed, result=None, reason='', error='', note=''):
        result = result or {}
        sets = {'updated_at': self.store.now()}
        remove = []
        if result.get('title'):
            sets['title'] = result['title']
        if result.get('files') or result.get('type'):
            sets['item_type'] = item_type(result.get('type', ''), url, result.get('files'))
        store_key = result.get('key')
        if not failed and result.get('status') in STORED:
            if store_key or result.get('files') or result.get('content_sha256'):
                sets[PUBLISHED_INDEXABLE_CONTENT] = True
            if store_key and store_key in store_keys_for_url(url):
                sets['store_key'] = store_key
                sets['ingest_identity_since_creation'] = result.get('ingest_identity_since_creation') is True
                sets['index_journal_since_creation'] = result.get('index_journal_since_creation') is True
        if result.get('content_sha256'):           # what is stored now, and its marker (if any)
            sets['content_sha256'] = result['content_sha256']
            if result.get('source_version'):
                sets['source_version'] = result['source_version']
            else:
                remove.append('source_version')
        if failed:
            sets.update(error_reason=reason or 'error',
                        error_message=(error or 'Failed.')[:MESSAGE_LIMIT])
            remove.append('note')
        else:
            remove += ['error_reason', 'error_message']
            if note:
                sets['note'] = note
            else:
                remove.append('note')
        if url == self.root:
            # The root stays in progress until the run finishes; finish() reads its error.
            self._own(url, sets, remove=tuple(remove), content_changed=result.get('status') in CHANGED)
            return
        sets['item_status'] = CHILD_FAILED if failed else CHILD_SUCCESS
        if self._own(url, sets, remove=tuple(remove), content_changed=result.get('status') in CHANGED):
            return
        # Another root's row: only a real change (or a failure) is worth recording on it.
        if failed or result.get('status') in CHANGED:
            self._foreign(url, sets, remove=tuple(remove), content_changed=result.get('status') in CHANGED)
        elif 'store_key' in sets:
            self.store._update(url, {k: sets[k] for k in STORAGE_IDENTITY_FIELDS},
                               condition='attribute_exists(item_url) AND attribute_not_exists(store_key) '
                                         'AND item_status <> :busy', values={':busy': IN_PROGRESS})

    def _own(self, url, sets, *, remove=(), content_changed=False) -> bool:
        condition = ('run_id = :run' if url == self.root
                     else 'run_id = :run AND root_url = :root')
        values = {':run': self.run} if url == self.root else {':run': self.run, ':root': self.root}
        return self.store._update(url, sets, condition=condition, values=values, remove=remove,
                                  content_changed=content_changed)

    def _foreign(self, url, sets, *, remove=(), content_changed=False):
        """Status, hash and change marker only, and never while its own crawl is running. A root's
        status has its own vocabulary, so a root found by another crawl gets its hash updated only."""
        keep = {k: v for k, v in sets.items() if k in (
            'item_status', *STORAGE_IDENTITY_FIELDS, 'content_sha256', 'source_version',
            'error_reason', 'error_message',
            'updated_at')}
        if self.store._update(url, keep, remove=remove,
                              condition='attribute_exists(item_url) AND attribute_not_exists(list_key) '
                                        'AND item_status <> :busy',
                              values={':busy': IN_PROGRESS}, content_changed=content_changed):
            return
        hashes = {k: v for k, v in keep.items() if k in (*STORAGE_IDENTITY_FIELDS,
                                                       'content_sha256', 'source_version', 'updated_at')}
        self.store._update(url, hashes, condition='list_key = :root_list AND item_status <> :busy',
                           values={':root_list': ROOT, ':busy': IN_PROGRESS}, content_changed=content_changed)

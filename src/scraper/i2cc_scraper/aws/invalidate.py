"""Making the i2ccc ingestion pipeline forget a file that the scraper replaced or removed.

i2ccc skips any S3 URI listed in its processed-files DynamoDB table, and its OpenSearch vectors
carry the S3 object's metadata -- including the scraper-file-id the S3Store sets. So forgetting a
file is: delete its table entry, and delete the vectors with its scraper-file-id. (OpenSearch
Serverless has no delete-by-query: the vectors are found by search, then deleted in bulk.)
"""
import logging
import os
import time
from enum import IntEnum
from typing import Callable, Collection, Iterable, Optional

log = logging.getLogger('i2cc_scraper.aws')

FILE_ID_FIELDS = ('metadata.scraper-file-id', 'metadata.scraper-parent-file-id',
                  'metadata.url.scraper-file-id', 'metadata.url.scraper-parent-file-id')
STORE_KEY_FIELDS = ('metadata.scraper-key', 'metadata.url.scraper-key')
IDENTITY_FIELDS = (*FILE_ID_FIELDS, *STORE_KEY_FIELDS)
PAGE = 500
DELETE_WINDOW = 5000
VISIBILITY_DELAY = 75.0  # the classic Serverless vector collection refreshes about once a minute
VERIFICATION_INTERVAL = 2.0
INDEX_WRITE_FIELD = 'metadata.scraper-index-write-id'


class Reconciliation(IntEnum):
    VERIFIED = 0
    WAITING = 1
    NEEDS_REPAIR = 2


def identity_query(file_ids: Iterable[str] = (), *, store_key: str = '', paths: dict[str, str]) -> dict:
    """Match exact scraper identifiers, including the older audio metadata shape."""
    criteria = [{'term': {paths[field]: store_key}} for field in STORE_KEY_FIELDS
                if store_key and field in paths]
    ids = sorted(set(file_ids))
    for start in range(0, len(ids), DELETE_WINDOW):
        criteria += [{'terms': {paths[field]: ids[start:start + DELETE_WINDOW]}}
                     for field in FILE_ID_FIELDS if field in paths]
    if not criteria:
        return {'match_none': {}}
    return {'bool': {'should': criteria, 'minimum_should_match': 1}}


def wait_for_visibility(delay: float, *, check: Callable[[], None],
                        clock: Callable[[], float] = time.monotonic,
                        sleep: Callable[[float], None] = time.sleep) -> None:
    until = clock() + delay
    while (remaining := until - clock()) > 0:
        check()
        sleep(min(5, remaining))
    check()


class IngestInvalidator:
    def __init__(self, table: Optional[str] = None, opensearch=None, index: str = '',
                 dynamodb=None, *, index_writes_table: Optional[str] = None,
                 check: Callable[[], None] = lambda: None):
        """table: the processed-files table. opensearch: an opensearchpy.OpenSearch client for
        the collection holding `index` (see opensearch_client()). Either may be left out."""
        import boto3
        self.table = table
        self.index_writes_table = index_writes_table or os.getenv('INDEX_WRITES_TABLE')
        self.dynamodb = dynamodb or (boto3.client('dynamodb') if table or self.index_writes_table else None)
        self.opensearch, self.index = opensearch, index
        self.check = check

    def invalidate(self, s3_uri: str, file_id: str) -> None:
        if self.opensearch is not None and self.index_writes_table:
            prefix = (os.getenv('SCRAPER_PREFIX') or 'i2cc-scraper').rstrip('/') + '/'
            _, _, name = s3_uri.removeprefix('s3://').partition('/')
            name = name.removeprefix('quarantine/')
            if name.startswith(prefix):
                store_key = '/'.join(name[len(prefix):].split('/', 2)[:2])
                result = self.reconcile_writes(store_key, file_ids={file_id}, check=self.check)
                if result is Reconciliation.WAITING:
                    raise RuntimeError(f'Index write verification is pending for {s3_uri}')
                if result is Reconciliation.NEEDS_REPAIR:
                    raise RuntimeError(f'Index write verification needs repair for {s3_uri}')
        self.invalidate_files({s3_uri: file_id})

    def invalidate_files(self, files: dict[str, str], *, check: Callable[[], None] = lambda: None) -> None:
        if not files:
            return
        if self.opensearch is not None:
            deadline = time.monotonic() + 300

            def check_deadline() -> None:
                self.check()
                check()
                if time.monotonic() >= deadline:
                    raise TimeoutError('Timed out while clearing indexed chunks')

            check_deadline()
            paths = self.exact_paths()
            query = identity_query(files.values(), paths=paths)
            removed = 0
            while (batch := self.delete_visible(query, check=check_deadline)) == DELETE_WINDOW:
                removed += batch
                wait_for_visibility(VISIBILITY_DELAY, check=check_deadline)
            removed += batch
            if removed:
                log.info('Removed %d indexed chunks from %d files', removed, len(files))
        self.check()
        self.clear_processed(files, check=check)

    def has_index_writes(self, store_key: str, *, check: Callable[[], None]) -> bool:
        if not self.index_writes_table:
            return False
        check()
        response = self.dynamodb.query(
            TableName=self.index_writes_table, ConsistentRead=True, Limit=1,
            KeyConditionExpression='source_key = :source', ExpressionAttributeValues={':source': {'S': store_key}},
        )
        return bool(response.get('Items'))

    def index_history_rebuilt(self, *, check: Callable[[], None]) -> bool:
        from .index_generation import has_rebuild_evidence

        return bool(self.index_writes_table and has_rebuild_evidence(self.opensearch, self.index, check=check))

    def reconcile_writes(self, store_key: str, *, check: Callable[[], None],
                         file_ids: Collection[str] | None = None) -> Reconciliation:
        outcome = Reconciliation.VERIFIED
        if not self.index_writes_table or (file_ids is not None and not file_ids):
            return outcome
        check()
        pages = self.dynamodb.get_paginator('query').paginate(
            TableName=self.index_writes_table, ConsistentRead=True,
            KeyConditionExpression='source_key = :source', ExpressionAttributeValues={':source': {'S': store_key}},
        )
        for page in pages:
            check()
            for entry in page.get('Items', []):
                if file_ids is None or (entry['file_id']['S'] in file_ids
                                        or entry.get('parent_file_id', {}).get('S') in file_ids):
                    outcome = max(outcome, self._reconcile_write(entry, check=check))
        return outcome

    def _reconcile_write(self, entry, *, check):
        from opensearchpy.exceptions import NotFoundError

        key = {attribute: entry[attribute] for attribute in ('source_key', 'write_id')}
        check()
        if entry.get('prepared', {}).get('BOOL') and 'dispatched_at' not in entry:
            try:
                self.dynamodb.delete_item(
                    TableName=self.index_writes_table, Key=key,
                    ConditionExpression='prepared = :yes AND attribute_not_exists(dispatched_at)',
                    ExpressionAttributeValues={':yes': {'BOOL': True}},
                )
            except self.dynamodb.exceptions.ConditionalCheckFailedException:
                return Reconciliation.WAITING
            return Reconciliation.VERIFIED

        try:
            ids = self._observe_write(entry)
        except NotFoundError as exc:
            if exc.error != 'index_not_found_exception':
                raise
            ids = None
        if ids is None:
            return self._unobserved_write(entry, key, check=check)
        if ids and not entry.get('observed', {}).get('BOOL'):
            # Preserve proof of visibility before issuing a deletion that can lose its response.
            if not self._update_write(key, 'SET accepted_ids = :ids, observed = :yes',
                                      {':ids': {'L': [{'S': ident} for ident in ids]}, ':yes': {'BOOL': True}}, check):
                return Reconciliation.VERIFIED
        if ids:
            acknowledged = entry.get('delete_acknowledged', {}).get('BOOL')
            if not acknowledged:
                check()
                self._delete_ids(ids)
            check()
            if self.search_ids({'ids': {'values': ids}}):
                if not acknowledged and not self._update_write(
                    key, 'SET delete_acknowledged = :yes', {':yes': {'BOOL': True}}, check,
                ):
                    return Reconciliation.VERIFIED
                return Reconciliation.WAITING
        check()
        self.dynamodb.delete_item(TableName=self.index_writes_table, Key=key)
        return Reconciliation.VERIFIED

    def _unobserved_write(self, entry, key, *, check):
        if 'accepted_ids' in entry:
            return Reconciliation.WAITING
        now = int(time.time())
        since = entry.get('dispatched_at') or entry.get('unknown_since')
        if since is not None:
            if now >= int(since['N']) + VISIBILITY_DELAY:
                return Reconciliation.NEEDS_REPAIR
            return Reconciliation.WAITING
        if not self._update_write(key, 'SET unknown_since = if_not_exists(unknown_since, :now)',
                                  {':now': {'N': str(now)}}, check):
            return Reconciliation.VERIFIED
        return Reconciliation.WAITING

    def _update_write(self, key, expression, values, check) -> bool:
        check()
        try:
            self.dynamodb.update_item(
                TableName=self.index_writes_table, Key=key, ConditionExpression='attribute_exists(write_id)',
                UpdateExpression=expression, ExpressionAttributeValues=values,
            )
        except self.dynamodb.exceptions.ConditionalCheckFailedException:
            return False
        return True

    def _observe_write(self, entry):
        if 'accepted_ids' in entry:
            ids = [value['S'] for value in entry['accepted_ids']['L']]
            if not ids or entry.get('observed', {}).get('BOOL'):
                return ids
            if set(self.search_ids({'ids': {'values': ids}}, size=len(ids))) == set(ids):
                return ids
            return None
        expected = int(entry['expected']['N']) - len(entry.get('rejected_actions', {}).get('M', {}))
        field = self.exact_paths((INDEX_WRITE_FIELD,)).get(INDEX_WRITE_FIELD)
        if field and expected > 0:
            ids = self.search_ids({'term': {field: entry['write_id']['S']}}, size=expected + 1)
            acknowledged = {value['S'] for value in entry.get('acknowledged_ids', {}).get('L', [])}
            if len(ids) == expected and acknowledged.issubset(ids):
                return ids
        return None

    def exact_paths(self, extra: Iterable[str] = (), *, require_identity: bool = False) -> dict[str, str]:
        """Get the usable exact-match fields in this index, including direct keywords."""
        wanted = (*IDENTITY_FIELDS, *extra)
        fields = [name for raw in wanted for name in (raw, raw + '.keyword')]
        response = self.opensearch.field_caps(index=self.index, params={'fields': ','.join(fields)})
        if response.get('_shards', {}).get('failed', 0) or response.get('failures'):
            raise RuntimeError('OpenSearch returned incomplete field capabilities')
        capabilities = response['fields']
        paths = {}
        for field in wanted:
            for name in (field, field + '.keyword'):
                types = capabilities.get(name, {})
                if any(kind in ('keyword', 'constant_keyword') and definition.get('searchable')
                       and not definition.get('non_searchable_indices')
                       for kind, definition in types.items()):
                    paths[field] = name
                    break
            if require_identity and field not in paths and any(
                set(capabilities.get(name, ())) - {'object', 'nested'} for name in (field, field + '.keyword')
            ):
                raise RuntimeError(f'OpenSearch field {field} cannot be matched exactly')
        return paths

    def search_ids(self, query: dict, *, size: int = 1) -> list[str]:
        response = self.opensearch.search(index=self.index, body={
            'query': query, 'size': size, '_source': False,
        })
        if (response.get('timed_out') or response.get('terminated_early')
                or response.get('_shards', {}).get('failed', 0)):
            raise RuntimeError('OpenSearch returned incomplete search results')
        return list(dict.fromkeys(hit['_id'] for hit in response['hits']['hits']))

    def delete_visible(self, query: dict, *, check: Callable[[], None] = lambda: None) -> int:
        """Delete up to one bounded window of matching hits and return its size."""
        removed, _ = self._delete_window(query, check=check)
        return len(removed)

    def submit_visible(self, query: dict, *, check: Callable[[], None],
                       acknowledged: set[str] | None = None) -> set[str]:
        """Acknowledge one window of deletes without waiting for search visibility."""
        removed, _ = self._delete_window(query, check=check, acknowledged=acknowledged)
        return set(removed)

    def verify_deletion(self, query: dict, *, check: Callable[[], None],
                        acknowledged: set[str]) -> Iterable[float]:
        """Clear matching vectors, yielding polling intervals until a full search sees zero."""
        while True:
            removed, stale = self._delete_window(query, check=check, acknowledged=acknowledged)
            if not removed:
                if not stale:
                    return
                # A later search may read an older copy even after verification passed.
                check()
                yield VERIFICATION_INTERVAL
                continue
            acknowledged.update(removed)
            # Wait only on acknowledged IDs. A fresh search of the full identity on
            # the next pass handles remaining or newly visible matches.
            verification = {'bool': {'filter': [query, {'ids': {'values': removed}}]}}
            while True:
                check()
                if not self.search_ids(verification):
                    break
                check()
                yield VERIFICATION_INTERVAL

    def _delete_window(self, query: dict, *, check: Callable[[], None],
                       acknowledged: set[str] | None = None) -> tuple[list[str], bool]:
        """Delete a bounded window and report if earlier deletes still fill the next page.

        Exclude acknowledged IDs while the deletes are waiting for the next index refresh.
        A caller requiring verification must repeat the search after that refresh.
        """
        removed: list[str] = []
        while len(removed) < DELETE_WINDOW:
            check()
            unseen = {'bool': {'filter': [query], 'must_not': [{'ids': {'values': removed}}]}} if removed else query
            batch = self.search_ids(unseen, size=min(PAGE, DELETE_WINDOW - len(removed)))
            if not batch:
                break
            if set(batch).intersection(removed):
                raise RuntimeError('OpenSearch returned a document excluded from the deletion query')
            if acknowledged:
                # Keep the potentially large history local; search requests stay bounded.
                batch = [vector_id for vector_id in batch if vector_id not in acknowledged]
                if not batch:
                    return removed, True
            check()
            self._delete_ids(batch)
            removed.extend(batch)
        return removed, False

    def _delete_ids(self, ids):
        response = self.opensearch.bulk(body=[{'delete': {'_index': self.index, '_id': ident}} for ident in ids])
        items = response.get('items', [])
        if len(items) != len(ids):
            raise RuntimeError('OpenSearch returned an incomplete bulk deletion result')
        for ident, item in zip(ids, items):
            result = item.get('delete', {})
            if (result.get('status') not in (200, 404) or result.get('error')
                    or result.get('_id', ident) != ident):
                raise RuntimeError(f'OpenSearch refused to delete a matching chunk: {result}')

    def processed_uris(self, prefixes: Iterable[str], *, check: Callable[[], None]) -> set[str]:
        """Find processed records even when the corresponding S3 objects are already gone."""
        prefixes = tuple(prefixes)
        if not prefixes:
            return set()
        names = {':p' + str(i): {'S': prefix} for i, prefix in enumerate(prefixes)}
        begins_with = ' OR '.join(f'begins_with(s3_uri, {name})' for name in names)
        pages = self.dynamodb.get_paginator('scan').paginate(
            TableName=self.table, ConsistentRead=True, ProjectionExpression='s3_uri',
            FilterExpression=begins_with, ExpressionAttributeValues=names,
        )
        uris = set()
        for page in pages:
            check()
            uris.update(item['s3_uri']['S'] for item in page.get('Items', []))
        return uris

    def invalidate_processed_success(self, uris: Iterable[str], *, check: Callable[[], None]) -> None:
        """Keep the file identities available while deletion can still fail partway."""
        for uri in uris:
            check()
            try:
                self.dynamodb.update_item(
                    TableName=self.table, Key={'s3_uri': {'S': uri}}, ConditionExpression='attribute_exists(s3_uri)',
                    UpdateExpression='SET invalidated_by_deletion = :invalidated REMOVE processor',
                    ExpressionAttributeValues={':invalidated': {'BOOL': True}},
                )
            except self.dynamodb.exceptions.ConditionalCheckFailedException:
                pass

    def clear_processed(self, uris: Iterable[str], *, check: Callable[[], None] = lambda: None) -> None:
        if self.table:
            for uri in uris:
                check()
                self.dynamodb.delete_item(TableName=self.table, Key={'s3_uri': {'S': uri}})

    def existing_processed(self, uris: Iterable[str], *, check: Callable[[], None]) -> set[str]:
        remaining = set()
        for uri in uris:
            check()
            result = self.dynamodb.get_item(TableName=self.table, Key={'s3_uri': {'S': uri}},
                                            ConsistentRead=True, ProjectionExpression='s3_uri')
            if result.get('Item'):
                remaining.add(uri)
        return remaining


def opensearch_client(endpoint: str, region: str):
    """A client for an OpenSearch Serverless collection (endpoint without https://), signed
    with the Lambda's credentials -- the way i2ccc's ingest functions connect."""
    import boto3
    from opensearchpy import AWSV4SignerAuth, OpenSearch, RequestsHttpConnection

    auth = AWSV4SignerAuth(boto3.Session().get_credentials(), region, 'aoss')
    return OpenSearch(hosts=[{'host': endpoint.removeprefix('https://'), 'port': 443}],
                      http_auth=auth, use_ssl=True, verify_certs=True,
                      connection_class=RequestsHttpConnection, timeout=30)

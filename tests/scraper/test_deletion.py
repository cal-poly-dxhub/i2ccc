from fnmatch import fnmatchcase
from dataclasses import replace
from datetime import timedelta

import pytest

from i2cc_scraper.aws.deletion import (DeletionConflict, LegacyContentUnresolved, LegacyVideoUnresolved,
                                      delete_document, finish_document, prepare_document)
from i2cc_scraper.aws.invalidate import IngestInvalidator
from i2cc_scraper.aws.s3store import file_id
from i2cc_scraper.downloader.commit import store_keys_for_url
from i2cc_scraper.store import Record


ABSENT = object()


def matches(query, doc, vector_id):
    op, value = next(iter(query.items()))
    if op in ('match_all', 'match_none'):
        return op == 'match_all'
    if op == 'ids':
        return vector_id in value['values']
    if op == 'exists':
        return value['field'].removesuffix('.keyword') in doc
    if op == 'bool':
        return (all(matches(q, doc, vector_id) for q in value.get('filter', []))
                and not any(matches(q, doc, vector_id) for q in value.get('must_not', []))
                and sum(matches(q, doc, vector_id) for q in value.get('should', []))
                >= value.get('minimum_should_match', 0))
    field, expected = next(iter(value.items()))
    actual = doc.get(field.removesuffix('.keyword'), ABSENT)
    if op == 'term':
        return actual == expected
    if op == 'terms':
        return actual in expected
    if op == 'wildcard':
        return actual is not ABSENT and fnmatchcase(actual.lower(), expected['value'].lower())
    raise ValueError(op)


class Search:
    def __init__(self, docs):
        self.docs = dict(docs)
        self.pending = set()
        self.published = {}
        self.batches = []
        self.fail_bulk = False
        self.partial_search = False
        self.capabilities = {
            'type': {'keyword': {'searchable': True}},
            'metadata.scraper-key': {'keyword': {'searchable': True}},
            'metadata.scraper-file-id.keyword': {'keyword': {'searchable': True}},
            'metadata.scraper-parent-file-id.keyword': {'keyword': {'searchable': True}},
            'metadata.url.scraper-file-id.keyword': {'keyword': {'searchable': True}},
            'metadata.url.scraper-key.keyword': {'keyword': {'searchable': True}},
            'metadata.source-url.keyword': {'keyword': {'searchable': True}},
        }

    def field_caps(self, index, params):
        return {'fields': self.capabilities}

    def search(self, index, body):
        hits = [{'_id': ident} for ident, doc in self.docs.items() if matches(body['query'], doc, ident)]
        return {'hits': {'hits': hits[:body['size']]}, '_shards': {'failed': int(self.partial_search)}}

    def bulk(self, body):
        ids = [action['delete']['_id'] for action in body]
        self.batches.append(ids)
        if self.fail_bulk:
            return {'items': [{'delete': {'status': 429}} for _ in ids]}
        self.pending.update(ids)
        return {'items': [{'delete': {'status': 200, '_id': ident}} for ident in ids]}

    def refresh(self):
        self.docs.update(self.published)
        self.published.clear()
        for ident in self.pending:
            self.docs.pop(ident, None)
        self.pending.clear()


@pytest.fixture
def deletion(split_s3_store, aws_backend):
    store = split_s3_store
    ddb = aws_backend.dynamodb
    ddb.create_table(TableName='processed', BillingMode='PAY_PER_REQUEST',
                     KeySchema=[{'AttributeName': 's3_uri', 'KeyType': 'HASH'}],
                     AttributeDefinitions=[{'AttributeName': 's3_uri', 'AttributeType': 'S'}])
    now = 0.0
    search = Search({})
    search.sleeps = []
    index = IngestInvalidator('processed', search, 'vectors', dynamodb=ddb)

    def cached(name):
        ddb.put_item(TableName='processed', Item={'s3_uri': {'S': f's3://{store.bucket}/{name}'}})

    def sleep(seconds):
        nonlocal now
        now += seconds
        search.sleeps.append(seconds)
        search.refresh()

    def run(row, other_rows=(), *, check=lambda: None, settle_seconds=1,
            on_recheck=lambda waiting: None, on_empty_confirmed=lambda: None):
        return delete_document(store, index, row, other_rows=other_rows, check=check,
                               settle_seconds=settle_seconds, clock=lambda: now, sleep=sleep,
                               on_recheck=on_recheck, on_empty_confirmed=on_empty_confirmed)

    return store, search, index, cached, run


def saved(store, url, *, key=None, name='Talk.mp4', marker=False):
    key = key or store_keys_for_url(url)[0]
    file = f'{key}/aaaaaaaaaaaa/{name}'
    record = Record(key, url, 'file', [file], 'a' * 64, ingest_identity_since_creation=marker)
    store.client.put_object(Bucket=store.metadata_bucket, Key=store._record_key(key), Body=record.to_json())
    return key, store.object_key(file)


def put(store, key):
    store.client.put_object(Bucket=store.bucket, Key=key, Body=b'contents')


def test_delete_clears_legacy_audio_matches_old_inputs_and_delayed_visibility(deletion, monkeypatch):
    store, search, index, cached, run = deletion
    url = 'https://example.net/audio'  # extensionless file identified by HTTP MIME on crawl
    key, recent = saved(store, url, key=store_keys_for_url(url)[1], name='Recent.mp3')
    old = store.object_key(f'{key}/bbbbbbbbbbbb/Original.mp3')
    quarantine = 'quarantine/' + old
    put(store, recent)
    put(store, quarantine)
    cached(recent)
    cached(old)
    neighbor = store.object_key(f'{key}x/bbbbbbbbbbbb/Original.mp3')
    put(store, neighbor)
    cached(neighbor)
    search.docs.update({
        'old-audio': {'type': 'podcast', 'metadata.url.scraper-file-id': file_id(old)},
        'new-audio': {'type': 'podcast', 'metadata.scraper-key': key},
        'unrelated': {'type': 'podcast', 'metadata.scraper-key': key + 'x'},
    })
    search.published['just-indexed'] = {'type': 'podcast', 'metadata.url.scraper-key': key}
    monkeypatch.setattr('i2cc_scraper.aws.invalidate.PAGE', 1)

    assert run({'item_url': url, 'item_type': 'audio'}) == key
    assert search.docs == {'unrelated': {'type': 'podcast', 'metadata.scraper-key': key + 'x'}}
    assert len(search.batches) == 3
    assert store.get(key) is None
    assert not store._objects_under(key) and not store._objects_under(key, quarantine=True)
    assert index.processed_uris([f's3://{store.bucket}/{store.prefix}'], check=lambda: None) == {
        f's3://{store.bucket}/{neighbor}'}


def test_visible_hits_are_deleted_immediately_and_late_hits_during_the_quiet_window_are_found(deletion, monkeypatch):
    store, search, _, _, run = deletion
    url = 'https://example.org/Talk.pdf'
    key, _ = saved(store, url, name='Talk.pdf', marker=True)
    search.docs['visible'] = {'type': 'pdf', 'metadata.scraper-key': key}
    search.published['recent'] = {'type': 'pdf', 'metadata.scraper-key': key}
    bulk = search.bulk
    delete_times = []

    def delete_and_publish(body):
        delete_times.append(sum(search.sleeps))
        response = bulk(body)
        for ident in search.pending:
            search.docs.pop(ident, None)
        search.pending.clear()
        return response

    monkeypatch.setattr(search, 'bulk', delete_and_publish)
    assert run({'item_url': url, 'item_type': 'pdf', 'tracked_with_ingest_ids': True}, settle_seconds=75) == key
    assert search.batches == [['visible'], ['recent']]
    assert delete_times == [0, 75]
    assert sum(search.sleeps) == 75


def test_an_initially_empty_document_is_rechecked_before_reporting_no_passages(deletion):
    _, search, _, _, run = deletion
    states = []
    assert run({'item_url': 'https://example.org/empty', 'item_type': 'page'},
               on_recheck=states.append, on_empty_confirmed=lambda: states.append('confirmed')) is None
    assert states == [True, False, 'confirmed']
    assert search.sleeps == [1] and not search.batches


@pytest.mark.parametrize('keep_collector', [False, True])
def test_recheck_resolves_newly_published_file_identity_and_field_mapping(deletion, monkeypatch, keep_collector):
    _, search, _, _, run = deletion
    url = 'https://example.org/download'
    _, file_key = store_keys_for_url(url)
    capabilities = search.capabilities.copy()
    search.capabilities = {}
    if keep_collector:
        search.capabilities = {field: capabilities[field] for field in ('type', 'metadata.source-url.keyword')}
        search.docs['collector'] = {'type': 'video', 'metadata.source-url': 'https://other.example.org/recording'}
    search.published['late'] = {'type': 'video', 'metadata.scraper-key': file_key}
    refresh = search.refresh
    states = []

    def publish_mapping_and_hits():
        search.capabilities = capabilities
        refresh()

    monkeypatch.setattr(search, 'refresh', publish_mapping_and_hits)
    assert run({'item_url': url, 'item_type': 'video'}, settle_seconds=10, on_recheck=states.append,
               on_empty_confirmed=lambda: states.append('confirmed')) == file_key
    assert states == [True, False]
    assert search.batches == [['late']] and list(search.docs) == (['collector'] if keep_collector else [])


def test_a_passage_seen_only_by_the_initial_read_does_not_report_no_passages(deletion, monkeypatch):
    store, search, _, _, run = deletion
    url = 'https://example.org/Talk.pdf'
    key, _ = saved(store, url, name='Talk.pdf')
    search.docs['first'] = {'type': 'pdf', 'metadata.scraper-key': key}
    states = []
    monkeypatch.setattr(search, 'refresh', search.docs.clear)

    assert run({'item_url': url, 'item_type': 'pdf'}, on_recheck=states.append,
               on_empty_confirmed=lambda: states.append('confirmed')) == key
    assert not states and not search.batches


def test_preparing_multiple_documents_submits_visible_deletes_without_wait(deletion):
    store, search, index, _, _ = deletion
    rows = []
    keys = []
    for label in ('first', 'second'):
        url = f'https://example.org/{label}.pdf'
        key, _ = saved(store, url, name=f'{label}.pdf', marker=True)
        keys.append(key)
        search.docs[label] = {'type': 'pdf', 'metadata.scraper-key': key}
        rows.append({'item_url': url, 'item_type': 'pdf', 'tracked_with_ingest_ids': True})

    prepared = [prepare_document(store, index, row, other_rows=rows, check=lambda: None) for row in rows]
    assert search.batches == [['first'], ['second']] and not search.sleeps
    assert all(store.get(key) for key in keys)

    search.refresh()  # both documents pass the same visibility deadline
    assert [finish_document(store, index, item, other_rows=rows, check=lambda: None)
            for item in prepared] == keys
    assert not search.docs and all(store.get(key) is None for key in keys)


def test_early_lookup_never_mutates_legacy_entries_without_a_searchable_type(deletion):
    store, search, _, _, run = deletion
    url = 'https://example.org/Talk.pdf'
    key, name = saved(store, url, name='Talk.pdf')
    put(store, name)
    search.capabilities.pop('type')
    search.docs['pdf'] = {'type': 'pdf', 'metadata.scraper-key': key}

    with pytest.raises(RuntimeError, match='searchable search document type'):
        run({'item_url': url, 'item_type': 'pdf'})
    assert not search.batches and store.get(key) and store._objects_under(key)


def test_early_lookup_keeps_visible_legacy_data_if_unattributed_entries_appear(deletion):
    store, search, _, _, run = deletion
    url = 'https://example.org/Talk.pdf'
    key, name = saved(store, url, name='Talk.pdf')
    put(store, name)
    search.docs['known'] = {'type': 'pdf', 'metadata.scraper-key': key}
    search.published['late'] = {'type': 'pdf'}

    with pytest.raises(LegacyContentUnresolved, match='reconciliation'):
        run({'item_url': url, 'item_type': 'pdf'})
    assert not search.batches and store.get(key) and store._objects_under(key)
    assert set(search.docs) == {'known', 'late'}


def test_early_lookup_keeps_both_extensionless_identities_if_the_other_key_appears(deletion):
    store, search, _, _, run = deletion
    url = 'https://example.org/resource'
    page_key, file_key = store_keys_for_url(url)
    _, name = saved(store, url, key=page_key, name='resource.txt', marker=True)
    put(store, name)
    search.docs['page'] = {'type': 'text', 'metadata.scraper-key': page_key}
    search.published['file'] = {'type': 'pdf', 'metadata.scraper-key': file_key}
    row = {'item_url': url, 'item_type': 'page', 'store_key': page_key, 'tracked_with_ingest_ids': True}

    with pytest.raises(DeletionConflict, match='Both a page and a file'):
        run(row)
    assert not search.batches and store.get(page_key) and store._objects_under(page_key)
    assert set(search.docs) == {'page', 'file'}


def test_each_window_awaits_visibility_without_deleting_stale_hits_again(deletion, monkeypatch):
    store, search, _, _, run = deletion
    url = 'https://example.org/Talk.pdf'
    key, _ = saved(store, url, name='Talk.pdf')
    ids = ['a', 'b', 'c', 'd', 'e']
    search.docs.update({ident: {'type': 'pdf', 'metadata.scraper-key': key} for ident in ids})
    monkeypatch.setattr('i2cc_scraper.aws.invalidate.DELETE_WINDOW', 2)
    monkeypatch.setattr('i2cc_scraper.aws.invalidate.PAGE', 1)
    refresh = search.refresh
    stale_polls = 0

    def delay_visibility():
        nonlocal stale_polls
        if not search.pending:
            return
        stale_polls += 1
        if stale_polls == 3:
            refresh()
            stale_polls = 0

    monkeypatch.setattr(search, 'refresh', delay_visibility)
    assert run({'item_url': url, 'item_type': 'pdf'}) == key
    assert search.batches == [[ident] for ident in ids]
    assert search.sleeps == [1] + [2] * 9
    assert search.docs == {}


def test_search_verification_rechecks_the_full_identity_for_newly_visible_hits(deletion, monkeypatch):
    store, search, _, _, run = deletion
    url = 'https://example.org/Talk.pdf'
    key, _ = saved(store, url, name='Talk.pdf')
    doc = {'type': 'pdf', 'metadata.scraper-key': key}
    search.docs['first'] = doc
    bulk = search.bulk

    def delete_then_publish_late_match(body):
        response = bulk(body)
        if search.batches == [['first']]:
            search.published['late'] = doc
        return response

    monkeypatch.setattr(search, 'bulk', delete_then_publish_late_match)
    assert run({'item_url': url, 'item_type': 'pdf'}) == key
    assert search.batches == [['first'], ['late']]
    assert search.docs == {}


def test_acknowledged_hits_from_an_older_search_copy_are_polled_without_redeleting(deletion, monkeypatch):
    store, search, _, _, run = deletion
    url = 'https://example.org/Talk.pdf'
    key, name = saved(store, url, name='Talk.pdf')
    put(store, name)
    doc = {'type': 'pdf', 'metadata.scraper-key': key}
    search.docs['pdf'] = doc
    read = search.search
    refresh = search.refresh
    delete_object = store.client.delete_object
    purged = False
    searches = 0

    def read_from_different_copies(index, body):
        nonlocal searches
        searches += 1
        filters = body['query'].get('bool', {}).get('filter', [])
        if any('ids' in condition for condition in filters):
            return {'hits': {'hits': []}}  # the targeted query has reached a newer copy
        return read(index, body)

    def resurface_after_purge(**kwargs):
        nonlocal purged
        response = delete_object(**kwargs)
        if kwargs['Key'] == name:
            purged = True
            search.docs['pdf'] = doc
        return response

    def publish_visibility():
        refresh()
        if purged:
            search.docs.pop('pdf', None)

    def check():
        assert searches < 25  # fail quickly if a stale copy causes a write loop

    monkeypatch.setattr(search, 'search', read_from_different_copies)
    monkeypatch.setattr(search, 'refresh', publish_visibility)
    monkeypatch.setattr(store.client, 'delete_object', resurface_after_purge)
    assert run({'item_url': url, 'item_type': 'pdf'}, check=check) == key
    assert search.batches == [['pdf']]
    assert search.sleeps == [1, 2, 2]


@pytest.mark.parametrize('final_bulk_fails', [False, True])
@pytest.mark.parametrize('cached_input', [False, True])
def test_final_search_retains_identifiers_for_late_hits_and_retry(deletion, monkeypatch, final_bulk_fails, cached_input):
    store, search, index, cached, run = deletion
    url = 'https://example.org/Talk.pdf'
    key, current = saved(store, url, name='Talk.pdf')
    put(store, current)
    old = store.object_key(f'{key}/bbbbbbbbbbbb/Old.pdf')
    put(store, old)
    if cached_input:
        cached(old)
    search.docs['first'] = {'type': 'pdf', 'metadata.scraper-key': key}
    delete_object = store.client.delete_object

    def delete_then_show_a_different_search_view(**kwargs):
        response = delete_object(**kwargs)
        if kwargs['Key'] == current:
            search.docs['late'] = {'type': 'pdf', 'metadata.scraper-file-id': file_id(old)}
            search.fail_bulk = final_bulk_fails
        return response

    monkeypatch.setattr(store.client, 'delete_object', delete_then_show_a_different_search_view)
    row = {'item_url': url, 'item_type': 'pdf'}
    prefix = [f's3://{store.bucket}/{store.prefix}']
    if final_bulk_fails:
        with pytest.raises(RuntimeError, match='refused'):
            run(row)
        assert search.batches == [['first'], ['late']]
        assert store.get(key) is not None
        assert [obj['Key'] for obj in store._objects_under(key)] == ([] if cached_input else [old])
        assert index.processed_uris(prefix, check=lambda: None) == ({f's3://{store.bucket}/{old}'} if cached_input else set())
        search.fail_bulk = False

    assert run(row) == key
    assert search.batches == ([['first'], ['late'], ['late']] if final_bulk_fails else [['first'], ['late']])
    assert not search.docs and store.get(key) is None and not store._objects_under(key)
    assert not index.processed_uris(prefix, check=lambda: None)


def test_failed_post_delete_search_keeps_storage_available_for_retry(deletion, monkeypatch):
    store, search, index, cached, run = deletion
    url = 'https://example.org/Talk.pdf'
    key, name = saved(store, url, name='Talk.pdf')
    put(store, name)
    cached(name)
    search.docs['pdf'] = {'type': 'pdf', 'metadata.scraper-key': key}
    search_ids = search.search

    def partial_after_bulk(index, body):
        response = search_ids(index, body)
        if search.pending and 'must_not' not in body['query']['bool']:
            # An incomplete empty search is not proof that the acknowledged delete is visible.
            return {'hits': {'hits': []}, '_shards': {'failed': 1}}
        return response

    monkeypatch.setattr(search, 'search', partial_after_bulk)
    row = {'item_url': url, 'item_type': 'pdf'}
    with pytest.raises(RuntimeError, match='incomplete search'):
        run(row)
    assert search.batches == [['pdf']]
    assert store.get(key) is not None and store._objects_under(key)
    assert index.processed_uris([f's3://{store.bucket}/{store.prefix}'], check=lambda: None) == {
        f's3://{store.bucket}/{name}'}
    monkeypatch.setattr(search, 'search', search_ids)
    search.refresh()
    assert run(row) == key
    assert search.batches == [['pdf']]


def test_lost_worker_ownership_stops_waiting_for_search_without_clearing_storage(deletion, monkeypatch):
    store, search, _, _, run = deletion
    url = 'https://example.org/Talk.pdf'
    key, name = saved(store, url, name='Talk.pdf')
    put(store, name)
    search.docs['pdf'] = {'type': 'pdf', 'metadata.scraper-key': key}
    monkeypatch.setattr(search, 'refresh', lambda: None)

    def check():
        if len(search.sleeps) > 2:
            raise RuntimeError('Worker no longer owns the lock')

    with pytest.raises(RuntimeError, match='no longer owns the lock'):
        run({'item_url': url, 'item_type': 'pdf'}, check=check)
    assert search.sleeps == [1, 2, 2]
    assert search.batches == [['pdf']]
    assert store.get(key) is not None and store._objects_under(key)


def test_alias_and_conflicting_extensionless_records_preserve_the_data(deletion):
    store, search, _, _, run = deletion
    url = 'https://www.youtube.com/watch?v=abc123'
    key, video = saved(store, url)
    put(store, video)
    with pytest.raises(DeletionConflict, match='shares'):
        run({'item_url': url, 'item_type': 'video'}, [{'item_url': 'https://youtu.be/abc123'}])
    assert store.get(key) is not None and store._objects_under(key)

    url = 'https://example.net/download'
    for key in store_keys_for_url(url):
        saved(store, url, key=key)
    with pytest.raises(DeletionConflict, match='Both a page and a file'):
        run({'item_url': url, 'item_type': 'video'})
    assert not search.batches


@pytest.mark.parametrize('keep_current', [True, False])
def test_renamed_legacy_video_is_unresolved_even_without_storage_evidence(deletion, keep_current):
    store, search, _, _, run = deletion
    url = 'https://example.net/recording.mp4'
    key = store_keys_for_url(url)[0]
    if keep_current:
        _, video = saved(store, url, name='New.mp4', marker=True)
        put(store, video)
    search.docs['legacy'] = {'type': 'video', 'metadata.doc_id': 'Old_chunk_001'}
    with pytest.raises(LegacyVideoUnresolved):
        run({'item_url': url, 'store_key': key, 'item_type': 'video', 'title': 'New'})
    assert 'legacy' in search.docs and not search.batches
    if keep_current:
        row = {'item_url': url, 'store_key': key, 'item_type': 'video', 'tracked_with_ingest_ids': True}
        assert run(row) == key
        assert 'legacy' in search.docs and store.get(key) is None


def test_known_collector_metadata_is_unrelated_but_matching_legacy_url_blocks(deletion):
    store, search, _, _, run = deletion
    url = 'https://example.net/watch.mp4?download=yes'
    key, _ = saved(store, url, name='New.mp4')
    search.docs['collector'] = {'type': 'video', 'metadata.source-url': 'https://confluence.example.org/site'}
    search.docs['legacy'] = {'type': 'video', 'metadata.source-url': 'https://example.net/watch.mp4download-yes'}
    row = {'item_url': url, 'item_type': 'video'}
    with pytest.raises(LegacyVideoUnresolved):
        run(row)
    del search.docs['legacy']
    assert run(row) == key
    assert list(search.docs) == ['collector']


@pytest.mark.parametrize('url', ['https://drive.google.com/file/d/video123/view', 'https://example.org/download'])
def test_file_replaced_with_a_different_media_type_checks_historical_video(deletion, url):
    store, search, _, _, run = deletion
    key = store_keys_for_url(url)[-1]
    saved(store, url, key=key, name='New.pdf')
    search.docs['old-video'] = {'type': 'video', 'metadata.doc_id': 'Old_chunk_001'}
    with pytest.raises(LegacyVideoUnresolved):
        run({'item_url': url, 'store_key': key, 'item_type': 'pdf'})
    assert store.get(key) is not None and not search.batches


def test_failed_bulk_preserves_record_and_inputs_for_retry(deletion):
    store, search, _, cached, run = deletion
    url = 'https://example.org/Talk.pdf'
    key, name = saved(store, url, name='Talk.pdf')
    put(store, name)
    cached(name)
    search.docs['pdf'] = {'type': 'pdf', 'metadata.scraper-key': key}
    search.fail_bulk = True
    row = {'item_url': url, 'item_type': 'pdf'}
    with pytest.raises(RuntimeError, match='refused'):
        run(row)
    assert store.get(key) is not None and store._objects_under(key)
    search.fail_bulk = False
    assert run(row) == key
    assert run(row) is None


def test_empty_index_and_no_content_row_can_be_removed(deletion):
    _, search, _, _, run = deletion
    search.capabilities = {}
    assert run({'item_url': 'https://internet2.edu/', 'item_type': 'page'}) is None
    search.docs['legacy'] = {'type': 'text'}
    with pytest.raises(RuntimeError, match='no searchable scraper identity'):
        run({'item_url': 'https://internet2.edu/', 'item_type': 'page'})


def test_failed_crawl_with_partial_upload_cleans_up_by_file_id(deletion):
    store, search, index, cached, run = deletion
    url = 'https://example.org/partial.pdf'
    key, = store_keys_for_url(url)
    name = store.object_key(f'{key}/aaaaaaaaaaaa/Talk.pdf')
    put(store, name)
    cached(name)
    search.docs['chunk'] = {'type': 'pdf', 'metadata.scraper-file-id': file_id(name)}
    row = {'item_url': url, 'item_type': 'pdf', 'item_status': 'crawl_failed', 'tracked_with_ingest_ids': True,
           'error_reason': 'fetch_error', 'updated_at': '2025-01-01T00:00:00Z'}
    assert run(row) == key
    assert search.sleeps
    assert not search.docs and not store._objects_under(key)
    assert not index.processed_uris([f's3://{store.bucket}/'], check=lambda: None)


def test_failed_recrawl_preserves_legacy_guard_for_previous_save(deletion):
    _, search, _, _, run = deletion
    search.docs['legacy'] = {'type': 'video'}
    with pytest.raises(LegacyVideoUnresolved):
        run({'item_url': 'https://example.org/old.mp4', 'item_status': 'crawl_failed', 'item_type': 'video',
             'tracked_with_ingest_ids': True, 'content_sha256': 'a' * 64})
    assert not search.batches


def test_partial_search_cannot_complete_deletion(deletion):
    store, search, _, _, run = deletion
    url = 'https://example.org/Talk.pdf'
    key, name = saved(store, url, name='Talk.pdf')
    put(store, name)
    search.partial_search = True
    with pytest.raises(RuntimeError, match='incomplete search'):
        run({'item_url': url, 'item_type': 'pdf'})
    assert store.get(key) is not None and store._objects_under(key)


def test_existing_split_parts_survive_metadata_refresh_and_are_removed_on_replacement(
    deletion, monkeypatch, tmp_path,
):
    store, _, _, _, _ = deletion
    url = 'https://example.org/Talk.mp4'
    key, original = saved(store, url)
    part = original.replace('.mp4', '_chunk_001.mp4')
    metadata = {'scraper-key': key, 'scraper-file-id': file_id(part),
                'scraper-parent-file-id': file_id(original), 'relative-start-time': '22.5'}
    store.client.put_object(Bucket=store.bucket, Key=part, Body=b'part', Metadata=metadata)
    monkeypatch.setattr('i2cc_scraper.aws.s3store.LEFTOVER_AGE', timedelta(seconds=-1))
    record = store.get(key)
    store.put_record(replace(record, parent_folder_name='Updated title'), expected=record)
    fields = store.client.head_object(Bucket=store.bucket, Key=part)['Metadata']
    assert fields['parent-folder-name'] == 'Updated title'
    assert all(fields[k] == v for k, v in metadata.items())

    written = tmp_path / 'new.mp4'
    written.write_bytes(b'new version')
    old = store.get(key)
    updated = store.put(replace(old, content_sha256='b' * 64), [('.mp4', written)], expected=old)
    assert {obj['Key'] for obj in store._objects_under(key)} == {store.object_key(updated.files[0])}
    assert updated.ingest_identity_since_creation is False


def test_document_store_keeps_origin_proof_and_validates_successful_key(documents):
    url = 'https://example.org/download'
    page_key, file_key = store_keys_for_url(url)
    documents.table.put_item(Item={'item_url': url, 'item_status': 'crawl_complete', 'run_id': 'legacy'})
    documents.claim_root(url, 'run-1')
    progress = documents.reporter(url, 'run-1')
    progress.content(url, 'stored', result={'status': 'new', 'key': 'files/unrelated'})
    assert 'store_key' not in documents.get(url)
    progress.content(url, 'stored', result={'status': 'unchanged', 'key': file_key})
    assert documents.get(url)['store_key'] == file_key
    assert 'tracked_with_ingest_ids' not in documents.get(url)
    progress.content(url, 'failed', result={'status': 'failed', 'key': page_key})
    assert documents.get(url)['store_key'] == file_key

    fresh = 'https://example.org/fresh'
    assert documents.claim_root(fresh, 'run-2')['tracked_with_ingest_ids'] is True
    documents.finish(fresh, 'run-2')
    assert documents.claim_root(fresh, 'run-3')['tracked_with_ingest_ids'] is True

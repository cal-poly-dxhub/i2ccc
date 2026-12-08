from fnmatch import fnmatchcase
from dataclasses import replace
from datetime import timedelta

import pytest

from i2cc_scraper.aws.deletion import DeletionConflict, LegacyVideoUnresolved, delete_document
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
    index = IngestInvalidator('processed', search, 'vectors', dynamodb=ddb)

    def cached(name):
        ddb.put_item(TableName='processed', Item={'s3_uri': {'S': f's3://{store.bucket}/{name}'}})

    def sleep(seconds):
        nonlocal now
        now += seconds
        search.refresh()

    def run(row, other_rows=()):
        return delete_document(store, index, row, other_rows=other_rows, check=lambda: None,
                               settle_seconds=1, clock=lambda: now, sleep=sleep)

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

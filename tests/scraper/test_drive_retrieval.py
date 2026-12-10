import importlib.util
import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse

import pytest
import requests

from i2cc_scraper import downloader
from i2cc_scraper.aws import handlers
from i2cc_scraper.aws.s3store import file_id, object_metadata, read_json
from i2cc_scraper.drive_api import DriveAPIError, FOLDER
from i2cc_scraper.store import Record
from test_downloader import FakeDrive, ROOT_URL


@pytest.fixture
def drive_query(split_s3_store, monkeypatch):
    backend = Path(__file__).resolve().parents[2] / 'src' / 'backend'
    monkeypatch.syspath_prepend(str(backend))
    spec = importlib.util.spec_from_file_location('chat_query_under_test', backend / 'opensearch_query.py')
    query = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(query)

    monkeypatch.setenv('SCRAPER_METADATA_BUCKET', split_s3_store.metadata_bucket)
    monkeypatch.setenv('SCRAPER_PREFIX', split_s3_store.prefix)

    def get_documents(documents):
        def search(**kwargs):
            return {'hits': {'hits': [{'_id': name, '_score': score, '_source': {'metadata': metadata}}
                                     for score, name, metadata in documents]}}

        monkeypatch.setattr(query, 'initialize_opensearch', lambda: SimpleNamespace(search=search))
        return [hit['_id'] for hit in query.get_documents('slides', [0.1])]

    return get_documents


def test_search_excludes_unverified_and_withdrawn_drive_generations(split_s3_store, drive_query):
    store = split_s3_store
    record = Record('google_drive/deck', 'https://drive.google.com/open?id=deck', 'google_drive', [], 'a' * 64,
                    drive_visibility='public')
    store.put(record, [('.pdf', store.stage([b'%PDF']))])
    current = object_metadata(record, store.object_key(record.files[0]))
    retired = {**current, 'scraper-file-id': 'retired'}
    unverified = {key: value for key, value in current.items() if key != 'scraper-visibility'}
    documents = [(4, 'retired', retired), (3, 'legacy', {'url': unverified}),
                 (2, 'public', current), (1, 'manual', {}), (0.5, 'collector', {'source-url': record.source_url})]

    assert drive_query(documents) == ['public', 'manual', 'collector']

    store.put_record(replace(record, drive_visibility='restricted', is_subscriber_content=True), expected=record)

    assert drive_query(documents) == ['manual', 'collector']


def test_incomplete_split_video_keeps_searchable_generation_until_access_is_withdrawn(split_s3_store, drive_query):
    store = split_s3_store
    record = Record('google_drive/deck', 'https://drive.google.com/file/d/deck/view', 'google_drive', [], 'a' * 64,
                    title='Talk', parent_folder_name='Conference', drive_visibility='public')
    store.put(record, [('.mp4', store.stage([b'video']))])
    original = store.object_key(record.files[0])
    parent_id = file_id(original)
    passages = []
    for number in (1, 2):
        key = f'{original[:-4]}_chunk_{number:03d}.mp4'
        metadata = {**object_metadata(record, key), 'scraper-parent-file-id': parent_id}
        store.client.put_object(Bucket=store.bucket, Key=key, Body=b'part', Metadata=metadata)
        passages.append((number, str(number), metadata))
    for key in (original, f'{original[:-4]}_chunk_001.mp4'):
        store.client.delete_object(Bucket=store.bucket, Key=key)

    assert set(drive_query(passages)) == {'1', '2'}
    with pytest.raises(downloader.DownloadError, match='Restore the original video'):
        store.put_record(replace(record, parent_folder_name='Renamed conference'), expected=record)

    unchanged = store.get(record.key)
    assert unchanged.etag == record.etag
    assert unchanged.parent_folder_name == 'Conference'
    assert set(drive_query(passages)) == {'1', '2'}

    settings = downloader.Config.from_env({'I2CC_REQUIRE_PUBLIC_DRIVE': 'true'})
    with downloader.Context(store, drive=FakeDrive(), config=settings) as ctx:
        assert downloader.ingest(record.source_url, ctx).reason == 'access_denied'
    assert store.get(record.key).files == []
    assert drive_query(passages) == []


@pytest.mark.parametrize('provider', ['api', 'embedded'])
@pytest.mark.parametrize('omission', ['files', 'subfolder', 'legacy_subfolder', 'legacy_unreadable_sibling'])
def test_missing_drive_folder_entries_are_rechecked_before_chat_retrieval(split_s3_store, drive_query, monkeypatch,
                                                                          provider, omission):
    store = split_s3_store
    drive = FakeDrive()
    drive.public.update({'root', 'sub', 'doc', 'pdf', 'deck'})
    children = ({'root': ['sub'], 'sub': ['doc', 'pdf', 'deck']} if omission == 'files'
                else {'root': ['sub', 'deck'], 'sub': ['doc', 'pdf']})

    def list_folder(folder):
        if folder == 'pending':
            raise DriveAPIError(400, 'Folder listing unavailable')
        return [drive.files[file_id] for file_id in children[folder]]

    monkeypatch.setattr(drive, 'list_folder', list_folder)
    settings = downloader.Config.from_env({'I2CC_REQUIRE_PUBLIC_DRIVE': 'true'})
    monkeypatch.setattr(handlers, '_setup', lambda: (store, settings))
    if provider == 'api':
        monkeypatch.setattr(handlers, '_drive_client', lambda: drive)
    else:
        monkeypatch.setattr(handlers, '_drive_client', lambda: None)

        def fetch_public(_session, url, **kwargs):
            parsed = urlparse(url)
            file_id = parse_qs(parsed.query)['id'][0]
            response = requests.Response()
            response.url = url
            response.status_code = 200 if file_id in drive.public else 403
            if file_id == 'pending':
                response.status_code = 400
            response._content_consumed = True
            if parsed.path == '/embeddedfolderview':
                links = []
                for child in children[file_id]:
                    if child == 'form':
                        href = 'https://docs.google.com/forms/d/form/edit'
                    else:
                        path = f'drive/folders/{child}' if child in children else f'file/d/{child}/view'
                        href = f'https://drive.google.com/{path}'
                    links.append(f'<div class="flip-entry"><a href="{href}">{child}</a></div>')
                response._content = f'<html><title>{file_id}</title><body>{"".join(links)}</body></html>'.encode()
            else:
                response.headers.update({'content-type': 'application/pdf',
                                         'content-disposition': f'attachment; filename="{file_id}.pdf"'})
                response._content = f'%PDF {file_id}'.encode()
            return response

        monkeypatch.setattr(requests.Session, 'get', fetch_public)
    context = SimpleNamespace(get_remaining_time_in_millis=lambda: 900_000)

    def run(run_id):
        crawled = handlers.crawl({'input': {'url': ROOT_URL}, 'run_id': run_id}, context)
        planned = handlers.plan(crawled, context)
        for item in read_json(store.client, planned['bucket'], planned['items_key']):
            handlers.ingest({'run_id': run_id, 'url': planned['url'], 'item': item}, context)
        return planned

    assert run('initial')['items'] == 3
    published = {key: store.get(f'google_drive/{key}') for key in ('doc', 'pdf', 'deck')}
    hits = [(score, key, store.client.head_object(Bucket=store.bucket, Key=store.object_key(
        record.files[0]))['Metadata']) for score, (key, record) in enumerate(published.items(), 1)]
    assert set(drive_query(hits)) == set(published)

    if omission.startswith('legacy_'):
        for key in ('doc', 'pdf'):
            record = published[key]
            metadata = json.loads(record.to_json())
            metadata.pop('drive_folder_edges', None)
            metadata['drive_folder_ids'].reverse()
            store.client.put_object(Bucket=store.metadata_bucket, Key=store._record_key(record.key),
                                    Body=json.dumps(metadata))
    if omission == 'files':
        children['sub'] = ['deck'] if provider == 'api' else ['form']
    else:
        children['root'] = ['deck']
    if omission == 'legacy_unreadable_sibling':
        children['root'].append('pending')
        children['pending'] = []
        drive.files['pending'] = {'id': 'pending', 'name': 'Pending folder', 'mimeType': FOLDER}
        drive.public.add('pending')
    drive.public.remove('doc')
    planned = run('second')

    if omission == 'legacy_unreadable_sibling':
        report = read_json(store.client, planned['bucket'], handlers._run_key(store, 'second', 'plan.json'))
        assert [failure['url'] for failure in report['failures']] == ['https://drive.google.com/drive/folders/pending']
    assert set(drive_query(hits)) == {'pdf', 'deck'}
    assert planned['items'] == 3
    assert planned['failures'] == int(omission == 'legacy_unreadable_sibling')
    withdrawn = store.get(published['doc'].key)
    assert withdrawn.drive_visibility == 'restricted' and withdrawn.files == []
    retained = store.get(published['pdf'].key)
    assert retained.drive_visibility == 'public' and retained.files == published['pdf'].files
    if omission == 'subfolder':
        assert retained.drive_folder_edges == [('root', 'sub')]

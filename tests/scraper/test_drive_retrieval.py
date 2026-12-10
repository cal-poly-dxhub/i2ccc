import importlib.util
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

from i2cc_scraper.aws.s3store import object_metadata
from i2cc_scraper.store import Record


def test_search_excludes_unverified_and_withdrawn_drive_generations(split_s3_store, monkeypatch):
    backend = Path(__file__).resolve().parents[2] / 'src' / 'backend'
    monkeypatch.syspath_prepend(str(backend))
    spec = importlib.util.spec_from_file_location('chat_query_under_test', backend / 'opensearch_query.py')
    query = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(query)

    store = split_s3_store
    monkeypatch.setenv('SCRAPER_METADATA_BUCKET', store.metadata_bucket)
    monkeypatch.setenv('SCRAPER_PREFIX', store.prefix)
    record = Record('google_drive/deck', 'https://drive.google.com/open?id=deck', 'google_drive', [], 'a' * 64,
                    drive_visibility='public')
    store.put(record, [('.pdf', store.stage([b'%PDF']))])
    current = object_metadata(record, store.object_key(record.files[0]))
    retired = {**current, 'scraper-file-id': 'retired'}
    unverified = {key: value for key, value in current.items() if key != 'scraper-visibility'}
    documents = [(4, 'retired', retired), (3, 'legacy', {'url': unverified}),
                 (2, 'public', current), (1, 'manual', {}), (0.5, 'collector', {'source-url': record.source_url})]

    def search(**kwargs):
        return {'hits': {'hits': [{'_id': name, '_score': score, '_source': {'metadata': metadata}}
                                 for score, name, metadata in documents]}}

    monkeypatch.setattr(query, 'initialize_opensearch', lambda: SimpleNamespace(search=search))
    assert [hit['_id'] for hit in query.get_documents('slides', [0.1])] == ['public', 'manual', 'collector']

    store.put_record(replace(record, drive_visibility='restricted', is_subscriber_content=True), expected=record)

    assert [hit['_id'] for hit in query.get_documents('slides', [0.1])] == ['manual', 'collector']

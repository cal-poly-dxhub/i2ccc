import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import boto3
import pytest
from botocore.exceptions import ClientError

from i2cc_scraper.store import Record

INGEST = Path(__file__).resolve().parents[2] / 'src' / 'ingest'
EXECUTION = 'arn:aws:states:us-east-1:123456789012:execution:ingest:run'
ROOT = 'https://example.org/document'
ARTIFACTS_BUCKET = 'ingestion-artifacts'


@pytest.fixture
def routing(aws_backend, split_s3_store, documents, monkeypatch):
    store = split_s3_store
    resource = boto3.resource('dynamodb')
    for name, keys in (('processed', ['s3_uri']), ('status', ['pk', 'sk']), ('locks', ['PK'])):
        resource.create_table(
            TableName=name, BillingMode='PAY_PER_REQUEST',
            KeySchema=[{'AttributeName': attr, 'KeyType': kind} for attr, kind in zip(keys, ('HASH', 'RANGE'))],
            AttributeDefinitions=[{'AttributeName': attr, 'AttributeType': 'S'} for attr in keys],
        )
    resource.Table('locks').put_item(Item={'PK': 'ingest-lock', 'execution_arn': EXECUTION})
    aws_backend.s3.create_bucket(Bucket=ARTIFACTS_BUCKET)
    for name, value in {
        'PROCESSED_FILES_TABLE': 'processed', 'INGESTION_STATUS_TABLE': 'status', 'LOCK_TABLE': 'locks',
        'DOCUMENTS_TABLE': documents.table.name, 'DEFAULT_BUCKET': store.bucket, 'SCRAPER_PREFIX': store.prefix,
        'SCRAPER_METADATA_BUCKET': store.metadata_bucket, 'INGEST_MANIFEST_BUCKET': ARTIFACTS_BUCKET,
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.syspath_prepend(str(INGEST))
    spec = importlib.util.spec_from_file_location('routing_under_test', INGEST / 'routing' / 'routing_lambda.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def route(routing):
    context = SimpleNamespace(aws_request_id='request', get_remaining_time_in_millis=lambda: 300_000)
    return routing.lambda_handler({'input': {}, 'execution': EXECUTION}, context)


def test_large_ingestion_routes_every_page_through_an_s3_manifest(routing, split_s3_store):
    store = split_s3_store
    expected = [f'files-to-process/{index:04d}-{"conference-material-" * 7}.pdf' for index in range(1001)]
    for key in expected:
        store.client.put_object(Bucket=store.bucket, Key=key, Body=b'%PDF')

    result = route(routing)

    assert len(json.dumps(result).encode()) < 262_144
    assert result['count'] == len(expected)
    with store.client.get_object(Bucket=ARTIFACTS_BUCKET, Key=result['manifest_key'])['Body'] as body:
        items = json.load(body)
    assert [item['key'] for item in items] == expected


@pytest.mark.parametrize(('missing', 'expected'), [(False, 'completed'), (True, 'failed')])
def test_root_ingestion_finishes_even_when_no_files_need_work(routing, split_s3_store, documents, missing, expected):
    store = split_s3_store
    record = Record('files/doc', ROOT, 'file', [], 'a' * 64)
    details = {'item_url': ROOT, 'list_key': 'ROOT', 'item_status': 'crawl_complete',
               'store_key': record.key, 'content_sha256': record.content_sha256, 'ingestion_content_revision': 'r1'}
    if missing:
        details.update(ingestion_status='completed', ingestion_display_revision='r1')
    else:
        store.put(record, [('.pdf', store.stage([b'%PDF']))])
        head = store.client.head_object(Bucket=store.bucket, Key=store.object_key(record.files[0]))
        routing.processed_files_table.put_item(Item={
            's3_uri': store.uri(record.files[0]), 'processor': 'pdf_processor', 'etag': head['ETag'],
        })
    documents.table.put_item(Item=details)

    route(routing)
    route(routing)

    assert documents.get(ROOT)['ingestion_status'] == expected
    assert len(list(routing.IngestionStatus().entries('completions', 'EVENT#'))) == int(not missing)


def test_manifest_lookup_distinguishes_access_denial_from_a_missing_key(routing, split_s3_store, monkeypatch):
    store = split_s3_store
    prefix = store.prefix + 'files/'
    present = prefix + 'present.metadata.json'
    store.client.put_object(Bucket=store.metadata_bucket, Key=present, Body=b'{}')

    def denied(**kwargs):
        raise ClientError({'Error': {'Code': 'AccessDenied'}}, 'GetObject')

    monkeypatch.setattr(store.client, 'get_object', denied)

    assert routing.read_manifest(store.client, store.metadata_bucket, prefix + 'missing.metadata.json') is None
    with pytest.raises(ClientError, match='AccessDenied'):
        routing.read_manifest(store.client, store.metadata_bucket, present)

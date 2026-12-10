import importlib.util
import json
import sys
from dataclasses import replace
from pathlib import Path
from time import time
from types import SimpleNamespace

import boto3
import pytest
from botocore.exceptions import ClientError

from i2cc_scraper.aws.deletion_gate import identity_ids, item_id
from i2cc_scraper.aws.s3store import object_metadata
from i2cc_scraper.store import Record

INGEST = Path(__file__).resolve().parents[2] / 'src' / 'ingest'
EXECUTION = 'arn:aws:states:us-east-1:123456789012:execution:ingest:run'
ROOT = 'https://example.org/document'
ARTIFACTS_BUCKET = 'ingestion-artifacts'


def load_ingest_module(path):
    module_path = INGEST / path
    spec = importlib.util.spec_from_file_location(module_path.stem + '_under_test', module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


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
    return load_ingest_module('routing/routing_lambda.py')


def route(routing, **request):
    context = SimpleNamespace(aws_request_id='request', get_remaining_time_in_millis=lambda: 300_000)
    return routing.lambda_handler({'input': request, 'execution': EXECUTION}, context)


def routed_files(store, result):
    with store.client.get_object(Bucket=ARTIFACTS_BUCKET, Key=result['manifest_key'])['Body'] as body:
        return json.load(body)


def routed_keys(store, result):
    return [item['key'] for item in routed_files(store, result)]


def test_large_ingestion_routes_every_page_through_an_s3_manifest(routing, split_s3_store):
    store = split_s3_store
    expected = [f'files-to-process/{index:04d}-{"conference-material-" * 7}.pdf' for index in range(1001)]
    for key in expected:
        store.client.put_object(Bucket=store.bucket, Key=key, Body=b'%PDF')

    result = route(routing)

    assert len(json.dumps(result).encode()) < 262_144
    assert result['count'] == len(expected)
    assert routed_keys(store, result) == expected


def test_prefix_only_ingestion_uses_the_requested_prefix(routing, split_s3_store):
    store = split_s3_store
    selected = 'files-to-process/selected/document.pdf'
    outside = 'files-to-process/another/document.pdf'
    for key in (selected, outside):
        store.client.put_object(Bucket=store.bucket, Key=key, Body=b'%PDF')

    result = route(routing, Prefix='files-to-process/selected/')

    assert routed_keys(store, result) == [selected]


@pytest.fixture
def rebuild_cutover(monkeypatch):
    monkeypatch.syspath_prepend(str(INGEST.parents[1] / 'ingest_utils'))
    import os_index_creator as creator

    index = 'previous-rebuild-' + 'a' * 32
    config = {'opensearch_index_name': index, 'deployed_search_index': index,
              'aws_region': 'us-east-1', 'step_function_arn': 'pipeline', 'ingest_run_table': 'runs'}
    run = {'search_index': index}
    execution = {'stateMachineArn': 'pipeline', 'status': 'SUCCEEDED', 'input': '{}'}
    session = SimpleNamespace(
        client=lambda _: SimpleNamespace(describe_execution=lambda **_: execution),
        resource=lambda _: SimpleNamespace(Table=lambda _: SimpleNamespace(get_item=lambda **_: {'Item': run})),
    )
    indexes = {'previous': {}, index: {creator.GENERATION_FIELD: index, creator.PREVIOUS_FIELD: 'previous'}}
    search = SimpleNamespace(indices=SimpleNamespace(
        get_mapping=lambda index: {index: {'mappings': {'_meta': indexes[index]}}},
        exists=lambda index: index in indexes,
        delete=lambda index: indexes.pop(index),
        put_mapping=lambda index, body: indexes[index].update(body['_meta']),
    ))
    monkeypatch.setattr(creator, 'load_config', lambda **_: config)
    monkeypatch.setattr(creator, 'search_client', lambda _: search)
    monkeypatch.setattr(creator.boto3, 'Session', lambda **_: session)
    monkeypatch.setattr(sys, 'argv', ['os_index_creator.py', '--complete-rebuild', 'previous', EXECUTION])

    def complete(result, *, failed=0):
        run.update(total=result['count'], completed=result['count'] - failed, failed=failed,
                   source_coverage=json.dumps(result.get('source_coverage')))
        creator.main()

    return SimpleNamespace(complete=complete, indexes=indexes, current=index, marker=creator.COMPLETED_FIELD)


def test_rebuild_keeps_the_old_index_when_routing_cannot_read_a_source(
    routing, split_s3_store, documents, rebuild_cutover,
):
    store = split_s3_store
    documents.table.put_item(Item={
        'item_url': ROOT, 'list_key': 'ROOT', 'item_status': 'crawl_complete',
        'store_key': 'files/missing', 'content_sha256': 'a' * 64,
    })
    readable_pdf = 'files-to-process/paper.pdf'
    store.client.put_object(Bucket=store.bucket, Key=readable_pdf, Body=b'%PDF')
    result = route(routing)
    assert routed_keys(store, result) == [readable_pdf]
    assert documents.get(ROOT)['ingestion_status'] == 'failed'

    with pytest.raises(RuntimeError, match='source inventory'):
        rebuild_cutover.complete(result)

    assert 'previous' in rebuild_cutover.indexes
    assert rebuild_cutover.marker not in rebuild_cutover.indexes[rebuild_cutover.current]


def test_rebuild_keeps_the_old_index_when_a_pdf_passage_cannot_be_prepared(
    routing, split_s3_store, documents, rebuild_cutover, monkeypatch,
):
    store = split_s3_store
    record = Record('files/paper', ROOT, 'file', [], 'a' * 64)
    store.put(record, [('.pdf', store.stage([b'%PDF']))])
    documents.table.put_item(Item={
        'item_url': ROOT, 'list_key': 'ROOT', 'item_status': 'crawl_complete',
        'store_key': record.key, 'content_sha256': record.content_sha256,
    })
    result = route(routing)
    message, = routed_files(store, result)

    boto3.resource('dynamodb').create_table(
        TableName='index-writes', BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'source_key', 'KeyType': 'HASH'},
                   {'AttributeName': 'write_id', 'KeyType': 'RANGE'}],
        AttributeDefinitions=[{'AttributeName': name, 'AttributeType': 'S'} for name in ('source_key', 'write_id')],
    )
    monkeypatch.setenv('INDEX_WRITES_TABLE', 'index-writes')
    monkeypatch.setenv('INDEX_NAME', rebuild_cutover.current)
    monkeypatch.setenv('SCRAPER_CONTENT_BUCKET', store.bucket)
    opensearch_utils = load_ingest_module('shared_utils/opensearch_utils.py')
    ingest_helpers = load_ingest_module('shared_utils/ingest_helpers.py')

    passages = [' '.join([word] * 110) for word in ('first', 'second')]
    page = SimpleNamespace(tables=[], get_text=lambda **_: '\n'.join(passages))
    fail_embedding = True
    indexed = []

    def embed(passage):
        if fail_embedding and passage == passages[1]:
            raise TimeoutError('Embedding timed out')
        return [0.2]

    def bulk(*, body):
        items = []
        for document in body[1::2]:
            indexed.append(document['passage'])
            items.append({'index': {'status': 201, '_id': str(len(indexed))}})
        return {'items': items}

    monkeypatch.setattr(opensearch_utils, 'initialize_opensearch', lambda **_: SimpleNamespace(bulk=bulk))
    for name, module in {
        'aws_utils': SimpleNamespace(extract_textract_data=lambda *_: (SimpleNamespace(pages=[page]), '')),
        'ingest_helpers': ingest_helpers,
        'langchain_aws': SimpleNamespace(BedrockEmbeddings=lambda **_: SimpleNamespace(embed_query=embed)),
        'opensearch_utils': opensearch_utils,
        'table_tools': SimpleNamespace(extract_table_content=lambda passage: (passage, '', ''),
                                       get_table_base64_from_pdf=None),
        'textractor.data.text_linearization_config': SimpleNamespace(TextLinearizationConfig=lambda **_: None),
    }.items():
        monkeypatch.setitem(sys.modules, name, module)
    pdf = load_ingest_module('pdf/main.py')

    context = SimpleNamespace(get_remaining_time_in_millis=lambda: 300_000)
    failure = pdf.lambda_handler(message, context)
    with pytest.raises(RuntimeError, match='every routed file'):
        rebuild_cutover.complete(result, failed=int(failure['statusCode'] != 200))
    assert 'previous' in rebuild_cutover.indexes
    assert failure['statusCode'] == 500
    assert pdf.processed_files_table.get_item(Key={'s3_uri': message['s3_uri']}).get('Item') is None
    assert indexed == []

    fail_embedding = False
    success = pdf.lambda_handler(message, context)
    assert success['statusCode'] == 200
    assert indexed == passages
    assert pdf.is_file_processed(pdf.processed_files_table, message['s3_uri'], message['etag'])

    rebuild_cutover.complete(result)
    assert 'previous' not in rebuild_cutover.indexes


@pytest.mark.parametrize(('parts', 'restore_original', 'covered'), [
    ([(2, None)], False, False),
    ([(1, None)], False, False),
    ([(1, '2'), (3, '2')], False, False),
    ([(1, '2'), (2, None)], False, False),
    ([(1, '2'), (2, '2')], False, True),
    ([(2, None)], True, True),
], ids=['missing-first', 'unknown-tail', 'gap', 'inconsistent-counts', 'complete', 'restored-original'])
def test_rebuild_requires_the_complete_video_publication(
    routing, split_s3_store, documents, rebuild_cutover, parts, restore_original, covered,
):
    store = split_s3_store
    record = Record('youtube/talk', ROOT, 'youtube', [], 'a' * 64, title='Talk')
    store.put(record, [('.mp4', store.stage([b'video']))])
    documents.table.put_item(Item={
        'item_url': ROOT, 'list_key': 'ROOT', 'item_status': 'crawl_complete',
        'store_key': record.key, 'content_sha256': record.content_sha256,
    })
    original = store.object_key(record.files[0])
    store.client.delete_object(Bucket=store.bucket, Key=original)
    part_keys = []
    for number, count in parts:
        key = f'{original[:-4]}_chunk_{number:03d}.mp4'
        metadata = {**object_metadata(record, key), 'scraper-parent-file-id': routing.file_id(original)}
        if count is not None:
            metadata['scraper-parent-parts'] = count
        store.client.put_object(Bucket=store.bucket, Key=key, Body=b'part', Metadata=metadata)
        part_keys.append(key)
    if restore_original:
        store.client.put_object(Bucket=store.bucket, Key=original, Body=b'video', Metadata=object_metadata(record, original))

    result = route(routing)
    assert routed_keys(store, result) == ([original] if restore_original else part_keys)
    if covered:
        rebuild_cutover.complete(result)
        assert 'previous' not in rebuild_cutover.indexes
        assert rebuild_cutover.indexes[rebuild_cutover.current][rebuild_cutover.marker] == rebuild_cutover.current
    else:
        with pytest.raises(RuntimeError, match='source inventory'):
            rebuild_cutover.complete(result)
        assert 'previous' in rebuild_cutover.indexes
        assert rebuild_cutover.marker not in rebuild_cutover.indexes[rebuild_cutover.current]


@pytest.mark.parametrize('is_root', [True, False], ids=['root', 'child'])
@pytest.mark.parametrize(('state', 'lease', 'recovery', 'active'), [
    ('queued', -60, None, False),
    ('deleting', -120, -60, False),
    ('queued', 60, None, True),
    ('deleting', -60, 60, True),
], ids=['expired-queue', 'expired-recovery', 'live-queue', 'live-recovery'])
def test_ingestion_respects_deletion_lease_and_recovery_deadlines(
    routing, split_s3_store, documents, is_root, state, lease, recovery, active,
):
    store = split_s3_store
    now = int(time())
    url = ROOT if is_root else ROOT + '/child'
    record = Record('files/doc', url, 'file', [], 'a' * 64)
    store.put(record, [('.pdf', store.stage([b'%PDF']))])
    root = {'item_url': ROOT, 'list_key': 'ROOT', 'item_status': 'crawl_complete'}
    item = root if is_root else {'item_url': url, 'root_url': ROOT, 'item_status': 'crawl_complete'}
    item.update(store_key=record.key, content_sha256=record.content_sha256,
                delete_status=state, delete_deadline=now + lease)
    if recovery is not None:
        item['delete_recovery_until'] = now + recovery
    documents.table.put_item(Item=root)
    if not is_root:
        documents.table.put_item(Item=item)

    result = route(routing)

    assert routed_keys(store, result) == ([] if active else [store.object_key(record.files[0])])
    assert documents.get(ROOT).get('ingestion_status') == (
        (None if is_root else 'failed') if active else 'in_progress'
    )


def test_routes_published_legacy_and_manual_files_without_unpublished_objects(routing, split_s3_store, documents):
    store = split_s3_store
    record = Record('files/doc', ROOT, 'file', ['files/doc/aaaaaaaaaaaa/current.pdf'], 'a' * 64)
    store.client.put_object(Bucket=store.metadata_bucket, Key=store.prefix + record.key + '.metadata.json',
                            Body=record.to_json())
    documents.table.put_item(Item={
        'item_url': ROOT, 'list_key': 'ROOT', 'item_status': 'crawl_complete',
        'store_key': record.key, 'content_sha256': record.content_sha256,
    })
    current = store.object_key(record.files[0])
    retired = store.object_key('files/doc/bbbbbbbbbbbb/retired.pdf')
    unpublished = store.object_key(f'files/unregistered/aaaaaaaaaaaa-{"1" * 32}/unpublished.pdf')
    for key in (current, retired, unpublished):
        store.client.put_object(Bucket=store.bucket, Key=key, Body=b'%PDF', Metadata=object_metadata(record, key))
    manual = 'legacy-collector/archive.pdf'
    for key in (manual, store.prefix + '.staging/staged.pdf'):
        store.client.put_object(Bucket=store.bucket, Key=key, Body=b'%PDF')

    result = route(routing)

    assert sorted(routed_keys(store, result)) == sorted([current, manual])


def test_drive_revocation_blocks_routing_and_a_previously_queued_writer(routing, split_s3_store, documents, monkeypatch):
    from src.ingest.writer_gate import writer

    store = split_s3_store
    monkeypatch.setenv('SCRAPER_CONTENT_BUCKET', store.bucket)
    record = Record('google_drive/doc', ROOT, 'google_drive', [], 'a' * 64, drive_visibility='public')
    store.put(record, [('.pdf', store.stage([b'%PDF']))])
    documents.table.put_item(Item={
        'item_url': ROOT, 'list_key': 'ROOT', 'item_status': 'crawl_complete',
        'store_key': record.key, 'content_sha256': record.content_sha256,
    })
    name = record.files[0]
    key = store.object_key(name)
    etag = store.client.head_object(Bucket=store.bucket, Key=key)['ETag']
    assert routed_keys(store, route(routing)) == [key]
    with writer(60, store.uri(name), etag):
        pass

    store.put_record(replace(record, drive_visibility='restricted', is_subscriber_content=True), expected=record)

    with pytest.raises(RuntimeError, match='Public access'):
        with writer(60, store.uri(name), etag):
            pytest.fail('An older Drive publication is still admitted')
    result = route(routing)
    assert routed_keys(store, result) == []
    assert result['source_coverage'] == {
        'complete': True, 'expected': 1, 'covered': 0, 'failed': 0, 'excluded': {'restricted_drive': 1},
    }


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


@pytest.mark.parametrize(('deletion', 'blocked_roots'), [
    ('ancestor-subtree', {ROOT}), ('ancestor-item', set()), ('shared-storage', {ROOT, 'https://example.org/alias'}),
])
def test_cached_aliases_use_their_individual_ancestry_and_shared_storage_route(
    routing, split_s3_store, documents, deletion, blocked_roots,
):
    store = split_s3_store
    parent = ROOT + '/section'
    child = parent + '/paper.pdf'
    alias = 'https://example.org/alias'
    record = Record('files/paper', alias, 'file', [], 'a' * 64)
    store.put(record, [('.pdf', store.stage([b'%PDF']))])
    publication = {'store_key': record.key, 'content_sha256': record.content_sha256}
    for row in (
        {'item_url': ROOT, 'list_key': 'ROOT', 'item_status': 'crawl_complete',
         'ingestion_status': 'completed', 'ingestion_content_revision': 'r1', 'ingestion_display_revision': 'r1'},
        {'item_url': parent, 'root_url': ROOT, 'parent_url': ROOT, 'item_status': 'crawl_success'},
        {'item_url': child, 'root_url': ROOT, 'parent_url': parent, 'item_status': 'crawl_success', **publication},
        {'item_url': alias, 'list_key': 'ROOT', 'item_status': 'crawl_complete', **publication},
    ):
        documents.table.put_item(Item=row)
    etag = store.client.head_object(Bucket=store.bucket, Key=store.object_key(record.files[0]))['ETag']
    routing.processed_files_table.put_item(Item={
        's3_uri': store.uri(record.files[0]), 'processor': 'pdf_processor', 'etag': etag,
    })

    locks = boto3.resource('dynamodb').Table('locks')
    now = int(time())
    target = item_id('https://example.org/deleting-alias' if deletion == 'shared-storage' else parent)
    lease = {'PK': target, 'delete_owner': 'worker', 'delete_turn': 'deletion', 'delete_until': now + 60}
    if deletion == 'ancestor-subtree':
        lease['branch_delete'] = True
    locks.put_item(Item=lease)
    if deletion == 'shared-storage':
        identity, = identity_ids(store_keys=(record.key,))
        locks.put_item(Item={'PK': identity, 'route_version': 'v1', 'lease_key': target,
                             'lease_turn': 'deletion', 'expires_at': now + 120})

    result = route(routing)

    assert result['count'] == 0
    assert result['source_coverage'] == {
        'complete': True, 'expected': 2, 'covered': 2 - len(blocked_roots),
        'failed': len(blocked_roots), 'excluded': {},
    }
    for url in (ROOT, alias):
        assert documents.get(url)['ingestion_status'] == ('failed' if url in blocked_roots else 'completed')
    completed = [item['url'] for item in routing.IngestionStatus().entries('completions', 'EVENT#')]
    assert completed == ([] if alias in blocked_roots else [alias])


@pytest.mark.parametrize('change', ['root-revision', 'root-removal', 'child-reservation'])
def test_cached_coverage_requires_the_current_root_and_child_state(
    routing, split_s3_store, documents, monkeypatch, change,
):
    store = split_s3_store
    child = ROOT + '/paper.pdf'
    record = Record('files/paper', child, 'file', [], 'a' * 64)
    store.put(record, [('.pdf', store.stage([b'%PDF']))])
    documents.table.put_item(Item={'item_url': ROOT, 'list_key': 'ROOT', 'item_status': 'crawl_complete',
                                  'ingestion_status': 'completed', 'ingestion_content_revision': 'r1',
                                  'ingestion_display_revision': 'r1'})
    documents.table.put_item(Item={'item_url': child, 'root_url': ROOT, 'item_status': 'crawl_success',
                                  'store_key': record.key, 'content_sha256': record.content_sha256})
    etag = store.client.head_object(Bucket=store.bucket, Key=store.object_key(record.files[0]))['ETag']
    routing.processed_files_table.put_item(Item={
        's3_uri': store.uri(record.files[0]), 'processor': 'pdf_processor', 'etag': etag,
    })
    admit = routing.admitted_transaction

    def admit_during_change(*args):
        if change == 'child-reservation':
            documents.table.update_item(Key={'item_url': child},
                                        UpdateExpression='SET delete_status = :status, delete_deadline = :deadline',
                                        ExpressionAttributeValues={':status': 'queued', ':deadline': int(time()) + 60})
        admit(*args)
        if change == 'root-revision':
            documents.table.update_item(Key={'item_url': ROOT}, UpdateExpression='SET ingestion_content_revision = :rev',
                                        ExpressionAttributeValues={':rev': 'r2'})
        if change == 'root-removal':
            documents.table.delete_item(Key={'item_url': ROOT})

    monkeypatch.setattr(routing, 'admitted_transaction', admit_during_change)

    result = route(routing)

    assert result['count'] == 0
    assert result['source_coverage'] == {'complete': True, 'expected': 1, 'covered': 0, 'failed': 1, 'excluded': {}}
    if change == 'child-reservation':
        assert documents.get(ROOT)['ingestion_error'] == 'Documents are still being crawled or deleted.'
    assert not list(routing.IngestionStatus().entries('completions', 'EVENT#'))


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

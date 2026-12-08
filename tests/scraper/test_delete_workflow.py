import importlib.util
import json
import time
from functools import partial
from pathlib import Path
from types import SimpleNamespace

import pytest

from i2cc_scraper.aws import delete_worker, handlers
from i2cc_scraper.aws.delete_worker import DeleteWorker, EMPTY_SEARCH_MESSAGE, VERIFIED_EMPTY_MESSAGE
from i2cc_scraper.aws.deletion import delete_document
from i2cc_scraper.aws.invalidate import IngestInvalidator
from i2cc_scraper.aws.s3store import file_id
from i2cc_scraper.aws.writer_gate import scraper_run_finished, scraper_writer
from i2cc_scraper.downloader.commit import store_keys_for_url
from i2cc_scraper.downloader.errors import TransientError
from i2cc_scraper.store import Record
from test_deletion import Search


ROOT = 'https://internet2.edu/source'
CHILD = ROOT + '/child'
GRANDCHILD = CHILD + '/leaf'
CTX = SimpleNamespace(aws_request_id='worker-1', get_remaining_time_in_millis=lambda: 900_000)


class EmptySearch:
    def field_caps(self, **kwargs):
        return {'fields': {}}

    def search(self, **kwargs):
        return {'hits': {'hits': []}}


@pytest.fixture
def workflow(aws_backend, documents, split_s3_store, monkeypatch):
    ddb = aws_backend.dynamodb
    tables = {'DELETIONS_TABLE': ('deletions', 'operation_id'), 'LOCK_TABLE': ('locks', 'PK'),
              'PROCESSED_FILES_TABLE': ('processed', 's3_uri')}
    for env, (table, key) in tables.items():
        ddb.create_table(TableName=table, BillingMode='PAY_PER_REQUEST',
                         KeySchema=[{'AttributeName': key, 'KeyType': 'HASH'}],
                         AttributeDefinitions=[{'AttributeName': key, 'AttributeType': 'S'}])
        monkeypatch.setenv(env, table)
    for key, value in {'DOCUMENTS_TABLE': documents.table.name, 'RUN_TABLE': 'runs',
                       'ROOT_QUERY_GSI_NAME': 'query_all_roots', 'STATE_MACHINE_ARN': 'ingest-machine',
                       'SCRAPER_MACHINE_ARN': 'scraper-machine'}.items():
        monkeypatch.setenv(key, value)
    path = Path(__file__).resolve().parents[2] / 'src' / 'admin_api' / 'handler.py'
    spec = importlib.util.spec_from_file_location('test_delete_api_handler', path)
    api = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(api)

    def request(method, path, *, body=None, params=None):
        result = api.lambda_handler({
            'httpMethod': method, 'path': path, 'headers': {'Content-Type': 'application/json'},
            'requestContext': {'stage': 'prod', 'authorizer': {'claims': {'sub': 'admin'}}},
            'body': json.dumps(body) if body is not None else None,
            'queryStringParameters': params,
            'isBase64Encoded': False,
        }, None)
        return result['statusCode'], json.loads(result['body'])

    documents.claim_root(ROOT, 'crawl')
    progress = documents.reporter(ROOT, 'crawl')
    progress.discovered(CHILD, 'page', parent=ROOT, depth=1)
    progress.discovered(GRANDCHILD, 'page', parent=CHILD, depth=2)
    progress.content(CHILD, 'skipped')
    progress.content(GRANDCHILD, 'skipped')
    documents.finish(ROOT, 'crawl')

    invalidator = IngestInvalidator('processed', EmptySearch(), 'index', dynamodb=ddb)
    now = time.time()

    def clock():
        return now

    def sleep(seconds):
        nonlocal now
        now += seconds

    worker = DeleteWorker(ddb, documents=documents.table.name, operations='deletions', locks='locks',
                          store=split_s3_store, invalidator=invalidator, clock=clock, monotonic=clock)
    monkeypatch.setattr(delete_worker, 'delete_document', partial(delete_document, sleep=sleep))
    return worker, documents, ddb, request


def status(request, operation_id):
    return request('GET', '/sources/delete/status', params={'operation_id': operation_id})[1]


def submit(request, url, **fields):
    code, response = request('POST', '/sources/delete', body={'url': url, **fields})
    assert code == 202, response
    return response['operation_id']


def test_nested_document_deletion_keeps_descendants_and_checks_root_from_base_table(workflow, monkeypatch):
    worker, documents, ddb, request = workflow

    def no_child_index(**kwargs):
        pytest.fail('root eligibility must use base-table rows even if the child index is empty')

    monkeypatch.setattr(ddb, 'query', no_child_index)
    root_job = submit(request, ROOT)
    worker.run(root_job, CTX)
    assert status(request, root_job)['status'] == 'delete_failed'
    assert 'before deleting its root' in status(request, root_job)['message']

    child_job = submit(request, CHILD, root_url=ROOT, crawl_ts=documents.get(CHILD)['crawl_ts'])
    assert submit(request, CHILD, root_url=ROOT) == child_job
    assert status(request, child_job)['status'] == 'queued'
    worker.run(child_job, CTX)
    worker.run(child_job, CTX)  # duplicate stream delivery cannot repeat a finished operation
    assert status(request, child_job)['status'] == 'deleted'
    assert documents.get(CHILD) is None and documents.get(GRANDCHILD)['root_url'] == ROOT

    leaf_job = submit(request, GRANDCHILD, root_url=ROOT)
    worker.run(leaf_job, CTX)
    root_job = submit(request, ROOT)
    worker.run(root_job, CTX)
    assert status(request, root_job)['status'] == 'deleted'
    assert documents.get(ROOT) is None


def test_stale_snapshot_or_wrong_root_is_not_queued(workflow):
    _, _, _, request = workflow
    assert request('POST', '/sources/delete', body={'url': CHILD, 'root_url': ROOT, 'crawl_ts': 'old'})[0] == 409
    assert request('POST', '/sources/delete', body={'url': CHILD, 'root_url': GRANDCHILD})[0] == 404


def test_worker_does_not_delete_new_generation(workflow):
    worker, documents, _, request = workflow
    job = submit(request, CHILD, root_url=ROOT)
    documents.table.update_item(Key={'item_url': CHILD}, UpdateExpression='SET run_id = :new',
                                ExpressionAttributeValues={':new': 'newer'})
    worker.run(job, CTX)
    assert status(request, job)['status'] == 'delete_failed'
    assert documents.get(CHILD)['run_id'] == 'newer'


def test_finalization_response_lost_does_not_overwrite_verified_success(workflow, monkeypatch):
    worker, documents, _, request = workflow
    complete = worker.complete

    def response_lost(*args):
        complete(*args)
        raise RuntimeError('Transport lost the response after the commit')

    monkeypatch.setattr(worker, 'complete', response_lost)
    job = submit(request, CHILD, root_url=ROOT)
    worker.run(job, CTX)
    assert documents.get(CHILD) is None
    assert status(request, job)['status'] == 'deleted'


def test_expired_worker_is_retryable_and_its_lock_does_not_look_like_an_ingest(workflow):
    worker, documents, ddb, request = workflow
    old = submit(request, CHILD, root_url=ROOT)
    ddb.update_item(TableName='deletions', Key={'operation_id': {'S': old}}, UpdateExpression='SET deadline = :expired',
                    ExpressionAttributeValues={':expired': {'N': '1'}})
    documents.table.update_item(Key={'item_url': CHILD}, UpdateExpression='SET delete_deadline = :expired',
                                ExpressionAttributeValues={':expired': 1})
    ddb.put_item(TableName='locks', Item={'PK': {'S': 'ingest-lock'}, 'delete_owner': {'S': 'old'},
                                         'expires_at': {'N': '1'}})
    assert request('GET', '/ingest/progress')[1] == {'running': False, 'progress': None}
    assert status(request, old)['status'] == 'delete_failed'
    new = submit(request, CHILD, root_url=ROOT)
    assert new != old
    worker.run(old, CTX)
    worker.run(new, CTX)
    assert status(request, new)['status'] == 'deleted'


def test_live_writer_survives_closed_scraper_run_and_late_invocations_are_refused(workflow):
    worker, documents, _, request = workflow
    job = submit(request, CHILD, root_url=ROOT)
    with scraper_writer(CTX, 'stopping', start=True):
        scraper_run_finished('stopping')
        worker.run(job, CTX)
        assert status(request, job)['status'] == 'delete_failed'
        assert documents.get(CHILD)
    event = {'run_id': 'stopping', 'url': ROOT, 'item': {'url': CHILD}}
    with pytest.raises(TransientError, match='no longer active'):
        handlers.ingest(event, CTX)
    with pytest.raises(TransientError, match='no longer active'):
        with scraper_writer(CTX, 'stopping', start=True):
            pytest.fail('a closed crawl must never reopen')


def test_writer_admissions_are_fenced_until_the_delete_lease_expires(workflow, monkeypatch):
    _, _, ddb, _ = workflow
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / 'src' / 'ingest'))
    from writer_gate import writer

    ddb.put_item(TableName='locks', Item={'PK': {'S': 'ingest-lock'}, 'delete_owner': {'S': 'admin'},
                                         'expires_at': {'N': str(int(time.time()) + 300)}})
    with pytest.raises(ddb.exceptions.TransactionCanceledException):
        with writer(10):
            pytest.fail('ingestion passed the deletion fence')
    with pytest.raises(TransientError):
        with scraper_writer(CTX, 'new-crawl', start=True):
            pytest.fail('scraper passed the deletion fence')
    ddb.delete_item(TableName='locks', Key={'PK': {'S': 'ingest-lock'}})
    with writer(10):
        pass
    with scraper_writer(CTX, 'new-crawl', start=True):
        pass


def test_visibility_deadline_starts_after_the_post_fence_writer_scan(workflow, monkeypatch):
    worker, _, ddb, request = workflow
    now = 0.0
    worker.monotonic = lambda: now
    scan_writers, scan_documents = worker.active_writers, worker.rows
    waits = []

    def active_writers(check):
        nonlocal now
        if ddb.get_item(TableName='locks', Key={'PK': {'S': 'ingest-lock'}}).get('Item'):
            now += 10
        return scan_writers(check)

    def rows(check):
        nonlocal now
        now += 25
        yield from scan_documents(check)

    def sleep(seconds):
        nonlocal now
        waits.append(seconds)
        now += seconds

    monkeypatch.setattr(worker, 'active_writers', active_writers)
    monkeypatch.setattr(worker, 'rows', rows)
    monkeypatch.setattr(delete_worker, 'delete_document', partial(delete_document, sleep=sleep))
    job = submit(request, CHILD, root_url=ROOT)
    worker.run(job, CTX)
    assert status(request, job)['status'] == 'deleted'
    assert sum(waits) == 50
    assert now == 85


@pytest.mark.parametrize('lose_lock', [False, True])
def test_empty_search_in_progress_message_is_persisted_and_cleared_at_completion(workflow, monkeypatch, lose_lock):
    worker, documents, ddb, request = workflow
    now = worker.clock()
    worker.clock = lambda: now
    worker.monotonic = lambda: now
    job = submit(request, CHILD, root_url=ROOT)
    reads = []

    def sleep(seconds):
        nonlocal now
        reads.append(status(request, job))
        code, page = request('GET', '/sources/children', params={'url': ROOT})
        child = next(row for row in page['items'] if row['item_url'] == {'S': CHILD})
        assert code == 200 and child['delete_message'] == {'S': EMPTY_SEARCH_MESSAGE}
        assert child['delete_status'] == {'S': 'deleting'}
        now += seconds
        if lose_lock:
            ddb.delete_item(TableName='locks', Key={'PK': {'S': 'ingest-lock'}})

    monkeypatch.setattr(delete_worker, 'delete_document', partial(delete_document, sleep=sleep))
    worker.run(job, CTX)
    assert len(reads) == (1 if lose_lock else 15)
    assert all(read['status'] == 'deleting' and read['message'] == EMPTY_SEARCH_MESSAGE for read in reads)
    if lose_lock:
        assert status(request, job)['status'] == 'delete_failed' and documents.get(CHILD)
    else:
        outcome = status(request, job)
        assert outcome['status'] == 'deleted' and outcome['message'] == VERIFIED_EMPTY_MESSAGE
        assert documents.get(CHILD) is None


def test_children_continue_past_the_first_page_with_their_saved_parent(workflow):
    _, _, _, request = workflow
    code, first = request('GET', '/sources/children', params={'url': ROOT, 'limit': '1'})
    assert code == 200 and first['next_token']
    assert first['items'][0]['item_url'] == {'S': CHILD}
    code, second = request('GET', '/sources/children', params={'url': ROOT, 'page_token': first['next_token']})
    assert code == 200 and second['next_token'] is None
    assert second['items'][0]['parent_url'] == {'S': CHILD}
    assert request('GET', '/sources/children', params={'url': CHILD, 'page_token': first['next_token']})[0] == 400


def test_root_response_exposes_documents_after_the_dashboard_cap(workflow):
    _, documents, _, request = workflow
    with documents.table.batch_writer() as batch:
        for i in range(201):
            batch.put_item(Item={'item_url': f'{ROOT}/recording-{i:03}', 'root_url': ROOT,
                                 'crawl_ts': f'3000-01-01T01:00:00.{i:03}Z', 'level': 1,
                                 'item_status': 'crawl_success', 'item_type': 'video'})
    code, page = request('GET', '/sources')
    assert code == 200
    source, = page['items']
    assert len(source['children']) == 200
    code, continuation = request('GET', '/sources/children', params={
        'url': ROOT, 'page_token': source['children_next_token'],
    })
    assert code == 200 and continuation['next_token'] is None and len(continuation['items']) == 3


def test_deleted_media_can_be_crawled_again_without_touching_same_name_neighbor(workflow, monkeypatch, tmp_path):
    worker, documents, ddb, request = workflow
    store = worker.store
    originals = [(suffix, tmp_path / ('Talk' + suffix)) for suffix in ('.mp4', '.vtt')]
    for suffix, path in originals:
        path.write_text(suffix)
    search = Search({})
    worker.invalidator.opensearch = search
    now = 0.0
    worker.monotonic = lambda: now

    def settle(seconds):
        nonlocal now
        now += seconds
        search.refresh()

    monkeypatch.setattr(delete_worker, 'delete_document', partial(delete_document, sleep=settle))

    def collect(url, progress):
        key, = store_keys_for_url(url)
        record = store.put(Record(key, url, 'youtube', [], 'a' * 64, title='Talk'), originals, expected=None)
        progress.discovered(url, 'youtube', parent=ROOT, depth=1)
        progress.content(url, 'stored', result={'status': 'new', 'key': key, 'files': record.files,
                                                'content_sha256': record.content_sha256})
        original, caption = map(store.object_key, record.files)
        part = original.removesuffix('.mp4') + '_chunk_001.mp4'
        store.client.put_object(Bucket=store.bucket, Key=part, Body=b'part')
        store.client.delete_object(Bucket=store.bucket, Key=original)
        for name in (part, caption):
            search.docs[name] = {'type': 'video' if name == part else 'text', 'metadata.scraper-key': key,
                                 'metadata.scraper-file-id': file_id(name)}
            if name == part:
                search.docs[name]['metadata.scraper-parent-file-id'] = file_id(original)
            ddb.put_item(TableName='processed', Item={'s3_uri': {'S': f's3://{store.bucket}/{name}'}})
        return key

    target = 'https://www.youtube.com/watch?v=target1'
    neighbor = 'https://www.youtube.com/watch?v=neighbor1'
    documents.claim_root(ROOT, 'collect-media')
    progress = documents.reporter(ROOT, 'collect-media')
    key, neighbor_key = collect(target, progress), collect(neighbor, progress)
    documents.finish(ROOT, 'collect-media')

    job = submit(request, target, root_url=ROOT, crawl_ts=documents.get(target)['crawl_ts'])
    worker.run(job, CTX)
    outcome = status(request, job)
    assert outcome['status'] == 'deleted' and 'message' not in outcome
    assert documents.get(target) is None and documents.get(neighbor) and documents.get(ROOT)
    assert store.get(key) is None and not store._objects_under(key)
    assert len(search.docs) == 2 and all(doc['metadata.scraper-key'] == neighbor_key for doc in search.docs.values())
    assert all(neighbor_key in row['s3_uri']['S'] for row in ddb.scan(TableName='processed')['Items'])
    assert len(store._objects_under(neighbor_key)) == 2

    documents.claim_root(ROOT, 'later-crawl')
    collect(target, documents.reporter(ROOT, 'later-crawl'))
    documents.finish(ROOT, 'later-crawl')
    worker.run(job, CTX)
    assert documents.get(target) and store.get(key) and len(search.docs) == 4

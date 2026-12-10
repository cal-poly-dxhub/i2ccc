import importlib.util
import json
import sys
import time
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from i2cc_scraper.aws import handlers
from i2cc_scraper.aws.delete_worker import DeleteWorker, EMPTY_SEARCH_MESSAGE, VERIFIED_EMPTY_MESSAGE, WorkerTimeExhausted
from i2cc_scraper.aws.deletion import DeletionConflict
from i2cc_scraper.aws.deletion_gate import identity_ids, item_id, lock_key
from i2cc_scraper.aws.invalidate import VISIBILITY_DELAY, IngestInvalidator
from i2cc_scraper.aws.s3store import file_id
from i2cc_scraper.aws.writer_gate import SourceDeletionInProgress, scraper_run_finished, scraper_writer, source_writer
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

    def select(url, **fields):
        row = ddb.get_item(TableName=documents.table.name, Key={'item_url': {'S': url}}, ConsistentRead=True)
        return {'url': url, 'revision': api.delete_revision(row.get('Item', {})), **fields}

    request.select = select
    request.api = api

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
    worker.sleep = sleep
    return worker, documents, ddb, request


@pytest.fixture
def indexed_workflow(workflow):
    worker, _, ddb, _ = workflow
    worker.queue_index = 'queued_deletions'
    ddb.update_table(
        TableName=worker.operations,
        AttributeDefinitions=[{'AttributeName': 'status', 'AttributeType': 'S'},
                              {'AttributeName': 'deadline', 'AttributeType': 'N'}],
        GlobalSecondaryIndexUpdates=[{'Create': {
            'IndexName': worker.queue_index,
            'KeySchema': [{'AttributeName': 'status', 'KeyType': 'HASH'},
                          {'AttributeName': 'deadline', 'KeyType': 'RANGE'}],
            'Projection': {'ProjectionType': 'KEYS_ONLY'},
        }}],
    )
    return workflow


@pytest.fixture
def journal_workflow(indexed_workflow):
    worker, _, ddb, _ = indexed_workflow
    table = 'index-writes'
    ddb.create_table(
        TableName=table, BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'source_key', 'KeyType': 'HASH'}, {'AttributeName': 'write_id', 'KeyType': 'RANGE'}],
        AttributeDefinitions=[{'AttributeName': key, 'AttributeType': 'S'} for key in ('source_key', 'write_id')],
    )
    worker.invalidator.index_writes_table = table
    return indexed_workflow



def status(request, operation_id):
    return request('GET', '/sources/delete/status', params={'operation_id': operation_id})[1]


def retry(worker, operation_id):
    job = worker.read(worker.operations, {'operation_id': {'S': operation_id}})
    if (wait := int(job['deadline']['N']) - worker.clock()) >= 0:
        worker.sleep(wait + 1)
    worker.run(operation_id, SimpleNamespace(aws_request_id='retry',
                                             get_remaining_time_in_millis=CTX.get_remaining_time_in_millis))


def put_item_lease(ddb, url, *, expires, branch=False):
    item = {**lock_key(item_id(url)), 'delete_owner': {'S': 'admin'}, 'delete_turn': {'S': 'turn'},
            'delete_until': {'N': str(int(expires))}, 'expires_at': {'N': str(int(expires))}}
    if branch:
        item['branch_delete'] = {'BOOL': True}
    ddb.put_item(TableName='locks', Item=item)


def ingest_input(worker, url, monkeypatch):
    key = store_keys_for_url(url)[0]
    store = worker.store
    monkeypatch.setenv('SCRAPER_PREFIX', store.prefix)
    path = store.object_key(f'{key}/aaaaaaaaaaaa/Document.txt')
    snapshot = store.client.put_object(Bucket=store.bucket, Key=path, Body=b'contents',
                                       Metadata={'source-url': url, 'scraper-key': key})
    return f's3://{store.bucket}/{path}', snapshot['ETag']


def submit(request, url, **fields):
    code, response = request('POST', '/sources/delete', body={'url': url, **fields})
    assert code == 202, response
    return response['operation_id']


def branch_request(request, url, **fields):
    return request.select(url, include_descendants=True, request_id=str(uuid4()), **fields)


def test_delete_source_includes_unloaded_documents_and_keeps_a_different_root(workflow, monkeypatch):
    worker, documents, ddb, request = workflow
    unrelated = ROOT + '/separate-source'
    unrelated_child = unrelated + '/leaf'
    urls = [f'{ROOT}/additional-{i}' for i in range(26)]
    with documents.table.batch_writer() as batch:
        for url in urls:
            batch.put_item(Item={'item_url': url, 'root_url': ROOT, 'parent_url': ROOT + '/former-parent',
                                 'item_type': 'page', 'item_status': 'crawl_success'})
        batch.put_item(Item={'item_url': unrelated, 'list_key': 'ROOT', 'item_status': 'crawl_complete'})
        batch.put_item(Item={'item_url': unrelated_child, 'root_url': unrelated, 'parent_url': ROOT,
                             'item_type': 'page', 'item_status': 'crawl_success'})

    def no_child_index(**kwargs):
        pytest.fail('parent deletion must not depend on the eventually consistent, paginated child listing')

    monkeypatch.setattr(ddb, 'query', no_child_index)
    body = branch_request(request, ROOT)
    job = submit(request, **body)
    assert job == body['request_id']
    assert status(request, job)['include_descendants'] is True
    assert all('delete_status' not in documents.get(url) for url in urls)

    sleep = worker.sleep
    during_delete = []

    def check_reservations(seconds):
        if not during_delete:
            independent_job = submit(request, unrelated_child, root_url=unrelated)
            during_delete.append(independent_job)
            worker.run(independent_job, SimpleNamespace(aws_request_id='independent',
                                                        get_remaining_time_in_millis=CTX.get_remaining_time_in_millis))
            assert status(request, independent_job)['status'] == 'deleted'
            assert status(request, job)['status'] == 'deleting'
            replay = request('POST', '/sources/delete', body=body)
            assert replay[0] == 202 and replay[1]['status'] == 'deleting'
        sleep(seconds)

    worker.sleep = check_reservations
    worker.run(job, CTX)
    outcome = status(request, job)
    assert outcome['status'] == 'deleted' and outcome['include_descendants'] is True
    assert 'all documents' in outcome['message']
    assert request('POST', '/sources/delete', body=body) == (202, outcome)
    assert request('POST', '/sources/delete', body={**body, 'url': unrelated})[0] == 409
    assert len(during_delete) == 1
    assert all(documents.get(url) is None for url in [ROOT, CHILD, GRANDCHILD, *urls])
    assert documents.get(unrelated) and documents.get(unrelated_child) is None


def test_delete_nested_branch_verifies_storage_by_parent_links(workflow):
    from test_deletion import put, saved

    worker, documents, ddb, request = workflow
    sibling = CHILD + '/same-url-prefix'
    documents.table.put_item(Item={'item_url': sibling, 'root_url': ROOT, 'parent_url': ROOT,
                                  'item_status': 'crawl_success', 'item_type': 'page'})
    search = Search({})
    worker.invalidator.opensearch = search
    keys, uris = {}, {}
    for url in (CHILD, GRANDCHILD, sibling):
        key, path = saved(worker.store, url, name='Page.txt')
        keys[url] = key
        put(worker.store, path)
        uris[url] = f's3://{worker.store.bucket}/{path}'
        ddb.put_item(TableName='processed', Item={'s3_uri': {'S': uris[url]}})
        search.docs[url] = {'type': 'text', 'metadata.scraper-key': key}
    sleep = worker.sleep
    job = submit(request, **branch_request(request, CHILD, root_url=ROOT))
    progress = []

    def refresh(seconds):
        progress.append(status(request, job)['progress'])
        sleep(seconds)
        search.refresh()

    worker.sleep = refresh
    worker.run(job, CTX)
    outcome = status(request, job)
    assert outcome['status'] == 'deleted' and 'progress' not in outcome
    assert progress[0] == {'phase': 'waiting_for_search', 'removed': 0, 'total': 2}
    assert progress[-1] == {'phase': 'waiting_for_search', 'removed': 1, 'total': 2}
    assert not documents.get(CHILD) and not documents.get(GRANDCHILD)
    assert documents.get(ROOT) and documents.get(sibling)
    assert [vector for batch in search.batches for vector in batch] == [GRANDCHILD, CHILD]
    assert set(search.docs) == {sibling}
    assert worker.store.get(keys[sibling])
    assert all(not worker.store.get(keys[url]) and not worker.store._objects_under(keys[url])
               for url in (CHILD, GRANDCHILD))
    assert [row['s3_uri']['S'] for row in ddb.scan(TableName='processed')['Items']] == [uris[sibling]]


@pytest.mark.parametrize('relationship', ['siblings', 'parent_and_child', 'different_sources', 'link_removal_fails'])
def test_branch_deletion_handles_shared_drive_links(workflow, relationship, monkeypatch):
    from test_deletion import put, saved

    worker, documents, ddb, request = workflow
    url = 'https://drive.google.com/file/d/sharedFile123/view?usp=sharing'
    alias = 'https://drive.google.com/open?id=sharedFile123'
    key, path = saved(worker.store, url, name='Slides.pdf')
    assert store_keys_for_url(alias) == (key,)
    put(worker.store, path)
    uri = f's3://{worker.store.bucket}/{path}'
    ddb.put_item(TableName='processed', Item={'s3_uri': {'S': uri}})
    search = Search({'file': {'type': 'pdf', 'metadata.scraper-key': key, 'metadata.source-url': url}})
    worker.invalidator.opensearch = search
    sleep = worker.sleep

    def refresh(seconds):
        sleep(seconds)
        search.refresh()

    worker.sleep = refresh
    target = alias if relationship == 'parent_and_child' else ROOT
    if relationship == 'parent_and_child':
        documents.claim_root(alias, 'drive-crawl')
        documents.finish(alias, 'drive-crawl')
    else:
        alias_root = ROOT
        if relationship == 'different_sources':
            alias_root = ROOT + '/another-source'
            documents.claim_root(alias_root, 'other-crawl')
            documents.finish(alias_root, 'other-crawl')
        documents.table.put_item(Item={'item_url': alias, 'root_url': alias_root, 'parent_url': alias_root,
                                      'item_type': 'pdf', 'item_status': 'crawl_success'})
    documents.table.put_item(Item={'item_url': url, 'root_url': target, 'parent_url': target, 'store_key': key,
                                  'item_type': 'pdf', 'item_status': 'crawl_success'})
    if relationship == 'link_removal_fails':
        complete = worker.complete_descendant

        def reject_link_removal(member, *args):
            if member.doc_key['item_url']['S'] in (url, alias):
                raise DeletionConflict('The link changed before removal.')
            complete(member, *args)

        monkeypatch.setattr(worker, 'complete_descendant', reject_link_removal)

    job = submit(request, **branch_request(request, target))
    worker.run(job, CTX)
    outcome = status(request, job)
    if relationship == 'link_removal_fails':
        assert outcome['status'] == 'delete_failed' and 'The link changed' in outcome['message']
        assert documents.get(target) and documents.get(url) and documents.get(alias)
        assert worker.store.get(key) and worker.store._objects_under(key)
        assert set(search.docs) == {'file'} and not search.batches
        assert ddb.scan(TableName='processed')['Items'] == [{'s3_uri': {'S': uri}}]
        return
    assert outcome['status'] == 'deleted', outcome
    assert not documents.get(target) and not documents.get(url)
    outside_reference = relationship == 'different_sources'
    assert bool(documents.get(alias)) == outside_reference
    assert bool(worker.store.get(key)) == outside_reference
    assert bool(worker.store._objects_under(key)) == outside_reference
    assert ddb.scan(TableName='processed')['Items'] == ([{'s3_uri': {'S': uri}}] if outside_reference else [])
    assert set(search.docs) == ({'file'} if outside_reference else set())
    assert search.batches == ([] if outside_reference else [['file']])
    if outside_reference:
        assert 'shared content' in outcome['message'].lower()
        last_job = submit(request, alias, root_url=alias_root)
        worker.run(last_job, CTX)
        assert status(request, last_job)['status'] == 'deleted'
        assert not documents.get(alias) and not worker.store.get(key) and not search.docs


def test_branch_keeps_ancestors_if_a_descendant_cannot_be_verified(workflow):
    worker, documents, _, request = workflow
    search = Search({'legacy': {'type': 'text', 'metadata.source-url': GRANDCHILD}})
    worker.invalidator.opensearch = search
    job = submit(request, **branch_request(request, ROOT))
    worker.run(job, CTX)
    outcome = status(request, job)
    assert outcome['status'] == 'delete_failed' and GRANDCHILD in outcome['message']
    assert all(documents.get(url) for url in (ROOT, CHILD, GRANDCHILD))
    assert not search.batches and 'legacy' in search.docs

    search.docs.clear()
    retry = submit(request, **branch_request(request, ROOT))
    worker.run(retry, CTX)
    assert status(request, retry)['status'] == 'deleted'
    assert all(documents.get(url) is None for url in (ROOT, CHILD, GRANDCHILD))


def test_branch_leaves_existing_child_job_and_checks_the_parent_generation(workflow):
    worker, documents, _, request = workflow
    child_job = submit(request, GRANDCHILD, root_url=ROOT)
    branch = submit(request, **branch_request(request, ROOT))
    worker.run(branch, CTX)
    assert status(request, branch)['status'] == 'deleting'
    assert 'being crawled or deleted' in status(request, branch)['message']
    assert status(request, child_job)['status'] == 'queued'
    assert all(documents.get(url) for url in (ROOT, CHILD, GRANDCHILD))

    worker.run(child_job, CTX)
    assert status(request, child_job)['status'] == 'deleted'
    documents.table.update_item(Key={'item_url': ROOT}, UpdateExpression='SET run_id = :new',
                                ExpressionAttributeValues={':new': 'newer'})
    retry(worker, branch)
    assert status(request, branch)['status'] == 'delete_failed'
    assert 'changed' in status(request, branch)['message']
    assert documents.get(ROOT)['run_id'] == 'newer' and documents.get(CHILD)


@pytest.mark.parametrize('replay', ['ready', 'recrawled', 'ingest_busy'])
def test_branch_can_resume_after_a_descendant_is_removed(indexed_workflow, monkeypatch, replay):
    worker, documents, ddb, request = indexed_workflow
    job = submit(request, **branch_request(request, ROOT))
    complete = worker.complete_descendant

    class Interrupted(BaseException):
        pass

    def stop_after_commit(*args):
        complete(*args)
        raise Interrupted()

    monkeypatch.setattr(worker, 'complete_descendant', stop_after_commit)
    with pytest.raises(Interrupted):
        worker.run(job, CTX)
    assert documents.get(GRANDCHILD) is None
    assert documents.get(CHILD) and documents.get(ROOT)
    if replay == 'recrawled':
        documents.table.update_item(Key={'item_url': CHILD}, UpdateExpression='SET run_id = :run',
                                    ExpressionAttributeValues={':run': 'newer'})
    saved = ddb.get_item(TableName='deletions', Key={'operation_id': {'S': job}})['Item']
    worker.sleep(int(saved['deadline']['N']) - worker.clock() + 1)

    monkeypatch.setattr(worker, 'complete_descendant', complete)
    if replay == 'ingest_busy':
        ingest = lock_key('ingest-lock')
        ddb.put_item(TableName='locks', Item={**ingest, 'execution_arn': {'S': 'another-ingestion'}})

    worker.resume_abandoned(SimpleNamespace(aws_request_id='replacement',
                                            get_remaining_time_in_millis=CTX.get_remaining_time_in_millis))

    assert documents.get(GRANDCHILD) is None
    if replay == 'recrawled':
        assert status(request, job)['status'] == 'delete_failed'
        assert 'changed' in status(request, job)['message']
        assert documents.get(CHILD)['run_id'] == 'newer' and documents.get(ROOT)
    else:
        assert status(request, job)['status'] == 'deleted'
        assert documents.get(CHILD) is None and documents.get(ROOT) is None
    if replay == 'ingest_busy':
        assert worker.read(worker.locks, ingest)['execution_arn'] == {'S': 'another-ingestion'}


def test_nested_branch_does_not_delete_through_a_parent_cycle(workflow):
    worker, documents, _, request = workflow
    documents.table.update_item(Key={'item_url': CHILD}, UpdateExpression='SET parent_url = :parent',
                                ExpressionAttributeValues={':parent': GRANDCHILD})
    job = submit(request, **branch_request(request, CHILD, root_url=ROOT))
    worker.run(job, CTX)
    outcome = status(request, job)
    assert outcome['status'] == 'delete_failed' and 'inconsistent parent links' in outcome['message']
    assert documents.get(CHILD) and documents.get(GRANDCHILD)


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


@pytest.fixture
def ingestion_run(workflow, monkeypatch):
    from test_ingestion_routing import EXECUTION, INGEST, load_ingest_module

    worker, _, ddb, request = workflow
    ddb.create_table(
        TableName='status', BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'pk', 'KeyType': 'HASH'}, {'AttributeName': 'sk', 'KeyType': 'RANGE'}],
        AttributeDefinitions=[{'AttributeName': key, 'AttributeType': 'S'} for key in ('pk', 'sk')],
    )
    monkeypatch.setenv('INGESTION_STATUS_TABLE', 'status')
    monkeypatch.setattr(request.api, 'INGESTION_STATUS_TABLE', 'status')
    monkeypatch.syspath_prepend(str(INGEST))
    ddb.put_item(TableName=worker.locks, Item={**lock_key('ingest-lock'), 'execution_arn': {'S': EXECUTION}})
    return load_ingest_module('routing/ingestion_status.py'), EXECUTION


@pytest.mark.parametrize(('while_leased', 'root_outcome', 'terminal_status'), [
    pytest.param(True, 'retained', 'FAILED', id='during-failed-delete'),
    pytest.param(False, 'retained', 'FAILED', id='after-failed-delete'),
    pytest.param(True, 'deleted', 'FAILED', id='successful-delete-failed-ingestion'),
    pytest.param(True, 'newer_ingestion', 'FAILED', id='newer-ingestion-after-failure'),
    pytest.param(True, 'deleted', 'SUCCEEDED', id='successful-delete-successful-ingestion'),
    pytest.param(True, 'newer_ingestion', 'SUCCEEDED', id='newer-ingestion-after-success'),
])
def test_terminal_ingestion_outcome_respects_root_deletion_and_ownership(
    workflow, ingestion_run, monkeypatch, while_leased, root_outcome, terminal_status,
):
    worker, documents, ddb, request = workflow
    ingestion, execution = ingestion_run
    ingest_lock = lock_key('ingest-lock')
    tracker = ingestion.IngestionStatus()
    work_id = ingestion.id_for(CHILD)
    work = {work_id: documents.get(CHILD)}
    assert tracker.start(execution, documents.get(ROOT), work, None)

    event = {'detail': {'executionArn': execution, 'status': terminal_status}}
    selection = branch_request(request, ROOT) if root_outcome == 'deleted' else request.select(ROOT)
    job = submit(request, **selection)
    rows = worker.rows

    def deliver_while_leased(check):
        monkeypatch.setattr(worker, 'rows', rows)
        assert tracker.deleting_root(ROOT)
        if terminal_status == 'SUCCEEDED':
            tracker.report(execution, work_id, True)
        ingestion.handler(event, CTX)
        assert documents.get(ROOT)['ingestion_status'] == 'in_progress'
        return rows(check)

    if while_leased:
        monkeypatch.setattr(worker, 'rows', deliver_while_leased)
    worker.run(job, CTX)
    assert status(request, job)['status'] == ('deleted' if root_outcome == 'deleted' else 'delete_failed')
    assert not tracker.deleting_root(ROOT)
    if root_outcome != 'retained':
        pending = tracker.get(ingestion.tracker_key(ingestion.FINALIZATIONS, execution))
        assert pending and pending['terminal_status'] == terminal_status

    ddb.delete_item(TableName=worker.locks, Key=ingest_lock)
    if root_outcome == 'newer_ingestion':
        newer = execution + '-newer'
        ddb.put_item(TableName=worker.locks, Item={**ingest_lock, 'execution_arn': {'S': newer}})
        assert tracker.start(newer, documents.get(ROOT), work, None)

    if while_leased:
        ingestion.handler({'reconcile': True}, CTX)
    else:
        ingestion.handler(event, CTX)
    assert not list(tracker.entries(ingestion.FINALIZATIONS))
    assert not list(tracker.entries(ingestion.FEED, 'EVENT#'))

    if root_outcome == 'deleted':
        assert documents.get(ROOT) is None
        return
    if root_outcome == 'newer_ingestion':
        current = documents.get(ROOT)
        assert current['ingestion_execution'] == newer and current['ingestion_status'] == 'in_progress'
        assert 'ingestion_error' not in current
        return

    assert documents.get(CHILD) is not None
    code, response = request('GET', '/sources')
    assert code == 200
    saved, = response['items']
    assert saved.get('ingestion_error') == {'S': 'Ingestion failed before all documents were indexed.'}
    assert tracker.get(ingestion.root_key(execution, ROOT))['finalized'] == 'failed'


@pytest.mark.parametrize(('member_url', 'report', 'changed', 'terminal', 'error'), [
    pytest.param(CHILD, True, False, 'SUCCEEDED', None, id='indexed-child'),
    pytest.param(ROOT, True, False, 'SUCCEEDED', None, id='indexed-root-file'),
    pytest.param(CHILD, None, False, 'SUCCEEDED', 'Ingestion ended before all documents were indexed.',
                 id='unreported-file'),
    pytest.param(CHILD, False, False, 'SUCCEEDED', 'One or more documents could not be indexed.', id='failed-file'),
    pytest.param(CHILD, True, True, 'SUCCEEDED', 'One or more documents could not be indexed.', id='replaced-child'),
    pytest.param(CHILD, True, False, 'ABORTED', 'Ingestion aborted.', id='aborted-after-indexing'),
])
def test_terminal_ingestion_reconciles_root_after_deletion_is_refused(
    workflow, ingestion_run, monkeypatch, member_url, report, changed, terminal, error,
):
    worker, documents, ddb, request = workflow
    ingestion, execution = ingestion_run
    tracker = ingestion.IngestionStatus()
    work_id = ingestion.id_for(member_url)
    assert tracker.start(execution, documents.get(ROOT), {work_id: documents.get(member_url)}, None)
    if changed:
        documents.table.update_item(Key={'item_url': member_url}, UpdateExpression='SET run_id = :run',
                                    ExpressionAttributeValues={':run': 'newer-crawl'})
    job = submit(request, ROOT)
    event = {'detail': {'executionArn': execution, 'status': terminal}}
    rows = worker.rows

    def deliver_while_leased(check):
        monkeypatch.setattr(worker, 'rows', rows)
        assert tracker.deleting_root(ROOT)
        if report is not None:
            tracker.report(execution, work_id, report)
        ingestion.handler(event, CTX)
        assert documents.get(ROOT)['ingestion_status'] == 'in_progress'
        return rows(check)

    monkeypatch.setattr(worker, 'rows', deliver_while_leased)
    worker.run(job, CTX)
    assert status(request, job)['status'] == 'delete_failed'
    assert documents.get(CHILD) is not None
    assert not tracker.deleting_root(ROOT)
    pending, = tracker.entries(ingestion.FINALIZATIONS)
    assert pending['terminal_status'] == terminal
    before = tracker.get(ingestion.root_key(execution, ROOT))
    assert (before['remaining'], before['failed']) == (int(report is None), int(report is False or changed))

    ddb.delete_item(TableName=worker.locks, Key=lock_key('ingest-lock'))
    ingestion.handler({'reconcile': True}, CTX)
    ingestion.handler(event, CTX)
    ingestion.handler({'reconcile': True}, CTX)
    assert not list(tracker.entries(ingestion.FINALIZATIONS))
    expected = 'failed' if error else 'completed'
    assert tracker.get(ingestion.root_key(execution, ROOT))['finalized'] == expected

    code, sources = request('GET', '/sources')
    assert code == 200
    root, = sources['items']
    code, feed = request('GET', '/ingest/completions', params={'cursor': '0'})
    assert code == 200
    if error:
        assert root['ingestion_error'] == {'S': error}
        assert feed['events'] == []
    else:
        assert root['ingestion_status'] == {'S': 'completed'}
        completion, = feed['events']
        assert completion['url'] == ROOT and feed['cursor'] == '1'


@pytest.mark.parametrize('child_removed', [True, False], ids=['row-removed', 'row-retained'])
def test_partial_branch_cleanup_invalidates_ingestion_even_if_the_indexed_row_survives(
    workflow, ingestion_run, monkeypatch, child_removed,
):
    from test_deletion import put, saved

    worker, documents, ddb, request = workflow
    ingestion, execution = ingestion_run
    store_key, path = saved(worker.store, GRANDCHILD, name='Page.txt')
    put(worker.store, path)
    documents.table.update_item(Key={'item_url': GRANDCHILD}, UpdateExpression='SET store_key = :key',
                                ExpressionAttributeValues={':key': store_key})
    search = Search({GRANDCHILD: {'type': 'text', 'metadata.scraper-key': store_key}})
    worker.invalidator.opensearch = search
    sleep = worker.sleep

    def refresh(seconds):
        sleep(seconds)
        search.refresh()

    worker.sleep = refresh
    tracker = ingestion.IngestionStatus()
    work_id = ingestion.id_for(f's3://{worker.store.bucket}/{path}')
    assert tracker.start(execution, documents.get(ROOT), {work_id: documents.get(GRANDCHILD)}, None)
    job = submit(request, **branch_request(request, ROOT))
    rows = worker.rows

    def deliver_while_leased(check):
        monkeypatch.setattr(worker, 'rows', rows)
        assert tracker.deleting_root(ROOT)
        tracker.report(execution, work_id, True)
        tracker.end(execution, 'SUCCEEDED')
        return rows(check)

    def reject_row_removal(*args):
        raise DeletionConflict('The catalog row could not be removed.')

    monkeypatch.setattr(worker, 'rows', deliver_while_leased)
    monkeypatch.setattr(worker, 'complete' if child_removed else 'complete_descendant', reject_row_removal)
    worker.run(job, CTX)
    assert status(request, job)['status'] == 'delete_failed'
    assert not worker.store.get(store_key) and not worker.store._objects_under(store_key) and not search.docs
    assert (documents.get(GRANDCHILD) is None) == child_removed

    ddb.delete_item(TableName=worker.locks, Key=lock_key('ingest-lock'))
    tracker.reconcile()
    assert documents.get(ROOT)['ingestion_error'] == 'Source content changed during ingestion.'
    assert not list(tracker.entries(ingestion.FEED, 'EVENT#'))


def test_catalog_only_child_removal_changes_the_ingestion_root_revision(workflow, ingestion_run):
    worker, documents, _, request = workflow
    ingestion, execution = ingestion_run
    tracker = ingestion.IngestionStatus()
    work_id = ingestion.id_for(ROOT)
    assert tracker.start(execution, documents.get(ROOT), {work_id: documents.get(ROOT)}, None)
    job = submit(request, GRANDCHILD, root_url=ROOT)
    worker.run(job, CTX)
    assert status(request, job)['status'] == 'deleted' and documents.get(GRANDCHILD) is None

    tracker.report(execution, work_id, True)
    tracker.end(execution, 'SUCCEEDED')
    assert documents.get(ROOT)['ingestion_error'] == 'Source content changed during ingestion.'
    assert not list(tracker.entries(ingestion.FEED, 'EVENT#'))


@pytest.mark.parametrize('when', ['while-leased', 'released-during-cache-scan', 'fresh-after-release'])
def test_interrupted_branch_cleanup_cannot_reuse_cached_success(workflow, ingestion_run, monkeypatch, when):
    from i2cc_scraper.aws.s3store import object_metadata
    from shared_utils.ingest_helpers import is_file_processed
    from test_deletion import saved
    from test_ingestion_routing import ARTIFACTS_BUCKET, load_ingest_module, route, routed_keys

    worker, documents, _, request = workflow
    ingestion, execution = ingestion_run
    store = worker.store
    store.client.create_bucket(Bucket=ARTIFACTS_BUCKET)
    for env, value in {'SCRAPER_METADATA_BUCKET': store.metadata_bucket, 'SCRAPER_PREFIX': store.prefix,
                       'INGEST_MANIFEST_BUCKET': ARTIFACTS_BUCKET, 'DEFAULT_BUCKET': store.bucket}.items():
        monkeypatch.setenv(env, value)
    routing = load_ingest_module('routing/routing_lambda.py')
    monkeypatch.setattr(routing, 'time', worker.clock)

    def publish(url):
        store_key, path = saved(store, url, name='Page.txt')
        record = store.get(store_key)
        result = store.client.put_object(Bucket=store.bucket, Key=path, Body=b'contents',
                                         Metadata=object_metadata(record, path))
        documents.table.update_item(Key={'item_url': url}, UpdateExpression='SET store_key = :key, content_sha256 = :sha',
                                    ExpressionAttributeValues={':key': store_key, ':sha': record.content_sha256})
        return store_key, path, result['ETag']

    sibling = ROOT + '/sibling'
    documents.table.put_item(Item={'item_url': sibling, 'root_url': ROOT, 'parent_url': ROOT,
                                  'item_status': 'crawl_success'})
    store_key, path, etag = publish(GRANDCHILD)
    _, sibling_path, _ = publish(sibling)
    uri = f's3://{store.bucket}/{path}'
    routing.processed_files_table.put_item(Item={'s3_uri': uri, 'processor': 'text_lambda', 'etag': etag})
    search = Search({'indexed-child': {'type': 'text', 'metadata.scraper-key': store_key}})
    worker.invalidator.opensearch = search
    sleep = worker.sleep

    def refresh(seconds):
        sleep(seconds)
        search.refresh()

    worker.sleep = refresh
    job = submit(request, **branch_request(request, CHILD, root_url=ROOT))
    original_delete = store.client.delete_object
    runs = []

    def fail_to_remove_object(**kwargs):
        if kwargs['Key'] == path:
            assert not search.docs
            if when == 'while-leased':
                runs.append(route(routing))
            raise RuntimeError('The stored object could not be removed.')
        return original_delete(**kwargs)

    monkeypatch.setattr(store.client, 'delete_object', fail_to_remove_object)
    if when == 'released-during-cache-scan':
        scan_cache = routing.get_processed_files

        def scan_then_delete():
            cached = scan_cache()
            assert cached[uri]['processor'] == 'text_lambda'
            worker.run(job, CTX)
            return cached

        monkeypatch.setattr(routing, 'get_processed_files', scan_then_delete)
        runs.append(route(routing))
    else:
        worker.run(job, CTX)
        if when == 'fresh-after-release':
            worker.sleep(0.01)
            runs.append(route(routing))

    assert status(request, job)['status'] == 'delete_failed'
    assert documents.get(GRANDCHILD) and store.get(store_key) and not search.docs
    assert routing.processed_files_table.get_item(Key={'s3_uri': uri})['Item']['invalidated_by_deletion']
    assert not is_file_processed(routing.processed_files_table, uri)
    result, = runs
    expected_work = {path, sibling_path} if when == 'fresh-after-release' else {sibling_path}
    assert set(routed_keys(store, result)) == expected_work
    assert result['source_coverage'] == {
        'complete': True, 'expected': 2, 'covered': len(expected_work), 'failed': 2 - len(expected_work), 'excluded': {},
    }
    tracker = ingestion.IngestionStatus()
    if when != 'fresh-after-release':
        tracker.report(execution, ingestion.id_for(f's3://{store.bucket}/{sibling_path}'), True)
        tracker.end(execution, 'SUCCEEDED')
        assert documents.get(ROOT)['ingestion_status'] == 'failed'
    assert not list(tracker.entries(ingestion.FEED, 'EVENT#'))


@pytest.mark.parametrize('root_exists', [False, True], ids=['missing', 'reowned-by-another-root'])
def test_child_removal_can_finish_without_a_current_root(workflow, root_exists):
    worker, documents, _, request = workflow
    if root_exists:
        documents.table.update_item(Key={'item_url': ROOT}, UpdateExpression='SET root_url = :root REMOVE list_key',
                                    ExpressionAttributeValues={':root': 'https://example.org/other-root'})
    else:
        documents.table.delete_item(Key={'item_url': ROOT})
    prior = documents.get(ROOT)

    job = submit(request, GRANDCHILD, root_url=ROOT)
    worker.run(job, CTX)

    assert status(request, job)['status'] == 'deleted'
    assert documents.get(GRANDCHILD) is None
    assert documents.get(ROOT) == prior


def test_child_removal_recovers_after_root_revision_contention(workflow, monkeypatch):
    worker, documents, ddb, request = workflow
    job = submit(request, GRANDCHILD, root_url=ROOT)
    transact = ddb.transact_write_items
    busy = True

    def conflict_on_root(TransactItems):
        update = TransactItems[-1].get('Update', {})
        if busy and 'ingestion_content_revision' in update.get('UpdateExpression', ''):
            raise ddb.exceptions.TransactionCanceledException({
                'Error': {'Code': 'TransactionCanceledException'},
                'CancellationReasons': [{'Code': 'None'}] * (len(TransactItems) - 1) + [{'Code': 'TransactionConflict'}],
            }, 'TransactWriteItems')
        return transact(TransactItems=TransactItems)

    monkeypatch.setattr(ddb, 'transact_write_items', conflict_on_root)
    worker.run(job, CTX)
    assert status(request, job)['status'] == 'deleting' and documents.get(GRANDCHILD)

    busy = False
    retry(worker, job)
    assert status(request, job)['status'] == 'deleted'
    assert documents.get(GRANDCHILD) is None and documents.get(ROOT)['ingestion_content_revision']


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


@pytest.mark.parametrize('shape', ('legacy-single', 'legacy-group', 'legacy-branch', 'confirmed-group'))
def test_worker_reads_api_revisions_for_historical_rows(workflow, shape):
    worker, documents, ddb, request = workflow
    url = ROOT + '/historical'
    documents.table.put_item(Item={'item_url': url, 'item_status': 'crawl_complete', 'list_key': 'ROOT'})
    if shape == 'legacy-single':
        body, revision_path = {'url': url}, None
    elif shape == 'legacy-branch':
        body, revision_path = branch_request(request, url), 'confirmed_revision'
    else:
        body = {'items': [request.select(url)]}
        revision_path = 'members[0].confirmed_revision' if shape == 'legacy-group' else None
    code, queued = request('POST', '/sources/delete', body=body)
    assert code == 202 and queued['status'] == 'queued'
    job = queued['operation_id']
    if revision_path:
        ddb.update_item(TableName=worker.operations, Key={'operation_id': {'S': job}},
                        UpdateExpression='REMOVE ' + revision_path)

    worker.run(job, CTX)
    assert status(request, job)['status'] == 'deleted'
    assert documents.get(url) is None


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


def test_expired_item_lease_is_retryable_and_does_not_look_like_ingestion(workflow):
    worker, documents, ddb, request = workflow
    old = submit(request, CHILD, root_url=ROOT)
    ddb.update_item(TableName='deletions', Key={'operation_id': {'S': old}}, UpdateExpression='SET deadline = :expired',
                    ExpressionAttributeValues={':expired': {'N': '1'}})
    documents.table.update_item(Key={'item_url': CHILD}, UpdateExpression='SET delete_deadline = :expired',
                                ExpressionAttributeValues={':expired': 1})
    put_item_lease(ddb, CHILD, expires=1)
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
    with scraper_writer(CTX, 'stopping', start=True, root_url=ROOT):
        with source_writer(store_keys_for_url(CHILD), url=CHILD):
            scraper_run_finished('stopping')
            worker.run(job, CTX)
            assert status(request, job)['status'] == 'deleting'
            assert documents.get(CHILD)
    retry(worker, job)
    assert status(request, job)['status'] == 'deleted'
    event = {'run_id': 'stopping', 'url': ROOT, 'item': {'url': CHILD}}
    with pytest.raises(TransientError, match='no longer active'):
        handlers.ingest(event, CTX)
    with pytest.raises(TransientError, match='no longer active'):
        with scraper_writer(CTX, 'stopping', start=True):
            pytest.fail('a closed crawl must never reopen')


@pytest.mark.parametrize('deletion_started', [False, True])
def test_ingest_writer_rechecks_deletion_lock_after_transaction_conflict(workflow, monkeypatch, deletion_started):
    from src.ingest import writer_gate

    worker, _, ddb, _ = workflow
    uri, etag = ingest_input(worker, CHILD, monkeypatch)
    transact = ddb.transact_write_items
    conflict = ddb.exceptions.TransactionCanceledException(
        {'Error': {'Code': 'TransactionCanceledException'},
         'CancellationReasons': [{'Code': 'TransactionConflict'}, {'Code': 'None'}]}, 'TransactWriteItems')
    attempts = 0

    def admit(**kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            if deletion_started:
                put_item_lease(ddb, CHILD, expires=time.time() + 60)
            raise conflict
        return transact(**kwargs)

    monkeypatch.setattr(writer_gate.boto3, 'client', lambda service: ddb if service == 'dynamodb' else worker.store.client)
    monkeypatch.setattr(ddb, 'transact_write_items', admit)
    if deletion_started:
        with pytest.raises(RuntimeError, match='being deleted'):
            with writer_gate.writer(60, uri, etag):
                pytest.fail('ingestion started during deletion')
    else:
        with writer_gate.writer(60, uri, etag):
            assert any(row['PK']['S'].startswith('writer#ingest#') for row in ddb.scan(TableName='locks')['Items'])
    assert attempts == 2


def test_writer_admissions_are_fenced_until_the_item_lease_expires(workflow, monkeypatch):
    from src.ingest.writer_gate import writer

    worker, _, ddb, _ = workflow
    uri, etag = ingest_input(worker, CHILD, monkeypatch)
    put_item_lease(ddb, CHILD, expires=time.time() + 300)
    with pytest.raises(RuntimeError, match='being deleted'):
        with writer(10, uri, etag):
            pytest.fail('ingestion passed the deletion fence')
    with scraper_writer(CTX, 'new-crawl', start=True, root_url=ROOT):
        with pytest.raises(SourceDeletionInProgress):
            with source_writer(store_keys_for_url(CHILD), url=CHILD):
                pytest.fail('scraper passed the deletion fence')
    put_item_lease(ddb, CHILD, expires=time.time() - 1)
    with writer(10, uri, etag), scraper_writer(CTX, 'new-crawl', root_url=ROOT):
        with source_writer(store_keys_for_url(CHILD), url=CHILD):
            pass


def test_visibility_deadline_starts_after_the_post_fence_writer_scan(workflow, monkeypatch):
    worker, _, ddb, request = workflow
    now = 0.0
    worker.monotonic = lambda: now
    original_scan, scan_documents = ddb.scan, worker.rows
    waits = []

    def scan(**params):
        nonlocal now
        if params['TableName'] == worker.locks:
            assert ddb.get_item(TableName='locks', Key=lock_key(item_id(CHILD))).get('Item')
            now += 10
        return original_scan(**params)

    def rows(check):
        nonlocal now
        assert status(request, job)['progress'] == {'phase': 'preparing'}
        now += 25
        yield from scan_documents(check)

    def sleep(seconds):
        nonlocal now
        waits.append(seconds)
        now += seconds

    monkeypatch.setattr(ddb, 'scan', scan)
    monkeypatch.setattr(worker, 'rows', rows)
    worker.sleep = sleep
    job = submit(request, CHILD, root_url=ROOT)
    worker.run(job, CTX)
    assert status(request, job)['status'] == 'deleted'
    assert sum(waits) == 50
    assert now == 95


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
            ddb.delete_item(TableName='locks', Key=lock_key(item_id(CHILD)))

    worker.sleep = sleep
    worker.run(job, CTX)
    assert len(reads) == (1 if lose_lock else 15)
    assert all(read['status'] == 'deleting' and read['message'] == EMPTY_SEARCH_MESSAGE for read in reads)
    assert all(read['progress'] == {'phase': 'waiting_for_search'} for read in reads)
    outcome = status(request, job)
    assert 'progress' not in outcome
    if lose_lock:
        assert outcome['status'] == 'delete_failed' and documents.get(CHILD)
    else:
        assert outcome['status'] == 'deleted' and outcome['message'] == VERIFIED_EMPTY_MESSAGE
        assert documents.get(CHILD) is None


def test_progress_update_failure_does_not_stop_deletion(workflow, monkeypatch):
    from botocore.exceptions import ReadTimeoutError

    worker, documents, ddb, request = workflow
    update = ddb.update_item
    failures = []

    def fail_progress(**kwargs):
        if ':progress' in kwargs.get('ExpressionAttributeValues', {}):
            failures.append(kwargs['Key'])
            raise ReadTimeoutError(endpoint_url='https://dynamodb.example.test')
        return update(**kwargs)

    monkeypatch.setattr(ddb, 'update_item', fail_progress)
    job = submit(request, CHILD, root_url=ROOT)
    worker.run(job, CTX)
    assert failures
    assert status(request, job)['status'] == 'deleted' and not documents.get(CHILD)


def test_children_continue_past_the_first_page_with_their_saved_parent(workflow):
    _, _, _, request = workflow
    code, first = request('GET', '/sources/children', params={'url': ROOT, 'limit': '1'})
    assert code == 200 and first['next_token']
    assert first['items'][0]['item_url'] == {'S': CHILD}
    code, second = request('GET', '/sources/children', params={'url': ROOT, 'page_token': first['next_token']})
    assert code == 200 and second['next_token'] is None
    assert second['items'][0]['parent_url'] == {'S': CHILD}
    assert second['items'][0]['delete_revision'] == {'S': request.select(GRANDCHILD)['revision']}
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
    assert source['delete_revision'] == {'S': request.select(ROOT)['revision']}
    assert len(source['children']) == 200
    code, continuation = request('GET', '/sources/children', params={
        'url': ROOT, 'page_token': source['children_next_token'],
    })
    assert code == 200 and continuation['next_token'] is None and len(continuation['items']) == 3


def test_crawl_status_preserves_the_last_run_outcome_during_a_retry(workflow):
    _, documents, _, request = workflow
    documents.claim_root(ROOT, 'partial')
    documents.finish(ROOT, 'partial', failed_documents=201)
    documents.claim_root(ROOT, 'retry', restamp=False)

    code, payload = request('POST', '/sources/crawl-status', body={'urls': [ROOT, CHILD]})

    assert code == 200
    assert payload == {'items': [{'url': ROOT, 'run_id': 'retry', 'status': 'crawl_in_progress',
                                  'last_crawl': {'run_id': 'partial', 'outcome': 'partial', 'failed_documents': 201}}]}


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

    worker.sleep = settle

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


def test_deleting_a_scraped_pdf_removes_extracted_content_without_touching_a_same_named_pdf(
    journal_workflow, monkeypatch,
):
    from test_index_write_journal import Search as JournalSearch
    from test_ingestion_routing import INGEST, load_ingest_module

    worker, documents, _, request = journal_workflow
    store = worker.store
    search = JournalSearch()
    search.visible = True
    worker.invalidator.opensearch = search
    for name, value in {
        'INDEX_WRITES_TABLE': worker.invalidator.index_writes_table,
        'SCRAPER_PREFIX': store.prefix, 'SCRAPER_CONTENT_BUCKET': store.bucket,
        'SCRAPER_METADATA_BUCKET': store.metadata_bucket,
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.syspath_prepend(str(INGEST))

    def analyze(*, file_source, s3_output_path=None, **kwargs):
        input_bucket, _, input_key = file_source.removeprefix('s3://').partition('/')
        with store.client.get_object(Bucket=input_bucket, Key=input_key)['Body'] as body:
            passage = body.read().decode()
        if s3_output_path:
            output_bucket, _, prefix = s3_output_path.replace('s3://', '').partition('/')
            store.client.put_object(Bucket=output_bucket, Key=f'{prefix}simulated-job/1', Body=passage.encode())
        return SimpleNamespace(pages=[SimpleNamespace(tables=[], get_text=lambda **_: passage)])

    monkeypatch.setitem(sys.modules, 'textractor',
                        SimpleNamespace(Textractor=lambda **_: SimpleNamespace(start_document_analysis=analyze)))
    monkeypatch.setitem(sys.modules, 'textractor.data.constants',
                        SimpleNamespace(TextractFeatures=SimpleNamespace(LAYOUT='LAYOUT', TABLES='TABLES')))
    aws_utils = load_ingest_module('pdf/aws_utils.py')
    monkeypatch.setattr(aws_utils, 'download_from_s3', lambda *_: None)
    writer = load_ingest_module('shared_utils/opensearch_utils.py')
    monkeypatch.setattr(writer, 'initialize_opensearch', lambda **_: search)
    for name, module in {
        'aws_utils': aws_utils,
        'ingest_helpers': load_ingest_module('shared_utils/ingest_helpers.py'),
        'langchain_aws': SimpleNamespace(BedrockEmbeddings=lambda **_: SimpleNamespace(embed_query=lambda _: [0.2])),
        'opensearch_utils': writer,
        'table_tools': SimpleNamespace(extract_table_content=lambda passage: (passage, '', ''),
                                       get_table_base64_from_pdf=None),
        'textractor.data.text_linearization_config': SimpleNamespace(TextLinearizationConfig=lambda **_: None),
    }.items():
        monkeypatch.setitem(sys.modules, name, module)
    pdf = load_ingest_module('pdf/main.py')

    def ingest(key):
        etag = store.client.head_object(Bucket=store.bucket, Key=key)['ETag']
        result = pdf.lambda_handler({'s3_uri': f's3://{store.bucket}/{key}', 'etag': etag}, CTX)
        assert result['statusCode'] == 200, result

    def bucket_keys():
        return {item['Key'] for item in store.client.list_objects_v2(Bucket=store.bucket).get('Contents', ())}

    manual = 'files-to-process/Talk.pdf'
    manual_chunks = 'chunked_jsons/Talk.pdf.json'
    store.client.put_object(Bucket=store.bucket, Key=manual, Body=b'Manual upload')
    ingest(manual)
    manual_keys = bucket_keys()
    assert {manual, manual_chunks} <= manual_keys
    assert any(key.startswith('textract-output/') for key in manual_keys)

    documents.claim_root(ROOT, 'collect-pdfs')
    progress = documents.reporter(ROOT, 'collect-pdfs')
    publications = {}
    for label in ('selected', 'neighbor'):
        url = f'{ROOT}/{label}/Talk.pdf'
        key, = store_keys_for_url(url)
        body = f'{label} passage'.encode()
        record = store.put(Record(key, url, 'file', [], sha256(body).hexdigest(), title='Talk'),
                           [('.pdf', store.stage([body]))], expected=None)
        progress.discovered(url, 'file', parent=ROOT, depth=1)
        progress.content(url, 'stored', result={'status': 'new', 'key': key, 'files': record.files,
                                                'content_sha256': record.content_sha256})
        object_key, = map(store.object_key, record.files)
        assert Path(object_key).name == 'Talk.pdf'
        publications[label] = (url, key, object_key)
        ingest(object_key)
    documents.finish(ROOT, 'collect-pdfs')
    assert search.passages() == ['Manual upload', 'neighbor passage', 'selected passage']

    target_url, target_key, target_object = publications['selected']
    neighbor_url, neighbor_key, neighbor_object = publications['neighbor']
    fresh_outputs = bucket_keys() - manual_keys - {target_object, neighbor_object}
    historical_outputs = {
        source: {
            f'textract-output/{store.bucket}/{location}{store.object_key(source)}/old-generation/Talk/prior-job/1'
            for location in ('', 'quarantine/')
        }
        for source in (target_key, neighbor_key)
    }
    for keys in historical_outputs.values():
        for key in keys:
            store.client.put_object(Bucket=store.bucket, Key=key, Body=b'Prior extraction')

    job = submit(request, **request.select(target_url, root_url=ROOT))
    worker.run(job, CTX)
    assert status(request, job)['status'] == 'deleted'

    assert documents.get(target_url) is None and store.get(target_key) is None
    assert documents.get(neighbor_url) and store.get(neighbor_key)
    assert store.read(neighbor_object.removeprefix(store.prefix)) == b'neighbor passage'
    assert search.passages() == ['Manual upload', 'neighbor passage']
    assert bucket_keys() == manual_keys | {neighbor_object} | historical_outputs[neighbor_key]
    assert not fresh_outputs
    assert pdf.is_file_processed(pdf.processed_files_table, f's3://{store.bucket}/{neighbor_object}')
    assert not pdf.is_file_processed(pdf.processed_files_table, f's3://{store.bucket}/{target_object}')
    with store.client.get_object(Bucket=store.bucket, Key=manual_chunks)['Body'] as body:
        assert b'Manual upload' in body.read()


def group_body(request, *urls, request_id=None):
    items = [request.select(url, **({'root_url': ROOT} if url != ROOT else {})) for url in urls]
    return {'items': items, **({'request_id': request_id} if request_id else {})}


def submit_group(request, *urls, request_id=None):
    body = group_body(request, *urls, request_id=request_id)
    code, result = request('POST', '/sources/delete', body=body)
    assert code == 202, result
    return result


def test_delete_failed_crawls_without_a_save_keeps_other_search_entries(indexed_workflow, monkeypatch):
    worker, documents, _, request = indexed_workflow
    failed_at = worker.clock() - 120
    documents.clock = lambda: failed_at
    documents.claim_root(ROOT, 'failed-run')
    progress = documents.reporter(ROOT, 'failed-run')
    urls = [ROOT + '/never-saved.pdf', ROOT + '/cited.pdf']
    for url in urls:
        progress.discovered(url, 'file', parent=ROOT, depth=1)
        progress.content(url, 'failed', reason='fetch_error')
    documents.finish(ROOT, 'failed-run')
    search = Search({'anonymous': {'type': 'pdf'},
                     'cited': {'type': 'pdf', 'metadata.source-url': urls[1]}})
    # An index populated only by earlier ingest versions.
    search.capabilities = {k: v for k, v in search.capabilities.items() if 'scraper-' not in k}
    worker.invalidator.opensearch = search
    worker.sleep = lambda _: pytest.fail('a verified failed fetch should not wait for search')
    monkeypatch.setattr(worker, 'queued_keys', lambda: pytest.fail('a finished deletion should not poll for more work'))
    job = submit_group(request, *urls)['operation_id']
    worker.run(job, CTX)
    deleted, unresolved = status(request, job)['items']
    assert deleted['status'] == 'deleted' and deleted['message'] == VERIFIED_EMPTY_MESSAGE
    assert unresolved['status'] == 'delete_failed' and documents.get(urls[1])
    assert documents.get(urls[0]) is None and documents.get(ROOT)
    assert set(search.docs) == {'anonymous', 'cited'} and not search.batches


@pytest.mark.parametrize('error, expected', [('index_not_found_exception', 'deleted'),
                                             ('not_found', 'delete_failed')])
def test_delete_failed_root_before_index_creation(workflow, monkeypatch, error, expected):
    from opensearchpy.exceptions import NotFoundError

    worker, documents, _, request = workflow
    url = 'https://example.org/failed'
    documents.claim_root(url, 'failed-run')
    documents.finish(url, 'failed-run', failed=True)

    def missing(**kwargs):
        raise NotFoundError(404, error, {})

    for method in ('field_caps', 'search'):
        monkeypatch.setattr(worker.invalidator.opensearch, method, missing)
    worker.sleep = lambda _: pytest.fail('an absent index should not require a search refresh')
    job = submit(request, url)
    worker.run(job, CTX)
    assert status(request, job)['status'] == expected
    assert (documents.get(url) is None) == (expected == 'deleted')


@pytest.mark.parametrize('reason, age', [('fetch_error', 0), ('error', 120)])
def test_failed_fetch_finishes_ahead_of_documents_that_still_need_a_refresh(workflow, reason, age):
    worker, documents, _, request = workflow
    now = worker.clock()
    documents.claim_root(ROOT, 'failed-run')
    progress = documents.reporter(ROOT, 'failed-run')
    empty, late = ROOT + '/no-content', ROOT + '/late.pdf'
    for url, failure_reason, failed_at in ((empty, 'fetch_error', now - 120), (late, reason, now - age)):
        documents.clock = lambda: failed_at
        progress.discovered(url, 'file', parent=ROOT, depth=1)
        progress.content(url, 'failed', reason=failure_reason)
    documents.clock = lambda: now
    documents.finish(ROOT, 'failed-run')

    key, = store_keys_for_url(late)
    search = Search({})
    search.published['late'] = {'type': 'pdf', 'metadata.scraper-key': key}
    worker.invalidator.opensearch = search
    job = submit_group(request, empty, late)['operation_id']
    advance_clock = worker.sleep
    first_wait = []

    def refresh(seconds):
        if not first_wait:
            first_wait.extend(status(request, job)['items'])
            assert documents.get(empty) is None and documents.get(late)
        advance_clock(seconds)
        search.refresh()

    worker.sleep = refresh
    worker.run(job, CTX)
    assert [item['status'] for item in first_wait] == ['deleted', 'deleting']
    assert first_wait[0]['message'] == VERIFIED_EMPTY_MESSAGE
    assert first_wait[1]['message'] == EMPTY_SEARCH_MESSAGE
    assert status(request, job)['status'] == 'deleted'
    assert documents.get(late) is None and search.batches == [['late']] and not search.docs


def test_group_keeps_per_document_results_across_failures_and_replays(workflow, monkeypatch):
    worker, documents, ddb, request = workflow
    missing = ROOT + '/missing'
    body = group_body(request, ROOT, CHILD, GRANDCHILD, missing,
                      request_id='12345678-1234-4567-89ab-123456789012')
    code, group = request('POST', '/sources/delete', body=body)
    assert code == 202
    op = group['operation_id']
    assert [m['status'] for m in group['items']] == ['queued', 'queued', 'queued', 'delete_failed']
    assert ddb.scan(TableName='deletions', Select='COUNT')['Count'] == 1
    assert all(documents.get(url)['delete_operation_id'] == op for url in (ROOT, CHILD, GRANDCHILD))
    documents.table.update_item(Key={'item_url': GRANDCHILD}, UpdateExpression='SET source_version = :new',
                                ExpressionAttributeValues={':new': 'recrawled'})
    complete = worker.complete

    def lose_response(*args):
        complete(*args)
        raise RuntimeError('Lost the response after committing the document deletion')

    monkeypatch.setattr(worker, 'complete', lose_response)
    worker.run(op, CTX)
    actual = status(request, op)
    assert actual['status'] == 'delete_failed'
    assert [item['status'] for item in actual['items']] == ['delete_failed', 'deleted', 'delete_failed', 'delete_failed']
    assert 'before deleting its root' in actual['items'][0]['message']
    assert 'changed' in actual['items'][2]['message']
    assert documents.get(CHILD) is None and documents.get(ROOT)
    assert documents.get(GRANDCHILD)['source_version'] == 'recrawled'
    worker.run(op, CTX)
    assert status(request, op) == actual
    assert request('POST', '/sources/delete', body=body) == (202, actual)
    retry = submit_group(request, GRANDCHILD)['operation_id']
    assert retry != op
    worker.run(retry, CTX)
    assert status(request, retry)['items'][0]['status'] == 'deleted'
    assert documents.get(ROOT)


def test_group_shares_post_fence_inventory_and_removes_late_passages(workflow, monkeypatch):
    from test_deletion import saved, put

    worker, documents, ddb, request = workflow
    store = worker.store
    urls = [ROOT + '/one.pdf', ROOT + '/two.pdf']
    neighbor = {'type': 'pdf', 'metadata.scraper-key': 'files/neighbor'}
    search = Search({'neighbor': neighbor})
    worker.invalidator.opensearch = search
    uris, routes = set(), set()
    for i, url in enumerate(urls):
        key, obj = saved(store, url, name='Paper.pdf')
        put(store, obj)
        uri = 's3://' + store.bucket + '/' + obj
        ddb.put_item(TableName='processed', Item={'s3_uri': {'S': uri}})
        uris.add(uri)
        routes.update(identity_ids(url, (key,)))
        documents.table.put_item(Item={'item_url': url, 'root_url': ROOT, 'store_key': key, 'item_type': 'pdf',
                                       'item_status': 'crawl_success', 'crawl_ts': '2026-01-01T00:00:00Z'})
        search.published[str(i)] = {'type': 'pdf', 'metadata.scraper-key': key}
    neighbor_uri = store.uri('files/neighbor/old/Paper.pdf')
    ddb.put_item(TableName='processed', Item={'s3_uri': {'S': neighbor_uri}})
    group = submit_group(request, *urls)
    op = group['operation_id']
    original_scan, original_get = ddb.scan, ddb.get_item
    scans, verified, polls = [], [], []
    elapsed = 0
    worker.monotonic = lambda: elapsed

    def scan(**args):
        table = args['TableName']
        if table in (worker.locks, documents.table.name, 'processed'):
            fenced = {identity for identity in routes if 'lease_key' in worker.read(worker.locks, lock_key(identity))}
            scans.append((table, fenced))
        return original_scan(**args)

    def get_item(**args):
        if args['TableName'] == 'processed':
            assert args['ConsistentRead']
            verified.append(args['Key']['s3_uri']['S'])
        return original_get(**args)

    def sleep(interval):
        nonlocal elapsed
        elapsed += interval
        if elapsed == 5:
            assert all(m['message'] == EMPTY_SEARCH_MESSAGE for m in status(request, op)['items'])
            assert all('delete_owner' in worker.read(worker.locks, lock_key(item_id(url))) for url in urls)
            # The runner holds the storage fence, but independent documents can queue.
            queued = submit_group(request, CHILD)
            assert queued['status'] == 'queued'
        if elapsed > 75:
            polls.append(interval)
            assert {i for batch in search.batches for i in batch} == {'0', '1'}
        if elapsed >= 75:
            search.refresh()

    monkeypatch.setattr(ddb, 'scan', scan)
    monkeypatch.setattr(ddb, 'get_item', get_item)
    worker.sleep = sleep
    worker.run(op, CTX)
    outcome = status(request, op)
    assert outcome['status'] == 'deleted'
    assert all(m['status'] == 'deleted' and 'message' not in m for m in outcome['items'])
    assert all(documents.get(url) is None for url in urls)
    assert scans == [(worker.locks, set()), (worker.locks, routes),
                     (documents.table.name, routes), ('processed', routes)]
    assert set(verified) == uris
    assert elapsed == 77 and polls == [2]
    assert search.docs == {'neighbor': neighbor}
    assert original_get(TableName='processed', Key={'s3_uri': {'S': neighbor_uri}}).get('Item')


def test_group_keeps_an_alias_admitted_between_its_writer_checks(workflow, monkeypatch):
    from contextlib import ExitStack

    from test_deletion import put, saved

    worker, documents, ddb, request = workflow
    store = worker.store
    ready, shared = ROOT + '/ready.pdf', ROOT + '/shared.pdf'
    alias = shared.replace('://', '://www.')
    search = Search({})
    worker.invalidator.opensearch = search
    files = {}
    for url in (ready, shared):
        key, object_key = saved(store, url, name='Paper.pdf')
        put(store, object_key)
        uri = f's3://{store.bucket}/{object_key}'
        ddb.put_item(TableName='processed', Item={'s3_uri': {'S': uri}})
        documents.table.put_item(Item={'item_url': url, 'root_url': ROOT, 'store_key': key, 'item_type': 'pdf',
                                       'item_status': 'crawl_success'})
        search.docs[url] = {'type': 'pdf', 'metadata.scraper-key': key}
        files[url] = key, uri
    shared_key, shared_uri = files[shared]
    assert store_keys_for_url(alias) == (shared_key,)

    job = submit_group(request, ready, shared)['operation_id']
    advance = worker.sleep
    original_scan = ddb.scan
    writer_started = False
    with scraper_writer(CTX, root_url=ROOT), ExitStack() as writers:
        def scan(**params):
            nonlocal writer_started
            result = original_scan(**params)
            if params['TableName'] == worker.locks and not writer_started:
                writers.enter_context(source_writer((shared_key,), url=alias, next_root=ROOT))
                writer_started = True
            return result

        def sleep(seconds):
            if documents.get(alias) is None:
                assert writer_started
                assert 'delete_owner' in worker.read(worker.locks, lock_key(item_id(shared)))
                documents.table.put_item(Item={'item_url': alias, 'root_url': ROOT, 'store_key': shared_key,
                                               'item_status': 'crawl_success', 'item_type': 'pdf'})
                writers.close()
            search.refresh()
            advance(seconds)

        worker.sleep = sleep
        monkeypatch.setattr(ddb, 'scan', scan)
        worker.run(job, CTX)

    outcome = status(request, job)
    assert outcome['status'] == 'deleted'
    assert 'Shared content' in outcome['items'][1]['message']
    assert not documents.get(ready) and not documents.get(shared) and documents.get(alias)
    assert store.get(files[ready][0]) is None and store.get(shared_key)
    assert ddb.get_item(TableName='processed', Key={'s3_uri': {'S': shared_uri}}).get('Item')
    assert set(search.docs) == {shared}


def test_stale_member_yields_until_other_member_finishes(indexed_workflow):
    from test_deletion import saved

    worker, documents, ddb, request = indexed_workflow
    search = Search({})
    worker.invalidator.opensearch = search
    urls = [ROOT + '/stale.pdf', ROOT + '/ready.pdf']
    for url in urls:
        key, _ = saved(worker.store, url, name='Paper.pdf')
        documents.table.put_item(Item={'item_url': url, 'root_url': ROOT, 'store_key': key,
                                       'item_type': 'pdf', 'item_status': 'crawl_success'})
        search.published[url] = {'type': 'pdf', 'metadata.scraper-key': key}
    op = submit_group(request, *urls)['operation_id']
    elapsed = 0
    worker.monotonic = lambda: elapsed
    ctx = SimpleNamespace(aws_request_id='worker', get_remaining_time_in_millis=lambda: (100 - elapsed) * 1000)
    advance = worker.sleep

    def sleep(interval):
        nonlocal elapsed
        elapsed += interval
        if elapsed == 75:
            search.refresh()
        if elapsed >= 77:
            # Simulate a replica that keeps only the first document visible.
            search.pending.discard(urls[0])
            search.refresh()
        if elapsed == 79:
            result = status(request, op)
            assert result['status'] == 'deleting'
            assert [m['status'] for m in result['items']] == ['deleting', 'deleted']

    worker.sleep = sleep
    worker.run(op, ctx)
    result = status(request, op)
    assert result['status'] == 'deleting'
    assert [m['status'] for m in result['items']] == ['deleting', 'deleted']
    assert documents.get(urls[0]) and documents.get(urls[1]) is None
    assert search.docs.keys() == {urls[0]}

    saved = ddb.get_item(TableName='deletions', Key={'operation_id': {'S': op}})['Item']
    advance(int(saved['deadline']['N']) - worker.clock() + 1)
    worker.monotonic = worker.clock

    def refresh(interval):
        advance(interval)
        search.refresh()

    worker.sleep = refresh
    worker.resume_abandoned(CTX)
    assert status(request, op)['status'] == 'deleted'
    assert all(documents.get(url) is None for url in urls)
    assert not search.docs


@pytest.mark.parametrize('queue_remaining', [1, 3600])
def test_worker_claim_sets_one_deadline_even_if_interrupted(workflow, monkeypatch, queue_remaining):
    worker, documents, ddb, request = workflow
    op = submit_group(request, CHILD, GRANDCHILD)['operation_id']
    queued_until = int(worker.clock()) + queue_remaining
    ddb.update_item(TableName='deletions', Key={'operation_id': {'S': op}}, UpdateExpression='SET deadline = :until',
                    ExpressionAttributeValues={':until': {'N': str(queued_until)}})
    for url in (CHILD, GRANDCHILD):
        documents.table.update_item(Key={'item_url': url}, UpdateExpression='SET delete_deadline = :until',
                                    ExpressionAttributeValues={':until': queued_until})

    class Interrupted(BaseException):
        pass

    def stop(**params):
        assert params['TableName'] == worker.locks
        raise Interrupted()

    monkeypatch.setattr(ddb, 'scan', stop)
    with pytest.raises(Interrupted):
        worker.run(op, CTX)
    job = ddb.get_item(TableName='deletions', Key={'operation_id': {'S': op}}, ConsistentRead=True)['Item']
    claimed_until = int(job['deadline']['N'])
    assert claimed_until != queued_until
    assert all(documents.get(url)['delete_deadline'] == claimed_until for url in (CHILD, GRANDCHILD))
    assert all(documents.get(url)['delete_status'] == 'deleting' for url in (CHILD, GRANDCHILD))


def test_group_rechecks_processed_entries_after_deletion(workflow, monkeypatch):
    from test_deletion import saved

    worker, documents, ddb, request = workflow
    key, obj = saved(worker.store, CHILD, key=store_keys_for_url(CHILD)[0], name='Old.txt')
    uri = f's3://{worker.store.bucket}/{obj}'
    ddb.put_item(TableName='processed', Item={'s3_uri': {'S': uri}})
    monkeypatch.setattr(worker.invalidator, 'clear_processed', lambda uris, check: None)
    op = submit_group(request, CHILD, GRANDCHILD)['operation_id']
    worker.run(op, CTX)
    items = status(request, op)['items']
    assert [i['status'] for i in items] == ['delete_failed', 'deleted']
    assert documents.get(CHILD) and worker.store.get(key)
    assert ddb.get_item(TableName='processed', Key={'s3_uri': {'S': uri}})['Item']
    assert documents.get(GRANDCHILD) is None


def test_separate_request_can_finish_while_the_first_waits_for_search(indexed_workflow):
    from test_deletion import saved

    worker, documents, ddb, request = indexed_workflow
    first, second = ROOT + '/first.pdf', ROOT + '/second.pdf'
    search = Search({})
    worker.invalidator.opensearch = search
    for url in (first, second):
        key, _ = saved(worker.store, url, name='Paper.pdf')
        documents.table.put_item(Item={'item_url': url, 'root_url': ROOT, 'store_key': key,
                                       'item_type': 'pdf', 'item_status': 'crawl_success'})
        search.published[url] = {'type': 'pdf', 'metadata.scraper-key': key}
    first_job = submit_group(request, first)['operation_id']
    second_job = None
    elapsed = 0
    worker.monotonic = lambda: elapsed
    advance_clock = worker.sleep

    def sleep(interval):
        nonlocal elapsed, second_job
        elapsed += interval
        advance_clock(interval)
        if elapsed == 5:
            assert status(request, first_job)['progress'] == {'phase': 'waiting_for_search'}
            queued = submit_group(request, second)
            assert queued['status'] == 'queued'
            second_job = queued['operation_id']
        if elapsed == 10:
            assert status(request, second_job)['progress'] == {'phase': 'waiting_for_search'}
            for url in (first, second):
                lock = worker.read(worker.locks, lock_key(item_id(url)))
                assert lock['delete_owner'] == {'S': CTX.aws_request_id}
        if elapsed >= 75:
            search.pending.discard(first)
            search.refresh()
        if second_job and status(request, second_job)['status'] == 'deleted' and first in search.docs:
            assert status(request, first_job)['status'] == 'deleting'
            search.docs.pop(first)

    worker.sleep = sleep
    worker.run(first_job, CTX)
    assert elapsed < 2 * VISIBILITY_DELAY and not search.docs
    assert all(status(request, job)['status'] == 'deleted' for job in (first_job, second_job))
    assert all(documents.get(url) is None for url in (first, second))
    worker.run(second_job, CTX)  # Its own stream delivery is still safe to process.
    assert search.batches == [[first], [second]]


@pytest.mark.parametrize('index_exists', (True, False), ids=('existing-index', 'late-index'))
def test_deletion_waits_for_journal_evidence_past_the_search_visibility_window(journal_workflow, monkeypatch, index_exists):
    from opensearchpy.exceptions import NotFoundError
    from test_deletion import put, saved

    worker, documents, ddb, request = journal_workflow
    table = worker.invalidator.index_writes_table
    url = ROOT + '/pending.pdf'
    store = worker.store
    key, object_key = saved(store, url, name='Pending.pdf', marker=True, journal=True)
    put(store, object_key)
    documents.table.put_item(Item={'item_url': url, 'root_url': ROOT, 'store_key': key, 'item_type': 'pdf',
                                   'item_status': 'crawl_success', 'tracked_with_ingest_ids': True})
    ddb.put_item(TableName=table, Item={
        'source_key': {'S': key}, 'write_id': {'S': 'accepted-batch'}, 'file_id': {'S': file_id(object_key)},
        'accepted_ids': {'L': [{'S': 'delayed'}]},
    })
    passage = {'type': 'pdf', 'metadata.scraper-key': key}
    search = Search({'visible': passage})
    worker.invalidator.opensearch = search
    job = submit(request, url, root_url=ROOT)
    started = worker.monotonic()
    advance_clock = worker.sleep
    reveal_at = VISIBILITY_DELAY + 15
    delayed_published = False

    def index_response(method):
        def response(**kwargs):
            if not index_exists and not delayed_published:
                raise NotFoundError(404, 'index_not_found_exception', {})
            return method(**kwargs)
        return response

    for method in ('search', 'field_caps'):
        monkeypatch.setattr(search, method, index_response(getattr(search, method)))

    def sleep(interval):
        nonlocal delayed_published
        advance_clock(interval)
        elapsed = worker.monotonic() - started
        if VISIBILITY_DELAY <= elapsed < reveal_at:
            assert status(request, job)['status'] == 'deleting'
            assert documents.get(url) and store.read(object_key.removeprefix(store.prefix)) == b'contents'
            assert search.docs == {'visible': passage} and not search.batches
        if elapsed >= reveal_at and not delayed_published:
            search.published['delayed'] = passage
            delayed_published = True
        search.refresh()

    worker.sleep = sleep
    worker.run(job, CTX)
    assert status(request, job)['status'] == 'deleted'
    assert documents.get(url) is None and store.get(key) is None
    assert list(store._objects_under(key, quarantine=False)) == []
    assert not search.docs and search.batches == [['delayed'], ['visible']]
    assert not ddb.scan(TableName=table)['Items']


def test_branch_replays_after_the_journalled_manifest_is_removed(journal_workflow, monkeypatch):
    from test_deletion import put, saved

    worker, documents, ddb, request = journal_workflow
    parent = ROOT + '/interrupted-branch'
    child = parent + '/paper.pdf'
    store = worker.store
    key, object_key = saved(store, child, name='Paper.pdf', marker=True, journal=True)
    put(store, object_key)
    documents.table.put_item(Item={'item_url': parent, 'parent_url': ROOT, 'root_url': ROOT, 'item_type': 'page',
                                   'item_status': 'crawl_failed', 'tracked_with_ingest_ids': True,
                                   'tracked_with_index_journal': True})
    documents.table.put_item(Item={'item_url': child, 'parent_url': parent, 'root_url': ROOT, 'item_type': 'pdf',
                                   'item_status': 'crawl_success', 'tracked_with_ingest_ids': True})
    code, queued = request('POST', '/sources/delete', body=branch_request(request, parent, root_url=ROOT))
    assert code == 202
    job = queued['operation_id']

    def interrupt(*_):
        raise WorkerTimeExhausted

    with monkeypatch.context() as stop:
        stop.setattr(worker, 'complete_descendant', interrupt)
        worker.run(job, CTX)

    assert store.get(key) is None and documents.get(child)
    assert status(request, job)['status'] == 'deleting'
    operation = ddb.get_item(TableName=worker.operations, Key={'operation_id': {'S': job}})['Item']
    worker.sleep(int(operation['deadline']['N']) - worker.clock() + 1)
    worker.resume_abandoned(SimpleNamespace(aws_request_id='replacement',
                                            get_remaining_time_in_millis=CTX.get_remaining_time_in_millis))
    assert status(request, job)['status'] == 'deleted'
    assert documents.get(child) is None and documents.get(parent) is None


@pytest.mark.parametrize('tracked', (True, False), ids=('journalled-source', 'historical-source'))
def test_branch_deletion_uses_crawl_evidence_for_skipped_documents(journal_workflow, monkeypatch, tracked):
    worker, documents, _, request = journal_workflow
    if tracked:
        monkeypatch.setenv('INDEX_WRITES_TABLE', worker.invalidator.index_writes_table)
    root = 'https://example.org/empty-source'
    skipped = root + '/empty'
    failed = root + '/unavailable'
    documents.claim_root(root, 'empty-run')
    progress = documents.reporter(root, 'empty-run')
    progress.content(root, 'skipped', reason='no_text')
    progress.discovered(skipped, 'page', parent=root)
    progress.content(skipped, 'skipped', reason='no_text')
    progress.discovered(failed, 'page', parent=root)
    progress.discovery(failed, 'failed', reason='fetch_error')
    documents.finish(root, 'empty-run', failed_documents=1)

    job = submit(request, **branch_request(request, root))
    worker.run(job, CTX)
    outcome = status(request, job)
    if tracked:
        assert outcome['status'] == 'deleted'
        assert all(documents.get(url) is None for url in (root, skipped, failed))
    else:
        assert outcome['status'] == 'delete_failed' and 'index history' in outcome['message']
        assert all(documents.get(url) for url in (root, skipped, failed))


def test_interrupted_discovery_keeps_journal_coverage_from_creation(journal_workflow, monkeypatch):
    worker, documents, _, request = journal_workflow
    child = ROOT + '/interrupted-discovery'
    run = 'journalled-crawl'
    monkeypatch.setenv('TRACK_SOURCE_INGESTION', 'true')
    monkeypatch.setenv('INDEX_WRITES_TABLE', worker.invalidator.index_writes_table)
    client = documents.table.meta.client
    transact = client.transact_write_items

    def lose_response(*, TransactItems):
        creates_child = any(action.get('Update', {}).get('Key') == {'item_url': child}
                            for action in TransactItems)
        response = transact(TransactItems=TransactItems)
        if creates_child:
            raise ConnectionError('Discovery response was lost')
        return response

    with scraper_writer(CTX, run, start=True, root_url=ROOT):
        documents.claim_root(ROOT, run)
        progress = documents.reporter(ROOT, run)
        with monkeypatch.context() as interrupted:
            interrupted.setattr(client, 'transact_write_items', lose_response)
            with pytest.raises(ConnectionError, match='Discovery response was lost'):
                progress.discovered(child, 'page', parent=ROOT)

        progress = documents.reporter(ROOT, run)
        progress.discovered(child, 'page', parent=ROOT)
        progress.content(child, 'skipped', reason='no_text')
        progress.discovered(GRANDCHILD, 'page', parent=CHILD)
        progress.content(GRANDCHILD, 'skipped', reason='no_text')
        documents.finish(ROOT, run)

    old_job = submit(request, **request.select(GRANDCHILD, root_url=ROOT))
    worker.run(old_job, CTX)
    old_result = status(request, old_job)
    assert old_result['status'] == 'delete_failed' and 'index history' in old_result['message']
    assert documents.get(GRANDCHILD)

    new_job = submit(request, **request.select(child, root_url=ROOT))
    worker.run(new_job, CTX)
    new_result = status(request, new_job)
    assert new_result['status'] == 'deleted', new_result
    assert documents.get(child) is None


def test_branch_stops_for_unresolved_journal_writes_and_releases_its_lease(journal_workflow):
    from test_deletion import put, saved

    worker, documents, ddb, request = journal_workflow
    root = 'https://example.org/repair-source'
    repair, waiting = root + '/repair.pdf', root + '/waiting.pdf'
    documents.claim_root(root, 'crawl')
    progress = documents.reporter(root, 'crawl')
    contents = {}
    for url in (repair, waiting):
        key, object_key = saved(worker.store, url, name='Paper.pdf', marker=True, journal=True)
        contents[key] = object_key
        put(worker.store, object_key)
        progress.discovered(url, 'file', parent=root)
        progress.content(url, 'stored', result={'status': 'new', 'key': key})
        outcome = ({'dispatched_at': {'N': '1'}} if url == repair
                   else {'accepted_ids': {'L': [{'S': 'not-yet-visible'}]}})
        ddb.put_item(TableName=worker.invalidator.index_writes_table, Item={
            'source_key': {'S': key}, 'write_id': {'S': 'unresolved'}, 'file_id': {'S': file_id(object_key)},
            'expected': {'N': '2'}, **outcome,
        })
    documents.finish(root, 'crawl')

    started = worker.monotonic()
    advance_clock = worker.sleep

    def sleep(seconds):
        advance_clock(seconds)
        assert worker.monotonic() - started <= VISIBILITY_DELAY

    worker.sleep = sleep
    job = submit(request, **branch_request(request, root))
    worker.run(job, CTX)
    outcome = status(request, job)
    assert outcome['status'] == 'delete_failed' and repair in outcome['message'] and 'need repair' in outcome['message']
    assert all(documents.get(url) for url in (root, repair, waiting))
    journal = ddb.scan(TableName=worker.invalidator.index_writes_table)['Items']
    assert set(contents) == {row['source_key']['S'] for row in journal}
    assert all(worker.store.read(path.removeprefix(worker.store.prefix)) == b'contents' for path in contents.values())
    assert 'Item' not in ddb.get_item(TableName=worker.locks, Key={'PK': {'S': 'ingest-lock'}})


@pytest.mark.parametrize('proof', ('rebuilt', 'original', 'unidentified-citation'))
def test_historical_branch_deletion_checks_the_active_index_generation(journal_workflow, proof):
    from i2cc_scraper.aws.index_generation import COMPLETED_FIELD, GENERATION_FIELD
    from test_deletion import put, saved

    worker, documents, _, request = journal_workflow
    key, object_key = saved(worker.store, GRANDCHILD, name='Page.txt')
    put(worker.store, object_key)
    search = Search({'current': {'type': 'text', 'metadata.scraper-key': key}, 'unrelated': {'type': 'text'}})
    if proof != 'original':
        worker.invalidator.index = 'index-rebuild-' + 'a' * 32
        search.indices = SimpleNamespace(get_mapping=lambda *, index: {
            index: {'mappings': {'_meta': {GENERATION_FIELD: index, COMPLETED_FIELD: index}}},
        })
    if proof == 'unidentified-citation':
        search.docs['cited'] = {'type': 'text', 'metadata.source-url': GRANDCHILD}
    worker.invalidator.opensearch = search
    advance_clock = worker.sleep

    def sleep(seconds):
        advance_clock(seconds)
        search.refresh()

    worker.sleep = sleep
    job = submit(request, **branch_request(request, ROOT))
    worker.run(job, CTX)
    outcome = status(request, job)
    if proof == 'rebuilt':
        assert outcome['status'] == 'deleted', outcome
        assert search.docs == {'unrelated': {'type': 'text'}}
        assert worker.store.get(key) is None
        assert all(documents.get(url) is None for url in (ROOT, CHILD, GRANDCHILD))
    else:
        assert outcome['status'] == 'delete_failed'
        if proof == 'unidentified-citation':
            assert 'cite this document' in outcome['message']
        assert 'current' in search.docs and not search.batches and worker.store.get(key)
        assert all(documents.get(url) for url in (ROOT, CHILD, GRANDCHILD))


def test_root_waits_for_its_queued_children(indexed_workflow):
    worker, documents, _, request = indexed_workflow
    children = submit_group(request, CHILD, GRANDCHILD)['operation_id']
    root = submit(request, ROOT)
    worker.run(children, CTX)
    assert status(request, children)['status'] == 'deleted'
    assert status(request, root)['status'] == 'deleting' and documents.get(ROOT)
    worker.run(root, CTX)
    assert status(request, root)['status'] == 'deleted' and documents.get(ROOT) is None


def test_item_deletes_run_during_ingest_and_use_independent_leases(indexed_workflow, monkeypatch):
    from botocore.exceptions import ClientError
    from src.ingest.writer_gate import writer as ingest_writer
    from test_deletion import saved, put

    worker, documents, ddb, request = indexed_workflow
    monkeypatch.setenv('SCRAPER_PREFIX', worker.store.prefix)
    ddb.put_item(TableName='locks', Item={'PK': {'S': 'ingest-lock'}, 'execution_arn': {'S': 'current-ingestion'}})
    first_url, second_url = ROOT + '/first.pdf', ROOT + '/second.pdf'
    files = {}
    search = Search({})
    worker.invalidator.opensearch = search
    for url in (first_url, second_url):
        key, object_key = saved(worker.store, url, name='Paper.pdf', marker=True)
        put(worker.store, object_key)
        etag = worker.store.client.head_object(Bucket=worker.store.bucket, Key=object_key)['ETag']
        files[url] = key, f's3://{worker.store.bucket}/{object_key}', etag
        search.docs[url] = {'type': 'pdf', 'metadata.scraper-key': key}
        documents.table.put_item(Item={'item_url': url, 'root_url': ROOT, 'store_key': key, 'item_type': 'pdf',
                                       'item_status': 'crawl_success', 'tracked_with_ingest_ids': True,
                                       'ingest_identity_since_creation': True, 'source_scope_safe': True})
    first_job = submit_group(request, first_url)['operation_id']
    second_job = None
    advance_clock = worker.sleep
    elapsed = 0
    worker.monotonic = lambda: elapsed

    def lease(url):
        return worker.read(worker.locks, lock_key(item_id(url)))

    def sleep(seconds):
        nonlocal elapsed, second_job
        elapsed += seconds
        advance_clock(seconds)
        if second_job is None:
            assert lease(first_url)['delete_owner'] == {'S': CTX.aws_request_id}
            with pytest.raises(RuntimeError, match='being deleted'):
                with ingest_writer(60, *files[first_url][1:]):
                    pytest.fail('ingestion acquired the deleting source')
            with ingest_writer(60, *files[second_url][1:]):
                pass
            second_job = submit_group(request, second_url)['operation_id']
        elif elapsed < 75:
            assert lease(second_url)['delete_owner'] == {'S': CTX.aws_request_id}
        search.refresh()

    worker.sleep = sleep
    worker.run(first_job, CTX)
    assert elapsed < 150
    assert all(status(request, job)['status'] == 'deleted' for job in (first_job, second_job))
    assert all(documents.get(url) is None and 'delete_owner' not in lease(url) for url in files)
    assert ddb.get_item(TableName='locks', Key={'PK': {'S': 'ingest-lock'}})['Item']['execution_arn'] == {
        'S': 'current-ingestion'}
    assert not search.docs
    with pytest.raises(ClientError):
        with ingest_writer(60, *files[first_url][1:]):
            pytest.fail('a queued ingestion started after its source object was deleted')


def test_extensionless_page_deletes_during_full_ingestion(workflow):
    worker, documents, ddb, request = workflow
    page, _ = store_keys_for_url(CHILD)
    progress = documents.reporter(ROOT, 'crawl')
    progress.content(CHILD, 'stored', result={'status': 'new', 'key': page, 'ingest_identity_since_creation': True})
    ddb.put_item(TableName='locks', Item={'PK': {'S': 'ingest-lock'}, 'execution_arn': {'S': 'ingesting'}})

    code, job = request('POST', '/sources/delete', body=group_body(request, CHILD))
    assert code == 202
    worker.run(job['operation_id'], CTX)
    assert status(request, job['operation_id'])['status'] == 'deleted'
    assert documents.get(CHILD) is None


def test_old_crawl_cannot_republish_a_deleted_source(workflow, monkeypatch):
    from i2cc_scraper.aws import writer_gate
    from test_deletion import saved

    worker, documents, _, request = workflow
    url = ROOT + '/history.pdf'
    key, _ = saved(worker.store, url, name='Paper.pdf', marker=True)
    documents.table.put_item(Item={'item_url': url, 'root_url': ROOT, 'store_key': key, 'item_type': 'pdf',
                                   'item_status': 'crawl_success', 'tracked_with_ingest_ids': True,
                                   'ingest_identity_since_creation': True, 'source_scope_safe': True})
    monkeypatch.setattr(writer_gate, 'time', SimpleNamespace(time=worker.clock))
    with scraper_writer(CTX, 'old-crawl', start=True):
        pass
    job = submit(request, url, root_url=ROOT)
    worker.run(job, CTX)
    assert status(request, job)['status'] == 'deleted'
    worker.sleep(1)

    with scraper_writer(CTX, 'old-crawl'):
        with pytest.raises(SourceDeletionInProgress):
            with source_writer((key,)):
                pytest.fail('a queued crawl acquired the deleted source')
    with scraper_writer(CTX, 'new-crawl', start=True):
        with source_writer((key,)):
            pass


@pytest.mark.parametrize('stale_read', [False, True], ids=['reserve', 'promote'])
def test_crawl_delayed_past_lease_release_cannot_recreate_the_deleted_child(workflow, monkeypatch, stale_read):
    worker, documents, _, request = workflow
    api = request.api
    original = api.ddb.get_item(TableName=worker.documents, Key={'item_url': {'S': GRANDCHILD}})
    job = submit(request, **request.select(GRANDCHILD, root_url=ROOT))
    clock = int(worker.clock())
    get_item = api.ddb.get_item
    waited = False
    executions = []

    def read_after_deletion(**params):
        nonlocal waited, clock
        if not waited and params['TableName'] == worker.documents:
            assert params['Key'] == {'item_url': {'S': GRANDCHILD}}
            waited = True
            worker.run(job, CTX)
            clock = int(worker.clock()) + 1
            if stale_read:
                return original
        return get_item(**params)

    def start_execution(**params):
        executions.append(json.loads(params['input']))
        return {'executionArn': 'crawl-execution'}

    def clock_iso():
        return datetime.fromtimestamp(clock, UTC).isoformat(timespec='milliseconds').replace('+00:00', 'Z')

    monkeypatch.setattr(api.ddb, 'get_item', read_after_deletion)
    monkeypatch.setattr(api, 'time', lambda: clock)
    monkeypatch.setattr(api, 'now_iso', clock_iso)
    monkeypatch.setattr(api, 'sfn', SimpleNamespace(start_execution=start_execution))

    code, _ = request('POST', '/crawl', body={'url': GRANDCHILD})
    assert status(request, job)['status'] == 'deleted'
    assert code == 409
    assert documents.get(GRANDCHILD) is None
    assert not executions

    code, _ = request('POST', '/crawl', body={'url': GRANDCHILD})
    assert code == 202
    assert documents.get(GRANDCHILD)['list_key'] == 'ROOT'
    assert executions == [{'url': GRANDCHILD, 'depth': 1, 'requested_at': clock_iso()}]


def test_item_delete_retries_a_source_being_written(workflow):
    from test_deletion import saved

    worker, documents, ddb, request = workflow
    url = ROOT + '/busy.pdf'
    key, _ = saved(worker.store, url, name='Paper.pdf', marker=True)
    documents.table.put_item(Item={'item_url': url, 'root_url': ROOT, 'store_key': key, 'item_type': 'pdf',
                                   'item_status': 'crawl_success', 'tracked_with_ingest_ids': True,
                                   'ingest_identity_since_creation': True, 'source_scope_safe': True})
    writer_key = lock_key('writer#ingest#busy')
    ddb.put_item(TableName='locks', Item={**writer_key, 'writer_identities': {'SS': sorted(identity_ids(store_keys=(key,)))},
                                         'expires_at': {'N': str(int(worker.clock()) + 60)}})
    job = submit(request, url, root_url=ROOT)
    worker.run(job, CTX)
    outcome = status(request, job)
    assert outcome['status'] == 'deleting' and 'write or deletion' in outcome['message']
    assert not worker.read(worker.locks, lock_key(item_id(url)))
    assert documents.get(url) and worker.store.get(key)
    ddb.delete_item(TableName=worker.locks, Key=writer_key)
    retry(worker, job)
    assert status(request, job)['status'] == 'deleted'
    assert documents.get(url) is None and worker.store.get(key) is None


def test_queue_lookup_failure_preserves_stream_delivery(indexed_workflow, monkeypatch):
    worker, _, ddb, request = indexed_workflow
    first = submit_group(request, CHILD)['operation_id']
    second = submit_group(request, GRANDCHILD)['operation_id']

    def unavailable(**kwargs):
        raise ddb.exceptions.ResourceNotFoundException({'Error': {'Code': 'ResourceNotFoundException'}}, 'Query')

    monkeypatch.setattr(ddb, 'query', unavailable)
    worker.run(first, CTX)
    assert status(request, first)['status'] == 'deleted'
    assert status(request, second)['status'] == 'queued'
    worker.run(second, CTX)
    assert status(request, second)['status'] == 'deleted'


def test_transient_queue_lookup_failure_does_not_serialize_deletions(indexed_workflow, monkeypatch):
    worker, documents, ddb, request = indexed_workflow
    sibling = ROOT + '/other'
    documents.table.put_item(Item={'item_url': sibling, 'root_url': ROOT, 'item_type': 'page',
                                   'item_status': 'crawl_success'})
    first = submit_group(request, CHILD)['operation_id']
    query = ddb.query
    advance_clock = worker.sleep
    unavailable = True
    elapsed = 0
    waiting_jobs = []
    overlap = []

    def lookup(**kwargs):
        nonlocal unavailable
        if unavailable and kwargs.get('IndexName') == worker.queue_index:
            unavailable = False
            raise ddb.exceptions.ResourceNotFoundException(
                {'Error': {'Code': 'ResourceNotFoundException'}}, 'Query',
            )
        return query(**kwargs)

    def sleep(seconds):
        nonlocal elapsed
        elapsed += seconds
        if not waiting_jobs:
            waiting_jobs.extend(submit_group(request, url)['operation_id'] for url in (GRANDCHILD, sibling))
        if elapsed == 10:
            overlap.extend(status(request, job)['status'] for job in (first, *waiting_jobs))
        advance_clock(seconds)

    monkeypatch.setattr(ddb, 'query', lookup)
    worker.sleep = sleep
    worker.run(first, CTX)
    assert overlap == ['deleting', 'deleting', 'deleting']
    assert all(status(request, job)['status'] == 'deleted' for job in (first, *waiting_jobs))


def test_twenty_five_documents_and_following_selection_use_separate_jobs(indexed_workflow, monkeypatch):
    worker, documents, ddb, request = indexed_workflow
    urls = [ROOT + f'/agenda-{i}.pdf' for i in range(26)]
    with documents.table.batch_writer() as batch:
        for url in urls:
            batch.put_item(Item={'item_url': url, 'root_url': ROOT, 'item_type': 'pdf', 'item_status': 'crawl_success'})
    first = submit_group(request, *urls[:25])['operation_id']
    last = submit_group(request, urls[25])['operation_id']
    assert first != last and ddb.scan(TableName='deletions', Select='COUNT')['Count'] == 2
    original_scan = ddb.scan
    lock_scans = 0

    def scan(**params):
        nonlocal lock_scans
        if params['TableName'] == worker.locks:
            lock_scans += 1
        return original_scan(**params)

    monkeypatch.setattr(ddb, 'scan', scan)
    worker.run(first, CTX)
    assert status(request, first)['status'] == 'deleted'
    assert all(m['status'] == 'deleted' for m in status(request, first)['items'])
    assert status(request, last)['status'] == 'deleted'
    assert documents.get(ROOT) and all(documents.get(url) is None for url in urls)
    assert lock_scans == 4


def test_mixed_selection_finishes_uncontended_items_and_recovers_a_busy_item(workflow):
    worker, documents, ddb, request = workflow
    unrelated = ROOT + '/unrelated'
    documents.claim_root(unrelated, 'unrelated-crawl')
    documents.finish(unrelated, 'unrelated-crawl')
    put_item_lease(ddb, CHILD, expires=worker.clock() + 300)
    code, job = request('POST', '/sources/delete', body={
        'items': [request.select(CHILD, root_url=ROOT), request.select(unrelated)],
    })
    assert code == 202
    operation = job['operation_id']
    worker.run(operation, CTX)
    outcome = status(request, operation)
    assert [item['status'] for item in outcome['items']] == ['deleting', 'deleted']
    assert documents.get(CHILD) and documents.get(unrelated) is None

    ddb.delete_item(TableName=worker.locks, Key=lock_key(item_id(CHILD)))
    retry(worker, operation)
    outcome = status(request, operation)
    assert [item['status'] for item in outcome['items']] == ['deleted', 'deleted']
    assert documents.get(CHILD) is None


def test_sibling_subtrees_hold_independent_leases_during_sibling_ingestion(workflow, monkeypatch):
    from src.ingest.writer_gate import writer

    worker, documents, _, request = workflow
    branch = ROOT + '/other-branch'
    leaf = branch + '/leaf'
    sibling = ROOT + '/sibling'
    for url, parent in ((branch, ROOT), (leaf, branch), (sibling, ROOT)):
        documents.table.put_item(Item={'item_url': url, 'root_url': ROOT, 'parent_url': parent,
                                       'item_status': 'crawl_success'})
    covered = ingest_input(worker, leaf, monkeypatch)
    independent = ingest_input(worker, sibling, monkeypatch)
    first = submit(request, **branch_request(request, CHILD, root_url=ROOT))
    second = submit(request, **branch_request(request, branch, root_url=ROOT))
    advance = worker.sleep
    checked = False

    def check(seconds):
        nonlocal checked
        if not checked:
            checked = True
            for url in (CHILD, branch):
                lease = worker.read(worker.locks, lock_key(item_id(url)))
                assert lease['delete_owner'] == {'S': CTX.aws_request_id}
                assert lease['branch_delete'] == {'BOOL': True}
            assert not worker.read(worker.locks, lock_key(item_id(ROOT)))
            with pytest.raises(RuntimeError, match='being deleted'):
                with writer(60, *covered):
                    pytest.fail('ingestion entered a branch being deleted')
            with writer(60, *independent):
                assert documents.get(sibling)
        advance(seconds)

    worker.sleep = check
    worker.run_many((first, second), CTX)
    assert checked and documents.get(sibling)
    assert all(status(request, job)['status'] == 'deleted' for job in (first, second))
    assert all(documents.get(url) is None for url in (CHILD, GRANDCHILD, branch, leaf))


def test_branch_drains_a_writer_admitted_before_its_parent_moves(workflow, monkeypatch):
    from i2cc_scraper.aws import writer_gate

    worker, documents, _, request = workflow
    old_branch = ROOT + '/old-branch'
    parent = ROOT + '/moving-parent'
    child = ROOT + '/new-child'
    for url, link in ((old_branch, ROOT), (parent, old_branch)):
        documents.table.put_item(Item={'item_url': url, 'root_url': ROOT, 'parent_url': link,
                                       'item_status': 'crawl_success'})
    monkeypatch.setattr(writer_gate, 'time', SimpleNamespace(time=worker.clock))
    keys = store_keys_for_url(child)
    with scraper_writer(CTX, 'older-crawl', start=True, root_url=ROOT):
        with source_writer(keys, url=child, next_root=ROOT, next_parent=parent):
            assert documents._update(parent, {'parent_url': CHILD}, condition='attribute_exists(item_url)')
            deletion = submit(request, **branch_request(request, CHILD, root_url=ROOT))
            worker.run(deletion, CTX)
            assert status(request, deletion)['status'] == 'deleting'
            assert documents.get(parent) and documents.get(CHILD)
    retry(worker, deletion)
    assert status(request, deletion)['status'] == 'deleted'
    assert documents.get(old_branch) and documents.get(parent) is None
    with scraper_writer(CTX, 'older-crawl', root_url=ROOT):
        with pytest.raises(SourceDeletionInProgress):
            with source_writer(keys, url=child, next_root=ROOT, next_parent=parent):
                pytest.fail('stale work used a removed parent')


def test_exact_root_delete_fences_adding_its_first_owned_child(workflow):
    worker, documents, _, request = workflow
    root = ROOT + '/empty-root'
    child = root + '/newly-found'
    documents.claim_root(root, 'empty')
    documents.finish(root, 'empty')
    deletion = submit(request, root)
    advance = worker.sleep
    checked = False

    def discover(seconds):
        nonlocal checked
        if not checked:
            checked = True
            with scraper_writer(CTX, 'prospective', start=True, root_url=root):
                progress = documents.reporter(root, 'prospective')
                progress.discovered(child, 'page', parent=root)
            assert documents.get(child) is None
        advance(seconds)

    worker.sleep = discover
    worker.run(deletion, CTX)
    assert checked and status(request, deletion)['status'] == 'deleted'
    assert documents.get(root) is None and documents.get(child) is None


def test_interrupted_item_cleanup_holds_aliases_until_a_new_worker_recovers(workflow, monkeypatch):
    from i2cc_scraper.aws import writer_gate
    from test_deletion import put, saved

    worker, documents, _, request = workflow
    url = ROOT + '/paper.pdf'
    alias = url.replace('://', '://www.')
    sibling = ROOT + '/sibling.pdf'
    key, path = saved(worker.store, url, name='Paper.pdf', marker=True)
    put(worker.store, path)
    assert store_keys_for_url(alias) == (key,)
    documents.table.put_item(Item={'item_url': url, 'root_url': ROOT, 'parent_url': ROOT, 'store_key': key,
                                   'item_status': 'crawl_success', 'tracked_with_ingest_ids': True,
                                   'ingest_identity_since_creation': True})
    operation = submit(request, url, root_url=ROOT)
    complete = worker.complete

    def interrupt(*args):
        raise WorkerTimeExhausted('Invocation ended before removing the dashboard entry')

    monkeypatch.setattr(worker, 'complete', interrupt)
    worker.run(operation, CTX)
    assert status(request, operation)['status'] == 'deleting'
    assert worker.store.get(key) is None and documents.get(url)
    lease = worker.read(worker.locks, lock_key(item_id(url)))
    assert 'delete_owner' not in lease and 'delete_recovery_until' in lease
    assert not worker.read(worker.locks, lock_key(item_id(alias)))

    monkeypatch.setattr(writer_gate, 'time', SimpleNamespace(time=worker.clock))
    worker.sleep(1)
    with scraper_writer(CTX, 'fresh-crawl', start=True, root_url=ROOT):
        with source_writer(store_keys_for_url(sibling), url=sibling, next_root=ROOT):
            pass
        with pytest.raises(SourceDeletionInProgress):
            with source_writer((key,), url=alias, next_root=ROOT):
                pytest.fail('an alias acquired storage under interrupted deletion')

    monkeypatch.setattr(worker, 'complete', complete)
    retry(worker, operation)
    assert status(request, operation)['status'] == 'deleted'
    assert documents.get(url) is None and not worker.read(worker.locks, lock_key(item_id(url)))
    worker.sleep(1)
    with scraper_writer(CTX, 'after-recovery', start=True, root_url=ROOT):
        with source_writer((key,), url=alias, next_root=ROOT):
            pass


@pytest.mark.parametrize('interrupted_release', [False, True], ids=['completed', 'interrupted-release'])
def test_recovered_branch_fences_previously_removed_descendants(workflow, monkeypatch, interrupted_release):
    from i2cc_scraper.aws import writer_gate

    worker, documents, ddb, request = workflow
    foreign = 'https://independent.example/source'
    alias = GRANDCHILD.replace('://', '://www.')
    documents.claim_root(foreign, 'foreign')
    documents.finish(foreign, 'foreign')
    operation = submit(request, **branch_request(request, CHILD, root_url=ROOT))
    complete = worker.complete_descendant

    def interrupt(*args):
        complete(*args)
        raise WorkerTimeExhausted('Invocation ended after the descendant was verified')

    with monkeypatch.context() as patch:
        patch.setattr(worker, 'complete_descendant', interrupt)
        worker.run(operation, CTX)
    assert documents.get(GRANDCHILD) is None and documents.get(CHILD)
    saved = worker.read(worker.operations, {'operation_id': {'S': operation}})
    worker.sleep(int(saved['deadline']['N']) - worker.clock() + 1)
    monkeypatch.setattr(writer_gate, 'time', SimpleNamespace(time=worker.clock))
    with scraper_writer(CTX, 'during-recovery', start=True, root_url=foreign):
        pass
    worker.sleep(1)

    def accepted_writes():
        accepted = set()
        with scraper_writer(CTX, 'during-recovery', root_url=foreign):
            for url in (GRANDCHILD, alias):
                try:
                    with source_writer(store_keys_for_url(url), url=url, next_root=foreign, next_parent=foreign):
                        accepted.add(url)
                except SourceDeletionInProgress:
                    pass
        return accepted

    class InterruptedRelease(BaseException):
        pass

    delete_item = ddb.delete_item
    during_release = []

    def release(**request):
        response = delete_item(**request)
        if request['TableName'] == worker.locks and request['Key'] == lock_key(item_id(CHILD)):
            during_release.append(accepted_writes())
            if interrupted_release:
                raise InterruptedRelease
        return response

    monkeypatch.setattr(ddb, 'delete_item', release)
    if interrupted_release:
        with pytest.raises(InterruptedRelease):
            retry(worker, operation)
    else:
        retry(worker, operation)
    assert status(request, operation)['status'] == 'deleted'
    assert during_release == [set()] and not accepted_writes()
    if interrupted_release:
        worker.sleep(int(saved['recovery_until']['N']) - worker.clock() + 1)
        assert not accepted_writes()
    else:
        worker.sleep(1)
    with scraper_writer(CTX, 'after-recovery', start=True, root_url=foreign):
        with source_writer(store_keys_for_url(alias), url=alias, next_root=foreign, next_parent=foreign):
            pass
        documents.reporter(foreign, 'after-recovery').discovered(GRANDCHILD, 'page', parent=foreign)
    assert documents.get(GRANDCHILD)['root_url'] == foreign

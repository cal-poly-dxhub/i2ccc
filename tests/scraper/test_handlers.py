"""The state machine's Lambda handlers, run in order the way Step Functions runs them, against
Moto (S3, DynamoDB) and a local web site."""
import functools
import json
import types

import pytest

from i2cc_scraper.aws import handlers

LAMBDA = types.SimpleNamespace(get_remaining_time_in_millis=lambda: 900_000)


@pytest.fixture
def env(aws_backend, bucket, metadata_bucket, documents, monkeypatch, tmp_path):
    prefix = f'run-{tmp_path.name[-20:]}/'
    for name, value in {'SCRAPER_BUCKET': bucket, 'SCRAPER_METADATA_BUCKET': metadata_bucket,
                        'SCRAPER_PREFIX': prefix,
                        'I2CC_BLOCK_PRIVATE_ADDRESSES': '0', 'I2CC_CRAWL_DELAY': '0',
                        'I2CC_RETRY_BACKOFF': '0', 'I2CC_RETRY_JITTER': '0',
                        'DOCUMENTS_TABLE': documents.table.name}.items():
        monkeypatch.setenv(name, value)
    for name in ('PROCESSED_FILES_TABLE', 'OPENSEARCH_ENDPOINT', 'GOOGLE_CREDENTIALS_SECRET',
                 'I2CC_GOOGLE_CREDENTIALS_JSON', 'GOOGLE_APPLICATION_CREDENTIALS'):
        monkeypatch.delenv(name, raising=False)
    handlers._setup.cache_clear()
    handlers._drive_client.cache_clear()
    yield types.SimpleNamespace(s3=aws_backend.s3, dynamodb=aws_backend.dynamodb, bucket=bucket,
                                metadata_bucket=metadata_bucket, prefix=prefix,
                                documents=documents)
    handlers._setup.cache_clear()
    handlers._drive_client.cache_clear()


def run(url, run_id='run-1', depth=1):
    """What the state machine does: crawl, plan, ingest every item (the Map), report."""
    crawled = handlers.crawl({'input': {'url': url, 'depth': depth}, 'run_id': run_id}, LAMBDA)
    planned = handlers.plan(crawled, LAMBDA)
    store = handlers._setup()[0]
    items = json.loads(store.client.get_object(Bucket=planned['bucket'],
                                               Key=planned['items_key'])['Body'].read())
    for item in items:
        handlers.ingest({'run_id': run_id, 'url': planned['url'], 'item': item}, LAMBDA)
    return handlers.report(planned, LAMBDA)


def objects(env, bucket=None):
    """Keys under the run's prefix: in the ingest bucket, unless another bucket is given."""
    response = env.s3.list_objects_v2(Bucket=bucket or env.bucket, Prefix=env.prefix)
    return sorted(o['Key'][len(env.prefix):] for o in response.get('Contents', []))


@pytest.fixture
def forum(site, fake_yt_dlp):
    site.route('/files/Agenda.pdf', b'%PDF agenda', content_type='application/pdf')
    site.page('/forum/', '<h2>Day 1</h2><a href="/files/Agenda.pdf">Agenda</a> '
                         '<a href="https://www.youtube.com/watch?v=VIDEO1">Keynote</a>')
    return site


def rows(env, root):
    """The dashboard's view of one crawl: the root row and every child row, by URL."""
    children = {c['item_url']: env.documents.get(c['item_url']) for c in env.documents.children(root)}
    return env.documents.get(root), children


@pytest.fixture
def forum(site, fake_yt_dlp):
    site.route('/files/Agenda.pdf', b'%PDF agenda', content_type='application/pdf')
    site.page('/forum/', '<h2>Day 1</h2><a href="/files/Agenda.pdf">Agenda</a> '
                         '<a href="https://www.youtube.com/watch?v=VIDEO1">Keynote</a>')
    return site


def test_a_submitted_url_ends_up_in_s3_ready_for_ingestion(env, forum):
    summary = run(forum.url('/forum/'))
    assert summary['counts'] == {'new': 3} and summary['failed'] == []
    # The ingest bucket holds what is ingested and nothing else: no Records, no run files.
    assert sorted(k.rsplit('/', 1)[1] for k in objects(env)) == [
        'Agenda.pdf', 'Keynote recording.en.vtt', 'Keynote recording.mp4', 'forum.txt']
    metadata = objects(env, env.metadata_bucket)
    assert len([k for k in metadata if k.endswith('.metadata.json')]) == 3
    assert {'.runs/run-1/crawl.json', '.runs/run-1/items.json', '.runs/run-1/plan.json',
            '.runs/run-1/report.json'} <= set(metadata)
    report = json.loads(env.s3.get_object(Bucket=env.metadata_bucket, Key=env.prefix + summary['report_key']
                                          [len(env.prefix):])['Body'].read())
    assert {r['status'] for r in report['results']} == {'new'}


def test_the_dashboard_shows_the_root_and_each_child_with_its_level_type_and_hash(env, forum):
    root_url = forum.url('/forum/')
    run(root_url)
    root, children = rows(env, root_url)
    assert {k: root[k] for k in ('item_status', 'item_type', 'list_key', 'level', 'run_id')} == {
        'item_status': 'crawl_complete', 'item_type': 'page', 'list_key': 'ROOT', 'level': 0,
        'run_id': 'run-1'}
    assert len(root['content_sha256']) == 64
    agenda, video = forum.url('/files/Agenda.pdf'), 'https://www.youtube.com/watch?v=VIDEO1'
    assert set(children) == {agenda, video}
    assert {k: children[agenda][k] for k in ('item_status', 'item_type', 'level', 'root_url')} == {
        'item_status': 'crawl_success', 'item_type': 'pdf', 'level': 1, 'root_url': root_url}
    assert children[video]['item_type'] == 'video' and children[video]['title'] == 'Keynote recording'
    assert all(len(c['content_sha256']) == 64 for c in children.values())
    assert [r['item_url'] for r in env.documents.roots()] == [root_url]


def test_running_it_again_changes_nothing(env, forum):
    run(forum.url('/forum/'), 'run-1')
    before = [k for k in objects(env) if not k.startswith('.runs/')]
    summary = run(forum.url('/forum/'), 'run-2')
    assert summary['counts'] == {'unchanged': 3}
    assert [k for k in objects(env) if not k.startswith('.runs/')] == before


def test_a_second_crawl_skips_a_download_whose_change_marker_matches(env, site, fake_yt_dlp):
    from conftest import etag_route
    seen = []
    site.routes['/files/a.pdf'] = etag_route('"v1"', b'%PDF a', seen)
    site.page('/forum/', '<a href="/files/a.pdf">A</a>')
    run(site.url('/forum/'), 'run-1')
    first = env.documents.get(site.url('/files/a.pdf'))
    assert first['source_version'] == 'etag="v1"'
    run(site.url('/forum/'), 'run-2')
    again = env.documents.get(site.url('/files/a.pdf'))
    assert seen == [None, '"v1"']                       # the second fetch was a conditional 304
    assert (again['run_id'], again['item_status']) == ('run-2', 'crawl_success')
    assert again['content_sha256'] == first['content_sha256']
    assert again['crawl_ts'] > first['crawl_ts']


def test_a_changed_file_is_replaced_and_ingestion_told(env, forum, monkeypatch):
    table = 'processed-files-handlers'
    env.dynamodb.create_table(
        TableName=table, BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 's3_uri', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 's3_uri', 'AttributeType': 'S'}])
    monkeypatch.setenv('PROCESSED_FILES_TABLE', table)
    handlers._setup.cache_clear()
    run(forum.url('/forum/'), 'run-1')
    old = next(k for k in objects(env) if k.endswith('/Agenda.pdf'))
    old_uri = f's3://{env.bucket}/{env.prefix}{old}'
    env.dynamodb.put_item(TableName=table, Item={'s3_uri': {'S': old_uri}})   # ingested
    before = env.documents.get(forum.url('/files/Agenda.pdf'))['content_sha256']

    forum.route('/files/Agenda.pdf', b'%PDF agenda, revised', content_type='application/pdf')
    summary = run(forum.url('/forum/'), 'run-2')
    assert summary['counts'] == {'unchanged': 2, 'updated': 1}
    new = next(k for k in objects(env) if k.endswith('/Agenda.pdf'))
    assert new != old and old not in objects(env)
    assert 'Item' not in env.dynamodb.get_item(TableName=table, Key={'s3_uri': {'S': old_uri}})
    assert env.documents.get(forum.url('/files/Agenda.pdf'))['content_sha256'] != before


def test_failures_are_reported_not_raised(env, site, fake_yt_dlp):
    site.page('/forum/', '<a href="/files/gone.pdf">Gone</a>')
    summary = run(site.url('/forum/'))
    assert summary['counts'] == {'new': 1, 'failed': 1}
    assert [(f['reason'], f['url']) for f in summary['failed']] == [
        ('not_found', site.url('/files/gone.pdf'))]
    root, children = rows(env, site.url('/forum/'))
    assert root['item_status'] == 'crawl_complete'            # a child failing doesn't fail the root
    gone = children[site.url('/files/gone.pdf')]
    assert (gone['item_status'], gone['error_reason']) == ('crawl_failed', 'not_found')


def test_an_item_whose_retries_ran_out_is_reported(env, forum):
    crawled = handlers.crawl({'input': {'url': forum.url('/forum/')}, 'run_id': 'r'}, LAMBDA)
    planned = handlers.plan(crawled, LAMBDA)                   # ... and no item is ingested
    summary = handlers.report(planned, LAMBDA)
    assert summary['counts'] == {'new': 1, 'failed': 2}
    assert {f['reason'] for f in summary['failed']} == {'unavailable'}
    root, children = rows(env, forum.url('/forum/'))
    assert root['item_status'] == 'crawl_complete'
    assert {c['item_status'] for c in children.values()} == {'crawl_failed'}
    assert {c['error_reason'] for c in children.values()} == {'unavailable'}


def test_nested_pages_record_their_level_and_a_shared_link_has_one_row(env, site):
    site.page('/events/', '<a href="/meeting/">Meeting</a><a href="/slides.pdf">Slides</a>')
    site.page('/meeting/', '<a href="/slides.pdf">Same slides</a><a href="/events/">Back</a>')
    handlers.crawl({'input': {'url': site.url('/events/')}, 'run_id': 'r'}, LAMBDA)
    root, children = rows(env, site.url('/events/'))
    assert set(children) == {site.url('/meeting/'), site.url('/slides.pdf')}
    assert children[site.url('/meeting/')]['level'] == 1
    assert children[site.url('/meeting/')]['item_status'] == 'crawl_success'     # its text is stored
    assert children[site.url('/slides.pdf')]['level'] == 1                       # first found at depth 1
    assert children[site.url('/slides.pdf')]['item_status'] == 'crawl_in_progress'  # not downloaded yet
    assert root['item_status'] == 'crawl_in_progress'


def test_drive_folders_have_no_rows_and_their_files_sit_one_below_the_linking_page(env, site, monkeypatch):
    from test_downloader import FakeDrive, ROOT_URL, G
    drive = FakeDrive()
    original = drive.list_folder
    def listing(folder_id):
        if folder_id == 'empty':
            return []
        rows = list(original(folder_id))
        if folder_id == 'root':
            rows.append({'id': 'empty', 'name': 'Empty folder', 'mimeType': G + 'folder'})
        if folder_id == 'sub':
            rows.append(drive.files['deck'])  # same file through another parent
        return rows
    drive.list_folder = listing
    monkeypatch.setattr(handlers, '_drive_client', functools.cache(lambda: drive))
    site.page('/events/', f'<a href="{ROOT_URL}">Slides folder</a>')
    crawled = handlers.crawl({'input': {'url': site.url('/events/')}, 'run_id': 'r'}, LAMBDA)
    handlers.plan(crawled, LAMBDA)
    _, children = rows(env, site.url('/events/'))
    folders = [u for u in children if '/folders/' in u]
    assert folders == [] and env.documents.get(ROOT_URL) is None
    assert children and {c['level'] for c in children.values()} == {1}
    assert len(children) == len(set(children))                    # the shared deck: one row


def test_truncated_discovery_marks_the_unread_page_failed(env, site, monkeypatch):
    monkeypatch.setenv('I2CC_MAX_PAGES', '1')
    handlers._setup.cache_clear()
    site.page('/events/', '<a href="/meeting/">Meeting</a>')
    site.page('/meeting/', '<p>Not read</p>')
    summary = run(site.url('/events/'))
    assert summary['truncated']
    meeting = env.documents.get(site.url('/meeting/'))
    assert (meeting['item_status'], meeting['error_reason']) == ('crawl_failed', 'limit')
    assert env.documents.get(site.url('/events/'))['item_status'] == 'crawl_complete'


# --- one crawl per root, and URLs shared between roots ---------------------------------------

def test_a_second_crawl_of_a_root_in_progress_is_refused(env, forum):
    from i2cc_scraper.aws.documents import CrawlInProgress
    handlers.crawl({'input': {'url': forum.url('/forum/')}, 'run_id': 'first'}, LAMBDA)
    with pytest.raises(CrawlInProgress):
        handlers.crawl({'input': {'url': forum.url('/forum/')}, 'run_id': 'second'}, LAMBDA)
    root = env.documents.get(forum.url('/forum/'))
    assert (root['run_id'], root['item_status']) == ('first', 'crawl_in_progress')
    # The refused execution's failure catch can't close the crawl that is running.
    handlers.execution_status({'run_id': 'second', 'url': forum.url('/forum/'),
                               'failure': {'Error': 'CrawlInProgress', 'Cause': '...'}}, LAMBDA)
    assert env.documents.get(forum.url('/forum/'))['item_status'] == 'crawl_in_progress'


def test_a_url_shared_with_another_root_stays_with_its_first_root(env, site, fake_yt_dlp):
    site.route('/files/shared.pdf', b'%PDF shared', content_type='application/pdf')
    site.page('/a/', '<a href="/files/shared.pdf">Shared</a>')
    site.page('/b/', '<a href="/files/shared.pdf">Also shared</a>')
    run(site.url('/a/'), 'run-a')
    before = env.documents.get(site.url('/files/shared.pdf'))
    run(site.url('/b/'), 'run-b')                                   # unchanged: not touched
    assert env.documents.get(site.url('/files/shared.pdf')) == before
    assert rows(env, site.url('/b/'))[1] == {}
    site.route('/files/shared.pdf', b'%PDF shared, revised', content_type='application/pdf')
    run(site.url('/b/'), 'run-b2')                                  # changed: downloaded again
    after = env.documents.get(site.url('/files/shared.pdf'))
    assert after['content_sha256'] != before['content_sha256']
    assert (after['root_url'], after['level'], after['crawl_ts'], after['run_id']) == (
        before['root_url'], before['level'], before['crawl_ts'], before['run_id'])


# --- runs that end early ---------------------------------------------------------------------

@pytest.mark.parametrize('status', ['TIMED_OUT', 'ABORTED', 'FAILED'])
def test_terminal_execution_events_close_the_crawl(env, monkeypatch, status):
    url = 'https://internet2.edu/forum/'
    child = 'https://internet2.edu/slides.pdf'
    env.documents.claim_root(url, 'r')
    env.documents.reporter(url, 'r').discovered(child, 'file', parent=url, depth=1)
    event = {'detail': {'name': 'r', 'status': status, 'cause': 'Execution stopped',
                        'executionArn': 'arn:aws:states:us-east-1:000000000000:execution:scraper:r',
                        'input': json.dumps({'url': url, 'depth': 1})}}
    handlers.execution_status(event, LAMBDA)
    root = env.documents.get(url)
    assert (root['item_status'], root['error_reason']) == ('crawl_failed', status.lower())
    assert env.documents.get(child)['item_status'] == 'crawl_failed'


def test_the_schedule_closes_crawls_whose_events_were_lost(env, monkeypatch):
    import boto3
    url, gone = 'https://internet2.edu/forum/', 'https://internet2.edu/gone/'
    env.documents.claim_root(url, 'stopped')
    env.documents.claim_root(gone, 'vanished')
    env.documents.claim_root('https://internet2.edu/busy/', 'running')
    monkeypatch.setenv('SCRAPER_STATE_MACHINE_ARN',
                       'arn:aws:states:us-east-1:000000000000:stateMachine:scraper')
    real = boto3.client

    class Executions:
        exceptions = real('stepfunctions').exceptions

        def describe_execution(self, *, executionArn):
            name = executionArn.rsplit(':', 1)[1]
            assert executionArn.startswith('arn:aws:states:us-east-1:000000000000:execution:scraper:')
            if name == 'vanished':
                raise self.exceptions.ExecutionDoesNotExist(
                    {'Error': {'Code': 'ExecutionDoesNotExist'}}, 'DescribeExecution')
            return {'status': 'ABORTED' if name == 'stopped' else 'RUNNING', 'cause': 'Stopped'}
    monkeypatch.setattr(boto3, 'client', lambda service, **kw: (
        Executions() if service == 'stepfunctions' else real(service, **kw)))
    handlers.execution_status({}, LAMBDA)
    assert env.documents.get(url)['item_status'] == 'crawl_failed'
    assert env.documents.get(gone)['error_reason'] == 'not_found'
    assert env.documents.get('https://internet2.edu/busy/')['item_status'] == 'crawl_in_progress'


def test_a_broken_workflow_step_closes_its_crawl(env):
    url = 'https://internet2.edu/events/'
    env.documents.claim_root(url, 'r')
    with pytest.raises(env.s3.exceptions.NoSuchKey):
        handlers.plan({'run_id': 'r', 'url': url}, LAMBDA)
    root = env.documents.get(url)
    assert (root['item_status'], root['error_reason']) == ('crawl_failed', 'planning')


def test_download_status_is_in_progress_while_bytes_are_being_fetched(env, monkeypatch):
    from test_downloader import FakeDrive
    url = 'https://drive.google.com/file/d/pdf/view'
    drive = FakeDrive()
    observed = []
    original = drive.download
    def download(file_id):
        observed.append(env.documents.get(url)['item_status'])
        return original(file_id)
    drive.download = download
    monkeypatch.setattr(handlers, '_drive_client', functools.cache(lambda: drive))
    summary = run(url, run_id='r')
    assert summary['counts'] == {'new': 1}
    assert observed == ['crawl_in_progress']
    root = env.documents.get(url)                        # a directly submitted document is a root
    assert (root['item_status'], root['list_key'], root['item_type']) == ('crawl_complete', 'ROOT', 'pdf')


@pytest.mark.parametrize('request_input, run_id', [
    ({}, 'r'), ({'url': 42}, 'r'), ({'url': 'https://x.org/', 'depth': 9}, 'r'),
    ({'url': 'https://x.org/', 'depth': True}, 'r'), ({'url': 'https://x.org/'}, '../x'),
])
def test_bad_input_is_refused(env, request_input, run_id):
    with pytest.raises(ValueError):
        handlers.crawl({'input': request_input, 'run_id': run_id}, LAMBDA)
    assert list(env.documents.roots()) == []


def test_a_url_outside_the_allowed_domains_is_refused_before_it_gets_a_row(env, monkeypatch):
    from i2cc_scraper.netguard import UnsafeURLError
    monkeypatch.setenv('I2CC_ALLOWED_START_DOMAINS', 'internet2.edu')
    handlers._setup.cache_clear()
    with pytest.raises(UnsafeURLError):
        handlers.crawl({'input': {'url': 'https://example.org/'}, 'run_id': 'r'}, LAMBDA)
    assert env.documents.get('https://example.org/') is None


def test_only_the_steps_that_use_drive_read_its_credentials(env, forum, monkeypatch):
    """The Google key is readable by plan and ingest alone (cdk/scraper.py grants nothing else),
    so crawl and report must not even ask for it."""
    asked = []
    monkeypatch.setattr(handlers, '_drive_client', functools.cache(lambda: asked.append(1)))
    crawled = handlers.crawl({'input': {'url': forum.url('/forum/')}, 'run_id': 'r'}, LAMBDA)
    assert asked == []
    planned = handlers.plan(crawled, LAMBDA)
    assert asked == [1]                                    # once; the client is then kept
    store = handlers._setup()[0]
    items = json.loads(store.client.get_object(Bucket=planned['bucket'],
                                               Key=planned['items_key'])['Body'].read())
    handlers.ingest({'run_id': 'r', 'url': planned['url'], 'item': items[0]}, LAMBDA)
    assert asked == [1]
    handlers.report(planned, LAMBDA)
    assert asked == [1]

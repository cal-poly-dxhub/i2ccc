"""The documents table (docs/admin-table-design.md) as one crawl's progress reporter writes it:
roots, children, levels, folders, shared URLs, hashes, and finishing a run. Against Moto."""
import re

import pytest

from i2cc_scraper.aws.documents import (CrawlInProgress, DocumentsStore, item_type,
                                        table_definition, timestamp)

ROOT = 'https://internet2.edu/forum/'
PAGE = 'https://internet2.edu/forum/day-2/'
PDF = 'https://internet2.edu/files/agenda.pdf'
DECK = 'https://docs.google.com/presentation/d/DECK/edit'
VIDEO = 'https://www.youtube.com/watch?v=VIDEO1'
FOLDER = 'https://drive.google.com/drive/folders/FOLDER'
SUB = 'https://drive.google.com/drive/folders/SUB'
IN_FOLDER = 'https://drive.google.com/file/d/INFOLDER/view'
IN_SUB = 'https://drive.google.com/file/d/INSUB/view'
OTHER_ROOT = 'https://internet2.edu/other/'
ISO_MS = re.compile(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z')


def stored(sha='a' * 64, version='', status='new', files=None, title='', kind='file'):
    return {'status': status, 'content_sha256': sha, 'source_version': version,
            'files': files or [], 'title': title, 'type': kind}


@pytest.fixture
def clock(documents):
    now = [1_800_000_000.0]
    documents.clock = lambda: now[0]
    return now


# --- the schema --------------------------------------------------------------------------------

def test_the_table_matches_the_design_doc():
    definition = table_definition('t')
    assert definition['KeySchema'] == [{'AttributeName': 'item_url', 'KeyType': 'HASH'}]
    assert definition['BillingMode'] == 'PAY_PER_REQUEST'
    indexes = {i['IndexName']: i for i in definition['GlobalSecondaryIndexes']}
    assert set(indexes) == {'query_all_roots', 'sort_children_within_root'}
    for name, key in (('query_all_roots', 'list_key'), ('sort_children_within_root', 'root_url')):
        assert indexes[name]['KeySchema'] == [{'AttributeName': key, 'KeyType': 'HASH'},
                                              {'AttributeName': 'crawl_ts', 'KeyType': 'RANGE'}]
        assert indexes[name]['Projection'] == {
            'ProjectionType': 'INCLUDE', 'NonKeyAttributes': ['title', 'item_status', 'item_type', 'level']}


def test_timestamps_are_iso_8601_utc_with_milliseconds():
    assert timestamp(1_800_000_000.25) == '2027-01-15T08:00:00.250Z'


@pytest.mark.parametrize('kind, url, files, expected', [
    ('page', ROOT, None, 'page'), ('page_text', ROOT, None, 'page'),
    ('file', PDF, None, 'pdf'), ('file', 'https://x.org/a.docx', None, 'document'),
    ('file', 'https://x.org/talk.mp4', None, 'video'), ('file', 'https://x.org/talk.mp3', None, 'audio'),
    ('youtube', VIDEO, None, 'video'), ('panopto', 'https://x.panopto.com/Viewer.aspx?id=1', None, 'video'),
    ('google_drive', DECK, None, 'pdf'),
    ('google_drive', 'https://docs.google.com/spreadsheets/d/S/edit', None, 'document'),
    ('google_drive', IN_FOLDER, ['google_drive/x/abc/Deck.pptx'], 'document'),   # the stored file decides
    ('google_drive', IN_FOLDER, ['google_drive/x/abc/Deck.pdf'], 'pdf'),
    ('youtube', VIDEO, ['youtube/V/abc/Talk.m4a', 'youtube/V/abc/Talk.en.vtt'], 'audio'),
    ('', 'https://internet2.edu/about/', None, 'page'),
])
def test_item_types(kind, url, files, expected):
    assert item_type(kind, url, files) == expected


# --- roots ---------------------------------------------------------------------------------------

def test_claiming_a_root_writes_the_root_row(documents, clock):
    row = documents.claim_root(ROOT, 'run-1')
    assert {k: row[k] for k in ('item_url', 'title', 'item_status', 'item_type', 'list_key', 'level',
                                'run_id')} == {
        'item_url': ROOT, 'title': ROOT, 'item_status': 'crawl_in_progress', 'item_type': 'page',
        'list_key': 'ROOT', 'level': 0, 'run_id': 'run-1'}
    assert ISO_MS.fullmatch(row['crawl_ts']) and 'root_url' not in row
    assert documents.claim_root(PDF, 'run-2')['item_type'] == 'pdf'   # a document can be a root


def test_only_one_crawl_of_a_root_runs_at_a_time(documents, clock):
    documents.claim_root(ROOT, 'run-1')
    documents.claim_root(ROOT, 'run-1')                                  # the same step, retried
    with pytest.raises(CrawlInProgress) as busy:
        documents.claim_root(ROOT, 'run-2')
    assert busy.value.run_id == 'run-1'
    documents.finish(ROOT, 'run-1')
    clock[0] += 60
    again = documents.claim_root(ROOT, 'run-2')
    assert again['run_id'] == 'run-2' and again['item_status'] == 'crawl_in_progress'
    assert again['crawl_ts'] == timestamp(clock[0])


def test_a_root_completes_even_when_children_failed_and_fails_only_on_its_own(documents, clock):
    documents.claim_root(ROOT, 'r')
    progress = documents.reporter(ROOT, 'r')
    progress.discovered(ROOT, 'page', depth=0)
    progress.discovered(ROOT, 'page', title='Cloud Forum', depth=0)
    progress.content(ROOT, 'stored', result=stored(kind='page', files=['pages/f/abc/Cloud Forum.txt'],
                                                   title='Cloud Forum'))
    progress.discovered(PDF, 'file', parent=ROOT, title='Agenda', depth=1)
    progress.content(PDF, 'failed', error='404 Not Found', reason='not_found')
    documents.finish(ROOT, 'r')
    root = documents.get(ROOT)
    assert (root['item_status'], root['title']) == ('crawl_complete', 'Cloud Forum')
    assert root['finished_at'] and documents.get(PDF)['item_status'] == 'crawl_failed'

    documents.claim_root(OTHER_ROOT, 'r2')
    failing = documents.reporter(OTHER_ROOT, 'r2')
    failing.discovered(OTHER_ROOT, 'page', depth=0)
    failing.discovery(OTHER_ROOT, 'failed', error='Connection refused', reason='fetch_error')
    documents.finish(OTHER_ROOT, 'r2')
    other = documents.get(OTHER_ROOT)
    assert (other['item_status'], other['error_reason']) == ('crawl_failed', 'fetch_error')


def test_a_failed_run_fails_its_root_and_everything_it_left_unfinished(documents, clock):
    documents.claim_root(ROOT, 'r')
    progress = documents.reporter(ROOT, 'r')
    progress.discovered(PDF, 'file', parent=ROOT, depth=1)
    progress.discovered(VIDEO, 'youtube', parent=ROOT, depth=1)
    progress.content(VIDEO, 'stored', result=stored(kind='youtube', files=['youtube/V/a/T.mp4']))
    documents.finish(ROOT, 'r', failed=True, reason='timed_out', error='Execution timed out')
    assert documents.get(ROOT)['item_status'] == 'crawl_failed'
    assert documents.get(ROOT)['error_reason'] == 'timed_out'
    pdf = documents.get(PDF)
    assert (pdf['item_status'], pdf['error_reason']) == ('crawl_failed', 'timed_out')
    assert documents.get(VIDEO)['item_status'] == 'crawl_success'
    documents.finish(ROOT, 'r')                                  # repeated: nothing changes
    assert documents.get(ROOT)['item_status'] == 'crawl_failed'


def test_another_runs_finish_cannot_touch_this_crawl(documents, clock):
    documents.claim_root(ROOT, 'current')
    documents.reporter(ROOT, 'current').discovered(PDF, 'file', parent=ROOT, depth=1)
    documents.finish(ROOT, 'stale', failed=True, reason='x')
    assert documents.get(ROOT)['item_status'] == 'crawl_in_progress'
    assert documents.get(PDF)['item_status'] == 'crawl_in_progress'


# --- children ------------------------------------------------------------------------------------

def test_children_record_root_level_type_title_and_outcome(documents, clock):
    documents.claim_root(ROOT, 'r')
    progress = documents.reporter(ROOT, 'r')
    progress.discovered(PAGE, 'page', parent=ROOT, title='Day 2', depth=1)
    progress.discovered(PDF, 'file', parent=PAGE, title='Agenda', depth=2)
    pdf = documents.get(PDF)
    assert {k: pdf[k] for k in ('root_url', 'parent_url', 'level', 'item_status', 'item_type', 'title')} == {
        'root_url': ROOT, 'parent_url': PAGE, 'level': 2, 'item_status': 'crawl_in_progress', 'item_type': 'pdf',
        'title': 'Agenda'}
    assert 'list_key' not in pdf and ISO_MS.fullmatch(pdf['crawl_ts'])
    progress.content(PDF, 'checking')                            # still in progress
    assert documents.get(PDF)['item_status'] == 'crawl_in_progress'
    progress.content(PDF, 'stored', result=stored(sha='b' * 64, version='etag="v1"',
                                                  files=['files/agenda/abc/Agenda 2026.pdf'],
                                                  title='Agenda 2026'))
    pdf = documents.get(PDF)
    assert (pdf['item_status'], pdf['content_sha256'], pdf['source_version'], pdf['title']) == (
        'crawl_success', 'b' * 64, 'etag="v1"', 'Agenda 2026')
    progress.content(PAGE, 'skipped', reason='no_text')
    page = documents.get(PAGE)
    assert (page['item_status'], page['note']) == ('crawl_success', 'no_text')
    untitled = 'https://internet2.edu/untitled.pdf'
    progress.discovered(untitled, 'file', parent=ROOT, depth=1)
    assert documents.get(untitled)['title'] == untitled           # falls back to the URL


def test_failures_keep_a_reason_and_a_message(documents, clock):
    documents.claim_root(ROOT, 'r')
    progress = documents.reporter(ROOT, 'r')
    progress.discovered(PDF, 'file', parent=ROOT, depth=1)
    progress.content(PDF, 'failed', error='x' * 2000, reason='access_denied')
    pdf = documents.get(PDF)
    assert (pdf['item_status'], pdf['error_reason']) == ('crawl_failed', 'access_denied')
    assert len(pdf['error_message']) == 500
    progress.discovered(PAGE, 'page', parent=ROOT, depth=1)
    progress.discovery(PAGE, 'deferred', reason='limit')         # the crawl's page limit
    assert documents.get(PAGE)['error_reason'] == 'limit'


def test_children_are_listed_by_root_newest_crawl_first(documents, clock):
    documents.claim_root(ROOT, 'r')
    progress = documents.reporter(ROOT, 'r')
    for url in (PAGE, PDF, VIDEO):
        clock[0] += 1
        progress.discovered(url, 'page' if url == PAGE else 'file', parent=ROOT, depth=1)
    assert [c['item_url'] for c in documents.children(ROOT)] == [VIDEO, PDF, PAGE]
    documents.claim_root(OTHER_ROOT, 'r2')
    assert [r['item_url'] for r in documents.roots()] == [OTHER_ROOT, ROOT]


# --- folders -------------------------------------------------------------------------------------

def test_folders_have_no_rows_and_their_files_sit_one_level_below_the_linking_page(documents, clock):
    documents.claim_root(ROOT, 'r')
    crawl = documents.reporter(ROOT, 'r')
    crawl.discovered(PAGE, 'page', parent=ROOT, depth=1)
    crawl.discovered(FOLDER, 'google_drive', parent=PAGE, title='Slides', depth=2)
    assert documents.get(FOLDER) is None                        # a folder by its address
    plan = documents.reporter(ROOT, 'r')                        # a separate Lambda
    plan.note_level(FOLDER, 2, parent=PAGE)
    plan.discovered(FOLDER, 'folder', title='Slides')
    plan.discovered(IN_FOLDER, 'google_drive', parent=FOLDER, title='Deck')
    plan.discovered(SUB, 'folder', parent=FOLDER, title='Day 2')
    plan.discovered(IN_SUB, 'google_drive', parent=SUB, title='Notes')
    assert documents.get(SUB) is None
    assert documents.get(IN_FOLDER)['level'] == documents.get(IN_SUB)['level'] == 2
    assert documents.get(IN_FOLDER)['parent_url'] == documents.get(IN_SUB)['parent_url'] == PAGE
    plan.content(FOLDER, 'failed', reason='listing_error')      # nothing to write for a folder
    assert documents.get(FOLDER) is None


def test_a_link_only_listing_reveals_as_a_folder_loses_the_row_the_crawl_gave_it(documents, clock):
    hidden = 'https://drive.google.com/open?id=HIDDEN'
    documents.claim_root(ROOT, 'r')
    documents.reporter(ROOT, 'r').discovered(hidden, 'google_drive', parent=ROOT, depth=1)
    assert documents.get(hidden)['item_status'] == 'crawl_in_progress'
    plan = documents.reporter(ROOT, 'r')
    plan.note_level(hidden, 1)
    plan.discovered(hidden, 'folder')
    assert documents.get(hidden) is None
    plan.discovered(IN_FOLDER, 'google_drive', parent=hidden)
    assert documents.get(IN_FOLDER)['level'] == 1


# --- a crawl again, and late workers -------------------------------------------------------------

def test_crawling_a_root_again_refreshes_its_rows_and_fences_out_the_old_run(documents, clock, monkeypatch):
    monkeypatch.setenv('INDEX_WRITES_TABLE', 'index-writes')
    documents.claim_root(ROOT, 'r1')
    old = documents.reporter(ROOT, 'r1')
    old.discovered(PDF, 'file', parent=ROOT, depth=1)
    assert documents.get(PDF)['published_indexable_content'] is False
    old.content(PDF, 'stored', result=stored(sha='1' * 64))
    first = documents.get(PDF)
    documents.finish(ROOT, 'r1')
    clock[0] += 3600
    documents.claim_root(ROOT, 'r2')
    new = documents.reporter(ROOT, 'r2')
    new.discovered(PDF, 'file', parent=ROOT, depth=1)
    again = documents.get(PDF)
    assert (again['run_id'], again['item_status']) == ('r2', 'crawl_in_progress')
    assert again['crawl_ts'] > first['crawl_ts'] and again['content_sha256'] == '1' * 64
    old.content(PDF, 'failed', reason='error')                   # a late task from run 1
    assert documents.get(PDF)['item_status'] == 'crawl_in_progress'
    new.content(PDF, 'skipped', reason='not_downloadable')
    assert documents.get(PDF)['published_indexable_content'] is True
    new.content(PDF, 'stored', result=stored(sha='1' * 64, status='unchanged'))
    assert documents.get(PDF)['item_status'] == 'crawl_success'


# --- URLs another root owns ----------------------------------------------------------------------

@pytest.fixture
def shared(documents, clock):
    """PDF belongs to ROOT, crawled and stored; OTHER_ROOT's crawl then finds it too."""
    documents.claim_root(ROOT, 'a')
    first = documents.reporter(ROOT, 'a')
    first.discovered(PAGE, 'page', parent=ROOT, depth=1)
    first.discovered(PDF, 'file', parent=PAGE, title='Agenda', depth=2)
    first.content(PDF, 'stored', result=stored(sha='1' * 64, version='etag="v1"'))
    documents.finish(ROOT, 'a')
    clock[0] += 3600
    documents.claim_root(OTHER_ROOT, 'b')
    other = documents.reporter(OTHER_ROOT, 'b')
    return documents.get(PDF), other


def test_a_url_owned_by_another_root_keeps_its_owner_level_and_crawl_time(documents, shared):
    before, other = shared
    other.discovered(PDF, 'file', parent=OTHER_ROOT, title='Other caption', depth=1)
    other.content(PDF, 'stored', result=stored(sha='1' * 64, version='etag="v1"', status='unchanged'))
    assert documents.get(PDF) == before                          # unchanged: not even touched
    assert [c['item_url'] for c in documents.children(OTHER_ROOT)] == []


def test_a_changed_shared_url_updates_its_status_and_hash_but_not_its_owner(documents, shared):
    before, other = shared
    other.discovered(PDF, 'file', parent=OTHER_ROOT, depth=1)
    other.content(PDF, 'stored', result=stored(sha='2' * 64, version='etag="v2"', status='updated',
                                               title='Ignored for another root'))
    after = documents.get(PDF)
    assert (after['content_sha256'], after['source_version'], after['item_status']) == (
        '2' * 64, 'etag="v2"', 'crawl_success')
    for field in ('root_url', 'parent_url', 'level', 'crawl_ts', 'run_id', 'title'):
        assert after[field] == before[field], field
    other.content(PDF, 'failed', error='gone', reason='not_found')
    assert documents.get(PDF)['item_status'] == 'crawl_failed'
    assert documents.get(PDF)['root_url'] == ROOT


def test_a_shared_url_is_left_alone_while_its_own_root_is_crawling(documents, shared, clock):
    _, other = shared
    documents.claim_root(ROOT, 'a2')
    documents.reporter(ROOT, 'a2').discovered(PDF, 'file', parent=PAGE, depth=2)
    other.content(PDF, 'stored', result=stored(sha='9' * 64, status='updated'))
    row = documents.get(PDF)
    assert (row['run_id'], row['item_status'], row['content_sha256']) == ('a2', 'crawl_in_progress', '1' * 64)


def test_another_root_found_as_a_link_only_gets_its_hash_updated(documents, shared):
    _, other = shared
    other.discovered(ROOT, 'page', parent=OTHER_ROOT, depth=1)
    other.content(ROOT, 'stored', result=stored(sha='7' * 64, status='updated', kind='page'))
    root = documents.get(ROOT)
    assert (root['item_status'], root['list_key'], root['content_sha256']) == (
        'crawl_complete', 'ROOT', '7' * 64)
    assert 'root_url' not in root

"""Lambda handlers of the scraper state machine. One container image; each function runs one:

    crawl   {"input": {"url", "depth"?}, "run_id"}  claim the root on the dashboard, then crawl
                                                    from url, storing each page as it's read
            {"input": {"url", "retry": [...]}, ...} or, for a retry, fetch just those children
                                                    of the root url again (each as a depth-0
                                                    crawl), keeping them under it
    plan    crawl's output                          dedupe the assets, expand Drive folders, dedupe
    ingest  {"run_id", "url", "item"}               download and store one item (a Distributed Map
                                                    runs it for every item in plan's items file)
    report  plan's output                           what happened: the state machine's output;
                                                    closes the crawl on the dashboard
    execution_status                                closes crawls whose execution ended early

Start an execution with {"url", "depth"?}, or {"url", "retry": [child URLs]} to retry some of a
root's items (at most MAX_RETRY); its name is the run ID. Progress goes to the admin
dashboard's documents table (DOCUMENTS_TABLE, docs/admin-table-design.md), one row per URL:
only one crawl of a root runs at a time, and a URL whose content is unchanged is not stored again.

Steps hand each other S3 keys, not data: a run's files are under <prefix>.runs/<run_id>/ (Step
Functions state is limited to 256 KB). ingest raises TransientError for a failure worth
retrying, which the state machine retries with backoff; everything else is a result.

Content goes to SCRAPER_BUCKET (i2ccc's ingest bucket). Each item's Record and every run file
go to SCRAPER_METADATA_BUCKET (the content bucket if unset), so the ingest bucket holds only what
is ingested.

Environment: SCRAPER_BUCKET, SCRAPER_METADATA_BUCKET, SCRAPER_PREFIX; DOCUMENTS_TABLE;
SCRAPER_STATE_MACHINE_ARN (the reconciler); PROCESSED_FILES_TABLE, OPENSEARCH_ENDPOINT and
INDEX_NAME (i2ccc's, so replaced files get ingested again; optional); GOOGLE_CREDENTIALS_SECRET
(a Secrets Manager secret holding a service-account key; optional: public links without it);
and I2CC_* settings (config.Config.from_env), e.g. I2CC_ALLOWED_START_DOMAINS=internet2.edu.
"""
import functools
import hashlib
import json
import logging
import os
import re
from collections import Counter
from copy import copy
from dataclasses import asdict
from time import time
from typing import Optional

from .. import config as config_module
from ..config import Config
from ..downloader import (Context, DeadlineExceeded, DownloadError, DownloadResult, Reason,
                          Source, classify_error, crawl_into_store, dedupe, expand,
                          failed_result, ingest as ingest_one)
from ..downloader.commit import store_keys_for_url
from ..downloader.models import FAILED
from ..logs import setup_logging
from ..netguard import validate_start_url
from ..progress import NULL_PROGRESS
from ..url_classifier import classify_url
from .documents import IN_PROGRESS, CrawlInProgress, DocumentsStore, timestamp
from .invalidate import IngestInvalidator, opensearch_client
from .s3store import S3Store, read_json, write_json
from .writer_gate import scraper_run_finished, scraper_writer, source_writer

log = logging.getLogger('i2cc_scraper.aws')

DEFAULT_PREFIX = 'i2cc-scraper/'
MAX_DEPTH = 3
# Child URLs one retry may list: 100 of the longest URLs stay under Step Functions' 256 KB input
MAX_RETRY = 100
MAX_URL_LENGTH = 2048
MARGIN = 15.0     # seconds kept back from the invocation's time, to write the result and return
RUN_ID = re.compile(r'[A-Za-z0-9_-]{1,80}')
START_VISIBILITY_GRACE_SECONDS = 60


@functools.cache
def _setup() -> tuple[S3Store, Config]:
    """What every invocation in this container shares: the store and the settings."""
    setup_logging()
    config = Config.from_env()
    config_module.set_default(config)
    store = S3Store(os.environ['SCRAPER_BUCKET'], os.environ.get('SCRAPER_PREFIX', DEFAULT_PREFIX),
                    invalidator=_invalidator(),
                    metadata_bucket=os.environ.get('SCRAPER_METADATA_BUCKET', ''))
    return store, config


def _invalidator() -> Optional[IngestInvalidator]:
    table, endpoint = os.environ.get('PROCESSED_FILES_TABLE'), os.environ.get('OPENSEARCH_ENDPOINT')
    if not table and not endpoint:
        return None
    search = opensearch_client(endpoint, os.environ['AWS_REGION']) if endpoint else None
    return IngestInvalidator(table, search, os.environ.get('INDEX_NAME', ''))


@functools.cache
def _drive_client():
    """The Drive client, read from the secret on first use. Only the steps that touch Drive (plan,
    ingest) call it: they alone are allowed to read the secret."""
    from ..drive_api import DriveClient
    secret = os.environ.get('GOOGLE_CREDENTIALS_SECRET')
    if not secret:
        return DriveClient.from_env()
    import boto3
    client = boto3.client('secretsmanager')
    try:
        key = client.get_secret_value(SecretId=secret).get('SecretString')
    except client.exceptions.ResourceNotFoundException:
        key = None  # created by CDK, never given a value
    if not key or not key.lstrip().startswith('{'):
        log.warning('No Google service-account key in %s: using public Drive links', secret)
        return None
    return DriveClient(key)


def _documents() -> Optional[DocumentsStore]:
    name = os.environ.get('DOCUMENTS_TABLE')
    return DocumentsStore(name) if name else None


def _reporter(root_url: str, run_id: str):
    """This crawl's progress reporter for the documents table, or none without a table."""
    documents = _documents()
    return documents.reporter(root_url, run_id) if documents else NULL_PROGRESS


def _context(lambda_context, drive: bool = False, progress=NULL_PROGRESS) -> Context:
    store, config = _setup()
    budget = lambda_context.get_remaining_time_in_millis() / 1000 - MARGIN
    if store.invalidator is not None:
        store = copy(store)
        store.invalidator = copy(store.invalidator)

        def check() -> None:
            if lambda_context.get_remaining_time_in_millis() <= MARGIN * 1000:
                raise DeadlineExceeded('Too little time to finish invalidating replaced content')

        store.invalidator.check = check
    return Context(store, config=config, drive=_drive_client() if drive else None, budget=budget,
                   progress=progress, source_scope=source_writer,
                   reserve=min(60.0, budget * 0.1))


def _run_id(event: dict) -> str:
    run_id = event.get('run_id')
    if not isinstance(run_id, str) or not RUN_ID.fullmatch(run_id):
        raise ValueError(f'"run_id" must be 1-80 letters, digits, "-" or "_": {run_id!r}')
    return run_id


def _root_url(event: dict) -> str:
    """The URL the crawl started from: `url` in every step's input after the first."""
    url = event.get('url')
    if not isinstance(url, str) or not url.strip():
        raise ValueError('"url" (the crawl\'s start URL) is required')
    return url.strip()


def _run_key(store: S3Store, run_id: str, name: str) -> str:
    return f'{store.prefix}.runs/{run_id}/{name}'


def _result_name(url: str) -> str:
    return hashlib.sha1(url.encode()).hexdigest() + '.json'


def _failure(url: str, kind: str, exc: Exception, title: str = '') -> DownloadResult:
    error = classify_error(exc)
    if error is None:
        log.exception('Unexpected error for %s', url)
        error = DownloadError(f'{type(exc).__name__}: {exc}', Reason.ERROR)
    return failed_result(url, kind, error, title)


# --- the steps ------------------------------------------------------------------------------------

def _request(request):
    """(url, depth, retry): retry is the child URLs to fetch again, or None for a crawl."""
    url, depth = request.get('url'), request.get('depth', 1)
    if not isinstance(url, str) or not url.strip() or len(url) > MAX_URL_LENGTH:
        raise ValueError('"url" must be the address of a page to crawl')
    if isinstance(depth, bool) or not isinstance(depth, int) or not 0 <= depth <= MAX_DEPTH:
        raise ValueError(f'"depth" must be a whole number from 0 to {MAX_DEPTH}')
    retry = request.get('retry')
    if retry is not None:
        if (not isinstance(retry, list) or not 1 <= len(retry) <= MAX_RETRY
                or not all(isinstance(u, str) and u.strip() and len(u) <= MAX_URL_LENGTH for u in retry)):
            raise ValueError(f'"retry" must list 1 to {MAX_RETRY} child URLs')
        retry = list(dict.fromkeys(u.strip() for u in retry))
    return url.strip(), depth, retry


def _step(phase):
    """Close the run as failed if a step breaks; document failures are handled per item."""
    def decorate(fn):
        @functools.wraps(fn)
        def invoke(event, lambda_context):
            run_id = _run_id(event)
            with scraper_writer(lambda_context, run_id, start=phase == 'crawling'):
                try:
                    result = fn(event, lambda_context)
                except CrawlInProgress:
                    raise          # another run owns the root: nothing of ours to close
                except Exception as exc:
                    documents = _documents()
                    url = (event.get('input') or {}).get('url') if phase == 'crawling' else event.get('url')
                    if documents and isinstance(url, str) and url.strip():
                        documents.finish(url.strip(), run_id, failed=True, reason=phase, error=str(exc))
                    raise
                if phase == 'reporting':
                    scraper_run_finished(run_id)
                return result
        return invoke
    return decorate


@_step('crawling')
def crawl(event: dict, lambda_context) -> dict:
    """The first step: claim the root (one crawl of it at a time), then crawl from it, or, for
    a retry, from each listed child."""
    url, depth, retry = _request(event.get('input') or {})
    run_id = _run_id(event)
    config = _setup()[1]
    if classify_url(url) is None:
        validate_start_url(url, config)
    documents = _documents()
    # The depth the root was crawled to, so a retried page is crawled as far as it was then
    root_depth = (documents.get(url) or {}).get('crawl_depth') if retry and documents else None
    if documents:
        # A retry keeps the root's depth (for re-crawling it later) and its place in the list
        documents.claim_root(url, run_id, kind=classify_url(url) or '',
                             depth=None if retry else depth, restamp=not retry)
    store = _setup()[0]
    progress = _reporter(url, run_id)
    with _context(lambda_context, progress=progress) as ctx:
        if retry:
            found = _retry_children(url, retry, documents, progress, ctx, config, root_depth)
        else:
            report = crawl_into_store(url, ctx, depth,
                                      time_limit=max(1.0, ctx.time_left() - ctx.reserve))
            found = {'truncated': report.truncated,
                     'pages': [asdict(r) for r in report.pages],
                     'problems': [asdict(r) for r in report.problems],
                     'assets': [asdict(r) for r in report.assets]}
    key = _run_key(store, run_id, 'crawl.json')
    write_json(store.client, store.metadata_bucket, key,
               {'url': url, 'depth': depth, 'retry': retry, **found})
    return {'run_id': run_id, 'url': url, 'bucket': store.metadata_bucket, 'crawl_key': key,
            'pages': len(found['pages']), 'assets': len(found['assets'])}


def _retry_children(root_url, retry, documents, progress, ctx, config, root_depth=None) -> dict:
    """crawl.json's findings for a retry: each child crawled again on its own, at its level under
    the root, as deep as the root's crawl went past it (root_depth - level; 0, the child and
    the documents it links to, when that isn't known). A URL that isn't this root's child any
    more is left alone."""
    found = {'truncated': False, 'pages': [], 'problems': [], 'assets': []}
    for child in retry:
        row = documents.get(child) if documents else None
        if documents and (row is None or row.get('root_url') != root_url):
            log.info('Not retrying %s: it is not a child of %s', child, root_url)
            continue
        level = int(row.get('level', 1)) if row else 1
        if hasattr(progress, 'note_level'):     # the crawler counts depth from the child
            progress.note_level(child, level)
            progress.depth_offset = level
        # Back in progress under this run first, so even a failure below is recorded as its own
        ctx.progress.discovered(child, classify_url(child) or 'page', title=(row or {}).get('title', ''),
                                depth=0)
        try:
            if classify_url(child) is None:     # a page: the same check as a start URL
                validate_start_url(child, config)
            remaining = max(0, int(root_depth) - level) if root_depth is not None else 0
            report = crawl_into_store(child, ctx, remaining,
                                      time_limit=max(1.0, ctx.time_left() - ctx.reserve))
        except Exception as exc:                # one child that can't be crawled fails alone
            failure = _failure(child, classify_url(child) or 'page', exc)
            ctx.progress.content(child, 'failed', result=asdict(failure),
                                 error=failure.error, reason=failure.reason)
            found['problems'].append(asdict(failure))
            continue
        found['truncated'] = found['truncated'] or report.truncated
        found['pages'] += [asdict(r) for r in report.pages]
        found['problems'] += [asdict(r) for r in report.problems]
        for asset in report.assets:
            entry = asdict(asset)
            entry['depth'] = entry.get('depth', 0) + level   # plan() records it as the level
            found['assets'].append(entry)
    if hasattr(progress, 'depth_offset'):
        progress.depth_offset = 0
    return found


@_step('planning')
def plan(event: dict, lambda_context) -> dict:
    run_id = _run_id(event)
    store = _setup()[0]
    found = read_json(store.client, store.metadata_bucket, _run_key(store, run_id, 'crawl.json'))
    progress = _reporter(found['url'], run_id)
    if hasattr(progress, 'note_level'):        # a folder's files share its depth and linking page
        for asset in found['assets']:
            progress.note_level(asset['url'], asset['depth'], parent=asset.get('found_on') or '')
    items, failures = [], []
    with _context(lambda_context, drive=True, progress=progress) as ctx:
        for asset in dedupe(found['assets'], ctx.options):
            try:
                expanded = expand(asset, ctx)
            except Exception as exc:  # one folder that can't be listed doesn't stop the run
                failures.append(_failure(asset.url, asset.kind, exc, asset.link_text))
                continue
            items += expanded.items
            failures += expanded.failures
        items = dedupe(items, ctx.options)
        for failure in failures:
            ctx.progress.content(failure.url, 'failed', result=asdict(failure),
                                 error=failure.error, reason=failure.reason)
    items_key = _run_key(store, run_id, 'items.json')
    write_json(store.client, store.metadata_bucket, items_key, [asdict(i) for i in items])
    write_json(store.client, store.metadata_bucket, _run_key(store, run_id, 'plan.json'),
               {'failures': [asdict(f) for f in failures]})
    return {'run_id': run_id, 'url': found['url'], 'bucket': store.metadata_bucket,
            'items_key': items_key, 'items': len(items), 'failures': len(failures)}


def ingest(event: dict, lambda_context) -> dict:
    """One planned item: {"run_id", "url" (the crawl's root), "item"}. An item whose source
    reports it unchanged (same change marker, or the same SHA-256 once fetched) isn't stored again."""
    run_id = _run_id(event)
    with scraper_writer(lambda_context, run_id):
        return _ingest(event, lambda_context, run_id)


def _ingest(event: dict, lambda_context, run_id: str) -> dict:
    store = _setup()[0]
    item = Source.of(event['item'])
    with _context(lambda_context, drive=True, progress=_reporter(_root_url(event), run_id)) as ctx:
        try:
            with source_writer(store_keys_for_url(item.url)):
                result = ingest_one(item, ctx)    # TransientError: raised, for the retry
        except DeadlineExceeded as exc:       # a retry would run out of time the same way
            result = failed_result(item.url, item.kind, exc, item.link_text)
            ctx.progress.content(item.url, 'failed', result=asdict(result),
                                 error=result.error, reason=result.reason)
    write_json(store.client, store.metadata_bucket,
               _run_key(store, run_id, 'results/' + _result_name(item.url)), asdict(result))
    return {'status': result.status}         # small: a Map collects every item's output


@_step('reporting')
def report(event: dict, lambda_context) -> dict:
    run_id = _run_id(event)
    store = _setup()[0]

    def load(name):
        return read_json(store.client, store.metadata_bucket, _run_key(store, run_id, name))

    found, planned, items = load('crawl.json'), load('plan.json'), load('items.json')
    rows = found['pages'] + found['problems'] + planned['failures']
    for item in items:
        try:
            rows.append(load('results/' + _result_name(item['url'])))
        except store.client.exceptions.NoSuchKey:  # every retry failed, or the function died
            source = Source.of(item)
            rows.append(asdict(DownloadResult(
                url=source.url, type=source.kind, title=source.link_text, reason=Reason.UNAVAILABLE,
                error='Not stored: it kept failing temporarily (or timed out) after retries. '
                      'Run it again later.')))
    key = _run_key(store, run_id, 'report.json')
    write_json(store.client, store.metadata_bucket, key, {'url': found['url'], 'results': rows})
    failed = [{k: r[k] for k in ('url', 'title', 'reason', 'error')}
              for r in rows if r['status'] == FAILED]
    documents = _documents()
    if documents:
        # Items without a result (retries ran out, a task died) are still in progress: they fail.
        documents.finish(found['url'], run_id, reason='unavailable',
                         error='Not stored: it kept failing temporarily (or timed out) after retries.')
    return {'run_id': run_id, 'url': found['url'],
            'counts': dict(Counter(r['status'] for r in rows)), 'truncated': found['truncated'],
            'failed': failed[:50], 'report_key': key}


TERMINAL = ('SUCCEEDED', 'FAILED', 'TIMED_OUT', 'ABORTED')


def delete(event: dict, lambda_context) -> None:
    from .delete_worker import handler
    handler(event, lambda_context)


def execution_status(event: dict, lambda_context) -> None:
    """Close crawls whose execution ended without reporting it, including tasks killed mid-way.

    Three callers: the workflow's catch ({"run_id", "url", "failure"}), EventBridge's terminal
    execution events, and a schedule that looks for roots still in progress (lost events, or an
    execution stopped from the console). An execution that succeeded has already finished its
    root in Report; finishing it again changes nothing.
    """
    with scraper_writer(lambda_context):
        _execution_status(event)


def _execution_status(event: dict) -> None:
    documents = _documents()
    if documents is None:
        return
    if 'failure' in event:
        failure = event['failure']
        documents.finish(_root_url(event), _run_id(event), failed=True,
                         reason=failure.get('Error', 'workflow_error'),
                         error=failure.get('Cause', ''))
        scraper_run_finished(_run_id(event))
        return
    import boto3
    client = boto3.client('stepfunctions')
    detail = event.get('detail')
    if detail:
        _close(documents, detail['name'], detail['status'], detail.get('input'),
               detail.get('cause', ''), client, detail.get('executionArn', ''))
        if detail['status'] in TERMINAL:
            scraper_run_finished(detail['name'])
        return
    machine = os.environ['SCRAPER_STATE_MACHINE_ARN']
    start_cutoff = timestamp(time() - START_VISIBILITY_GRACE_SECONDS)
    for root in list(documents.roots(status=IN_PROGRESS)):
        row = documents.get(root['item_url'])
        if not row or row.get('item_status') != IN_PROGRESS or not row.get('run_id'):
            continue
        arn = _execution_arn(machine, row['run_id'])
        try:
            state = client.describe_execution(executionArn=arn)
        except client.exceptions.ExecutionDoesNotExist:
            # The API can reserve the row before the execution is visible to DescribeExecution.
            if row.get('updated_at', '') > start_cutoff:
                continue
            documents.finish(row['item_url'], row['run_id'], failed=True, reason='not_found',
                             error='The crawl\'s execution no longer exists.')
            scraper_run_finished(row['run_id'])
            continue
        if state['status'] in TERMINAL:
            documents.finish(row['item_url'], row['run_id'],
                             failed=state['status'] != 'SUCCEEDED',
                             reason=state['status'].lower(), error=state.get('cause', ''))
            scraper_run_finished(row['run_id'])


def _close(documents, run_id, status, raw_input, cause, client, arn):
    if status not in TERMINAL:
        return
    if raw_input is None and arn:               # events can omit an oversized input
        raw_input = client.describe_execution(executionArn=arn).get('input')
    try:
        url = (json.loads(raw_input or '{}').get('url') or '').strip()
    except (TypeError, ValueError):
        url = ''
    if url:
        documents.finish(url, run_id, failed=status != 'SUCCEEDED', reason=status.lower(),
                         error=cause)


def _execution_arn(state_machine_arn: str, name: str) -> str:
    head, machine = state_machine_arn.split(':stateMachine:')
    return f'{head}:execution:{machine.split(":")[0]}:{name}'

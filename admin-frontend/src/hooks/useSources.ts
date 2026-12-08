import { useCallback, useEffect, useRef, useState } from 'react';
import * as api from '../services/api';
import type { Child, Source, SourceStatus, SourcesPage } from '../types';

export interface Notice {
  text: string;
  /** success goes away by itself; warning and error stay until dismissed or replaced. */
  tone: 'success' | 'warning' | 'error';
}

export const PAGE_SIZES = [10, 25, 50];

/** What a retry covers: these failed children, the whole source re-crawled, or (neither) its
 * failed children if any, else a re-crawl. */
export interface RetryOptions {
  items?: string[];
  recrawl?: boolean;
}
// Poll faster while something is crawling or ingesting
const ACTIVE_POLL_MS = 5_000;
const IDLE_POLL_MS = 30_000;
const STATUS_RETRY_MS = 2_000;
const SUCCESS_NOTICE_MS = 5_000;
const BUSY_STATUSES: SourceStatus[] = ['crawl_in_progress', 'ingestion_started'];
const FAILED_CHILD: Child['status'][] = ['crawl_failed', 'ingestion_failed'];

/**
 * One page of sources from GET /sources, polled, plus the ingest and crawl actions.
 * Nothing is fetched until enabled is true, so no request goes out before sign-in has a token.
 */
export function useSources(enabled: boolean) {
  // cursors[i] fetches page i; page 0 has none
  const [cursors, setCursors] = useState<(string | undefined)[]>([undefined]);
  const [page, setPage] = useState(0);
  const [pageSize, setPageSize] = useState(PAGE_SIZES[0]);
  const [data, setData] = useState<SourcesPage | null>(null);
  // null until the server has answered once, so a page load never shows a guessed state
  const [ingestRunning, setIngestRunning] = useState<boolean | null>(null);
  const [progress, setProgress] = useState<api.IngestProgress | null>(null);
  const [notice, setNotice] = useState<Notice | null>(null);
  // Each listed source's status at the last poll, to spot a crawl finishing
  const lastStatus = useRef<Map<string, SourceStatus>>(new Map());
  const latestRequest = useRef(0);
  const latestStatusRequest = useRef(0);
  // The last running value the server reported, to spot a run ending
  const wasRunning = useRef<boolean | null>(null);

  const applyRunning = useCallback((running: boolean, lastRunStatus?: string) => {
    if (wasRunning.current === true && !running) {
      // Only report an outcome the server actually stated
      if (lastRunStatus === 'SUCCEEDED') {
        setNotice({ text: 'Ingestion finished.', tone: 'success' });
      } else if (lastRunStatus && lastRunStatus !== 'RUNNING') {
        setNotice({ text: 'Ingestion failed.', tone: 'error' });
      }
    }
    wasRunning.current = running;
    setIngestRunning(running);
  }, []);

  const checkStatus = useCallback(async () => {
    const requestId = ++latestStatusRequest.current;
    try {
      const status = await api.getIngestStatus();
      // A click since this request started makes its answer stale
      if (requestId !== latestStatusRequest.current) return;
      if (!status.running) {
        setProgress(null);
        applyRunning(false, status.lastRun?.status);
        return;
      }
      const counts = await api.getIngestProgress().catch(() => null);
      if (requestId !== latestStatusRequest.current) return;
      setProgress(counts);
      applyRunning(true);
    } catch {
      // The next poll retries; the list still loads
    }
  }, [applyRunning]);

  const refresh = useCallback(async () => {
    const requestId = ++latestRequest.current;
    checkStatus();
    try {
      const result = await api.listSources(pageSize, cursors[page]);
      if (requestId !== latestRequest.current) return; // a newer request superseded this one
      if (result.sources.length === 0 && page > 0) {
        // Deletes emptied this page
        setPage(page - 1);
        return;
      }
      setData(result);
    } catch {
      // The next poll retries
    }
  }, [cursors, page, pageSize, checkStatus]);

  useEffect(() => {
    if (enabled) refresh();
  }, [refresh, enabled]);

  // Until the first status answer arrives, retry quickly so the button isn't stuck on "Checking…"
  useEffect(() => {
    if (!enabled || ingestRunning !== null) return;
    const id = window.setInterval(checkStatus, STATUS_RETRY_MS);
    return () => window.clearInterval(id);
  }, [enabled, ingestRunning, checkStatus]);

  const active =
    ingestRunning || (data?.sources.some((s) => BUSY_STATUSES.includes(s.status)) ?? false);
  useEffect(() => {
    if (!enabled) return;
    const id = window.setInterval(refresh, active ? ACTIVE_POLL_MS : IDLE_POLL_MS);
    return () => window.clearInterval(id);
  }, [refresh, active, enabled]);

  // A crawl finished: a source that was crawling at the last poll isn't any more. Only the
  // sources on the current page are polled, so a crawl that finishes elsewhere isn't reported
  useEffect(() => {
    if (!data) return;
    const finished = data.sources.filter(
      (s) => lastStatus.current.get(s.id) === 'crawl_in_progress' && s.status !== 'crawl_in_progress',
    );
    lastStatus.current = new Map(data.sources.map((s) => [s.id, s.status]));
    if (finished.length > 0) setNotice(finishedNotice(finished));
  }, [data]);

  // The success message goes away by itself; a failure stays until the next click
  useEffect(() => {
    if (notice?.tone !== 'success') return;
    const id = window.setTimeout(() => setNotice(null), SUCCESS_NOTICE_MS);
    return () => window.clearTimeout(id);
  }, [notice]);

  // Cursors belong to one page size, so start over from the first page
  const changePageSize = useCallback((size: number) => {
    setPageSize(size);
    setCursors([undefined]);
    setPage(0);
  }, []);

  const goToPage = useCallback(
    (next: number) => {
      if (next > page) {
        setCursors((prev) => {
          const copy = prev.slice(0, page + 1);
          copy[next] = data?.nextCursor;
          return copy;
        });
      }
      setPage(next);
    },
    [page, data],
  );

  /** Ingest every crawled document that is not ingested yet, whichever source it belongs to. */
  const ingestAll = useCallback(async () => {
    setNotice(null);
    try {
      await api.startIngest();
    } catch (error) {
      // 409 means a run is already going, which is what the user wanted
      if (!(error instanceof api.ApiError && error.status === 409)) {
        setNotice({ text: 'Ingestion could not be started. Please try again.', tone: 'error' });
        return;
      }
    }
    // The server reports running from the moment the execution exists, so this matches its next answer
    latestStatusRequest.current++;
    applyRunning(true);
  }, [applyRunning]);

  /** Start a crawl from url. Throws if the server refuses, so the caller can keep its form open. */
  const startCrawl = useCallback(
    async (url: string, depth?: number) => {
      await api.startCrawl(url, depth);
      setNotice({ text: `Crawl submitted for ${url}${depth === undefined ? '' : ` (depth ${depth})`}.`, tone: 'success' });
      refresh();
    },
    [refresh],
  );

  /** Retry the given failed children of a source, or, without items, the whole source. */
  const retry = useCallback(
    async (source: Source, options: RetryOptions = {}) => {
      const { items } = options;
      setNotice(null);
      try {
        const result = await api.retrySource(source.url, options);
        // A poll already in flight read the list before the claim: drop its answer
        latestRequest.current++;
        // The API marked it crawling before starting the run: show that now. The next poll
        // (5 s while anything crawls) confirms it, and reports the crawl when it finishes
        setData((prev) =>
          prev && {
            ...prev,
            sources: prev.sources.map((s) => s.id === source.id
              ? { ...s, status: 'crawl_in_progress', crawlDepth: result.mode === 'recrawl' ? result.depth : s.crawlDepth }
              : s),
          },
        );
        setNotice({ text: retryMessage(source, result, options), tone: 'success' });
      } catch (error) {
        const conflict = error instanceof api.ApiError && error.status === 409;
        setNotice({
          text: conflict
            ? items
              ? 'That document is no longer under this source, or the source is being crawled.'
              : `${source.title} is already being crawled.`
            : 'The retry could not be started. Please try again.',
          tone: 'error',
        });
        if (conflict) refresh();
      }
    },
    [refresh],
  );

  const dismissNotice = useCallback(() => setNotice(null), []);

  return {
    sources: data?.sources ?? [],
    loaded: data !== null,
    notice,
    dismissNotice,
    ingestRunning,
    progress,
    page,
    pageSize,
    changePageSize,
    hasNextPage: Boolean(data?.nextCursor),
    goToPage,
    ingestAll,
    startCrawl,
    retry,
  };
}

function retryMessage(source: Source, result: api.RetryResult, options: RetryOptions) {
  if (result.mode === 'recrawl') return `Crawling ${source.title} again (depth ${result.depth}).`;
  // Named items may not have failed; the whole-source retry only takes failed ones
  const kind = options.items ? 'document' : 'failed document';
  const docs = `${result.items} ${kind}${result.items === 1 ? '' : 's'}`;
  const rest = result.remaining > 0 ? ` Retry again once it finishes for the other ${result.remaining}.` : '';
  return `Retrying ${docs} under ${source.title}.${rest}`;
}

/** The notice for crawls that just finished, toned by the worst outcome among them. */
function finishedNotice(finished: Source[]): Notice {
  const outcome = (s: Source) => {
    if (s.status === 'crawl_failed') return 'failed' as const;
    return s.children.some((c) => FAILED_CHILD.includes(c.status)) ? ('partial' as const) : ('ok' as const);
  };
  const tone = (o: ReturnType<typeof outcome>): Notice['tone'] =>
    o === 'failed' ? 'error' : o === 'partial' ? 'warning' : 'success';

  if (finished.length === 1) {
    const [source] = finished;
    const o = outcome(source);
    if (o === 'failed') return { text: `Crawl failed: ${source.title}.`, tone: 'error' };
    if (o === 'ok') return { text: `Crawl finished: ${source.title}.`, tone: 'success' };
    const n = source.children.filter((c) => FAILED_CHILD.includes(c.status)).length;
    return { text: `Crawl finished with ${n} failed document${n === 1 ? '' : 's'}: ${source.title}.`, tone: 'warning' };
  }

  const counts = { ok: 0, partial: 0, failed: 0 };
  finished.forEach((s) => counts[outcome(s)]++);
  const parts = [
    counts.ok && `${counts.ok} complete`,
    counts.partial && `${counts.partial} with failed documents`,
    counts.failed && `${counts.failed} failed`,
  ].filter(Boolean);
  const worst = counts.failed ? 'failed' : counts.partial ? 'partial' : 'ok';
  return { text: `${finished.length} crawls finished: ${parts.join(', ')}.`, tone: tone(worst) };
}

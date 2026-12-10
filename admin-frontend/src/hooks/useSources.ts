import { useCallback, useEffect, useEffectEvent, useRef, useState } from 'react';
import * as api from '../services/api';
import type { Child, Deletion, Source, SourcesPage } from '../types';
import { useDeletion } from './useDeletion';

export interface Notice {
  text: string;
  /** success goes away by itself; warning and error stay until dismissed or replaced. */
  tone: 'success' | 'warning' | 'error';
  deletionResults?: readonly Pick<Deletion, 'status' | 'message'>[];
}

export const PAGE_SIZES = [10, 25, 50];

/** What a retry covers: these failed children, the whole source re-crawled, or (neither) its
 * failed children if any, else a re-crawl. */
export interface RetryOptions {
  items?: string[];
  recrawl?: boolean;
}
const ACTIVE_POLL_MS = 5_000;
const IDLE_POLL_MS = 30_000;
const STATUS_RETRY_MS = 2_000;
const FIRST_PAGE_INDEX_GRACE_MS = 60_000;
export const SUCCESS_NOTICE_MS = 5_000;
const CHILD_PAGES_KEY = 'i2-child-pages';
const EMPTY_SOURCES: Source[] = [];

function restoreChildPages(): Map<string, number> {
  try {
    const saved = JSON.parse(sessionStorage.getItem(CHILD_PAGES_KEY) ?? '{}');
    return new Map(Object.entries(saved).filter((entry): entry is [string, number] =>
      Number.isSafeInteger(entry[1]) && (entry[1] as number) > 0));
  } catch {
    return new Map();
  }
}

function mergeChildren(first: Child[], following: Child[]) {
  const merged = new Map(first.map((child) => [child.id, child]));
  for (const child of following) if (!merged.has(child.id)) merged.set(child.id, child);
  return [...merged.values()];
}

/** Start polling after authentication supplies a token. */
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
  const [completions, setCompletions] = useState<Notice[]>([]);
  const completion = completions[0];
  const [childLoad, setChildLoad] = useState<Record<string, 'loading' | 'error'>>({});
  const [wantedChildPages] = useState(restoreChildPages);
  const lastData = useRef<SourcesPage | null>(null);
  const submittedSources = useRef(new Map<string, { source: Source; expiresAt: number }>());
  const crawls = useRef(new Map<string, { url: string; title: string; finished: boolean }>());
  const latestRequest = useRef(0);
  const inFlight = useRef<{ view: string; id: number } | null>(null);
  const latestStatusRequest = useRef(0);
  // The last running value the server reported, to spot a run ending
  const wasRunning = useRef<boolean | null>(null);

  const applyRunning = useCallback((running: boolean, lastRunStatus?: string) => {
    if (wasRunning.current === true && !running) {
      if (lastRunStatus && lastRunStatus !== 'SUCCEEDED' && lastRunStatus !== 'RUNNING') {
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

  const refresh = useCallback(async (background = false) => {
    const view = `${page}:${pageSize}:${cursors[page] ?? ''}`;
    if (background && inFlight.current?.view === view) return;
    const requestId = ++latestRequest.current;
    inFlight.current = { view, id: requestId };
    checkStatus();
    try {
      const result = await api.listSources(pageSize, cursors[page]);
      if (requestId !== latestRequest.current) return;
      for (const source of result.sources) {
        if (source.runId && source.status === 'crawl_in_progress' && !crawls.current.has(source.runId)) {
          crawls.current.set(source.runId, { url: source.url, title: source.title, finished: false });
        }
      }
      if (result.sources.length === 0 && page > 0) {
        setPage(page - 1);
        return;
      }
      const failures = new Set<string>();
      const sources = await Promise.all(result.sources.map(async (source) => {
        let current = source;
        try {
          const wanted = wantedChildPages.get(source.id) ?? 0;
          for (let i = 0; i < wanted && current.childrenNextCursor; i++) {
            const more = await api.listChildren(source.url, current.childrenNextCursor);
            if (requestId !== latestRequest.current) return current;
            current = {
              ...current,
              children: mergeChildren(current.children, more.children),
              childrenNextCursor: more.nextCursor,
              childrenTruncated: Boolean(more.nextCursor),
            };
          }
        } catch {
          failures.add(source.id);
          const previous = lastData.current?.sources.find((item) => item.id === source.id && item.addedAt === source.addedAt);
          if (previous) current = { ...current, children: mergeChildren(current.children, previous.children) };
        }
        return current;
      }));
      if (requestId !== latestRequest.current) return;
      if (page === 0 && submittedSources.current.size) {
        const listed = new Set(sources.map((source) => source.id));
        const now = Date.now();
        for (const [id, { expiresAt }] of submittedSources.current) {
          if (listed.has(id) || now >= expiresAt) submittedSources.current.delete(id);
        }
        sources.unshift(...Array.from(submittedSources.current.values(), ({ source }) => source).reverse());
      }
      const next = { ...result, sources };
      lastData.current = next;
      setData(next);
      setChildLoad(Object.fromEntries([...failures].map((id) => [id, 'error' as const])));
    } catch {
      if (requestId !== latestRequest.current) return;
      setChildLoad((previous) => Object.fromEntries(Object.keys(previous).map((id) => [id, 'error' as const])));
    } finally {
      if (inFlight.current?.id === requestId) inFlight.current = null;
    }
  }, [cursors, page, pageSize, checkStatus, wantedChildPages]);

  const deletion = useDeletion(enabled, data?.sources ?? EMPTY_SOURCES, setNotice, refresh);
  const refreshAfterCompletion = useEffectEvent(() => { void refresh(); });

  const loadMoreChildren = useCallback((source: Source) => {
    if (!source.childrenNextCursor || childLoad[source.id] === 'loading') return;
    if (childLoad[source.id] !== 'error') {
      wantedChildPages.set(source.id, (wantedChildPages.get(source.id) ?? 0) + 1);
      try {
        sessionStorage.setItem(CHILD_PAGES_KEY, JSON.stringify(Object.fromEntries(wantedChildPages)));
      } catch {
        // The additional pages still stay available during this visit.
      }
    }
    setChildLoad((previous) => ({ ...previous, [source.id]: 'loading' }));
    void refresh();
  }, [childLoad, refresh, wantedChildPages]);

  useEffect(() => {
    if (enabled) refresh();
  }, [refresh, enabled]);

  // Until the first status answer arrives, retry quickly so the button isn't stuck on "Checking…"
  useEffect(() => {
    if (!enabled || ingestRunning !== null) return;
    const id = window.setInterval(checkStatus, STATUS_RETRY_MS);
    return () => window.clearInterval(id);
  }, [enabled, ingestRunning, checkStatus]);

  useEffect(() => {
    if (!enabled) return;
    const controller = new AbortController();
    let cursor: string | undefined;
    let timer = 0;
    const poll = async () => {
      try {
        const result = await api.getIngestionCompletions(cursor, controller.signal);
        if (controller.signal.aborted) return;
        const previousCursor = BigInt(cursor ?? '0');
        cursor = result.cursor;
        const notices: Notice[] = result.events.filter((event) => BigInt(event.id) > previousCursor).map(
          (event) => ({ text: `Ingestion completed for ${event.title}.`, tone: 'success' }),
        );
        if (notices.length) {
          setCompletions((previous) => [...previous, ...notices]);
          refreshAfterCompletion();
        }
        timer = window.setTimeout(poll, result.has_more ? 0 : ACTIVE_POLL_MS);
      } catch {
        if (!controller.signal.aborted) timer = window.setTimeout(poll, ACTIVE_POLL_MS);
      }
    };
    void poll();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
      setCompletions([]);
    };
  }, [enabled]);

  const active =
    ingestRunning || deletion.pendingCount > 0 ||
    (data?.sources.some((s) => s.status === 'crawl_in_progress' || s.ingestionStatus === 'in_progress') ?? false);
  useEffect(() => {
    if (!enabled) return;
    const id = window.setInterval(() => { void refresh(true); }, active ? ACTIVE_POLL_MS : IDLE_POLL_MS);
    return () => window.clearInterval(id);
  }, [refresh, active, enabled]);

  useEffect(() => {
    if (!enabled) return;
    const controller = new AbortController();
    let timer = 0;
    const poll = async () => {
      try {
        const watched = [...crawls.current].filter(([, crawl]) => !crawl.finished);
        if (watched.length === 0) return;
        const rows = await api.listCrawlStatuses([...new Set(watched.map(([, crawl]) => crawl.url))], controller.signal);
        if (controller.signal.aborted) return;
        const notices: Notice[] = [];
        for (const [runId, crawl] of watched) {
          const row = rows.get(crawl.url);
          const last = row?.last_crawl;
          if (last?.run_id === runId) {
            notices.push(crawlNotice(crawl.title, last.outcome, last.failed_documents));
            crawl.finished = true;
          } else if (row?.run_id !== runId || row.status !== 'crawl_in_progress') {
            if (row?.run_id === runId) {
              notices.push(row.status === 'crawl_failed' ? crawlNotice(crawl.title, 'failed')
                : { text: `Crawl finished: ${crawl.title}.`, tone: 'warning' });
            }
            crawl.finished = true;
          }
        }
        if (notices.length) {
          setCompletions((previous) => [...previous, ...notices]);
          refreshAfterCompletion();
        }
      } finally {
        if (!controller.signal.aborted) timer = window.setTimeout(() => { void poll().catch(() => {}); }, ACTIVE_POLL_MS);
      }
    };
    void poll().catch(() => {});
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [enabled]);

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
      if (error instanceof api.ApiError && error.status === 409) {
        await checkStatus();
        if (!wasRunning.current) setNotice({ text: error.message, tone: 'warning' });
        return;
      }
      setNotice({ text: 'Ingestion could not be started. Please try again.', tone: 'error' });
      return;
    }
    // The server reports running from the moment the execution exists, so this matches its next answer
    latestStatusRequest.current++;
    applyRunning(true);
  }, [applyRunning, checkStatus]);

  /** Start a crawl from url. Throws if the server refuses, so the caller can keep its form open. */
  const startCrawl = useCallback(
    async (url: string, depth?: number) => {
      const { source } = await api.startCrawl(url, depth).catch((error: unknown) => {
        void refresh();
        throw error;
      });
      setNotice({ text: `Crawl submitted for ${url}${depth === undefined ? '' : ` (depth ${depth})`}.`, tone: 'success' });
      if (!source) {
        void refresh();
        return;
      }
      if (source.runId) crawls.current.set(source.runId, { url: source.url, title: source.title, finished: false });
      submittedSources.current.set(source.id, { source, expiresAt: Date.now() + FIRST_PAGE_INDEX_GRACE_MS });
      latestRequest.current++;
      const current = page === 0 ? lastData.current : null;
      const next = {
        ...current,
        sources: [source, ...(current?.sources ?? []).filter((item) => item.id !== source.id)],
      };
      lastData.current = next;
      setData(next);
      setCursors([undefined]);
      setPage(0);
    },
    [page, refresh],
  );

  /** Retry the given failed children of a source, or, without items, the whole source. */
  const retry = useCallback(
    async (source: Source, options: RetryOptions = {}) => {
      const { items } = options;
      setNotice(null);
      try {
        const result = await api.retrySource(source.url, options);
        const runId = result.executionArn.split(':').at(-1);
        if (runId) crawls.current.set(runId, { url: source.url, title: source.title, finished: false });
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
            : error instanceof api.ApiError ? error.message : 'The retry could not be started. Please try again.',
          tone: 'error',
        });
        void refresh();
      }
    },
    [refresh],
  );

  const dismissNotice = useCallback(() => {
    if (completion) {
      setCompletions((previous) => previous[0] === completion ? previous.slice(1) : previous);
    } else {
      setNotice(null);
    }
  }, [completion]);

  return {
    sources: deletion.displayed,
    loaded: data !== null,
    notice: completion ?? notice,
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
    prepareDelete: deletion.prepareDelete,
    pendingDeletions: deletion.pendingCount,
    deletionCheckFailed: deletion.checkFailed,
    childLoad,
    loadMoreChildren,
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

function crawlNotice(title: string, outcome: 'failed' | 'partial' | 'completed', n = 0): Notice {
  if (outcome === 'failed') return { text: `Crawl failed for ${title}.`, tone: 'error' };
  if (outcome === 'partial') {
    return { text: `Crawl finished for ${title} with ${n} failed document${n === 1 ? '' : 's'}.`, tone: 'warning' };
  }
  return { text: `Crawl finished for ${title}.`, tone: 'success' };
}

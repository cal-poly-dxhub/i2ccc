import { useCallback, useEffect, useRef, useState } from 'react';
import * as api from '../services/api';
import type { SourceStatus, SourcesPage } from '../types';

export interface Notice {
  text: string;
  tone: 'success' | 'error';
}

export const PAGE_SIZES = [10, 25, 50];
// Poll faster while something is crawling or ingesting
const ACTIVE_POLL_MS = 5_000;
const IDLE_POLL_MS = 30_000;
const STATUS_RETRY_MS = 2_000;
const SUCCESS_NOTICE_MS = 5_000;
const BUSY_STATUSES: SourceStatus[] = ['crawl_in_progress', 'ingestion_started'];

/**
 * One page of sources from GET /sources, polled, plus the ingest action.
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

  const active = ingestRunning || (data?.sources.some((s) => BUSY_STATUSES.includes(s.status)) ?? false);
  useEffect(() => {
    if (!enabled) return;
    const id = window.setInterval(refresh, active ? ACTIVE_POLL_MS : IDLE_POLL_MS);
    return () => window.clearInterval(id);
  }, [refresh, active, enabled]);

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

  return {
    sources: data?.sources ?? [],
    loaded: data !== null,
    notice,
    ingestRunning,
    progress,
    page,
    pageSize,
    changePageSize,
    hasNextPage: Boolean(data?.nextCursor),
    goToPage,
    ingestAll,
  };
}

import { useCallback, useEffect, useRef, useState } from 'react';
import * as api from '../services/api';
import type { SourceStatus, SourcesPage } from '../types';

export const PAGE_SIZES = [10, 25, 50];
// Poll faster while something is crawling or ingesting
const ACTIVE_POLL_MS = 5_000;
const IDLE_POLL_MS = 30_000;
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
  const [loadError, setLoadError] = useState(false);
  const [actionError, setActionError] = useState<string | null>(null);
  const latestRequest = useRef(0);

  const refresh = useCallback(async () => {
    const requestId = ++latestRequest.current;
    try {
      const result = await api.listSources(pageSize, cursors[page]);
      if (requestId !== latestRequest.current) return; // a newer request superseded this one
      if (result.sources.length === 0 && page > 0) {
        // Deletes emptied this page
        setPage(page - 1);
        return;
      }
      setData(result);
      setLoadError(false);
    } catch {
      if (requestId === latestRequest.current) setLoadError(true);
    }
  }, [cursors, page, pageSize]);

  useEffect(() => {
    if (enabled) refresh();
  }, [refresh, enabled]);

  const active = data?.sources.some((s) => BUSY_STATUSES.includes(s.status)) ?? false;
  useEffect(() => {
    if (!enabled) return;
    const id = window.setInterval(refresh, active ? ACTIVE_POLL_MS : IDLE_POLL_MS);
    return () => window.clearInterval(id);
  }, [refresh, active, enabled]);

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
    try {
      await api.startIngest();
      setActionError(null);
    } catch (error) {
      setActionError(
        error instanceof api.ApiError && error.status === 409
          ? 'Ingestion is already running. Try again when it finishes.'
          : 'Could not start ingestion. Try again.',
      );
    }
    await refresh();
  }, [refresh]);

  return {
    sources: data?.sources ?? [],
    loaded: data !== null,
    loadError,
    actionError,
    page,
    pageSize,
    changePageSize,
    hasNextPage: Boolean(data?.nextCursor),
    goToPage,
    ingestAll,
  };
}

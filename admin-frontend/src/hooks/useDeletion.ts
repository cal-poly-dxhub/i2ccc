import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import * as api from '../services/api';
import type { Child, Deletion, DeleteTarget, Source } from '../types';
import type { Notice } from './useSources';

const PENDING_KEY = 'i2-pending-deletions';
const POLL_MS = 2_000;

interface Job extends Deletion {
  target: DeleteTarget;
}

export function deletionPending(deletion?: Deletion) {
  return deletion?.status === 'queued' || deletion?.status === 'deleting';
}

function key({ url, rootUrl }: Pick<DeleteTarget, 'url' | 'rootUrl'>) {
  return JSON.stringify([rootUrl, url]);
}

function restoreJobs(): Map<string, Job> {
  try {
    const stored = JSON.parse(sessionStorage.getItem(PENDING_KEY) ?? '[]');
    if (Array.isArray(stored)) {
      return new Map(stored.filter((job: Job) => job && typeof job.id === 'string' && job.target &&
        typeof job.target.url === 'string' && typeof job.target.addedAt === 'string' && deletionPending(job),
      ).map((job: Job) => [key(job.target), job]));
    }
  } catch {
    // The dashboard can recover queued operations from the server when storage is unavailable.
  }
  return new Map();
}

function applyDeletion<T extends Source | Child>(row: T, jobs: Map<string, Job>, rootUrl?: string): T | null {
  const job = jobs.get(key({ url: row.url, rootUrl }));
  if (!job || job.target.addedAt !== row.addedAt ||
      (row.deletion && row.deletion.id !== job.id && deletionPending(row.deletion))) return row;
  if (job.status === 'deleted') return null;
  if (row.deletion?.id === job.id && row.deletion.status === 'delete_failed' && deletionPending(job)) return row;
  return { ...row, deletion: job };
}

export function useDeletion(enabled: boolean, sources: Source[], onNotice: (notice: Notice) => void, refresh: () => void) {
  const [jobs, setJobs] = useState(restoreJobs);
  const latest = useRef(jobs);
  const callbacks = useRef({ onNotice, refresh });
  useEffect(() => { callbacks.current = { onNotice, refresh }; }, [onNotice, refresh]);

  const update = useCallback((next: Map<string, Job>) => {
    latest.current = next;
    setJobs(next);
    try {
      sessionStorage.setItem(PENDING_KEY, JSON.stringify([...next.values()].filter(deletionPending)));
    } catch {
      // Polling still works when the browser denies session storage.
    }
  }, []);

  useEffect(() => {
    if (!enabled) return;
    const next = new Map(latest.current);
    let changed = false;
    const discover = (row: Source | Child, rootUrl?: string) => {
      if (!row.deletion || !deletionPending(row.deletion)) return;
      const target = { url: row.url, title: row.title, addedAt: row.addedAt, rootUrl };
      const found = next.get(key(target));
      if (found?.id === row.deletion.id) return;
      next.set(key(target), { ...row.deletion, target });
      changed = true;
    };
    for (const source of sources) {
      discover(source);
      for (const child of source.children) discover(child, source.url);
    }
    if (changed) update(next);
  }, [sources, enabled, update]);

  useEffect(() => {
    if (!enabled) return;
    let stopped = false;
    let checking = false;
    const tick = async () => {
      if (checking) return;
      const pending = [...latest.current.values()].filter(deletionPending);
      if (pending.length === 0) return;
      checking = true;
      try {
        const responses = await Promise.allSettled(pending.map(async (job) => {
          const result = await api.getDeletionStatus(job.id);
          if (result.id !== job.id) throw new Error('Unexpected deletion operation.');
          return result;
        }));
        if (stopped) return;
        const next = new Map(latest.current);
        const finished: Job[] = [];
        let unavailable = false;
        let changed = false;
        for (const [index, response] of responses.entries()) {
          const job = pending[index];
          const slot = key(job.target);
          if (next.get(slot)?.id !== job.id) continue;
          if (response.status === 'rejected') {
            if (response.reason instanceof api.ApiError && response.reason.status === 404) {
              next.set(slot, { ...job, status: 'delete_failed', checkFailed: false,
                message: 'The deletion outcome is unavailable. Refresh the list or try again.' });
              changed = true;
              unavailable = true;
            } else if (!job.checkFailed) {
              next.set(slot, { ...job, checkFailed: true });
              changed = true;
            }
            continue;
          }
          const result = { ...response.value, target: job.target };
          if (job.checkFailed || result.status !== job.status || result.message !== job.message) {
            next.set(slot, result);
            changed = true;
          }
          if (!deletionPending(result)) finished.push(result);
        }
        if (changed) update(next);
        if (unavailable) {
          callbacks.current.onNotice({ text: 'The deletion outcome is unavailable. The source list will refresh.', tone: 'warning' });
          callbacks.current.refresh();
        } else if (finished.length > 0) {
          const failed = finished.find((job) => job.status === 'delete_failed');
          const last = finished[finished.length - 1];
          callbacks.current.onNotice(failed
            ? { text: failed.message || `Deletion could not be verified for ${failed.target.title}. Try again.`, tone: 'error' }
            : { text: finished.length > 1 ? `${finished.length} deletions verified.` : `Deleted ${last.target.title}.`, tone: 'success' });
          callbacks.current.refresh();
        }
      } finally {
        checking = false;
      }
    };
    void tick();
    const interval = window.setInterval(tick, POLL_MS);
    return () => { stopped = true; window.clearInterval(interval); };
  }, [enabled, update]);

  const remove = useCallback(async (target: DeleteTarget) => {
    const deletion = await api.deleteDocument(target);
    if (!deletionPending(deletion)) throw new Error('Expected an active deletion operation.');
    const next = new Map(latest.current);
    next.set(key(target), { ...deletion, target });
    update(next);
    callbacks.current.refresh();
  }, [update]);

  const displayed = useMemo(() => sources.flatMap((source) => {
    const root = applyDeletion(source, jobs);
    return root ? [{ ...root, children: root.children.flatMap((child) => applyDeletion(child, jobs, root.url) ?? []) }] : [];
  }), [sources, jobs]);

  const pending = [...jobs.values()].filter(deletionPending);
  return { displayed, remove, pendingCount: pending.length, checkFailed: pending.some((job) => job.checkFailed) };
}

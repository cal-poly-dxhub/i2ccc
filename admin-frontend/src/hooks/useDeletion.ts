import { useCallback, useEffect, useMemo, useRef, useState, type Dispatch, type SetStateAction } from 'react';
import * as api from '../services/api';
import type { Child, Deletion, DeletionMember, DeletionOperation, DeleteTarget, Source } from '../types';
import type { Notice } from './useSources';

const PENDING_KEY = 'i2-pending-deletions';
const REQUESTS_KEY = 'i2-delete-request-ids';
const POLL_MS = 2_000;
const VERIFIED_EMPTY_MESSAGE = 'Deleted. No indexed passages were found.';

interface Job extends Deletion {
  target: DeleteTarget;
}

interface Submission {
  id: string;
  targets?: DeleteTarget[];
}

export function deletionPending(deletion?: Pick<Deletion, 'status'>) {
  return deletion?.status === 'queued' || deletion?.status === 'deleting';
}

function key({ url, rootUrl }: Pick<DeleteTarget, 'url' | 'rootUrl'>) {
  return JSON.stringify([rootUrl, url]);
}

function generation(target?: DeleteTarget) {
  return target?.revision ?? target?.addedAt;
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

function restoreRequests(): Map<string, Submission> {
  try {
    const pairs: [string, Submission][] = JSON.parse(sessionStorage.getItem(REQUESTS_KEY) ?? '[]');
    if (Array.isArray(pairs)) {
      return new Map(pairs.filter((pair) => Array.isArray(pair) && typeof pair[0] === 'string' &&
        typeof pair[1]?.id === 'string' && (pair[1].targets === undefined || Array.isArray(pair[1].targets))));
    }
  } catch {
    // The dashboard can still recover accepted requests from the server rows.
  }
  return new Map();
}

function saveRequests(requests: Map<string, Submission>) {
  try {
    sessionStorage.setItem(REQUESTS_KEY, JSON.stringify([...requests]));
  } catch {
    // A retry within this visit still uses the same request IDs.
  }
}

function unconfirmedJob(id: string, target: DeleteTarget): Job {
  return { id, target, status: 'queued', checkFailed: true, unconfirmed: true };
}

function deletionResult(operation: DeletionOperation, target: DeleteTarget): DeletionMember | undefined {
  if (target.includeDescendants && !operation.includeDescendants) return;
  if (operation.includeDescendants && !operation.url) return;
  if (operation.items) return operation.items.find((member) => key(member) === key(target));
  if (operation.url !== undefined && key({ url: operation.url, rootUrl: operation.rootUrl }) !== key(target)) return;
  return { url: target.url, rootUrl: target.rootUrl, status: operation.status,
    message: operation.message, progress: operation.progress };
}

function outcomeNotice(results: readonly Pick<Deletion, 'status' | 'message'>[], title?: string): Notice {
  if (results.length === 1) {
    const [result] = results;
    if (result.status === 'delete_failed') {
      return { text: result.message || 'Deletion could not be verified. Try again.', tone: 'error' };
    }
    return { text: result.message || (title ? `Deleted ${title}.` : 'Deletion verified.'), tone: 'success' };
  }
  const deleted = results.filter((result) => result.status === 'deleted');
  const failed = results.length - deleted.length;
  const empty = deleted.filter((result) => result.message === VERIFIED_EMPTY_MESSAGE).length;
  return {
    text: [
      deleted.length ? `${deleted.length} deletion${deleted.length === 1 ? '' : 's'} verified.` : null,
      failed ? `${failed} could not be verified.` : null,
      empty ? `No indexed passages were found for ${empty}.` : null,
    ].filter(Boolean).join(' '),
    tone: failed ? (deleted.length ? 'warning' : 'error') : 'success',
  };
}

function applyDeletion<T extends Source | Child>(row: T, jobs: Map<string, Job>, rootUrl?: string): T | null {
  const job = jobs.get(key({ url: row.url, rootUrl }));
  if (!job || generation(job.target) !== (row.deleteRevision ?? row.addedAt) ||
      (row.deletion && row.deletion.id !== job.id && deletionPending(row.deletion))) return row;
  if (job.status === 'deleted') return null;
  if (row.deletion?.id === job.id && row.deletion.status === 'delete_failed' && deletionPending(job)) return row;
  return { ...row, deletion: job };
}

export function useDeletion(
  enabled: boolean,
  sources: Source[],
  onNotice: Dispatch<SetStateAction<Notice | null>>,
  refresh: () => void,
) {
  const [requests] = useState(restoreRequests);
  const [jobs, setJobs] = useState(() => {
    const restored = restoreJobs();
    for (const { id, targets } of requests.values()) {
      for (const target of targets ?? []) {
        if (!restored.has(key(target))) restored.set(key(target), unconfirmedJob(id, target));
      }
    }
    return restored;
  });
  const sending = useRef(new Set<string>());
  const latest = useRef(jobs);
  const callbacks = useRef({ onNotice, refresh });
  useEffect(() => { callbacks.current = { onNotice, refresh }; }, [onNotice, refresh]);

  const reportCompletion = useCallback((results: readonly Pick<Deletion, 'status' | 'message'>[], title?: string) => {
    // Several groups can finish together. Keep their results in the visible completion toast.
    callbacks.current.onNotice((previous) => {
      const deletionResults = previous?.deletionResults ? [...previous.deletionResults, ...results] : results;
      return { ...outcomeNotice(deletionResults, title), deletionResults };
    });
  }, []);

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
      const target = { url: row.url, title: row.title, addedAt: row.addedAt, rootUrl, revision: row.deleteRevision };
      const slot = key(target);
      const found = next.get(slot);
      if (found && generation(found.target) !== generation(target) && !deletionPending(found)) {
        next.delete(slot);
        changed = true;
      }
      if (!row.deletion || !deletionPending(row.deletion)) return;
      if (found?.id === row.deletion.id && generation(found.target) === generation(target) && !found.unconfirmed) return;
      next.set(slot, { ...row.deletion, target });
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
    const checking = new Set<string>();
    const check = async (id: string, members: Job[], draft?: string) => {
      if (checking.has(id)) return;
      checking.add(id);
      let operation: DeletionOperation | undefined;
      let missing = false;
      try {
        const response = await api.getDeletionStatus(id);
        if (response.id === id) operation = response;
      } catch (error) {
        missing = error instanceof api.ApiError && error.status === 404;
      } finally {
        checking.delete(id);
      }
      if (stopped || sending.current.has(id)) return;
      const next = new Map(latest.current);
      const acknowledged = draft && operation && (operation.items || operation.includeDescendants) &&
        members.every((job) => deletionResult(operation, job.target));
      if (draft && requests.get(draft)?.targets && (acknowledged || missing)) {
        if (acknowledged) requests.delete(draft);
        else requests.set(draft, { id });
        saveRequests(requests);
      }

      const tracked = new Set(members.map((job) => key(job.target)));
      for (const job of next.values()) {
        if (job.id === id) tracked.add(key(job.target));
      }
      let changed = false;
      let finished = false;
      let unavailable = Boolean(draft && missing);
      let incomplete = false;
      for (const job of members) {
        const slot = key(job.target);
        const current = next.get(slot);
        if (current?.id !== id || generation(current.target) !== generation(job.target) || !deletionPending(current)) continue;
        const member = operation && (operation.items || members.length === 1)
          ? deletionResult(operation, job.target) : undefined;
        if (missing && (!job.unconfirmed || current.unconfirmed)) {
          next.set(slot, { ...current, status: 'delete_failed', checkFailed: false,
            message: 'The deletion outcome is unavailable. Refresh the list or try again.' });
          changed = true;
          unavailable = true;
        } else if (!member) {
          incomplete = true;
          if (!current.checkFailed) {
            next.set(slot, { ...current, checkFailed: true });
            changed = true;
          }
        } else if (current.checkFailed || member.status !== current.status || member.message !== current.message ||
            member.progress?.phase !== current.progress?.phase || member.progress?.removed !== current.progress?.removed ||
            member.progress?.total !== current.progress?.total) {
          next.set(slot, {
            id: member.existingOperationId ?? id,
            status: member.existingOperationId ? 'queued' : member.status,
            message: member.existingOperationId ? undefined : member.message,
            progress: member.existingOperationId ? undefined : member.progress,
            target: current.target,
          });
          changed = true;
          if (!deletionPending(member)) finished = true;
        }
      }
      if (changed) update(next);
      if (unavailable) {
        callbacks.current.onNotice({ text: 'The deletion outcome is unavailable. The source list will refresh.', tone: 'warning' });
      } else if ((finished || acknowledged) && !incomplete && operation) {
        const results = operation.items?.filter((item) => tracked.has(key(item)) && !item.existingOperationId) ?? [operation];
        if (results.length > 0 && results.every((result) => !deletionPending(result))) {
          reportCompletion(results, members[0]?.target.title);
        }
      }
      if (unavailable || finished) callbacks.current.refresh();
    };
    const tick = () => {
      const pending = new Map<string, Job[]>();
      for (const job of latest.current.values()) {
        if (!deletionPending(job) || sending.current.has(job.id)) continue;
        const group = pending.get(job.id);
        if (group) group.push(job);
        else pending.set(job.id, [job]);
      }
      const unresolved = new Map<string, string>();
      for (const [fingerprint, { id, targets }] of requests) {
        if (!targets || sending.current.has(id)) continue;
        unresolved.set(id, fingerprint);
        const group = pending.get(id) ?? [];
        const known = new Set(group.map((job) => key(job.target)));
        pending.set(id, [...group, ...targets.filter((target) => !known.has(key(target)))
          .map((target) => unconfirmedJob(id, target))]);
      }
      for (const [id, members] of pending) void check(id, members, unresolved.get(id));
    };
    tick();
    const interval = window.setInterval(tick, POLL_MS);
    return () => { stopped = true; window.clearInterval(interval); };
  }, [enabled, reportCompletion, requests, update]);

  const prepareDelete = useCallback((targets: DeleteTarget[]) => {
    const title = targets.length === 1 ? targets[0].title : undefined;
    const branch = targets.length === 1 && targets[0].includeDescendants;
    const chunks: { chunk: DeleteTarget[]; fingerprint: string; id: string }[] = [];
    for (let start = 0; start < targets.length; start += api.MAX_DELETE_ITEMS) {
      const chunk = targets.slice(start, start + api.MAX_DELETE_ITEMS);
      const fingerprint = JSON.stringify(chunk.map((target) =>
        [target.rootUrl, target.url, target.revision, Boolean(branch)]));
      const id = requests.get(fingerprint)?.id ?? window.crypto.randomUUID();
      chunks.push({ chunk, fingerprint, id });
    }
    let nextChunk = 0;
    return async () => {
      const outcomes: DeletionMember[] = [];
      for (; nextChunk < chunks.length; nextChunk++) {
        const { chunk, fingerprint, id } = chunks[nextChunk];
        const seenGenerations = new Map(chunk.map((target) => [
          key(target), generation(latest.current.get(key(target))?.target),
        ]));
        const changedGeneration = (target: DeleteTarget, current?: Job) =>
          current && generation(current.target) !== generation(target) && generation(current.target) !== seenGenerations.get(key(target));
        requests.set(fingerprint, { id, targets: chunk });
        saveRequests(requests);
        sending.current.add(id);
        try {
          const operation = await (branch ? api.deleteBranch(chunk[0], id) : api.deleteDocuments(chunk, id));
          const results = chunk.flatMap((target) => {
            const result = deletionResult(operation, target);
            return result ? [{ target, result }] : [];
          });
          const validScope = branch
            ? operation.includeDescendants && operation.url && !operation.items
            : operation.items?.length === chunk.length && !operation.includeDescendants;
          if (operation.id !== id || !validScope || results.length !== chunk.length) {
            throw new Error('The server did not confirm every selected document.');
          }
          const next = new Map(latest.current);
          for (const { target, result } of results) {
            const slot = key(target);
            const current = next.get(slot);
            const jobId = result.existingOperationId ?? id;
            if (changedGeneration(target, current)) continue;
            if (current?.id === jobId && !current.unconfirmed && (result.existingOperationId ||
                (!deletionPending(current) && deletionPending(result)) ||
                (current.status === 'deleting' && result.status === 'queued'))) continue;
            next.set(slot, {
              id: jobId, target,
              status: result.existingOperationId ? 'queued' : result.status,
              message: result.existingOperationId ? undefined : result.message,
              progress: result.existingOperationId ? undefined : result.progress,
            });
          }
          update(next);
          requests.delete(fingerprint);
          outcomes.push(...results.map(({ result }) => result)
            .filter((item) => !deletionPending(item) && !item.existingOperationId));
          callbacks.current.refresh();
        } catch (error) {
          if (error instanceof api.ApiError && [400, 403, 404, 409, 422].includes(error.status)) {
            requests.delete(fingerprint);
          } else {
            const next = new Map(latest.current);
            for (const target of chunk) {
              const slot = key(target);
              const prior = next.get(slot);
              if (changedGeneration(target, prior) ||
                  (prior && generation(prior.target) === generation(target) && deletionPending(prior))) continue;
              next.set(slot, unconfirmedJob(id, target));
            }
            update(next);
          }
          if (outcomes.length > 0) callbacks.current.onNotice(outcomeNotice(outcomes, title));
          throw error;
        } finally {
          sending.current.delete(id);
          saveRequests(requests);
        }
      }
      const outcome = outcomes.length > 0 ? outcomeNotice(outcomes, title) : undefined;
      const pending = targets.flatMap((target) => {
        const job = latest.current.get(key(target));
        return job && generation(job.target) === generation(target) && !job.unconfirmed && deletionPending(job) ? [job] : [];
      });
      if (pending.length > 0) {
        const label = pending.length === 1 ? 'Deletion' : `${pending.length} deletions`;
        const status = pending.every((job) => job.status === 'queued') ? 'queued' : 'in progress';
        const confirmation = `${label} ${status}. You can close the dashboard. Deletion continues in the background.`;
        callbacks.current.onNotice({
          text: outcome ? `${confirmation} ${outcome.text}` : confirmation,
          tone: outcome && outcome.tone !== 'success' ? 'warning' : 'success',
        });
      } else if (outcome) {
        reportCompletion(outcomes, title);
      }
    };
  }, [reportCompletion, requests, update]);

  const displayed = useMemo(() => sources.flatMap((source) => {
    const root = applyDeletion(source, jobs);
    return root ? [{ ...root, children: root.children.flatMap((child) => applyDeletion(child, jobs, root.url) ?? []) }] : [];
  }), [sources, jobs]);

  const pending = [...jobs.values()].filter(deletionPending);
  return { displayed, prepareDelete, pendingCount: pending.length, checkFailed: pending.some((job) => job.checkFailed) };
}

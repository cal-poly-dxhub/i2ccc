import type {
  Child, ChildrenPage, Deletion, DeletionOperation, DeletionProgress, DeleteStatus, DeleteTarget, Source, SourcesPage,
} from '../types';

// In development Vite proxies /api/ to the deployed API (see vite.config.ts), which avoids CORS
const baseUrl = import.meta.env.DEV ? '/api/' : (import.meta.env.VITE_API_ENDPOINT as string);

/** An error response from the admin API. */
export class ApiError extends Error {
  status: number;

  constructor(status: number, message?: string) {
    super(message || `Request failed (${status}).`);
    this.status = status;
  }
}

async function request<T>(method: string, path: string, body?: unknown, signal?: AbortSignal): Promise<T> {
  const headers: Record<string, string> = { 'Content-Type': 'application/json' };
  const idToken = sessionStorage.getItem('cognito_id_token');
  if (idToken) headers.Authorization = `Bearer ${idToken}`;

  const response = await fetch(`${baseUrl.replace(/\/$/, '')}/${path}`, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
    signal,
  });

  if (response.status === 401) {
    // Expired or rejected token: sign in again
    sessionStorage.removeItem('cognito_id_token');
    sessionStorage.removeItem('cognito_access_token');
    window.location.reload();
  }
  if (!response.ok) {
    const payload = await response.json().catch(() => null);
    throw new ApiError(response.status, typeof payload?.message === 'string' ? payload.message : undefined);
  }
  return response.json();
}

// The API returns DynamoDB items as-is, so every value is wrapped by type: { S: "text" }
type DdbItem = Record<string, { S?: string; N?: string } | undefined>;
// /sources adds each root's children next to its attributes
type RootItem = DdbItem & { children?: DdbItem[]; children_truncated?: boolean; children_next_token?: string };

const str = (item: DdbItem, key: string) => item[key]?.S ?? '';

function toDeletion(item: DdbItem): Deletion | undefined {
  const id = str(item, 'delete_operation_id');
  const status = str(item, 'delete_status');
  if (!id || (status !== 'queued' && status !== 'deleting' && status !== 'delete_failed')) return undefined;
  return { id, status, message: item.delete_message?.S };
}

function toChild(item: DdbItem): Child {
  const url = str(item, 'item_url');
  return {
    id: url,
    url,
    title: str(item, 'title') || url,
    type: str(item, 'item_type') as Child['type'],
    status: str(item, 'item_status') as Child['status'],
    addedAt: str(item, 'crawl_ts'),
    level: Number(item.level?.N ?? 1),
    parentUrl: item.parent_url?.S,
    deleteRevision: item.delete_revision?.S,
    deletion: toDeletion(item),
  };
}

function toSource(item: RootItem): Source {
  const url = str(item, 'item_url');
  const depth = item.crawl_depth?.N;
  const ingestionStatus = str(item, 'ingestion_status');
  return {
    id: url,
    url,
    title: str(item, 'title') || url,
    type: str(item, 'item_type') as Source['type'],
    status: str(item, 'item_status') as Source['status'],
    runId: item.run_id?.S,
    ingestionStatus: ingestionStatus === 'in_progress' || ingestionStatus === 'completed' ? ingestionStatus : undefined,
    ingestionError: item.ingestion_error?.S,
    addedAt: str(item, 'crawl_ts'),
    crawlDepth: depth === undefined ? undefined : Number(depth),
    children: (item.children ?? []).map(toChild),
    childrenTruncated: item.children_truncated ?? false,
    childrenNextCursor: item.children_next_token,
    deleteRevision: item.delete_revision?.S,
    deletion: toDeletion(item),
  };
}

/** GET /sources: roots, newest first. limit is 1 to 50. */
export async function listSources(limit: number, cursor?: string): Promise<SourcesPage> {
  const query = new URLSearchParams({ limit: String(limit), ...(cursor ? { page_token: cursor } : {}) });
  const data = await request<{ items: RootItem[]; next_token?: string | null }>('GET', `sources?${query}`);
  return { sources: data.items.map(toSource), nextCursor: data.next_token ?? undefined };
}

export async function listChildren(url: string, cursor: string): Promise<ChildrenPage> {
  const query = new URLSearchParams({ url, page_token: cursor });
  const data = await request<{ items: DdbItem[]; next_token?: string | null }>('GET', `sources/children?${query}`);
  return { children: data.items.map(toChild), nextCursor: data.next_token ?? undefined };
}

interface CrawlStatus {
  url: string;
  run_id: string | null;
  status: Source['status'];
  last_crawl?: { run_id: string; outcome: 'failed' | 'partial' | 'completed'; failed_documents: number };
}

export async function listCrawlStatuses(urls: string[], signal: AbortSignal) {
  const statuses = new Map<string, CrawlStatus>();
  for (let start = 0; start < urls.length; start += 50) {
    const { items } = await request<{ items: CrawlStatus[] }>('POST', 'sources/crawl-status',
      { urls: urls.slice(start, start + 50) }, signal);
    for (const item of items) statuses.set(item.url, item);
  }
  return statuses;
}

interface DeleteResponse {
  operation_id: string;
  status: DeleteStatus;
  message?: string;
  progress?: DeletionProgress;
  url?: string;
  root_url?: string;
  include_descendants?: boolean;
  items?: {
    url: string;
    root_url?: string;
    status: DeleteStatus;
    message?: string;
    existing_operation_id?: string;
  }[];
}

const validDeleteStatus = (status: DeleteStatus) => ['queued', 'deleting', 'deleted', 'delete_failed'].includes(status);

function deletionResponse(data: DeleteResponse): DeletionOperation {
  if (typeof data.operation_id !== 'string' || !data.operation_id ||
      !validDeleteStatus(data.status) ||
      (data.items !== undefined && (!Array.isArray(data.items) || data.items.some((item) =>
        !item || typeof item.url !== 'string' || !item.url || !validDeleteStatus(item.status))))) {
    throw new Error('The server did not return a deletion status.');
  }
  const { phase, total, removed } = data.progress ?? {};
  let progress: DeletionProgress | undefined;
  if (phase === 'preparing' || phase === 'waiting_for_search' || phase === 'verifying') {
    progress = { phase };
    if (total !== undefined && removed !== undefined &&
        Number.isSafeInteger(total) && Number.isSafeInteger(removed) && total > 0 && removed >= 0 && removed <= total) {
      progress = { phase, total, removed };
    }
  }
  return {
    id: data.operation_id,
    status: data.status,
    message: data.message,
    progress,
    url: data.url,
    rootUrl: data.root_url,
    includeDescendants: data.include_descendants === true,
    items: data.items?.map((item) => ({
      url: item.url,
      rootUrl: item.root_url,
      status: item.status,
      message: item.message,
      progress,
      existingOperationId: item.existing_operation_id,
    })),
  };
}

function deletionTarget({ url, rootUrl, revision }: DeleteTarget) {
  if (!revision) throw new ApiError(409, 'Refresh the sources list before deleting this item.');
  return { url, ...(rootUrl ? { root_url: rootUrl } : {}), revision };
}

export const MAX_DELETE_ITEMS = 25;

function deletionRequest(method: 'GET' | 'POST', path: string, timeout: number, body?: unknown) {
  const controller = new AbortController();
  const timer = window.setTimeout(() => controller.abort(), timeout);
  return request<DeleteResponse>(method, path, body, controller.signal)
    .then(deletionResponse).finally(() => window.clearTimeout(timer));
}

export const deleteDocuments = (targets: DeleteTarget[], requestId: string) =>
  deletionRequest('POST', 'sources/delete', 30_000, { items: targets.map(deletionTarget), request_id: requestId });

export const deleteBranch = (target: DeleteTarget, requestId: string) =>
  deletionRequest('POST', 'sources/delete', 30_000, {
    ...deletionTarget(target), include_descendants: true, request_id: requestId,
  });

export const getDeletionStatus = (id: string) =>
  deletionRequest('GET', `sources/delete/status?${new URLSearchParams({ operation_id: id })}`, 10_000);

/** POST /ingest: starts ingestion of all pending documents. Throws ApiError 409 if one is already running. */
export const startIngest = () => request<{ executionArn: string }>('POST', 'ingest');

export interface IngestStatus {
  running: boolean;
  /** The latest execution. status is a Step Functions status, e.g. SUCCEEDED or FAILED. */
  lastRun?: { status: string; stoppedAt: string | null } | null;
}

/** GET /ingest/status: whether an ingestion is running right now, and how the latest one ended. */
export const getIngestStatus = () => request<IngestStatus>('GET', 'ingest/status');

interface IngestionCompletions {
  events: { id: string; url: string; title: string }[];
  cursor: string;
  has_more: boolean;
}

export const getIngestionCompletions = (cursor: string | undefined, signal: AbortSignal) =>
  request<IngestionCompletions>('GET', cursor === undefined ? 'ingest/completions' :
    `ingest/completions?${new URLSearchParams({ cursor })}`, undefined, signal);

export interface IngestProgress {
  /** Documents the run found; null until it has listed them. */
  total: number | null;
  completed: number;
  /** Quarantined, or their task failed. */
  failed: number;
}

/** GET /ingest/progress: counts for the running ingestion, or null before it has written any. */
export const getIngestProgress = async () =>
  (await request<{ running: boolean; progress: IngestProgress | null }>('GET', 'ingest/progress')).progress;

/** Deepest crawl the scraper accepts. */
export const MAX_CRAWL_DEPTH = 3;

/** POST /crawl: starts a crawl from url. depth defaults to 1 on the server when omitted. */
export async function startCrawl(url: string, depth?: number) {
  const result = await request<{ executionArn: string; source?: RootItem }>(
    'POST', 'crawl', depth === undefined ? { url } : { url, depth },
  );
  return { executionArn: result.executionArn, source: result.source && toSource(result.source) };
}

export type RetryResult =
  | { executionArn: string; mode: 'retry'; items: number; remaining: number }
  | { executionArn: string; mode: 'recrawl'; depth: number };

/** POST /sources/retry: fetch the given failed children again, or, without items, retry every
 * failed child of the source (re-crawling it at its depth if none failed). recrawl: re-crawl it at
 * its depth regardless. 409 while it is crawling. */
export const retrySource = (url: string, { items, recrawl }: { items?: string[]; recrawl?: boolean } = {}) =>
  request<RetryResult>('POST', 'sources/retry', { url, ...(items ? { items } : {}), ...(recrawl ? { recrawl } : {}) });

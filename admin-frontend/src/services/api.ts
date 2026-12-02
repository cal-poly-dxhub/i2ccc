import type { Source, SourcesPage } from '../types';

// In development Vite proxies /api/ to the deployed API (see vite.config.ts), which avoids CORS
const baseUrl = import.meta.env.DEV ? '/api/' : (import.meta.env.VITE_API_ENDPOINT as string);

/** An error response from the admin API. */
export class ApiError extends Error {
  status: number;

  constructor(status: number) {
    super(`${status}`);
    this.status = status;
  }
}

async function request<T>(method: string, path: string): Promise<T> {
  const headers: Record<string, string> = { 'Content-Type': 'application/json' };
  const idToken = sessionStorage.getItem('cognito_id_token');
  if (idToken) headers.Authorization = `Bearer ${idToken}`;

  const response = await fetch(`${baseUrl.replace(/\/$/, '')}/${path}`, { method, headers });

  if (response.status === 401) {
    // Expired or rejected token: sign in again
    sessionStorage.removeItem('cognito_id_token');
    sessionStorage.removeItem('cognito_access_token');
    window.location.reload();
  }
  if (!response.ok) throw new ApiError(response.status);
  return response.json();
}

// The API returns DynamoDB items as-is, so every value is wrapped by type: { S: "text" }
type DdbItem = Record<string, { S?: string; N?: string } | undefined>;

const str = (item: DdbItem, key: string) => item[key]?.S ?? '';

function toSource(item: DdbItem): Source {
  const url = str(item, 'item_url');
  return {
    id: url,
    url,
    title: str(item, 'title') || url,
    type: str(item, 'item_type') as Source['type'],
    status: str(item, 'item_status') as Source['status'],
    addedAt: str(item, 'crawl_ts'),
  };
}

/** GET /sources: roots, newest first. limit is 1 to 50. */
export async function listSources(limit: number, cursor?: string): Promise<SourcesPage> {
  const query = new URLSearchParams({ limit: String(limit), ...(cursor ? { page_token: cursor } : {}) });
  const data = await request<{ items: DdbItem[]; next_token?: string | null }>('GET', `sources?${query}`);
  return { sources: data.items.map(toSource), nextCursor: data.next_token ?? undefined };
}

/** POST /ingest: starts ingestion of all pending documents. Throws ApiError 409 if one is already running. */
export const startIngest = () => request<{ executionArn: string }>('POST', 'ingest');

export interface IngestStatus {
  running: boolean;
  /** The latest execution. status is a Step Functions status, e.g. SUCCEEDED or FAILED. */
  lastRun?: { status: string; stoppedAt: string | null } | null;
}

/** GET /ingest/status: whether an ingestion is running right now, and how the latest one ended. */
export const getIngestStatus = () => request<IngestStatus>('GET', 'ingest/status');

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

export type SourceType = 'page' | 'document' | 'pdf' | 'video' | 'audio';

/** Root item status, as stored in the documents table (item_status). */
export type SourceStatus =
  | 'crawl_in_progress'
  | 'crawl_complete'
  | 'crawl_failed'
  | 'ingestion_started'
  | 'ingestion_complete';

/** A root item from GET /sources: a URL a crawl was started from. */
export interface Source {
  /** The root URL (item_url), unique per source. */
  id: string;
  title: string;
  url: string;
  type: SourceType;
  status: SourceStatus;
  addedAt: string; // crawl_ts, ISO timestamp
}

export interface SourcesPage {
  sources: Source[];
  /** Pass as page_token to get the next page. */
  nextCursor?: string;
}

export type SourceType = 'page' | 'document' | 'pdf' | 'video' | 'audio';

export type DeleteStatus = 'queued' | 'deleting' | 'deleted' | 'delete_failed';

export interface DeletionProgress {
  phase: 'preparing' | 'waiting_for_search' | 'verifying';
  total?: number;
  removed?: number;
}

export interface Deletion {
  id: string;
  status: DeleteStatus;
  message?: string;
  progress?: DeletionProgress;
  checkFailed?: boolean;
  unconfirmed?: boolean;
}

export interface DeletionMember extends Pick<Deletion, 'status' | 'message' | 'progress'> {
  url: string;
  rootUrl?: string;
  existingOperationId?: string;
}

export interface DeletionOperation extends Deletion {
  url?: string;
  rootUrl?: string;
  includeDescendants?: boolean;
  items?: DeletionMember[];
}

export interface DeleteTarget {
  url: string;
  title: string;
  addedAt: string;
  revision?: string;
  rootUrl?: string;
  includeDescendants?: boolean;
}

/** Root item status, as stored in the documents table (item_status). */
export type SourceStatus =
  | 'crawl_in_progress'
  | 'crawl_complete'
  | 'crawl_failed'
  | 'ingestion_started'
  | 'ingestion_complete';

export type IngestionStatus = 'in_progress' | 'completed';

/** Child item status, as stored in the documents table (item_status). */
export type ChildStatus =
  | 'crawl_in_progress'
  | 'crawl_success'
  | 'crawl_failed'
  | 'ingestion_started'
  | 'ingestion_success'
  | 'ingestion_failed';

/** A URL a crawl found under a root (documents table row with root_url set). */
export interface Child {
  /** The child URL (item_url). */
  id: string;
  title: string;
  url: string;
  type: SourceType;
  status: ChildStatus;
  addedAt: string; // crawl_ts, ISO timestamp
  /** Links from the root: 1 = linked directly from it. */
  level: number;
  /** The page that discovered this URL, if recorded. */
  parentUrl?: string;
  deleteRevision?: string;
  deletion?: Deletion;
}

/** A root item from GET /sources: a URL a crawl was started from. */
export interface Source {
  /** The root URL (item_url), unique per source. */
  id: string;
  title: string;
  url: string;
  type: SourceType;
  status: SourceStatus;
  runId?: string;
  ingestionStatus?: IngestionStatus;
  ingestionError?: string;
  addedAt: string; // crawl_ts, ISO timestamp
  /** Configured depth of the crawl, when recorded. */
  crawlDepth?: number;
  /** Everything found under this root, oldest first. */
  children: Child[];
  /** True if the server returned only the first of more children. */
  childrenTruncated: boolean;
  childrenNextCursor?: string;
  deleteRevision?: string;
  deletion?: Deletion;
}

export interface ChildrenPage {
  children: Child[];
  nextCursor?: string;
}

export interface SourcesPage {
  sources: Source[];
  /** Pass as page_token to get the next page. */
  nextCursor?: string;
}

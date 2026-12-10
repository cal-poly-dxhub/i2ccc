import type { ChildStatus, IngestionStatus, SourceStatus, SourceType } from '../types';

export const TYPE_META: Record<SourceType, { label: string; color: string }> = {
  page: { label: 'Page', color: '#34c759' },
  document: { label: 'Document', color: '#4a86e8' },
  pdf: { label: 'PDF', color: '#8e63ce' },
  video: { label: 'Video', color: '#e06666' },
  audio: { label: 'Audio', color: '#f6b26b' },
};

export type StatusTone = 'success' | 'warning' | 'neutral' | 'error';

export const STATUS_META: Record<SourceStatus | ChildStatus | IngestionStatus, { label: string; tone: StatusTone; active: boolean }> = {
  crawl_in_progress: { label: 'Crawling', tone: 'warning', active: true },
  crawl_complete: { label: 'Crawl complete', tone: 'success', active: false },
  crawl_failed: { label: 'Crawl failed', tone: 'error', active: false },
  in_progress: { label: 'Ingestion in progress', tone: 'warning', active: true },
  completed: { label: 'Ingestion completed', tone: 'success', active: false },
  ingestion_complete: { label: 'Ingestion completed', tone: 'success', active: false },
  // Child statuses
  ingestion_started: { label: 'Ingest started', tone: 'warning', active: true },
  crawl_success: { label: 'Crawled', tone: 'success', active: false },
  ingestion_success: { label: 'Ingested', tone: 'success', active: false },
  ingestion_failed: { label: 'Ingest failed', tone: 'error', active: false },
};

import { AlertTriangle, Check, Loader2 } from 'lucide-react';
import { STATUS_META, type StatusTone } from '../data/sourceMeta';
import type { ChildStatus, IngestionStatus, SourceStatus } from '../types';
import Tooltip from './Tooltip';

const TONE_CLASS: Record<StatusTone, string> = {
  success: 'bg-[color-mix(in_srgb,var(--color-success)_16%,transparent)] text-[var(--color-success)]',
  warning: 'bg-[color-mix(in_srgb,var(--color-warning)_16%,transparent)] text-[var(--color-warning)]',
  error: 'bg-[color-mix(in_srgb,var(--color-error)_13%,transparent)] text-[var(--color-destructive-text)]',
  neutral: 'bg-[var(--color-surface-muted)] text-[var(--color-text-secondary)]',
};

interface Props {
  status: SourceStatus | ChildStatus | IngestionStatus;
  /** Documents under this source that failed. A successful status with failures is shown as a warning. */
  failedCount?: number;
  childrenTruncated?: boolean;
}

export default function StatusBadge({ status, failedCount = 0, childrenTruncated }: Props) {
  const meta = STATUS_META[status] ?? { label: status, tone: 'neutral', active: false };
  const tone = meta.tone === 'success' && failedCount > 0 ? 'warning' : meta.tone;
  const className = `inline-flex shrink-0 items-center gap-1.5 whitespace-nowrap rounded-full px-2.5 py-1 text-xs font-semibold ${TONE_CLASS[tone]}`;
  const content = (
    <>
      {meta.active && <Loader2 size={12} className="spin" aria-hidden="true" />}
      {tone === 'success' && <Check size={12} aria-hidden="true" />}
      {(tone === 'error' || failedCount > 0) && <AlertTriangle size={12} aria-hidden="true" />}
      {meta.label}
    </>
  );

  if (failedCount === 0) return <span className={className}>{content}</span>;

  const count = `${childrenTruncated ? 'At least ' : ''}${failedCount}`;
  const note = `${count} document${failedCount === 1 ? '' : 's'} failed`;
  return (
    <Tooltip text={note} centered={status === 'crawl_in_progress'}>
      {(descriptionId) => (
        <button
          type="button"
          className={`${className} focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-[var(--color-highlight)]`}
          aria-describedby={descriptionId}
          onClick={(event) => event.currentTarget.focus()}
        >
          {content}
        </button>
      )}
    </Tooltip>
  );
}

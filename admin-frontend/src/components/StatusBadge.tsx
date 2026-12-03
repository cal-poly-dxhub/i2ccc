import { AlertTriangle, Check, Loader2 } from 'lucide-react';
import { STATUS_META, type StatusTone } from '../data/sourceMeta';
import type { ChildStatus, SourceStatus } from '../types';

const TONE_CLASS: Record<StatusTone, string> = {
  success: 'bg-[color-mix(in_srgb,var(--color-success)_16%,transparent)] text-[var(--color-success)]',
  warning: 'bg-[color-mix(in_srgb,var(--color-warning)_16%,transparent)] text-[var(--color-warning)]',
  error: 'bg-[color-mix(in_srgb,var(--color-error)_16%,transparent)] text-[var(--color-error)]',
  neutral: 'bg-[var(--color-surface-muted)] text-[var(--color-text-secondary)]',
};

interface Props {
  status: SourceStatus | ChildStatus;
  /** Documents under this source that failed. A successful status with failures is shown as a warning. */
  failedCount?: number;
}

export default function StatusBadge({ status, failedCount = 0 }: Props) {
  const meta = STATUS_META[status] ?? { label: status, tone: 'neutral', active: false };
  const withErrors = meta.tone === 'success' && failedCount > 0;
  const tone: StatusTone = withErrors ? 'warning' : meta.tone;
  const note = withErrors ? `${failedCount} document${failedCount === 1 ? '' : 's'} failed` : undefined;
  return (
    <span
      className={`inline-flex shrink-0 items-center gap-1.5 whitespace-nowrap rounded-full px-2.5 py-1 text-xs font-semibold ${TONE_CLASS[tone]}`}
      title={note}
    >
      {meta.active && <Loader2 size={12} className="spin" aria-hidden="true" />}
      {tone === 'success' && <Check size={12} aria-hidden="true" />}
      {(tone === 'error' || withErrors) && <AlertTriangle size={12} aria-hidden="true" />}
      {meta.label}
      {note && <span className="sr-only">, {note}</span>}
    </span>
  );
}

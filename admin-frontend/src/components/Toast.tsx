import { AlertTriangle, CheckCircle2, X } from 'lucide-react';
import { useRef } from 'react';
import type { Notice } from '../hooks/useSources';

const TONE = {
  success: { Icon: CheckCircle2, color: 'text-[var(--color-success)]' },
  warning: { Icon: AlertTriangle, color: 'text-[var(--color-warning)]' },
  error: { Icon: AlertTriangle, color: 'text-[var(--color-error)]' },
};

/** The current notice, as a toast in the bottom-right corner. Success notices go away by
 * themselves (useSources clears them); warnings and errors stay until dismissed or replaced. */
export default function Toast({ notice, onDismiss }: { notice: Notice | null; onDismiss: () => void }) {
  // Every setNotice() makes a new object: number each one, so a repeated message animates in
  // again while re-renders of the same notice (polling) leave it alone
  const ids = useRef(new WeakMap<Notice, number>());
  const next = useRef(0);
  if (notice && !ids.current.has(notice)) ids.current.set(notice, next.current++);

  return (
    // Always mounted, so screen readers announce each notice as it appears
    <div className="toast-region" role="region" aria-label="Notifications">
      {notice && (
        <div
          key={ids.current.get(notice)}
          role={notice.tone === 'success' ? 'status' : 'alert'}
          className="toast card"
        >
          {(() => {
            const { Icon, color } = TONE[notice.tone];
            return <Icon size={16} className={`mt-px shrink-0 ${color}`} aria-hidden="true" />;
          })()}
          <p className="min-w-0 flex-1 text-sm">{notice.text}</p>
          <button type="button" className="toast-close" aria-label="Dismiss notification" onClick={onDismiss}>
            <X size={14} aria-hidden="true" />
          </button>
        </div>
      )}
    </div>
  );
}

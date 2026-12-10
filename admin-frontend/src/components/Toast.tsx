import { AlertTriangle, CheckCircle2, X } from 'lucide-react';
import { useEffect, useRef, useState } from 'react';
import { SUCCESS_NOTICE_MS, type Notice } from '../hooks/useSources';

const TONE = {
  success: { Icon: CheckCircle2, color: 'text-[var(--color-success)]' },
  warning: { Icon: AlertTriangle, color: 'text-[var(--color-warning)]' },
  error: { Icon: AlertTriangle, color: 'text-[var(--color-destructive-text)]' },
};

// Matches .toast-exiting's 240ms fade-out duration in index.css
const EXIT_MS = 240;

/** The current notice, as a toast in the bottom-right corner. Success notices auto-expire with a
 * bottom progress bar (pausing on hover/focus); warnings and errors stay until dismissed or replaced. */
export default function Toast({
  notice,
  onDismiss,
  autoHideMs = SUCCESS_NOTICE_MS,
}: {
  notice: Notice | null;
  onDismiss: () => void;
  autoHideMs?: number;
}) {
  // Every setNotice() makes a new object: number each one, so a repeated message animates in
  // again while re-renders of the same notice (polling) leave it alone
  const ids = useRef(new WeakMap<Notice, number>());
  const next = useRef(0);
  if (notice && !ids.current.has(notice)) ids.current.set(notice, next.current++);

  const [displayed, setDisplayed] = useState<Notice | null>(notice);
  const [exiting, setExiting] = useState(false);
  const remainingRef = useRef(autoHideMs);
  const [paused, setPaused] = useState(false);

  useEffect(() => {
    if (notice) {
      setDisplayed(notice);
      setExiting(false);
      remainingRef.current = autoHideMs;
      setPaused(false);
      return;
    }
    if (!displayed) return;
    setExiting(true);
    const id = window.setTimeout(() => {
      setDisplayed(null);
      setExiting(false);
    }, EXIT_MS);
    return () => window.clearTimeout(id);
  }, [notice, displayed, autoHideMs]);

  const autoExpires = displayed?.tone === 'success';

  useEffect(() => {
    if (!notice || notice.tone !== 'success' || paused) return;
    const startedAt = performance.now();
    const startRemaining = remainingRef.current;
    if (startRemaining <= 0) {
      onDismiss();
      return;
    }
    const timeout = window.setTimeout(onDismiss, startRemaining);
    return () => {
      window.clearTimeout(timeout);
      remainingRef.current = Math.max(0, startRemaining - (performance.now() - startedAt));
    };
  }, [notice, paused, onDismiss]);

  return (
    // Always mounted, so screen readers announce each notice as it appears
    <div className="toast-region" role="region" aria-label="Notifications">
      {displayed && (
        <div
          key={ids.current.get(displayed)}
          role={displayed.tone === 'success' ? 'status' : 'alert'}
          className={`toast card${exiting ? ' toast-exiting' : ''}`}
          onPointerEnter={(event) => {
            if (autoExpires && !exiting && event.pointerType !== 'touch') setPaused(true);
          }}
          onPointerLeave={(event) => {
            if (autoExpires && !exiting && event.pointerType !== 'touch') setPaused(false);
          }}
          onFocus={() => {
            if (autoExpires && !exiting) setPaused(true);
          }}
          onBlur={(event) => {
            if (autoExpires && !exiting && !event.currentTarget.contains(event.relatedTarget as Node | null)) {
              setPaused(false);
            }
          }}
        >
          {(() => {
            const { Icon, color } = TONE[displayed.tone];
            return <Icon size={16} className={`mt-px shrink-0 ${color}`} aria-hidden="true" />;
          })()}
          <p className="min-w-0 flex-1 text-sm">{displayed.text}</p>
          <button type="button" className="toast-close" aria-label="Dismiss notification" onClick={onDismiss}>
            <X size={14} aria-hidden="true" />
          </button>
          {autoExpires && (
            <span
              className="toast-progress"
              aria-hidden="true"
              style={{
                animationDuration: `${autoHideMs}ms`,
                animationPlayState: paused || exiting ? 'paused' : 'running',
              }}
            />
          )}
        </div>
      )}
    </div>
  );
}

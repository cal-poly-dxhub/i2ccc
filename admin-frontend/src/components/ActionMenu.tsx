import { ChevronDown, Globe, Loader2, Play, Zap } from 'lucide-react';
import { useEffect, useRef, useState } from 'react';
import type { IngestProgress } from '../services/api';

interface ActionMenuProps {
  /** null until the server has answered once. */
  ingestRunning: boolean | null;
  progress: IngestProgress | null;
  onIngest: () => void;
  onCrawl: () => void;
}

/** " 3/12" or " 3/12 · 1 failed": done counts failed documents too, since they are finished.
 * Both numbers are capped at the total, so a double-counted increment can't show more than 100%. */
function progressLabel(progress: IngestProgress | null) {
  if (!progress || progress.total === null) return '';
  const failed = Math.min(progress.failed, progress.total);
  const done = Math.min(progress.completed + progress.failed, progress.total);
  return ` ${done}/${progress.total}${failed > 0 ? ` · ${failed} failed` : ''}`;
}

/** The Actions button and its dropdown. While an ingestion runs it turns into a disabled progress label. */
export default function ActionMenu({ ingestRunning, progress, onIngest, onCrawl }: ActionMenuProps) {
  const [open, setOpen] = useState(false);
  const root = useRef<HTMLDivElement>(null);
  const busy = ingestRunning !== false;

  // Close on a click outside or on Escape
  useEffect(() => {
    if (!open) return;
    const onPointer = (e: PointerEvent) => {
      if (!root.current?.contains(e.target as Node)) setOpen(false);
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setOpen(false);
    };
    document.addEventListener('pointerdown', onPointer);
    document.addEventListener('keydown', onKey);
    return () => {
      document.removeEventListener('pointerdown', onPointer);
      document.removeEventListener('keydown', onKey);
    };
  }, [open]);

  // An ingestion that starts (here or elsewhere) closes the menu
  useEffect(() => {
    if (busy) setOpen(false);
  }, [busy]);

  const choose = (action: () => void) => {
    setOpen(false);
    action();
  };

  return (
    <div ref={root} className="relative flex">
      <button
        type="button"
        className="btn-primary"
        disabled={busy}
        aria-haspopup="menu"
        aria-expanded={open}
        onClick={() => setOpen((o) => !o)}
      >
        {busy ? (
          <>
            <Loader2 size={14} className="spin" aria-hidden="true" />
            {ingestRunning === null ? 'Checking…' : `Documents ingesting…${progressLabel(progress)}`}
          </>
        ) : (
          <>
            <Zap size={14} aria-hidden="true" />
            Actions
            <ChevronDown size={14} aria-hidden="true" className={open ? 'rotate-180 transition-transform' : 'transition-transform'} />
          </>
        )}
      </button>
      {open && (
        <div role="menu" className="card menu absolute right-0 top-full z-30 mt-2 w-56 p-1">
          <button type="button" role="menuitem" className="menu-item" onClick={() => choose(onCrawl)}>
            <Globe size={14} aria-hidden="true" />
            Begin crawl
          </button>
          <button type="button" role="menuitem" className="menu-item" onClick={() => choose(onIngest)}>
            <Play size={14} aria-hidden="true" />
            Ingest new documents
          </button>
        </div>
      )}
    </div>
  );
}

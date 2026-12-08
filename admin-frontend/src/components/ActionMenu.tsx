import { ChevronDown, Globe, ListChecks, Loader2, Play, Zap } from 'lucide-react';
import { useEffect, useRef, useState, type RefObject } from 'react';
import type { IngestProgress } from '../services/api';

interface ActionMenuProps {
  /** null until the server has answered once. */
  ingestRunning: boolean | null;
  progress: IngestProgress | null;
  onIngest: () => void;
  onCrawl: () => void;
  onSelectDelete: () => void;
  canSelectDelete: boolean;
  triggerRef?: RefObject<HTMLButtonElement | null>;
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
export default function ActionMenu({
  ingestRunning,
  progress,
  onIngest,
  onCrawl,
  onSelectDelete,
  canSelectDelete,
  triggerRef,
}: ActionMenuProps) {
  const [open, setOpen] = useState(false);
  const root = useRef<HTMLDivElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);
  const localTrigger = useRef<HTMLButtonElement>(null);
  const buttonRef = triggerRef ?? localTrigger;
  const busy = ingestRunning !== false;

  // Close on a click outside or on Escape; support arrow-key menu navigation
  useEffect(() => {
    if (!open) return;
    const enabledItems = () =>
      Array.from(menuRef.current?.querySelectorAll<HTMLButtonElement>('[role="menuitem"]:not(:disabled)') ?? []);
    const onPointer = (e: PointerEvent) => {
      if (!root.current?.contains(e.target as Node)) setOpen(false);
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        setOpen(false);
        buttonRef.current?.focus();
        return;
      }
      const items = enabledItems();
      if (items.length === 0) return;
      const index = items.indexOf(document.activeElement as HTMLButtonElement);
      if (e.key === 'ArrowDown') {
        e.preventDefault();
        items[(index + 1) % items.length]?.focus();
      } else if (e.key === 'ArrowUp') {
        e.preventDefault();
        items[(index <= 0 ? items.length : index) - 1]?.focus();
      } else if (e.key === 'Home') {
        e.preventDefault();
        items[0]?.focus();
      } else if (e.key === 'End') {
        e.preventDefault();
        items[items.length - 1]?.focus();
      }
    };
    document.addEventListener('pointerdown', onPointer);
    document.addEventListener('keydown', onKey);
    return () => {
      document.removeEventListener('pointerdown', onPointer);
      document.removeEventListener('keydown', onKey);
    };
  }, [open, buttonRef]);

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
        ref={buttonRef}
        type="button"
        className="btn-primary tabular-nums"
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
            <ChevronDown size={14} aria-hidden="true" className={open ? 'rotate-180 transition-transform motion-reduce:transition-none' : 'transition-transform motion-reduce:transition-none'} />
          </>
        )}
      </button>
      {open && (
        <div ref={menuRef} role="menu" className="card menu absolute right-0 top-full z-30 mt-2 w-56 p-1">
          <button type="button" role="menuitem" className="menu-item" onClick={() => choose(onCrawl)}>
            <Globe size={14} aria-hidden="true" />
            Begin crawl
          </button>
          <button type="button" role="menuitem" className="menu-item" onClick={() => choose(onIngest)}>
            <Play size={14} aria-hidden="true" />
            Ingest new documents
          </button>
          <div role="separator" className="my-1 border-t border-[var(--color-border)]" />
          <button
            type="button"
            role="menuitem"
            className="menu-item"
            disabled={!canSelectDelete}
            onClick={() => choose(onSelectDelete)}
          >
            <ListChecks size={14} aria-hidden="true" />
            Select to delete
          </button>
        </div>
      )}
    </div>
  );
}

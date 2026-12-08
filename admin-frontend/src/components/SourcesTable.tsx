import { Check, ChevronRight, Loader2, RotateCw } from 'lucide-react';
import { Fragment, useEffect, useRef, useState, type ReactNode } from 'react';
import { PAGE_SIZES } from '../hooks/useSources';
import type { RetryOptions } from '../hooks/useSources';
import type { Child, Source } from '../types';
import { timeAgo } from '../utils';
import Pager from './Pager';
import StatusBadge from './StatusBadge';
import Tooltip from './Tooltip';
import TypeBadge from './TypeBadge';

interface Props {
  sources: Source[];
  page: number;
  pageSize: number;
  onPageSizeChange: (size: number) => void;
  hasNextPage: boolean;
  onPageChange: (page: number) => void;
  /** Retry these failed children of the source, or, without items, the whole source. */
  onRetry: (source: Source, options?: RetryOptions) => Promise<void>;
}

const FAILED_CHILD: Child['status'][] = ['crawl_failed', 'ingestion_failed'];

/** "3 documents found", "200+ documents found so far", "page text only", or nothing. */
function childSummary(source: Source) {
  const count = source.children.length;
  const crawling = source.status === 'crawl_in_progress';
  if (count === 0) return source.type === 'page' && !crawling ? 'page text only' : '';
  const n = `${count}${source.childrenTruncated ? '+' : ''}`;
  return `${n} document${count === 1 && !source.childrenTruncated ? '' : 's'} found${crawling ? ' so far' : ''}`;
}

export default function SourcesTable({
  sources,
  page,
  pageSize,
  onPageSizeChange,
  hasNextPage,
  onPageChange,
  onRetry,
}: Props) {
  // The button clicked, while its request is out (key: a source URL, or "source URL child URL"),
  // and its source: only that source's buttons wait for it, so other rows don't change
  const [sending, setSending] = useState<{ source: string; key: string } | null>(null);
  const send = async (key: string, source: Source, options?: RetryOptions) => {
    setSending({ source: source.id, key });
    try {
      await onRetry(source, options);
    } finally {
      setSending(null);
    }
  };
  // Roots start collapsed; keyed by URL, so polling and paging keep what is open
  const [expanded, setExpanded] = useState<Set<string>>(() => new Set());
  const toggle = (id: string) =>
    setExpanded((prev) => {
      const next = new Set(prev);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });

  if (sources.length === 0 && page === 0) {
    return <p className="card p-8 text-center text-sm text-[var(--color-text-secondary)]">No sources yet.</p>;
  }

  return (
    <div className="flex flex-col gap-3">
      <div className="card overflow-x-auto">
        <table className="w-full border-collapse text-sm">
          <thead>
            <tr className="border-b border-[var(--color-border)] text-left text-[0.7rem] uppercase tracking-wider text-[var(--color-text-muted)]">
              <th className="w-[52%] px-5 py-3 font-semibold">Source</th>
              <th className="w-[14%] px-5 py-3 font-semibold">Type</th>
              <th className="w-[14%] px-5 py-3 font-semibold">Added</th>
              <th className="w-[20%] px-5 py-3 font-semibold">Status</th>
            </tr>
          </thead>
          <tbody>
            {sources.map((source) => {
              const hasChildren = source.children.length > 0;
              const open = hasChildren && expanded.has(source.id);
              const summary = childSummary(source);
              const failed = source.children.filter((c) => FAILED_CHILD.includes(c.status)).length;
              const retryable = source.children.filter((c) => c.status === 'crawl_failed').length;
              // No retries while it crawls, or while a retry of it is starting
              const locked = source.status === 'crawl_in_progress' || sending?.source === source.id;
              return (
                <Fragment key={source.id}>
                  <tr className="border-b border-[var(--color-border-soft)]">
                    <td className="px-5 py-3.5">
                      <div className="flex items-start gap-1.5">
                        {hasChildren ? (
                          <button
                            type="button"
                            className="row-toggle"
                            aria-expanded={open}
                            aria-label={`${open ? 'Hide' : 'Show'} documents found under ${source.title}`}
                            onClick={() => toggle(source.id)}
                          >
                            <ChevronRight size={14} aria-hidden="true" className={open ? 'rotate-90' : ''} />
                          </button>
                        ) : (
                          <span className="row-toggle-spacer" aria-hidden="true" />
                        )}
                        <div className="min-w-0">
                          <span className="font-semibold">{source.title}</span>
                          {summary && (
                            <span className="ml-2 text-xs text-[var(--color-text-secondary)]">
                              {summary}
                            </span>
                          )}
                          <div className="mt-0.5 break-all font-mono text-xs text-[var(--color-text-secondary)]">{source.url}</div>
                        </div>
                      </div>
                    </td>
                    <td className="px-5 py-3.5"><TypeBadge type={source.type} /></td>
                    <td className="px-5 py-3.5 text-[var(--color-text-secondary)]">{timeAgo(source.addedAt)}</td>
                    <td className="py-3.5 pl-5 pr-3">
                      <div className="flex items-center gap-2">
                        <StatusBadge
                          status={source.status}
                          failedCount={failed}
                          childrenTruncated={source.childrenTruncated}
                        />
                        <RetryButton
                          label={
                            retryable > 0
                              ? `Retry ${retryable}${source.childrenTruncated ? '+' : ''} failed document${retryable === 1 ? '' : 's'} under ${source.title}`
                              : `Crawl ${source.title} again`
                          }
                          tooltipAction={retryable > 0 ? 'retry failed' : 'recrawl sources'}
                          disabled={locked}
                          busy={sending?.key === source.id}
                          onClick={() => send(source.id, source)}
                          // Where a click only retries what failed, holding re-crawls everything
                          onHold={retryable > 0 ? () => send(source.id, source, { recrawl: true }) : undefined}
                          holdLabel={`Re-crawl everything under ${source.title}`}
                        />
                      </div>
                    </td>
                  </tr>
                  {open && source.children.map((child, i) => (
                    <ChildRow
                      key={child.id}
                      child={child}
                      last={i === source.children.length - 1}
                      retry={
                        // Any child can be fetched again on its own, failed or not
                        <RetryButton
                          label={FAILED_CHILD.includes(child.status) ? `Retry ${child.title}` : `Fetch ${child.title} again`}
                          disabled={locked}
                          busy={sending?.key === `${source.id} ${child.id}`}
                          onClick={() => send(`${source.id} ${child.id}`, source, { items: [child.url] })}
                        />
                      }
                    />
                  ))}
                  {open && source.childrenTruncated && (
                    <tr className="border-b border-[var(--color-border-soft)]">
                      <td colSpan={4} className="py-2.5 pl-16 pr-5 text-xs text-[var(--color-text-secondary)]">
                        Showing the first {source.children.length} documents.
                      </td>
                    </tr>
                  )}
                </Fragment>
              );
            })}
          </tbody>
        </table>
      </div>
      <div className="flex items-center justify-end gap-4 text-xs text-[var(--color-text-secondary)]">
        <label className="flex items-center gap-2">
          Rows per page
          <select
            value={pageSize}
            onChange={(e) => onPageSizeChange(Number(e.target.value))}
            className="rounded-md border border-[var(--color-border)] bg-[var(--color-surface-muted)] px-2 py-1"
          >
            {PAGE_SIZES.map((n) => (
              <option key={n} value={n}>
                {n}
              </option>
            ))}
          </select>
        </label>
        <Pager page={page} hasNext={hasNextPage} onChange={onPageChange} label="Sources" />
      </div>
    </div>
  );
}

// How long the first click keeps a retry button waiting for the second
const CONFIRM_MS = 4_000;
// How long to press a retry button to re-crawl everything (the 2s in index.css's hold ring)
const HOLD_MS = 2_000;
// A press longer than this is a hold, not a click: the ring shows from here (the 0.25s delay in
// index.css), and letting go before HOLD_MS cancels instead of confirming
const HOLD_START_MS = 250;

/** Two clicks: the first arms it (a filled check, "click again"), the second starts the retry.
 * It disarms after CONFIRM_MS, on Escape, or when focus moves away.
 *
 * With onHold, once armed, pressing it for HOLD_MS instead of clicking (pointer, or Enter/Space)
 * calls onHold, with a ring filling around it meanwhile. A press shorter than HOLD_START_MS is the
 * confirming click (and never shows the ring); one let go between that and HOLD_MS does nothing. */
function RetryButton({
  label,
  tooltipAction,
  disabled,
  busy,
  onClick,
  onHold,
  holdLabel,
}: {
  label: string;
  tooltipAction?: string;
  disabled: boolean;
  busy: boolean;
  onClick: () => void;
  onHold?: () => void;
  holdLabel?: string;
}) {
  const [armed, setArmed] = useState(false);
  const [holding, setHolding] = useState(false);
  const holdTimer = useRef<number | undefined>(undefined);
  // The press that just completed a hold: the click (or key release) that ends it does nothing
  const held = useRef(false);
  // When the current press started, and whether it was let go as an abandoned hold
  const pressedAt = useRef<number | null>(null);
  const abandoned = useRef(false);
  const isArmed = armed && !disabled && !busy;

  // Disarms after CONFIRM_MS, but not in the middle of a hold
  useEffect(() => {
    if (!isArmed || holding) return;
    const id = window.setTimeout(() => setArmed(false), CONFIRM_MS);
    return () => window.clearTimeout(id);
  }, [isArmed, holding]);

  // A press can't outlive the button being usable
  useEffect(() => {
    if (disabled || busy) {
      window.clearTimeout(holdTimer.current);
      setHolding(false);
    }
  }, [disabled, busy]);
  useEffect(() => () => window.clearTimeout(holdTimer.current), []);

  const startHold = () => {
    if (!onHold || !isArmed) return;       // only the confirming press can be a hold
    held.current = false;
    pressedAt.current = performance.now();
    setHolding(true);
    holdTimer.current = window.setTimeout(() => {
      held.current = true;
      setHolding(false);
      setArmed(false);
      onHold();
    }, HOLD_MS);
  };
  const endHold = () => {
    window.clearTimeout(holdTimer.current);
    setHolding(false);
    // Held long enough to be a hold, but not long enough to re-crawl: the release does nothing
    if (pressedAt.current !== null && !held.current && performance.now() - pressedAt.current >= HOLD_START_MS) {
      abandoned.current = true;
    }
    pressedAt.current = null;
  };
  const click = () => {
    if (held.current || abandoned.current) {
      held.current = false;
      abandoned.current = false;
      return;
    }
    if (!isArmed) {
      setArmed(true);
      return;
    }
    setArmed(false);
    onClick();
  };

  const text = !isArmed
    ? label
    : onHold && holdLabel
      ? `Click again to confirm: ${label}. Or hold for ${HOLD_MS / 1000} seconds: ${holdLabel}`
      : `Click again to confirm: ${label}`;
  const tooltip = tooltipAction
    ? `${isArmed ? 'Click again' : 'Click'} to ${tooltipAction}${onHold ? '\nHold to retry all' : ''}`
    : text;
  const isHoldKey = (key: string) => key === 'Enter' || key === ' ';
  const renderButton = (descriptionId: string | undefined) => (
    <button
      type="button"
      className={`retry-btn${isArmed ? ' retry-btn-armed' : ''}${holding ? ' retry-btn-holding' : ''}`}
      aria-label={text}
      aria-describedby={descriptionId}
      disabled={disabled}
      onClick={(event) => {
        event.currentTarget.focus();
        click();
      }}
      onPointerDown={(e) => {
        // A fresh press: whatever ended the last one no longer matters
        held.current = false;
        abandoned.current = false;
        if (e.button === 0) startHold();
      }}
      onPointerUp={endHold}
      onPointerLeave={endHold}
      onPointerCancel={endHold}
      // A long press on touch screens would otherwise open the context menu
      onContextMenu={onHold ? (e) => e.preventDefault() : undefined}
      onBlur={() => {
        endHold();
        setArmed(false);
      }}
      onKeyDown={(e) => {
        if (e.key === 'Escape') {
          endHold();
          setArmed(false);
        } else if (onHold && isHoldKey(e.key)) {
          // Enter would click at once, and again on every repeat: time the press instead
          e.preventDefault();
          if (!e.repeat) {
            held.current = false;
            abandoned.current = false;
            startHold();
          }
        }
      }}
      onKeyUp={(e) => {
        if (!onHold || !isHoldKey(e.key)) return;
        e.preventDefault();             // Space would click on release
        endHold();
        click();
      }}
    >
      {busy ? (
        <Loader2 size={12} className="spin" aria-hidden="true" />
      ) : isArmed ? (
        <Check size={12} strokeWidth={3} aria-hidden="true" />
      ) : (
        <RotateCw size={12} aria-hidden="true" />
      )}
      <span className="sr-only" aria-live="polite">
        {holding
          ? 'Keep holding to re-crawl everything.'
          : isArmed
            ? onHold
              ? 'Click again to confirm the retry, or press and hold to re-crawl everything.'
              : 'Click again to confirm the retry.'
            : ''}
      </span>
    </button>
  );
  return <Tooltip text={disabled || busy ? undefined : tooltip} className="ml-auto" centered>{renderButton}</Tooltip>;
}

function ChildRow({ child, last, retry }: { child: Child; last: boolean; retry: ReactNode }) {
  return (
    <tr className={`child-row ${last ? 'border-b border-[var(--color-border)]' : 'border-b border-[var(--color-border-soft)]'}`}>
      <td className="py-2.5 pl-5 pr-5">
        <div className="child-indent">
          <span className={`tree${last ? ' tree-last' : ''}`} aria-hidden="true" />
          <div className="min-w-0">
            <span>{child.title}</span>
            <div className="mt-0.5 break-all font-mono text-xs text-[var(--color-text-secondary)]">{child.url}</div>
          </div>
        </div>
      </td>
      <td className="px-5 py-2.5"><TypeBadge type={child.type} /></td>
      <td className="px-5 py-2.5 text-[var(--color-text-secondary)]">{timeAgo(child.addedAt)}</td>
      <td className="py-2.5 pl-5 pr-3">
        <div className="flex items-center gap-2">
          <StatusBadge status={child.status} />
          {retry}
        </div>
      </td>
    </tr>
  );
}

import { Check, ChevronRight, Loader2, RotateCw, Trash2 } from 'lucide-react';
import { Fragment, useEffect, useMemo, useRef, useState, type ReactNode } from 'react';
import { PAGE_SIZES } from '../hooks/useSources';
import type { RetryOptions } from '../hooks/useSources';
import { deletionPending } from '../hooks/useDeletion';
import type { Child, Deletion, DeleteTarget, Source } from '../types';
import { timeAgo } from '../utils';
import Pager from './Pager';
import DeleteModal from './DeleteModal';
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
  prepareDelete: (targets: DeleteTarget[]) => () => Promise<void>;
  childLoad: Record<string, 'loading' | 'error'>;
  onLoadMoreChildren: (source: Source) => void;
}

const FAILED_CHILD: Child['status'][] = ['crawl_failed', 'ingestion_failed'];

/** "3 documents found", "200+ documents found so far", "page text only", or nothing. */
function childSummary(source: Source) {
  const count = source.children.length;
  const crawling = source.status === 'crawl_in_progress';
  if (count === 0 && source.childrenTruncated) return 'More documents available';
  if (count === 0) return source.type === 'page' && !crawling ? 'page text only' : '';
  const n = `${count}${source.childrenTruncated ? '+' : ''}`;
  return `${n} document${count === 1 && !source.childrenTruncated ? '' : 's'} found${crawling ? ' so far' : ''}`;
}

function groupChildren(source: Source) {
  const byUrl = new Map(source.children.map((child) => [child.url, child]));
  const byParent = new Map<string, Child[]>();
  const depthGroups = new Map<number, string>();
  for (const child of source.children) {
    const parent = child.parentUrl ? byUrl.get(child.parentUrl) : undefined;
    let parentId = source.id;
    if (parent && parent.level === child.level - 1) {
      parentId = parent.id;
    } else if (child.level > 1) {
      // Older or truncated results can still be collapsed by their recorded depth.
      parentId = `depth:${source.id}:${child.level}`;
      depthGroups.set(child.level, parentId);
    }
    const siblings = byParent.get(parentId);
    if (siblings) siblings.push(child);
    else byParent.set(parentId, [child]);
  }
  return { byParent, depthGroups: [...depthGroups].sort(([a], [b]) => a - b) };
}

function documentToggleText(count: number, open: boolean) {
  return `${open ? 'Hide' : 'Show'} ${count} document${count === 1 ? '' : 's'}`;
}

function targetFor({ title, url, addedAt }: Source | Child, rootUrl?: string): DeleteTarget {
  return { title, url, addedAt, rootUrl };
}

function selectionKey({ url, rootUrl, addedAt }: DeleteTarget) {
  return JSON.stringify([rootUrl, url, addedAt]);
}

function visibleChildren(tree: ReturnType<typeof groupChildren>, parentId: string, expanded: Set<string>): Child[] {
  return (tree.byParent.get(parentId) ?? []).flatMap((child) =>
    expanded.has(child.id) ? [child, ...visibleChildren(tree, child.id, expanded)] : [child]);
}

export default function SourcesTable({
  sources,
  page,
  pageSize,
  onPageSizeChange,
  hasNextPage,
  onPageChange,
  onRetry,
  prepareDelete,
  childLoad,
  onLoadMoreChildren,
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
  // Rows start collapsed. Keyed by URL, so polling and paging keep what is open.
  const [expanded, setExpanded] = useState(() => {
    try {
      return new Set<string>(JSON.parse(sessionStorage.getItem('i2-expanded-sources') ?? '[]'));
    } catch {
      return new Set<string>();
    }
  });
  useEffect(() => {
    try { sessionStorage.setItem('i2-expanded-sources', JSON.stringify([...expanded])); } catch { /* optional */ }
  }, [expanded]);
  const toggle = (id: string) => setExpanded((prev) => {
    const next = new Set(prev);
    if (next.has(id)) next.delete(id);
    else next.add(id);
    return next;
  });
  const [deletePrompt, selectDelete] = useState<
    ({ target: DeleteTarget } | { count: number }) & { submit: () => Promise<void> } | null
  >(null);
  const [selected, setSelected] = useState<Set<string>>(() => new Set());
  const views = useMemo(() => sources.map((source) => {
    const hasChildren = source.children.length > 0 || source.childrenTruncated || Boolean(source.childrenNextCursor);
    const open = hasChildren && expanded.has(source.id);
    const locked = source.status === 'crawl_in_progress' || sending?.source === source.id;
    const deletionBusy = deletionPending(source.deletion) || source.children.some((child) => deletionPending(child.deletion));
    return { source, hasChildren, open, locked, deletionBusy, tree: open ? groupChildren(source) : undefined };
  }), [sources, expanded, sending?.source]);
  const eligible = useMemo(() => {
    const targets = new Map<string, DeleteTarget>();
    for (const { source, hasChildren, locked, deletionBusy, tree } of views) {
      if (locked) continue;
      if (!hasChildren && !deletionBusy) {
        const target = targetFor(source);
        targets.set(selectionKey(target), target);
      }
      if (!tree) continue;
      const visible = [source.id, ...tree.depthGroups.map(([, id]) => id).filter((id) => expanded.has(id))];
      for (const id of visible) {
        for (const child of visibleChildren(tree, id, expanded)) {
          if (child.status === 'crawl_in_progress' || deletionPending(child.deletion)) continue;
          const target = targetFor(child, source.url);
          targets.set(selectionKey(target), target);
        }
      }
    }
    return targets;
  }, [views, expanded]);
  const selection = [...eligible].filter(([id]) => selected.has(id)).map(([, target]) => target);
  useEffect(() => {
    setSelected((previous) => {
      const next = new Set([...previous].filter((id) => eligible.has(id)));
      return next.size === previous.size ? previous : next;
    });
  }, [eligible]);
  const checkboxFor = (target: DeleteTarget) => {
    const id = selectionKey(target);
    return eligible.has(id) && <SelectionCheckbox label={`Select ${target.title}`} checked={selected.has(id)}
      onChange={(checked) => setSelected((previous) => {
        const next = new Set(previous);
        if (checked) next.add(id);
        else next.delete(id);
        return next;
      })} />;
  };
  const deleteOne = (target: DeleteTarget) => selectDelete({ target, submit: prepareDelete([target]) });
  const deleteSelection = () => {
    const submit = prepareDelete(selection);
    selectDelete({ count: selection.length, submit: async () => {
      await submit();
      setSelected(new Set());
    } });
  };

  if (sources.length === 0 && page === 0) {
    return <p className="card p-8 text-center text-sm text-[var(--color-text-secondary)]">No sources yet.</p>;
  }

  return (
    <div className="flex flex-col gap-3">
      <div className="flex items-center justify-end">
        <span className="sr-only" role="status">{selection.length > 0 ? `${selection.length} selected` : ''}</span>
        <button type="button" className="btn-secondary" aria-haspopup="dialog" disabled={selection.length === 0}
          onClick={deleteSelection}>
          <Trash2 size={14} aria-hidden="true" />
          Delete selected{selection.length > 0 ? ` (${selection.length})` : ''}
        </button>
      </div>
      <div className="card overflow-x-auto">
        <table className="w-full border-collapse text-sm">
          <thead>
            <tr className="border-b border-[var(--color-border)] text-left text-[0.7rem] uppercase tracking-wider text-[var(--color-text-muted)]">
              <th scope="col" className="w-11 pl-1">
                <SelectionCheckbox label="Select all visible documents" checked={eligible.size > 0 && selection.length === eligible.size}
                  mixed={selection.length > 0 && selection.length < eligible.size} disabled={eligible.size === 0}
                  onChange={(checked) => setSelected(new Set(checked ? eligible.keys() : []))} />
              </th>
              <th scope="col" className="w-[52%] min-w-64 px-5 py-3 font-semibold">Source</th>
              <th className="w-[14%] px-5 py-3 font-semibold">Type</th>
              <th className="w-[14%] px-5 py-3 font-semibold">Added</th>
              <th className="w-[20%] px-5 py-3 font-semibold">Status</th>
            </tr>
          </thead>
          <tbody>
            {views.map(({ source, hasChildren, open, locked, deletionBusy, tree }) => {
              const depth = source.crawlDepth === undefined ? '' : `Depth ${source.crawlDepth}`;
              const summary = [depth, childSummary(source)].filter(Boolean).join(' · ');
              const failed = source.children.filter((c) => FAILED_CHILD.includes(c.status)).length;
              const retryable = source.children.filter((c) => c.status === 'crawl_failed').length;
              const renderChildren = (parentId: string, ancestorLines: boolean[] = []): ReactNode =>
                tree?.byParent.get(parentId)?.map((child, i, siblings) => {
                  const last = i === siblings.length - 1;
                  const childCount = tree.byParent.get(child.id)?.length ?? 0;
                  const childOpen = childCount > 0 && expanded.has(child.id);
                  const key = `${source.id} ${child.id}`;
                  return (
                    <Fragment key={child.id}>
                      <ChildRow
                        child={child}
                        selection={checkboxFor(targetFor(child, source.url))}
                        ancestorLines={ancestorLines}
                        last={last}
                        childCount={childCount}
                        open={childOpen}
                        onToggle={() => toggle(child.id)}
                        actions={<div className="ml-auto flex shrink-0 items-center gap-1">
                          <RetryButton
                            label={FAILED_CHILD.includes(child.status) ? `Retry ${child.title}` : `Fetch ${child.title} again`}
                            disabled={locked || deletionBusy}
                            busy={sending?.key === key}
                            onClick={() => send(key, source, { items: [child.url] })}
                          />
                          <DeleteButton title={child.title} deletion={child.deletion}
                            disabled={locked || child.status === 'crawl_in_progress' || deletionPending(child.deletion)}
                            onClick={() => deleteOne(targetFor(child, source.url))} />
                        </div>}
                      />
                      {childOpen && renderChildren(child.id, [...ancestorLines, !last])}
                    </Fragment>
                  );
                });
              return (
                <Fragment key={source.id}>
                  <tr className="border-b border-[var(--color-border-soft)]">
                    <td className="pl-1">{checkboxFor(targetFor(source))}</td>
                    <td className="px-5 py-3.5">
                      <div className="flex items-start gap-1.5">
                        <RowToggle
                          label={`${open ? 'Hide' : 'Show'} documents found under ${source.title}`}
                          open={open}
                          onToggle={hasChildren ? () => toggle(source.id) : undefined}
                        />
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
                        {deletionPending(source.deletion) ? <DeleteProgress deletion={source.deletion} /> : (
                          <StatusBadge status={source.status} failedCount={failed} childrenTruncated={source.childrenTruncated} />
                        )}
                        <div className="ml-auto flex shrink-0 items-center gap-1">
                        <RetryButton
                          label={
                            retryable > 0
                              ? `Retry ${retryable}${source.childrenTruncated ? '+' : ''} failed document${retryable === 1 ? '' : 's'} under ${source.title}`
                              : `Crawl ${source.title} again`
                          }
                          tooltipAction={retryable > 0 ? 'retry failed' : 'recrawl sources'}
                          disabled={locked || deletionBusy}
                          busy={sending?.key === source.id}
                          onClick={() => send(source.id, source)}
                          // Where a click only retries what failed, holding re-crawls everything
                          onHold={retryable > 0 ? () => send(source.id, source, { recrawl: true }) : undefined}
                          holdLabel={`Re-crawl everything under ${source.title}`}
                        />
                        {!hasChildren && (
                          <DeleteButton title={source.title} deletion={source.deletion}
                            disabled={locked || deletionBusy} onClick={() => deleteOne(targetFor(source))} />
                        )}
                        </div>
                      </div>
                      <DeleteProgressMessage deletion={source.deletion} />
                      <DeleteFailure deletion={source.deletion} />
                    </td>
                  </tr>
                  {renderChildren(source.id)}
                  {tree?.depthGroups.map(([depth, id]) => {
                    const groupOpen = expanded.has(id);
                    const action = documentToggleText(tree.byParent.get(id)?.length ?? 0, groupOpen);
                    return (
                      <Fragment key={id}>
                        <tr className="border-b border-[var(--color-border-soft)]">
                          <td />
                          <td className="px-5 py-2.5">
                            <div className="child-indent">
                              <span className="tree" aria-hidden="true" />
                              <div className="min-w-0">
                                <RowToggle
                                  label={`${action} at depth ${depth} with no parent shown for ${source.title}`}
                                  open={groupOpen}
                                  onToggle={() => toggle(id)}
                                >
                                  <span className="min-w-0">
                                    Depth {depth} · Parent unavailable
                                    <span className="ml-2 inline-block text-xs text-[var(--color-text-secondary)]">{action}</span>
                                  </span>
                                </RowToggle>
                              </div>
                            </div>
                          </td>
                          <td colSpan={3} />
                        </tr>
                        {groupOpen && renderChildren(id, [false])}
                      </Fragment>
                    );
                  })}
                  {open && (source.childrenTruncated || source.childrenNextCursor) && (
                    <tr className="border-b border-[var(--color-border-soft)]">
                      <td colSpan={5} className="py-2.5 pl-16 pr-5 text-xs text-[var(--color-text-secondary)]">
                        <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
                          {source.children.length > 0 && <span>Showing {source.children.length} documents.</span>}
                          {source.childrenNextCursor && (
                            <button type="button" className="more-documents" disabled={childLoad[source.id] === 'loading'}
                              onClick={() => onLoadMoreChildren(source)}>
                              {childLoad[source.id] === 'loading' ? 'Loading documents…' :
                                childLoad[source.id] === 'error' ? 'Retry loading documents' : 'Load more documents'}
                            </button>
                          )}
                        </div>
                        {childLoad[source.id] === 'error' && <p className="mt-1 text-[var(--color-destructive-text)]" role="alert">
                          Could not load more documents.
                        </p>}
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
      {deletePrompt && <DeleteModal {...('count' in deletePrompt ? { count: deletePrompt.count } : { target: deletePrompt.target })}
        onClose={() => selectDelete(null)} onSubmit={deletePrompt.submit} />}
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

function RowToggle({ label, open, onToggle, children }: {
  label: string;
  open: boolean;
  onToggle?: () => void;
  children?: ReactNode;
}) {
  if (!onToggle) return <span className="row-toggle-spacer" aria-hidden="true" />;
  return (
    <button
      type="button"
      className={children ? 'row-toggle row-toggle-labeled' : 'row-toggle'}
      aria-expanded={open}
      aria-label={label}
      onClick={onToggle}
    >
      <span className="inline-flex h-5 w-5 shrink-0 items-center justify-center" aria-hidden="true">
        <ChevronRight size={14} className={open ? 'rotate-90' : ''} />
      </span>
      {children}
    </button>
  );
}

function SelectionCheckbox({ label, checked, mixed = false, disabled = false, onChange }: {
  label: string; checked: boolean; mixed?: boolean; disabled?: boolean; onChange: (checked: boolean) => void;
}) {
  const input = useRef<HTMLInputElement>(null);
  useEffect(() => { if (input.current) input.current.indeterminate = mixed; }, [mixed]);
  return <label className="grid min-h-11 w-10 place-items-center">
    <input ref={input} type="checkbox" className="selection-checkbox" aria-label={label} checked={checked}
      disabled={disabled} onChange={(event) => onChange(event.currentTarget.checked)} />
  </label>;
}

function ChildRow({ child, selection, ancestorLines, last, childCount, open, onToggle, actions }: {
  child: Child;
  selection: ReactNode;
  ancestorLines: boolean[];
  last: boolean;
  childCount: number;
  open: boolean;
  onToggle: () => void;
  actions: ReactNode;
}) {
  const action = documentToggleText(childCount, open);
  return (
    <tr className={`child-row ${last ? 'border-b border-[var(--color-border)]' : 'border-b border-[var(--color-border-soft)]'}`}>
      <td className="pl-1">{selection}</td>
      <td className="py-2.5 pl-5 pr-5">
        <div className="child-indent">
          {ancestorLines.map((continues, depth) => (
            <span key={depth} className={continues ? 'tree tree-guide' : 'tree'} aria-hidden="true" />
          ))}
          <span className={`tree tree-branch${last ? ' tree-last' : ''}`} aria-hidden="true" />
          <div className="min-w-0">
            {childCount > 0 ? (
              <RowToggle label={`${action} found under ${child.title}`} open={open} onToggle={onToggle}>
                <span className="min-w-0">
                  <span>{child.title}</span>
                  <span className="ml-2 text-xs text-[var(--color-text-secondary)]">{action}</span>
                </span>
              </RowToggle>
            ) : (
              <div className="ml-[1.625rem]">{child.title}</div>
            )}
            <div className="mt-0.5 ml-[1.625rem] break-all font-mono text-xs text-[var(--color-text-secondary)]">{child.url}</div>
          </div>
        </div>
      </td>
      <td className="px-5 py-2.5"><TypeBadge type={child.type} /></td>
      <td className="px-5 py-2.5 text-[var(--color-text-secondary)]">{timeAgo(child.addedAt)}</td>
      <td className="py-2.5 pl-5 pr-3">
        <div className="flex items-center gap-2">
          {deletionPending(child.deletion) ? <DeleteProgress deletion={child.deletion} /> : <StatusBadge status={child.status} />}
          {actions}
        </div>
        <DeleteProgressMessage deletion={child.deletion} />
        <DeleteFailure deletion={child.deletion} />
      </td>
    </tr>
  );
}

function DeleteButton({ title, deletion, disabled, onClick }: {
  title: string; deletion?: Deletion; disabled: boolean; onClick: () => void;
}) {
  const action = deletion?.status === 'delete_failed' ? 'Retry deletion' : 'Delete';
  return <Tooltip text={disabled ? undefined : action} centered>{(descriptionId) => (
    <button type="button" className="retry-btn delete-row-btn" aria-label={`${action} ${title}`}
      aria-describedby={descriptionId} aria-haspopup="dialog" disabled={disabled} onClick={onClick}>
      <Trash2 size={14} aria-hidden="true" />
    </button>
  )}</Tooltip>;
}

function DeleteProgress({ deletion }: { deletion?: Deletion }) {
  const label = deletion?.checkFailed ? 'Checking deletion…' : deletion?.status === 'queued' ? 'Deletion queued' : 'Deleting…';
  const help = deletion?.unconfirmed ? 'We’ll check whether the server received this deletion request.' :
    'You can close the dashboard. Deletion continues in the background.';
  return <Tooltip text={help} centered>
    {(descriptionId) => (
      <button type="button" className="delete-progress text-xs text-[var(--color-text-secondary)]"
        aria-describedby={descriptionId}>
        <span className="flex items-center gap-1.5 whitespace-nowrap">
          <Loader2 size={13} aria-hidden="true" className="spin" />
          {label}
        </span>
      </button>
    )}
  </Tooltip>;
}

function DeleteProgressMessage({ deletion }: { deletion?: Deletion }) {
  if (!deletionPending(deletion) || !deletion?.message) return null;
  return <p className="mt-1.5 max-w-52 break-words text-xs text-[var(--color-text-secondary)]">{deletion.message}</p>;
}

function DeleteFailure({ deletion }: { deletion?: Deletion }) {
  if (deletion?.status !== 'delete_failed') return null;
  return <p className="mt-1.5 max-w-52 break-words text-xs text-[var(--color-destructive-text)]">
    {deletion.message || 'Deletion could not be verified. Try again.'}
  </p>;
}

import { Check, ChevronRight, Loader2, Minus, RotateCw, Trash2 } from 'lucide-react';
import { Fragment, useEffect, useMemo, useRef, useState, type MouseEvent, type ReactNode } from 'react';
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
  selectMode: boolean;
  onExitSelectMode: () => void;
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
  const linkedParents = new Set<string>();
  for (const child of source.children) {
    const parent = child.parentUrl ? byUrl.get(child.parentUrl) : undefined;
    if (parent) linkedParents.add(parent.id);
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
  return { byParent, linkedParents, depthGroups: [...depthGroups].sort(([a], [b]) => a - b) };
}

function documentToggleText(count: number, open: boolean) {
  return `${open ? 'Hide' : 'Show'} ${count} document${count === 1 ? '' : 's'}`;
}

function targetFor({ title, url, addedAt, deleteRevision }: Source | Child, rootUrl?: string): DeleteTarget {
  return { title, url, addedAt, rootUrl, revision: deleteRevision };
}

function selectionKey({ url, rootUrl, revision }: DeleteTarget) {
  return JSON.stringify([rootUrl, url, revision]);
}

function visibleChildren(tree: ReturnType<typeof groupChildren>, parentId: string, expanded: Set<string>): Child[] {
  return (tree.byParent.get(parentId) ?? []).flatMap((child) =>
    expanded.has(child.id) && !deletionPending(child.deletion)
      ? [child, ...visibleChildren(tree, child.id, expanded)] : [child]);
}

function ignoreRowClick(event: MouseEvent) {
  const target = event.target as HTMLElement | null;
  if (target?.closest('button, a, input, label, select, textarea')) return true;
  const textSelection = window.getSelection();
  return Boolean(textSelection && !textSelection.isCollapsed);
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
  selectMode,
  onExitSelectMode,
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
  const lastClickedRef = useRef<string | null>(null);
  const selectionBarRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!selectMode) {
      setSelected(new Set());
      lastClickedRef.current = null;
      return;
    }
    selectionBarRef.current?.focus({ preventScroll: true });
  }, [selectMode]);

  useEffect(() => {
    lastClickedRef.current = null;
  }, [page, pageSize]);

  useEffect(() => {
    if (!selectMode || deletePrompt) return;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') onExitSelectMode();
    };
    document.addEventListener('keydown', onKeyDown);
    return () => document.removeEventListener('keydown', onKeyDown);
  }, [selectMode, deletePrompt, onExitSelectMode]);

  const views = useMemo(() => sources.map((source) => {
    const hasChildren = source.children.length > 0 || source.childrenTruncated || Boolean(source.childrenNextCursor);
    const open = hasChildren && expanded.has(source.id);
    const locked = source.status === 'crawl_in_progress' || sending?.source === source.id;
    const deletionBusy = deletionPending(source.deletion) || source.children.some((child) => deletionPending(child.deletion));
    return { source, hasChildren, open, locked, deletionBusy, tree: open ? groupChildren(source) : undefined };
  }), [sources, expanded, sending?.source]);

  const { eligible, eligibleBySource } = useMemo(() => {
    const targets = new Map<string, DeleteTarget>();
    const bySource = new Map<string, string[]>();
    for (const { source, hasChildren, locked, deletionBusy, tree } of views) {
      if (locked || deletionPending(source.deletion)) continue;
      if (!hasChildren && !deletionBusy && source.deleteRevision) {
        const target = targetFor(source);
        targets.set(selectionKey(target), target);
      }
      if (!tree) continue;
      const sourceIds: string[] = [];
      const visible = [source.id, ...tree.depthGroups.map(([, id]) => id).filter((id) => expanded.has(id))];
      for (const id of visible) {
        for (const child of visibleChildren(tree, id, expanded)) {
          if (!child.deleteRevision || child.status === 'crawl_in_progress' || deletionPending(child.deletion)) continue;
          const target = targetFor(child, source.url);
          const key = selectionKey(target);
          targets.set(key, target);
          sourceIds.push(key);
        }
      }
      if (sourceIds.length > 0) bySource.set(source.id, sourceIds);
    }
    return { eligible: targets, eligibleBySource: bySource };
  }, [views, expanded]);

  const selection = [...eligible].filter(([id]) => selected.has(id)).map(([, target]) => target);
  useEffect(() => {
    setSelected((previous) => {
      const next = new Set([...previous].filter((id) => eligible.has(id)));
      return next.size === previous.size ? previous : next;
    });
  }, [eligible]);

  const toggleSelect = (id: string, checked: boolean, shiftKey = false) => {
    setSelected((previous) => {
      const next = new Set(previous);
      if (shiftKey && lastClickedRef.current && lastClickedRef.current !== id) {
        const order = [...eligible.keys()];
        const from = order.indexOf(lastClickedRef.current);
        const to = order.indexOf(id);
        if (from !== -1 && to !== -1) {
          const [start, end] = from < to ? [from, to] : [to, from];
          for (let i = start; i <= end; i++) {
            if (checked) next.add(order[i]);
            else next.delete(order[i]);
          }
          return next;
        }
      }
      if (checked) next.add(id);
      else next.delete(id);
      return next;
    });
    lastClickedRef.current = id;
  };

  const deleteOne = (item: DeleteTarget, includeDescendants: boolean) => {
    const target = { ...item, includeDescendants };
    selectDelete({ target, submit: prepareDelete([target]) });
  };
  const deleteSelection = () => {
    const submit = prepareDelete(selection);
    selectDelete({
      count: selection.length,
      submit: async () => {
        await submit();
        setSelected(new Set());
        onExitSelectMode();
      },
    });
  };

  if (sources.length === 0 && page === 0) {
    return (
      <p className="card p-8 text-center text-sm text-[var(--color-text-secondary)]">
        No sources yet. Open Actions to begin a crawl.
      </p>
    );
  }

  return (
    <div className="flex flex-col gap-3">
      <span className="sr-only" role="status">
        {selectMode ? (selection.length > 0 ? `${selection.length} selected` : 'Selection mode active') : ''}
      </span>
      <div className="card">
        {selectMode && (
          <div
            ref={selectionBarRef}
            tabIndex={-1}
            role="region"
            aria-label="Bulk deletion controls"
            className="selection-bar sticky top-14 z-20 flex flex-wrap items-center justify-between gap-3 rounded-t-[11px] border-b border-[var(--color-border)] px-5 py-3 outline-none sm:top-16"
          >
            <div className="flex flex-wrap items-center gap-3">
              {eligible.size > 0 ? (
                <label className="inline-flex cursor-pointer items-center gap-2.5 text-sm font-medium text-[var(--color-text-primary)] select-none">
                  <CustomCheckbox
                    label="Select all visible documents"
                    checked={selection.length === eligible.size}
                    mixed={selection.length > 0 && selection.length < eligible.size}
                    onChange={(checked) => {
                      setSelected(new Set(checked ? eligible.keys() : []));
                      lastClickedRef.current = null;
                    }}
                  />
                  <span className="tabular-nums">
                    {selection.length > 0
                      ? `${selection.length} of ${eligible.size} selected`
                      : `Select all (${eligible.size})`}
                  </span>
                </label>
              ) : (
                <span className="text-sm text-[var(--color-text-secondary)]">
                  Expand a source to select its documents for deletion.
                </span>
              )}
              {selection.length > 0 && (
                <button
                  type="button"
                  className="source-select-btn"
                  onClick={() => {
                    setSelected(new Set());
                    lastClickedRef.current = null;
                  }}
                >
                  Clear
                </button>
              )}
            </div>
            <div className="flex items-center gap-2">
              <button type="button" className="btn-secondary btn-compact" onClick={onExitSelectMode}>
                Cancel
              </button>
              <button
                type="button"
                className="btn-primary btn-danger btn-compact"
                aria-haspopup="dialog"
                disabled={selection.length === 0}
                onClick={deleteSelection}
              >
                <Trash2 size={14} aria-hidden="true" />
                <span className="tabular-nums">
                  Delete{selection.length > 0 ? ` (${selection.length})` : ''}
                </span>
              </button>
            </div>
          </div>
        )}
        <div className={`overflow-x-auto ${selectMode ? 'rounded-b-[11px]' : 'rounded-[11px]'}`}>
          <table className="sources-table w-full min-w-[48rem] table-fixed border-collapse text-sm">
            <thead>
              <tr className="border-b border-[var(--color-border)] text-left text-[0.7rem] uppercase tracking-wider text-[var(--color-text-muted)]">
                <th scope="col" className="px-5 py-3 font-semibold">Source</th>
                <th scope="col" className="w-[7.5rem] px-5 py-3 font-semibold">Type</th>
                <th scope="col" className="w-[7.5rem] px-5 py-3 font-semibold">Added</th>
                <th scope="col" className="w-[17rem] px-5 py-3 font-semibold">Status</th>
              </tr>
            </thead>
            <tbody>
              {views.map(({ source, hasChildren, open, locked, deletionBusy, tree }) => {
                const depth = source.crawlDepth === undefined ? '' : `Depth ${source.crawlDepth}`;
                const docsText = childSummary(source);
                const failed = source.children.filter((c) => FAILED_CHILD.includes(c.status)).length;
                const retryable = source.children.filter((c) => c.status === 'crawl_failed').length;
                const rootTarget = targetFor(source);
                const rootId = selectionKey(rootTarget);
                const rootSelectable = selectMode && eligible.has(rootId);
                const rootSelected = rootSelectable && selected.has(rootId);
                const rootExpandable = hasChildren;
                const sourceChildIds = eligibleBySource.get(source.id) ?? [];
                const allSourceSelected = sourceChildIds.length > 0 && sourceChildIds.every((id) => selected.has(id));
                const showSelectAll = selectMode && open && sourceChildIds.length > 0;

                const renderChildren = (parentId: string, ancestorLines: boolean[] = [],
                                        parentDeleting = deletionPending(source.deletion)): ReactNode =>
                  tree?.byParent.get(parentId)?.map((child, i, siblings) => {
                    const last = i === siblings.length - 1;
                    const childCount = tree.byParent.get(child.id)?.length ?? 0;
                    const childOpen = childCount > 0 && expanded.has(child.id);
                    const withDocuments = tree.linkedParents.has(child.id) ||
                      (source.childrenTruncated && (child.type === 'page' || child.type === 'document'));
                    const childDeleting = deletionPending(child.deletion);
                    const key = `${source.id} ${child.id}`;
                    const childTarget = targetFor(child, source.url);
                    const childSelectionId = selectionKey(childTarget);
                    const childSelectable = eligible.has(childSelectionId);
                    return (
                      <Fragment key={child.id}>
                        <ChildRow
                          child={child}
                          selectMode={selectMode}
                          selectable={childSelectable}
                          selected={childSelectable && selected.has(childSelectionId)}
                          onToggleSelect={(checked, shiftKey) => toggleSelect(childSelectionId, checked, shiftKey)}
                          ancestorLines={ancestorLines}
                          last={last}
                          childCount={childCount}
                          open={childOpen}
                          onToggle={() => toggle(child.id)}
                          actions={!selectMode && <div className="ml-auto flex shrink-0 items-center gap-1">
                            <RetryButton
                              label={FAILED_CHILD.includes(child.status) ? `Retry ${child.title}` : `Fetch ${child.title} again`}
                              disabled={locked || deletionBusy}
                              busy={sending?.key === key}
                              onClick={() => send(key, source, { items: [child.url] })}
                            />
                            <DeleteButton title={child.title} deletion={child.deletion} withDocuments={withDocuments}
                              disabled={!childTarget.revision || locked || parentDeleting || child.status === 'crawl_in_progress' || childDeleting}
                              onClick={() => deleteOne(childTarget, withDocuments)} />
                          </div>}
                        />
                        {childOpen && renderChildren(child.id, [...ancestorLines, !last], parentDeleting || childDeleting)}
                      </Fragment>
                    );
                  });

                return (
                  <Fragment key={source.id}>
                    <tr
                      className={`source-row border-b border-[var(--color-border-soft)]${
                        rootSelectable || rootExpandable ? ' row-selectable' : ''
                      }${rootSelected ? ' row-selected' : ''}`}
                      onMouseDown={rootSelectable ? (event) => {
                        if (event.shiftKey) event.preventDefault();
                      } : undefined}
                      onClick={rootSelectable || rootExpandable ? (event) => {
                        if (ignoreRowClick(event)) return;
                        if (rootSelectable) toggleSelect(rootId, !rootSelected, event.shiftKey);
                        else toggle(source.id);
                      } : undefined}
                    >
                      <td className="px-5 py-3.5">
                        <div className="flex items-start gap-1.5">
                          {rootSelectable ? (
                            <span className="mt-[0.0625rem] inline-flex h-5 w-5 shrink-0 items-center justify-center">
                              <CustomCheckbox
                                label={`Select ${source.title}`}
                                checked={rootSelected}
                                onChange={(checked, shiftKey) => toggleSelect(rootId, checked, shiftKey)}
                              />
                            </span>
                          ) : (
                            <RowToggle
                              label={`${open ? 'Hide' : 'Show'} documents found under ${source.title}`}
                              open={open}
                              onToggle={hasChildren ? () => toggle(source.id) : undefined}
                            />
                          )}
                          <div className="min-w-0 flex-1">
                            <div className="break-words font-semibold">{source.title}</div>
                            <div className="mt-0.5 break-all font-mono text-xs text-[var(--color-text-secondary)]">{source.url}</div>
                            {(docsText || depth || showSelectAll) && (
                              <div className="mt-1.5 flex flex-wrap items-center gap-x-1.5 gap-y-1 text-xs text-[var(--color-text-muted)]">
                                {docsText && (
                                  hasChildren ? (
                                    <button
                                      type="button"
                                      className="meta-toggle tabular-nums"
                                      aria-expanded={open}
                                      onClick={() => toggle(source.id)}
                                    >
                                      {docsText}
                                    </button>
                                  ) : (
                                    <span className="tabular-nums">{docsText}</span>
                                  )
                                )}
                                {docsText && depth && <span aria-hidden="true">·</span>}
                                {depth && <span className="tabular-nums">{depth}</span>}
                                {showSelectAll && (
                                  <button
                                    type="button"
                                    className="source-select-btn ml-1 tabular-nums"
                                    onClick={() => {
                                      setSelected((previous) => {
                                        const next = new Set(previous);
                                        for (const id of sourceChildIds) {
                                          if (allSourceSelected) next.delete(id);
                                          else next.add(id);
                                        }
                                        return next;
                                      });
                                      lastClickedRef.current = null;
                                    }}
                                  >
                                    {allSourceSelected ? 'Deselect all' : `Select all (${sourceChildIds.length})`}
                                  </button>
                                )}
                              </div>
                            )}
                          </div>
                        </div>
                      </td>
                      <td className="px-5 py-3.5 whitespace-nowrap"><TypeBadge type={source.type} /></td>
                      <td className="px-5 py-3.5 whitespace-nowrap text-[var(--color-text-secondary)]">{timeAgo(source.addedAt)}</td>
                      <td className="py-3.5 pl-5 pr-3">
                        <div className="flex items-center gap-2">
                          {deletionPending(source.deletion) ? <DeleteProgress deletion={source.deletion} /> : (
                            <div className="flex min-w-0 flex-col items-start gap-1">
                              <StatusBadge status={source.ingestionStatus ?? source.status} failedCount={failed} childrenTruncated={source.childrenTruncated} />
                              {source.ingestionError && (
                                <p className="text-xs text-[var(--color-destructive-text)]">{source.ingestionError}</p>
                              )}
                            </div>
                          )}
                          {!selectMode && (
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
                              <DeleteButton title={source.title} deletion={source.deletion} withDocuments={hasChildren}
                                disabled={!rootTarget.revision || locked || deletionBusy} onClick={() => deleteOne(rootTarget, hasChildren)} />
                            </div>
                          )}
                        </div>
                        <DeleteProgressDetails deletion={source.deletion} title={source.title} />
                        <DeleteFailure deletion={source.deletion} />
                      </td>
                    </tr>
                    {renderChildren(source.id)}
                    {tree?.depthGroups.map(([depth, id]) => {
                      const groupOpen = expanded.has(id);
                      const action = documentToggleText(tree.byParent.get(id)?.length ?? 0, groupOpen);
                      return (
                        <Fragment key={id}>
                          <tr
                            className="child-row row-selectable border-b border-[var(--color-border-soft)]"
                            onClick={(event) => {
                              if (!ignoreRowClick(event)) toggle(id);
                            }}
                          >
                            <td className="px-5 py-2.5">
                              <div className="child-indent">
                                <span className="tree" aria-hidden="true" />
                                <div className="flex min-w-0 flex-1 items-start gap-1.5">
                                  <RowToggle
                                    label={`${action} at depth ${depth} with no parent shown for ${source.title}`}
                                    open={groupOpen}
                                    onToggle={() => toggle(id)}
                                  />
                                  <div className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-0.5">
                                    <span>Depth {depth} · Parent unavailable</span>
                                    <button
                                      type="button"
                                      className="meta-toggle tabular-nums"
                                      aria-expanded={groupOpen}
                                      onClick={() => toggle(id)}
                                    >
                                      {action}
                                    </button>
                                  </div>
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
                        <td colSpan={4} className="py-2.5 pl-16 pr-5 text-xs text-[var(--color-text-secondary)]">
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
      </div>
      <div className="flex items-center justify-end gap-4 text-xs text-[var(--color-text-secondary)]">
        <label className="flex items-center gap-2">
          Rows per page
          <select
            value={pageSize}
            onChange={(e) => onPageSizeChange(Number(e.target.value))}
            className="select-field tabular-nums"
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
    ? `${isArmed ? 'Click again' : 'Click'} to ${tooltipAction}${onHold ? '\nClick and hold to retry all' : ''}`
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
        <Loader2 size={13} className="spin" aria-hidden="true" />
      ) : isArmed ? (
        <Check size={13} strokeWidth={3} aria-hidden="true" />
      ) : (
        <RotateCw size={13} aria-hidden="true" />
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
  return <Tooltip text={disabled || busy ? undefined : tooltip} centered>{renderButton}</Tooltip>;
}

function RowToggle({ label, open, onToggle }: {
  label: string;
  open: boolean;
  onToggle?: () => void;
}) {
  if (!onToggle) return <span className="row-toggle-spacer" aria-hidden="true" />;
  return (
    <button
      type="button"
      className="row-toggle"
      aria-expanded={open}
      aria-label={label}
      onClick={onToggle}
    >
      <span className="inline-flex h-5 w-5 shrink-0 items-center justify-center" aria-hidden="true">
        <ChevronRight size={14} className={open ? 'rotate-90' : ''} />
      </span>
    </button>
  );
}

function CustomCheckbox({ label, checked, mixed = false, disabled = false, onChange }: {
  label: string;
  checked: boolean;
  mixed?: boolean;
  disabled?: boolean;
  onChange: (checked: boolean, shiftKey: boolean) => void;
}) {
  const input = useRef<HTMLInputElement>(null);
  const shiftRef = useRef(false);
  useEffect(() => { if (input.current) input.current.indeterminate = mixed; }, [mixed]);
  const active = checked || mixed;
  return (
    <span className="custom-checkbox">
      <input
        ref={input}
        type="checkbox"
        className="custom-checkbox-input"
        aria-label={label}
        checked={checked}
        disabled={disabled}
        onClick={(event) => { shiftRef.current = event.shiftKey; }}
        onChange={(event) => {
          onChange(event.currentTarget.checked, shiftRef.current);
          shiftRef.current = false;
        }}
      />
      <span className={`custom-checkbox-box${active ? ' custom-checkbox-checked' : ''}`} aria-hidden="true">
        {mixed ? <Minus size={11} strokeWidth={3} /> : checked ? <Check size={11} strokeWidth={3} /> : null}
      </span>
    </span>
  );
}

function ChildRow({ child, selectMode, selectable, selected, onToggleSelect, ancestorLines, last, childCount, open, onToggle, actions }: {
  child: Child;
  selectMode: boolean;
  selectable: boolean;
  selected: boolean;
  onToggleSelect: (checked: boolean, shiftKey: boolean) => void;
  ancestorLines: boolean[];
  last: boolean;
  childCount: number;
  open: boolean;
  onToggle: () => void;
  actions: ReactNode;
}) {
  const action = documentToggleText(childCount, open);
  const canPick = selectMode && selectable;
  const canExpandRow = !selectMode && childCount > 0;
  return (
    <tr
      className={`child-row ${last ? 'border-b border-[var(--color-border)]' : 'border-b border-[var(--color-border-soft)]'}${
        canPick || canExpandRow ? ' row-selectable' : ''
      }${canPick && selected ? ' row-selected' : ''}`}
      onMouseDown={canPick ? (event) => {
        if (event.shiftKey) event.preventDefault();
      } : undefined}
      onClick={canPick || canExpandRow ? (event) => {
        if (ignoreRowClick(event)) return;
        if (canPick) onToggleSelect(!selected, event.shiftKey);
        else onToggle();
      } : undefined}
    >
      <td className="py-2.5 pl-5 pr-5">
        <div className="child-indent">
          {ancestorLines.map((continues, depth) => (
            <span key={depth} className={continues ? 'tree tree-guide' : 'tree'} aria-hidden="true" />
          ))}
          <span className={`tree tree-branch${last ? ' tree-last' : ''}`} aria-hidden="true" />
          <div className="flex min-w-0 flex-1 items-start gap-1.5">
            {childCount > 0 ? (
              <>
                <RowToggle label={`${action} found under ${child.title}`} open={open} onToggle={onToggle} />
                {canPick && (
                  <span className="mt-[0.0625rem] inline-flex h-5 w-5 shrink-0 items-center justify-center">
                    <CustomCheckbox label={`Select ${child.title}`} checked={selected} onChange={onToggleSelect} />
                  </span>
                )}
              </>
            ) : canPick ? (
              <span className="mt-[0.0625rem] inline-flex h-5 w-5 shrink-0 items-center justify-center">
                <CustomCheckbox label={`Select ${child.title}`} checked={selected} onChange={onToggleSelect} />
              </span>
            ) : (
              <span className="row-toggle-spacer" aria-hidden="true" />
            )}
            <div className="min-w-0 flex-1">
              <div className="break-words">{child.title}</div>
              <div className="mt-0.5 break-all font-mono text-xs text-[var(--color-text-secondary)]">{child.url}</div>
              {childCount > 0 && (
                <div className="mt-1.5">
                  <button type="button" className="meta-toggle tabular-nums" aria-expanded={open} onClick={onToggle}>
                    {action}
                  </button>
                </div>
              )}
            </div>
          </div>
        </div>
      </td>
      <td className="px-5 py-2.5 whitespace-nowrap"><TypeBadge type={child.type} /></td>
      <td className="px-5 py-2.5 whitespace-nowrap text-[var(--color-text-secondary)]">{timeAgo(child.addedAt)}</td>
      <td className="py-2.5 pl-5 pr-3">
        <div className="flex items-center gap-2">
          {deletionPending(child.deletion) ? <DeleteProgress deletion={child.deletion} /> : <StatusBadge status={child.status} />}
          {actions}
        </div>
        <DeleteProgressDetails deletion={child.deletion} title={child.title} />
        <DeleteFailure deletion={child.deletion} />
      </td>
    </tr>
  );
}

function DeleteButton({ title, deletion, disabled, withDocuments, onClick }: {
  title: string; deletion?: Deletion; disabled: boolean; withDocuments: boolean; onClick: () => void;
}) {
  const action = deletion?.status === 'delete_failed' ? 'Retry deletion' : 'Delete';
  const tooltip = withDocuments ? `${action} with documents` : action;
  return <Tooltip text={disabled ? undefined : tooltip} centered>{(descriptionId) => (
    <button type="button" className="retry-btn delete-row-btn" aria-label={`${action} ${title}${withDocuments ? ' and its documents' : ''}`}
      aria-describedby={descriptionId} aria-haspopup="dialog" disabled={disabled} onClick={onClick}>
      <Trash2 size={14} aria-hidden="true" />
    </button>
  )}</Tooltip>;
}

const DELETE_PHASE_LABEL = {
  preparing: 'Finding content…',
  waiting_for_search: 'Waiting for search update…',
  verifying: 'Verifying removal…',
};

function DeleteProgress({ deletion }: { deletion?: Deletion }) {
  const label = deletion?.checkFailed ? 'Checking deletion…' : deletion?.status === 'queued' ? 'Deletion queued' :
    deletion?.progress ? DELETE_PHASE_LABEL[deletion.progress.phase] : 'Deleting…';
  const help = deletion?.unconfirmed ? 'We’ll check whether the server received this deletion request.' :
    'You can close the dashboard. Deletion continues in the background.';
  return <Tooltip text={help} centered>
    {(descriptionId) => (
      <button type="button" className="delete-progress text-xs text-[var(--color-text-secondary)]"
        aria-describedby={descriptionId}>
        <span className="flex items-center gap-1.5 whitespace-nowrap">
          <Loader2 size={13} aria-hidden="true" className="spin" />
          <span aria-live="polite">{label}</span>
        </span>
      </button>
    )}
  </Tooltip>;
}

function DeleteProgressDetails({ deletion, title }: { deletion?: Deletion; title: string }) {
  if (!deletion || !deletionPending(deletion)) return null;
  const { total, removed } = deletion.progress ?? {};
  const count = total !== undefined && total > 1 && removed !== undefined
    ? `${removed} of ${total} items removed` : undefined;
  if (!count && !deletion.message) return null;
  return (
    <div className="mt-1.5 max-w-52 space-y-1 text-xs text-[var(--color-text-secondary)]">
      {count && (
        <>
          <p className="tabular-nums">{count}</p>
          <progress className="delete-progress-meter block h-1 w-full" max={total} value={removed}
            aria-label={`Removal progress for ${title}`} aria-valuetext={count} />
        </>
      )}
      {deletion.message && <p className="break-words">{deletion.message}</p>}
    </div>
  );
}

function DeleteFailure({ deletion }: { deletion?: Deletion }) {
  if (deletion?.status !== 'delete_failed') return null;
  return <p className="mt-1.5 max-w-52 break-words text-xs text-[var(--color-destructive-text)]">
    {deletion.message || 'Deletion could not be verified. Try again.'}
  </p>;
}

import { PAGE_SIZES } from '../hooks/useSources';
import type { Source } from '../types';
import { timeAgo } from '../utils';
import Pager from './Pager';
import StatusBadge from './StatusBadge';
import TypeBadge from './TypeBadge';

interface Props {
  sources: Source[];
  page: number;
  pageSize: number;
  onPageSizeChange: (size: number) => void;
  hasNextPage: boolean;
  onPageChange: (page: number) => void;
}

export default function SourcesTable({ sources, page, pageSize, onPageSizeChange, hasNextPage, onPageChange }: Props) {
  if (sources.length === 0 && page === 0) {
    return <p className="card p-8 text-center text-sm text-[var(--color-text-secondary)]">No sources yet.</p>;
  }

  return (
    <div className="flex flex-col gap-3">
      <div className="card overflow-hidden">
        <table className="w-full border-collapse text-sm">
          <thead>
            <tr className="border-b border-[var(--color-border)] text-left text-[0.7rem] uppercase tracking-wider text-[var(--color-text-muted)]">
              <th className="w-[54%] px-5 py-3 font-semibold">Source</th>
              <th className="w-[14%] px-5 py-3 font-semibold">Type</th>
              <th className="w-[14%] px-5 py-3 font-semibold">Added</th>
              <th className="w-[18%] px-5 py-3 font-semibold">Status</th>
            </tr>
          </thead>
          <tbody>
            {sources.map((source) => (
              <tr key={source.id} className="border-b border-[var(--color-border-soft)]">
                <td className="px-5 py-3.5">
                  <span className="font-semibold">{source.title}</span>
                  <div className="mt-0.5 break-all font-mono text-xs text-[var(--color-text-secondary)]">{source.url}</div>
                </td>
                <td className="px-5 py-3.5"><TypeBadge type={source.type} /></td>
                <td className="px-5 py-3.5 text-[var(--color-text-secondary)]">{timeAgo(source.addedAt)}</td>
                <td className="px-5 py-3.5"><StatusBadge status={source.status} /></td>
              </tr>
            ))}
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

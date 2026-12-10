import { Loader2, X } from 'lucide-react';
import { useEffect, useRef, useState, type FormEvent } from 'react';
import { ApiError } from '../services/api';
import type { DeleteTarget } from '../types';

type Props = {
  onClose: () => void;
  onSubmit: () => Promise<void>;
} & ({ target: DeleteTarget; count?: never } | { count: number; target?: never });

export default function DeleteModal({ target, count, onClose, onSubmit }: Props) {
  const dialog = useRef<HTMLDialogElement>(null);
  const cancel = useRef<HTMLButtonElement>(null);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const kind = target?.rootUrl ? 'document' : 'source';
  const withDocuments = target?.includeDescendants;
  const action = target ? `Delete ${kind}` : `Delete ${count} selected document${count === 1 ? '' : 's'}`;
  const title = withDocuments
    ? target.rootUrl ? 'Delete this document and everything under it' : 'Delete source and its documents'
    : action;

  useEffect(() => {
    const node = dialog.current;
    node?.showModal();
    cancel.current?.focus();
    return () => node?.close();
  }, []);

  const close = () => {
    dialog.current?.close();
    onClose();
  };

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    if (submitting) return;
    setError(null);
    setSubmitting(true);
    try {
      await onSubmit();
      close();
    } catch (err) {
      setError(err instanceof ApiError && [400, 403, 404, 409, 422, 429].includes(err.status)
        ? err.message : 'Could not confirm the deletion request. Try again.');
      setSubmitting(false);
    }
  };

  return (
    <dialog
      ref={dialog}
      className="card modal"
      aria-labelledby="delete-title"
      aria-describedby="delete-description"
      onCancel={(event) => {
        event.preventDefault();
        if (!submitting) close();
      }}
      onClick={(event) => {
        if (event.target === event.currentTarget && !submitting) close();
      }}
    >
      <form className="flex flex-col gap-5 p-6" onSubmit={submit}>
        <div className="flex items-start justify-between gap-3">
          <div className="min-w-0">
            <h2 id="delete-title" className="text-lg font-semibold tracking-tight">{title}?</h2>
            {target && (
              <>
                <div className="mt-2 break-words text-sm font-medium">{target.title}</div>
                <div className="mt-1 break-all font-mono text-xs text-[var(--color-text-secondary)]">{target.url}</div>
              </>
            )}
            <p id="delete-description" className="mt-3 text-sm text-[var(--color-text-secondary)]">
              {withDocuments
                ? 'This removes the selected item and all its documents from storage and search, including documents outside the current page. Shared content stays available through other dashboard entries. A later crawl can add these items again.'
                : target ? `This deletes the selected ${kind}’s stored content and search entries. A later crawl can add it again.` :
                'This deletes stored content and search entries for only the selected documents. A later crawl can add them again.'}
            </p>
          </div>
          <button type="button" className="icon-btn shrink-0" aria-label="Close" disabled={submitting} onClick={close}>
            <X size={14} aria-hidden="true" />
          </button>
        </div>
        {error && <p role="alert" className="text-sm font-medium text-[var(--color-destructive-text)]">{error}</p>}
        <div className="flex flex-wrap justify-end gap-2">
          <button ref={cancel} type="button" className="btn-secondary" disabled={submitting} onClick={close}>Cancel</button>
          <button type="submit" className="btn-primary btn-danger" disabled={submitting}>
            {submitting && <Loader2 size={14} aria-hidden="true" className="spin" />}
            {submitting ? 'Requesting…' : withDocuments ? 'Delete all' : action}
          </button>
        </div>
      </form>
    </dialog>
  );
}

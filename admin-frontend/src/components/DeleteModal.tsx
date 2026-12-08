import { Loader2 } from 'lucide-react';
import { useEffect, useRef, useState, type FormEvent } from 'react';
import { ApiError } from '../services/api';
import type { DeleteTarget } from '../types';

interface Props {
  target: DeleteTarget;
  onClose: () => void;
  onSubmit: (target: DeleteTarget) => Promise<void>;
}

export default function DeleteModal({ target, onClose, onSubmit }: Props) {
  const dialog = useRef<HTMLDialogElement>(null);
  const cancel = useRef<HTMLButtonElement>(null);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const kind = target.rootUrl ? 'document' : 'source';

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
      await onSubmit(target);
      close();
    } catch (err) {
      setError(err instanceof ApiError && [400, 403, 404, 409, 429].includes(err.status)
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
    >
      <form className="flex flex-col gap-5 p-6" onSubmit={submit}>
        <div>
          <h2 id="delete-title" className="text-lg font-semibold tracking-tight">Delete {kind}?</h2>
          <div className="mt-2 break-words text-sm font-medium">{target.title}</div>
          <div className="mt-1 break-all font-mono text-xs text-[var(--color-text-secondary)]">{target.url}</div>
          <p id="delete-description" className="mt-3 text-sm text-[var(--color-text-secondary)]">
            This deletes the selected {kind}’s stored content and search entries. A later crawl can add it again.
          </p>
        </div>
        {error && <p role="alert" className="text-sm text-[var(--color-destructive-text)]">{error}</p>}
        <div className="flex flex-wrap justify-end gap-2">
          <button ref={cancel} type="button" className="btn-secondary" disabled={submitting} onClick={close}>Cancel</button>
          <button type="submit" className="btn-primary btn-danger" disabled={submitting}>
            {submitting && <Loader2 size={14} aria-hidden="true" className="spin" />}
            {submitting ? 'Requesting…' : `Delete ${kind}`}
          </button>
        </div>
      </form>
    </dialog>
  );
}

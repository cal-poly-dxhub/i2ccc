import { Loader2, X } from 'lucide-react';
import { useEffect, useRef, useState, type FormEvent } from 'react';
import { ApiError, MAX_CRAWL_DEPTH } from '../services/api';

interface CrawlModalProps {
  open: boolean;
  onClose: () => void;
  /** Resolves once the crawl has started; a rejection keeps the modal open with an error. */
  onSubmit: (url: string, depth?: number) => Promise<void>;
}

function validUrl(value: string) {
  try {
    const url = new URL(value);
    return url.protocol === 'http:' || url.protocol === 'https:';
  } catch {
    return false;
  }
}

/** Asks for the root URL and an optional depth (0 to MAX_CRAWL_DEPTH), then starts a crawl. */
export default function CrawlModal({ open, onClose, onSubmit }: CrawlModalProps) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [url, setUrl] = useState('');
  const [depth, setDepth] = useState('');
  const [error, setError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);
  // Set when a submit finds invalid fields; typing clears them
  const [linkInvalid, setLinkInvalid] = useState(false);
  const [depthInvalid, setDepthInvalid] = useState(false);

  // showModal gives focus trapping, Escape and the backdrop for free
  useEffect(() => {
    const el = dialog.current;
    if (!el) return;
    if (open && !el.open) {
      setUrl('');
      setDepth('');
      setError(null);
      setLinkInvalid(false);
      setDepthInvalid(false);
      el.showModal();
    } else if (!open && el.open) {
      el.close();
    }
  }, [open]);

  const submit = async (e: FormEvent) => {
    e.preventDefault();
    const trimmed = url.trim();
    if (!validUrl(trimmed)) {
      setLinkInvalid(true);
      setError(trimmed ? 'Enter a full link starting with http:// or https://.' : 'Enter a link to crawl.');
      return;
    }
    let parsedDepth: number | undefined;
    if (depth !== '') {
      parsedDepth = Number(depth);
      if (!Number.isInteger(parsedDepth) || parsedDepth < 0 || parsedDepth > MAX_CRAWL_DEPTH) {
        setDepthInvalid(true);
        setError(`Depth must be a whole number from 0 to ${MAX_CRAWL_DEPTH}.`);
        return;
      }
    }
    setError(null);
    setSubmitting(true);
    try {
      await onSubmit(trimmed, parsedDepth);
    } catch (err) {
      setError(
        err instanceof ApiError && err.status === 409
          ? 'A crawl of this link is already running.'
          : 'The crawl could not be started. Please try again.',
      );
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <dialog
      ref={dialog}
      className="card modal"
      aria-labelledby="crawl-title"
      aria-describedby="crawl-description"
      // Escape fires cancel; route it through onClose so the parent's state stays in sync
      onCancel={(e) => {
        e.preventDefault();
        if (!submitting) onClose();
      }}
      onClick={(e) => {
        // A click on the backdrop lands on the dialog element itself
        if (e.target === e.currentTarget && !submitting) onClose();
      }}
    >
      <form onSubmit={submit} className="flex flex-col gap-5 p-6" noValidate>
        <div className="flex items-start justify-between gap-3">
          <div>
            <h2 id="crawl-title" className="text-lg font-semibold tracking-tight">Begin crawl</h2>
            <p id="crawl-description" className="mt-1 text-sm text-[var(--color-text-secondary)]">
              Crawl a page and the links it contains, then add what it finds as a source.
            </p>
          </div>
          <button type="button" className="icon-btn shrink-0" aria-label="Close" disabled={submitting} onClick={onClose}>
            <X size={14} aria-hidden="true" />
          </button>
        </div>

        <label className="flex flex-col gap-1.5 text-sm font-medium">
          <span>
            Link{' '}
            <span aria-hidden="true" className="text-[var(--color-destructive-text)]">
              *
            </span>
          </span>
          <input
            type="url"
            className={linkInvalid ? 'field field-invalid' : 'field'}
            placeholder="https://example.edu/docs"
            required
            aria-required="true"
            aria-invalid={linkInvalid}
            autoFocus
            value={url}
            onChange={(e) => {
              setUrl(e.target.value);
              setLinkInvalid(false);
            }}
          />
        </label>

        <label className="flex flex-col gap-1.5 text-sm font-medium">
          <span>
            Depth <span className="font-normal text-[var(--color-text-secondary)]">(optional)</span>
          </span>
          <input
            type="number"
            className={depthInvalid ? 'field field-invalid w-28 tabular-nums' : 'field w-28 tabular-nums'}
            min={0}
            max={MAX_CRAWL_DEPTH}
            step={1}
            placeholder="1"
            aria-invalid={depthInvalid}
            value={depth}
            onChange={(e) => {
              setDepth(e.target.value);
              setDepthInvalid(false);
            }}
          />
          <span className="text-xs font-normal text-[var(--color-text-secondary)]">
            How many links deep to follow, up to {MAX_CRAWL_DEPTH}. Defaults to 1.
          </span>
        </label>

        {error && (
          <p role="alert" className="text-sm font-medium text-[var(--color-destructive-text)]">
            {error}
          </p>
        )}

        <div className="flex justify-end gap-2">
          <button type="button" className="btn-secondary" disabled={submitting} onClick={onClose}>
            Cancel
          </button>
          <button type="submit" className="btn-primary" disabled={submitting}>
            {submitting && <Loader2 size={14} className="spin" aria-hidden="true" />}
            {submitting ? 'Starting…' : 'Start crawl'}
          </button>
        </div>
      </form>
    </dialog>
  );
}

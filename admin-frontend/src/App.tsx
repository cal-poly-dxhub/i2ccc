import { Loader2, Play } from 'lucide-react';
import { useEffect, useState, type ReactNode } from 'react';
import Navbar from './components/Navbar';
import SourcesTable from './components/SourcesTable';
import { useAuth } from './hooks/useAuth';
import { useSources } from './hooks/useSources';
import type { IngestProgress } from './services/api';

const NOTICE_COLOR = {
  success: 'text-[var(--color-success)]',
  error: 'text-[var(--color-error)]',
};

/** " 3/12" or " 3/12 · 1 failed": done counts failed documents too, since they are finished.
 * Both numbers are capped at the total, so a double-counted increment can't show more than 100%. */
function progressLabel(progress: IngestProgress | null) {
  if (!progress || progress.total === null) return '';
  const failed = Math.min(progress.failed, progress.total);
  const done = Math.min(progress.completed + progress.failed, progress.total);
  return ` ${done}/${progress.total}${failed > 0 ? ` · ${failed} failed` : ''}`;
}

export default function App() {
  const { isAuthenticated, isLoading, authError, user, logout } = useAuth();
  const {
    sources,
    loaded,
    notice,
    ingestRunning,
    progress,
    page,
    pageSize,
    changePageSize,
    hasNextPage,
    goToPage,
    ingestAll,
  } = useSources(isAuthenticated);
  const [theme, setTheme] = useState<'light' | 'dark'>(() =>
    localStorage.getItem('i2-theme') === 'dark' ? 'dark' : 'light',
  );

  useEffect(() => {
    document.documentElement.classList.toggle('dark', theme === 'dark');
    localStorage.setItem('i2-theme', theme);
  }, [theme]);

  if (isLoading) {
    return <Message>Authenticating...</Message>;
  }

  if (!isAuthenticated) {
    return authError ? (
      <Message>
        <p>Authentication failed: {authError}</p>
        <button type="button" className="btn-primary mt-4" onClick={() => window.location.reload()}>
          Try again
        </button>
      </Message>
    ) : null;
  }

  return (
    <div className="min-h-screen">
      <Navbar
        theme={theme}
        onToggleTheme={() => setTheme((t) => (t === 'dark' ? 'light' : 'dark'))}
        userEmail={user?.email}
        onLogout={logout}
      />
      <main className="mx-auto flex max-w-6xl flex-col gap-6 px-6 py-8">
        <div className="flex items-center justify-between">
          <h1 className="text-2xl font-semibold tracking-tight">Sources</h1>
          <button
            type="button"
            className="btn-primary"
            disabled={ingestRunning !== false}
            onClick={ingestAll}
          >
            {ingestRunning === false ? (
              <Play size={14} aria-hidden="true" />
            ) : (
              <Loader2 size={14} className="spin" aria-hidden="true" />
            )}
            {ingestRunning === null
              ? 'Checking…'
              : ingestRunning
                ? `Documents ingesting…${progressLabel(progress)}`
                : 'Ingest new documents'}
          </button>
        </div>
        {notice && (
          <p role="alert" className={`text-sm font-medium ${NOTICE_COLOR[notice.tone]}`}>
            {notice.text}
          </p>
        )}
        {loaded && (
          <SourcesTable
            sources={sources}
            page={page}
            pageSize={pageSize}
            onPageSizeChange={changePageSize}
            hasNextPage={hasNextPage}
            onPageChange={goToPage}
          />
        )}
      </main>
    </div>
  );
}

function Message({ children }: { children: ReactNode }) {
  return (
    <div className="flex h-screen flex-col items-center justify-center text-sm text-[var(--color-text-secondary)]">
      {children}
    </div>
  );
}

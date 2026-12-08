import { useEffect, useRef, useState, type ReactNode } from 'react';
import ActionMenu from './components/ActionMenu';
import CrawlModal from './components/CrawlModal';
import Navbar from './components/Navbar';
import SourcesTable from './components/SourcesTable';
import Toast from './components/Toast';
import { useAuth } from './hooks/useAuth';
import { useSources } from './hooks/useSources';

// How long a theme switch fades colors (the 0.3s in index.css's .theme-transition), plus a margin
const THEME_TRANSITION_MS = 350;

export default function App() {
  const { isAuthenticated, isLoading, authError, user, logout } = useAuth();
  const {
    sources,
    loaded,
    notice,
    dismissNotice,
    ingestRunning,
    progress,
    page,
    pageSize,
    changePageSize,
    hasNextPage,
    goToPage,
    ingestAll,
    startCrawl,
    retry,
    prepareDelete,
    pendingDeletions,
    deletionCheckFailed,
    childLoad,
    loadMoreChildren,
  } = useSources(isAuthenticated);
  const [crawlOpen, setCrawlOpen] = useState(false);
  const [theme, setTheme] = useState<'light' | 'dark'>(() =>
    localStorage.getItem('i2-theme') === 'dark' ? 'dark' : 'light',
  );

  // The theme last applied: null until the first, which the page loads with and gets at once
  const appliedTheme = useRef<'light' | 'dark' | null>(null);
  useEffect(() => {
    const root = document.documentElement;
    // Fade everything together on a switch. Comparing with the last theme (not "first run")
    // keeps StrictMode's repeated effect in development from fading the page on load
    const animate =
      appliedTheme.current !== null &&
      appliedTheme.current !== theme &&
      !window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    appliedTheme.current = theme;
    if (animate) root.classList.add('theme-transition');
    root.classList.toggle('dark', theme === 'dark');
    localStorage.setItem('i2-theme', theme);
    if (!animate) return;
    const id = window.setTimeout(() => root.classList.remove('theme-transition'), THEME_TRANSITION_MS);
    return () => {
      window.clearTimeout(id);
      root.classList.remove('theme-transition');
    };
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
          <div>
            <h1 className="text-2xl font-semibold tracking-tight">Sources</h1>
            <div role="status" className="text-xs text-[var(--color-text-secondary)]">
              {pendingDeletions > 0 && (deletionCheckFailed ? 'Could not check deletion status. Retrying…' :
                pendingDeletions === 1 ? '1 deletion pending' : `${pendingDeletions} deletions pending`)}
            </div>
          </div>
          <ActionMenu
            ingestRunning={ingestRunning}
            progress={progress}
            onIngest={ingestAll}
            onCrawl={() => setCrawlOpen(true)}
          />
        </div>
        {loaded && (
          <SourcesTable
            sources={sources}
            page={page}
            pageSize={pageSize}
            onPageSizeChange={changePageSize}
            hasNextPage={hasNextPage}
            onPageChange={goToPage}
            onRetry={retry}
            prepareDelete={prepareDelete}
            childLoad={childLoad}
            onLoadMoreChildren={loadMoreChildren}
          />
        )}
      </main>
      <Toast notice={notice} onDismiss={dismissNotice} />
      <CrawlModal
        open={crawlOpen}
        onClose={() => setCrawlOpen(false)}
        onSubmit={async (url, depth) => {
          await startCrawl(url, depth);
          setCrawlOpen(false);
        }}
      />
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

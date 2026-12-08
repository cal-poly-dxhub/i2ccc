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
  const [selectMode, setSelectMode] = useState(false);
  const actionTriggerRef = useRef<HTMLButtonElement>(null);
  const wasSelectMode = useRef(false);
  const [theme, setTheme] = useState<'light' | 'dark'>(() =>
    localStorage.getItem('i2-theme') === 'dark' ? 'dark' : 'light',
  );

  useEffect(() => {
    if (selectMode && loaded && sources.length === 0 && page === 0) {
      setSelectMode(false);
    }
  }, [selectMode, loaded, sources.length, page]);

  useEffect(() => {
    if (wasSelectMode.current && !selectMode) {
      actionTriggerRef.current?.focus();
    }
    wasSelectMode.current = selectMode;
  }, [selectMode]);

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
      <main className="mx-auto flex max-w-6xl flex-col gap-6 px-4 py-6 sm:px-6 sm:py-8">
        <div className="flex min-h-[2.375rem] flex-wrap items-center justify-between gap-3">
          <div>
            <h1 className="text-2xl font-semibold tracking-tight">Sources</h1>
            <div role="status" className="text-xs tabular-nums text-[var(--color-text-secondary)]">
              {pendingDeletions > 0 && (deletionCheckFailed ? 'Could not check deletion status. Retrying…' :
                pendingDeletions === 1 ? '1 deletion pending' : `${pendingDeletions} deletions pending`)}
            </div>
          </div>
          {!selectMode && (
            <ActionMenu
              ingestRunning={ingestRunning}
              progress={progress}
              onIngest={ingestAll}
              onCrawl={() => setCrawlOpen(true)}
              onSelectDelete={() => setSelectMode(true)}
              canSelectDelete={loaded && sources.length > 0}
              triggerRef={actionTriggerRef}
            />
          )}
        </div>
        {loaded ? (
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
            selectMode={selectMode}
            onExitSelectMode={() => setSelectMode(false)}
          />
        ) : (
          <SourcesSkeleton />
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

function SourcesSkeleton() {
  return (
    <div className="card overflow-x-auto" role="status" aria-busy="true" aria-label="Loading sources">
      <table className="w-full min-w-[48rem] table-fixed border-collapse text-sm">
        <thead>
          <tr className="border-b border-[var(--color-border)] text-left text-[0.7rem] uppercase tracking-wider text-[var(--color-text-muted)]">
            <th scope="col" className="px-5 py-3 font-semibold">Source</th>
            <th scope="col" className="w-[7.5rem] px-5 py-3 font-semibold">Type</th>
            <th scope="col" className="w-[7.5rem] px-5 py-3 font-semibold">Added</th>
            <th scope="col" className="w-[15rem] px-5 py-3 font-semibold">Status</th>
          </tr>
        </thead>
        <tbody>
          {[72, 58, 66, 52, 62].map((titleWidth, i) => (
            <tr key={i} className="border-b border-[var(--color-border-soft)] last:border-b-0">
              <td className="px-5 py-3.5">
                <div className="flex items-start gap-1.5">
                  <span className="row-toggle-spacer" aria-hidden="true" />
                  <div className="flex-1 space-y-2">
                    <div className="skeleton-bar h-3.5" style={{ width: `${titleWidth}%` }} />
                    <div className="skeleton-bar h-3 w-3/4" />
                  </div>
                </div>
              </td>
              <td className="px-5 py-3.5"><div className="skeleton-bar h-3.5 w-14" /></td>
              <td className="px-5 py-3.5"><div className="skeleton-bar h-3.5 w-16" /></td>
              <td className="py-3.5 pl-5 pr-3"><div className="skeleton-bar h-6 w-28 rounded-full" /></td>
            </tr>
          ))}
        </tbody>
      </table>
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

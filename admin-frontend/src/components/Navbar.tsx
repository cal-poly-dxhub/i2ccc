import internet2Black from '../assets/internet2-black.png';
import internet2White from '../assets/internet2-white.png';

interface NavbarProps {
  theme: 'light' | 'dark';
  onToggleTheme: () => void;
  userEmail?: string;
  onLogout: () => void;
}

export default function Navbar({ theme, onToggleTheme, userEmail, onLogout }: NavbarProps) {
  return (
    <header className="navbar-glass flex items-center justify-between gap-3 px-4 py-3 text-[var(--color-text-primary)] sm:px-6">
      <div className="flex min-w-0 items-center gap-3 sm:gap-4">
        <img src={internet2Black} alt="Internet2" className="h-8 w-24 shrink-0 object-contain object-left dark:hidden sm:h-10 sm:w-32" />
        <img src={internet2White} alt="Internet2" className="hidden h-8 w-24 shrink-0 object-contain object-left dark:block sm:h-10 sm:w-32" />
        <span className="truncate text-sm font-semibold tracking-tight text-[var(--color-text-secondary)]">CAI Content Admin</span>
      </div>
      <nav aria-label="Account and appearance" className="flex shrink-0 items-center">
        {userEmail && (
          <span className="hidden max-w-[14rem] truncate px-2.5 text-[0.8125rem] text-[var(--color-text-secondary)] md:inline" title={userEmail}>
            {userEmail}
          </span>
        )}
        <button type="button" className="nav-btn" aria-pressed={theme === 'dark'} onClick={onToggleTheme}>
          {theme === 'dark' ? 'Light mode' : 'Dark mode'}
        </button>
        <span aria-hidden="true" className="px-1 text-[0.8125rem] text-[var(--color-text-secondary)] opacity-40">·</span>
        <button type="button" className="nav-btn" onClick={onLogout}>Sign out</button>
      </nav>
    </header>
  );
}

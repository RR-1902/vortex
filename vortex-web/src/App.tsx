import { useEffect } from 'react';
import { Link, Navigate, NavLink, Route, Routes, useLocation } from 'react-router-dom';
import { useTheme } from './lib/hooks';
import { LESSONS } from './lessons';
import { Benchmarks } from './pages/Benchmarks';
import { Decisions } from './pages/Decisions';
import { Home } from './pages/Home';
import { Learn } from './pages/Learn';
import { Live } from './pages/Live';
import { Playground } from './pages/Playground';

const NAV = [
  { to: '/learn', label: 'Learn' },
  { to: '/playground', label: 'Playground' },
  { to: '/live', label: 'Live' },
  { to: '/benchmarks', label: 'Benchmarks' },
  { to: '/decisions', label: 'Decisions' },
];

export function App() {
  const [theme, toggleTheme] = useTheme();
  const { pathname } = useLocation();
  useEffect(() => { window.scrollTo(0, 0); }, [pathname]);
  return (
    <>
      <a className="skip" href="#main" onClick={(e) => { e.preventDefault(); document.getElementById('main')?.focus(); }}>Skip to content</a>
      <header className="site-head">
        <div className="site-head__in">
          <Link to="/" className="wordmark" aria-label="Vortex home">
            <svg viewBox="0 0 32 32" aria-hidden="true"><rect width="32" height="32" rx="7" fill="var(--accent)" /><path d="M7 9l9 15 9-15" fill="none" stroke="var(--accent-ink)" strokeWidth="3.5" strokeLinecap="round" strokeLinejoin="round" /></svg>
            Vortex
          </Link>
          <nav className="nav" aria-label="Main">
            {NAV.map((x) => <NavLink key={x.to} to={x.to}>{x.label}</NavLink>)}
          </nav>
          <button type="button" className="theme-btn" onClick={toggleTheme} aria-label={`Switch to ${theme === 'dark' ? 'light' : 'dark'} theme`} title={`Switch to ${theme === 'dark' ? 'light' : 'dark'} theme`}>
            {theme === 'dark'
              ? <svg viewBox="0 0 20 20" aria-hidden="true"><circle cx="10" cy="10" r="4" fill="currentColor" /><g stroke="currentColor" strokeWidth="1.6" strokeLinecap="round"><path d="M10 1.5v2.2M10 16.3v2.2M1.5 10h2.2M16.3 10h2.2M4 4l1.5 1.5M14.5 14.5L16 16M4 16l1.5-1.5M14.5 5.5L16 4" /></g></svg>
              : <svg viewBox="0 0 20 20" aria-hidden="true"><path d="M16.5 12.2A7 7 0 017.8 3.5a7 7 0 108.7 8.7z" fill="currentColor" /></svg>}
          </button>
        </div>
      </header>
      <main id="main" tabIndex={-1} style={{ outline: 'none' }}>
        <Routes>
          <Route path="/" element={<Home />} />
          <Route path="/learn" element={<Navigate to={`/learn/${LESSONS[0].slug}`} replace />} />
          <Route path="/learn/:slug" element={<Learn />} />
          <Route path="/playground" element={<Playground />} />
          <Route path="/live" element={<Live />} />
          <Route path="/benchmarks" element={<Benchmarks />} />
          <Route path="/decisions" element={<Decisions />} />
          <Route path="/decisions/:slug" element={<Decisions />} />
          <Route path="*" element={<div className="stack"><h2>Nothing at this address</h2><p><Link to="/">Go to the start page</Link></p></div>} />
        </Routes>
      </main>
      <footer className="site-foot">
        <div className="site-foot__in">
          <span>Vortex is open source under the MIT licence.</span>
          <a href="https://github.com/RR-1902/vortex">Source on GitHub</a>
        </div>
      </footer>
    </>
  );
}

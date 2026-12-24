import { lazy, Suspense, useEffect, useRef } from 'react';
import { Link, Navigate, NavLink, Route, Routes, useLocation } from 'react-router-dom';
import { useTheme } from './lib/hooks';
import { LESSONS } from './lessons/list';
import { Home } from './pages/Home';

// Every page but Home is its own chunk.
const Learn = lazy(() => import('./pages/Learn').then((m) => ({ default: m.Learn })));
const Playground = lazy(() => import('./pages/Playground').then((m) => ({ default: m.Playground })));
const Live = lazy(() => import('./pages/Live').then((m) => ({ default: m.Live })));
const Benchmarks = lazy(() => import('./pages/Benchmarks').then((m) => ({ default: m.Benchmarks })));
const Decisions = lazy(() => import('./pages/Decisions').then((m) => ({ default: m.Decisions })));

const NAV = [
  { to: '/learn', label: 'Learn' },
  { to: '/playground', label: 'Playground' },
  { to: '/live', label: 'Live' },
  { to: '/benchmarks', label: 'Benchmarks' },
  { to: '/decisions', label: 'Decisions' },
];

/** Shown while a page's chunk is on its way: the page's shape, not a spinner. */
function PageSkeleton() {
  return (
    <div className="wrap stack-lg" aria-busy="true">
      <p className="sr-only" role="status">Loading the page…</p>
      <div className="stack">
        <div className="skel skel--title" />
        <div className="skel skel--line" style={{ width: 'min(40rem, 90%)' }} />
        <div className="skel skel--line" style={{ width: 'min(32rem, 70%)' }} />
      </div>
      <div className="skel skel--block" />
    </div>
  );
}

/**
 * One listener for the pointer light on panels: it writes two custom properties on the panel under the
 * pointer, at most once per frame. Fine pointers only; nothing happens with reduced motion.
 */
function usePointerLight() {
  useEffect(() => {
    if (!window.matchMedia('(hover: hover) and (pointer: fine)').matches) return;
    if (window.matchMedia('(prefers-reduced-motion: reduce)').matches) return;
    let raf = 0;
    let ev: PointerEvent | null = null;
    const flush = () => {
      raf = 0;
      const el = (ev?.target as Element | null)?.closest?.<HTMLElement>('.panel');
      if (!el || !ev) return;
      const r = el.getBoundingClientRect();
      el.style.setProperty('--mx', `${ev.clientX - r.left}px`);
      el.style.setProperty('--my', `${ev.clientY - r.top}px`);
    };
    const move = (e: PointerEvent) => { ev = e; if (!raf) raf = requestAnimationFrame(flush); };
    document.addEventListener('pointermove', move, { passive: true });
    return () => { document.removeEventListener('pointermove', move); cancelAnimationFrame(raf); };
  }, []);
}

export function App() {
  const [theme, toggleTheme] = useTheme();
  const { pathname } = useLocation();
  const main = useRef<HTMLElement>(null);
  const shown = useRef(pathname);
  usePointerLight();
  useEffect(() => {
    if (shown.current === pathname) return; // first paint (and a strict-mode re-run): leave focus alone
    shown.current = pathname;
    window.scrollTo(0, 0);
    // After a navigation, keyboard and screen-reader users start at the new page, not at the old link.
    main.current?.focus({ preventScroll: true });
  }, [pathname]);
  const home = pathname === '/';
  const section = pathname.split('/')[1] ?? '';
  return (
    <>
      <a className="skip" href="#main" onClick={(e) => { e.preventDefault(); main.current?.focus(); }}>Skip to content</a>
      <header className={`site-head${home ? ' site-head--over' : ''}`}>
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
      <main id="main" ref={main} tabIndex={-1} className={home ? 'main--bleed' : undefined}>
        <div className="route" key={section}>
          <Suspense fallback={<PageSkeleton />}>
            <Routes>
              <Route path="/" element={<Home />} />
              <Route path="/learn" element={<Navigate to={`/learn/${LESSONS[0].slug}`} replace />} />
              <Route path="/learn/:slug" element={<Learn />} />
              <Route path="/playground" element={<Playground />} />
              <Route path="/live" element={<Live />} />
              <Route path="/benchmarks" element={<Benchmarks />} />
              <Route path="/decisions" element={<Decisions />} />
              <Route path="/decisions/:slug" element={<Decisions />} />
              <Route path="*" element={<div className="wrap stack"><h1>Nothing at this address</h1><p><Link to="/">Go to the start page</Link></p></div>} />
            </Routes>
          </Suspense>
        </div>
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

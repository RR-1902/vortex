import { useCallback, useEffect, useRef, useState, useSyncExternalStore } from 'react';
import type React from 'react';

export function useMediaQuery(query: string): boolean {
  const subscribe = useCallback((cb: () => void) => {
    const m = window.matchMedia(query);
    m.addEventListener('change', cb);
    return () => m.removeEventListener('change', cb);
  }, [query]);
  return useSyncExternalStore(subscribe, () => window.matchMedia(query).matches, () => false);
}

export const useReducedMotion = () => useMediaQuery('(prefers-reduced-motion: reduce)');

/**
 * Holds a mutable simulator object. `touch()` re-renders after you mutate it; `reset()` builds a new one.
 */
export function useSim<T>(factory: () => T): { sim: T; touch: () => void; reset: () => T; version: number } {
  const ref = useRef<T | null>(null);
  if (ref.current == null) ref.current = factory();
  const [version, setV] = useState(0);
  const touch = useCallback(() => setV((v) => v + 1), []);
  const reset = useCallback(() => {
    ref.current = factory();
    setV((v) => v + 1);
    return ref.current;
    // factory is expected to be stable in what it builds
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);
  return { sim: ref.current, touch, reset, version };
}

export function useInterval(fn: () => void, ms: number | null): void {
  const saved = useRef(fn);
  saved.current = fn;
  useEffect(() => {
    if (ms == null) return;
    const id = window.setInterval(() => saved.current(), ms);
    return () => window.clearInterval(id);
  }, [ms]);
}

export type Theme = 'light' | 'dark';
export function useTheme(): [Theme, () => void] {
  // Dark is the designed default; light is a stored choice.
  const [theme, setTheme] = useState<Theme>(() => (document.documentElement.dataset.theme === 'light' ? 'light' : 'dark'));
  const toggle = useCallback(() => {
    const next: Theme = theme === 'dark' ? 'light' : 'dark';
    document.documentElement.dataset.theme = next;
    try { localStorage.setItem('vortex-theme', next); } catch { /* private mode */ }
    setTheme(next);
  }, [theme]);
  return [theme, toggle];
}

/** True once the element has entered the viewport (and stays true). */
export function useSeen<T extends Element>(rootMargin = '0px 0px -12% 0px'): [React.RefObject<T>, boolean] {
  const ref = useRef<T>(null);
  const [seen, setSeen] = useState(false);
  useEffect(() => {
    const el = ref.current;
    if (!el || seen) return;
    if (!('IntersectionObserver' in window)) { setSeen(true); return; }
    const io = new IntersectionObserver((entries) => {
      if (entries.some((e) => e.isIntersecting)) { setSeen(true); io.disconnect(); }
    }, { rootMargin, threshold: 0.15 });
    io.observe(el);
    return () => io.disconnect();
  }, [seen, rootMargin]);
  return [ref, seen];
}

/** Sets the document title for the current page. */
export function useTitle(title: string): void {
  useEffect(() => {
    document.title = title ? `${title} · Vortex` : 'Vortex: how an exchange backend works';
  }, [title]);
}

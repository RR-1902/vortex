import { useCallback, useEffect, useRef, useState, useSyncExternalStore } from 'react';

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
export function useSim<T>(factory: () => T): { sim: T; touch: () => void; reset: () => T } {
  const ref = useRef<T | null>(null);
  if (ref.current == null) ref.current = factory();
  const [, setV] = useState(0);
  const touch = useCallback(() => setV((v) => v + 1), []);
  const reset = useCallback(() => {
    ref.current = factory();
    setV((v) => v + 1);
    return ref.current;
    // factory is expected to be stable in what it builds
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);
  return { sim: ref.current, touch, reset };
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
  const systemDark = useMediaQuery('(prefers-color-scheme: dark)');
  const [chosen, setChosen] = useState<Theme | null>(() => {
    const t = document.documentElement.dataset.theme;
    return t === 'light' || t === 'dark' ? t : null;
  });
  const theme: Theme = chosen ?? (systemDark ? 'dark' : 'light');
  const toggle = useCallback(() => {
    const next: Theme = theme === 'dark' ? 'light' : 'dark';
    document.documentElement.dataset.theme = next;
    try { localStorage.setItem('vortex-theme', next); } catch { /* private mode */ }
    setChosen(next);
  }, [theme]);
  return [theme, toggle];
}

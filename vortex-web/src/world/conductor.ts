// Native scroll -> fractional chapter progress. Pure functions, no DOM, no three.js.
// The page scrolls natively; nothing here ever writes a scroll position.

export const clamp = (v: number, lo: number, hi: number): number => Math.min(hi, Math.max(lo, v));
export const lerp = (a: number, b: number, t: number): number => a + (b - a) * t;
export const smoothstep = (a: number, b: number, v: number): number => {
  const t = clamp((v - a) / (b - a || 1), 0, 1);
  return t * t * (3 - 2 * t);
};

/** Frame-rate independent exponential approach. */
export function damp(current: number, target: number, lambda: number, dt: number): number {
  return current + (target - current) * (1 - Math.exp(-lambda * dt));
}

export interface SectionBox { top: number; height: number }

/**
 * One scroll position per chapter: the scrollY at which that section is centred in the viewport.
 * The first chapter is anchored to the top of the story and the anchors are forced to increase.
 */
export function anchorsFor(sections: readonly SectionBox[], viewport: number, maxScroll: number): number[] {
  const out = sections.map((s, i) => (i === 0 ? s.top : clamp(s.top + s.height / 2 - viewport / 2, 0, maxScroll)));
  for (let i = 1; i < out.length; i++) out[i] = Math.max(out[i], out[i - 1] + 1);
  return out;
}

/** scrollY -> 0 .. n-1, linear between neighbouring anchors. The same y always gives the same answer. */
export function progressAt(y: number, anchors: readonly number[]): number {
  const n = anchors.length;
  if (n === 0 || y <= anchors[0]) return 0;
  for (let i = 0; i < n - 1; i++) {
    if (y <= anchors[i + 1]) return i + (y - anchors[i]) / (anchors[i + 1] - anchors[i]);
  }
  return n - 1;
}

export interface Segment { index: number; next: number; t: number }

export function segment(progress: number, count: number): Segment {
  const last = Math.max(0, count - 1);
  const p = clamp(progress, 0, last);
  const index = Math.min(last, Math.floor(p));
  const next = Math.min(last, index + 1);
  return { index, next, t: next === index ? 0 : p - index };
}

/** The chapter a reader is "in": the nearest anchor, used for navigation state and announcements. */
export const activeChapter = (progress: number, count: number): number => clamp(Math.round(progress), 0, count - 1);

/** Piecewise-linear lookup: `stops` are [progress, value] pairs sorted by progress. */
export function track(stops: ReadonlyArray<readonly [number, number]>, p: number): number {
  if (p <= stops[0][0]) return stops[0][1];
  for (let i = 0; i < stops.length - 1; i++) {
    const [p0, v0] = stops[i];
    const [p1, v1] = stops[i + 1];
    if (p <= p1) return lerp(v0, v1, (p - p0) / (p1 - p0 || 1));
  }
  return stops[stops.length - 1][1];
}

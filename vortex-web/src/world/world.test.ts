import { describe, expect, it } from 'vitest';
import type { LevelView } from '../sim/types';
import { BLOCK_HEIGHT, laneY, laneZ, layoutBook } from './bookLayout';
import { CHAPTERS, ORDER_TRACK } from './chapters';
import { activeChapter, anchorsFor, damp, progressAt, segment, smoothstep, track } from './conductor';
import { LEVELS, QualityGovernor } from './quality';

describe('scroll conductor', () => {
  const sections = [{ top: 0, height: 1000 }, { top: 1000, height: 1000 }, { top: 2000, height: 2000 }, { top: 4000, height: 1000 }];
  const anchors = anchorsFor(sections, 800, 4200);

  it('anchors each chapter where its section is centred, starting at the top', () => {
    expect(anchors).toEqual([0, 1100, 2600, 4100]);
  });
  it('keeps anchors strictly increasing even for degenerate sections', () => {
    const a = anchorsFor([{ top: 0, height: 10 }, { top: 0, height: 10 }, { top: 0, height: 10 }], 800, 0);
    expect(a[1]).toBeGreaterThan(a[0]);
    expect(a[2]).toBeGreaterThan(a[1]);
  });
  it('maps scroll to fractional chapter progress, the same in both directions', () => {
    expect(progressAt(0, anchors)).toBe(0);
    expect(progressAt(550, anchors)).toBeCloseTo(0.5);
    expect(progressAt(1100, anchors)).toBe(1);
    expect(progressAt(1850, anchors)).toBeCloseTo(1.5);
    expect(progressAt(99999, anchors)).toBe(3);
    expect(progressAt(-50, anchors)).toBe(0);
    const forward = [0, 300, 900, 2000, 3500, 4100].map((y) => progressAt(y, anchors));
    const backward = [4100, 3500, 2000, 900, 300, 0].map((y) => progressAt(y, anchors)).reverse();
    expect(forward).toEqual(backward);
    for (let i = 1; i < forward.length; i++) expect(forward[i]).toBeGreaterThanOrEqual(forward[i - 1]);
  });
  it('splits progress into a segment and clamps at the ends', () => {
    expect(segment(1.25, 4)).toEqual({ index: 1, next: 2, t: 0.25 });
    expect(segment(3, 4)).toEqual({ index: 3, next: 3, t: 0 });
    expect(segment(-1, 4)).toEqual({ index: 0, next: 1, t: 0 });
    expect(segment(9, 4)).toEqual({ index: 3, next: 3, t: 0 });
  });
  it('names the nearest chapter as the active one', () => {
    expect(activeChapter(0.49, 4)).toBe(0);
    expect(activeChapter(0.5, 4)).toBe(1);
    expect(activeChapter(7, 4)).toBe(3);
  });
  it('damps towards the target without overshooting, independent of frame rate', () => {
    let a = 0;
    for (let i = 0; i < 60; i++) a = damp(a, 1, 5, 1 / 60);
    let b = 0;
    for (let i = 0; i < 30; i++) b = damp(b, 1, 5, 1 / 30);
    expect(a).toBeCloseTo(b, 6);
    expect(a).toBeGreaterThan(0.99);
    expect(a).toBeLessThan(1);
  });
  it('interpolates tracks and smoothsteps', () => {
    const t = [[0, 0], [1, 10], [3, 30]] as const;
    expect(track(t, -1)).toBe(0);
    expect(track(t, 0.5)).toBe(5);
    expect(track(t, 2)).toBe(20);
    expect(track(t, 9)).toBe(30);
    expect(smoothstep(0, 1, 0.5)).toBe(0.5);
    expect(smoothstep(2, 4, 1)).toBe(0);
    expect(smoothstep(2, 4, 5)).toBe(1);
  });
});

describe('scene ledger', () => {
  it('has unique chapter ids, positive weights and a camera that travels down the pipeline', () => {
    expect(new Set(CHAPTERS.map((c) => c.id)).size).toBe(CHAPTERS.length);
    for (const c of CHAPTERS) {
      expect(c.weight).toBeGreaterThan(0);
      expect(c.title.length).toBeGreaterThan(0);
      expect(c.body.length).toBeGreaterThan(0);
    }
    // every stage chapter looks further along the X axis than the one before; the last is the pull-back
    const targets = CHAPTERS.slice(0, -1).map((c) => c.camera.target[0]);
    for (let i = 1; i < targets.length; i++) expect(targets[i]).toBeGreaterThan(targets[i - 1]);
  });
  it('moves the followed order forward only', () => {
    for (let i = 1; i < ORDER_TRACK.length; i++) {
      expect(ORDER_TRACK[i][0]).toBeGreaterThan(ORDER_TRACK[i - 1][0]);
      expect(ORDER_TRACK[i][1]).toBeGreaterThan(ORDER_TRACK[i - 1][1]);
    }
  });
});

describe('quality governor', () => {
  const feed = (g: QualityGovernor, ms: number, frames: number) => { for (let i = 0; i < frames; i++) g.sample(ms); };

  it('stays at the best level while frames are on budget', () => {
    const g = new QualityGovernor();
    feed(g, 16.7, 2000);
    expect(g.level).toBe(0);
  });
  it('steps down one level per slow window until frames fit, and stops at the lowest', () => {
    const g = new QualityGovernor({ window: 10 });
    feed(g, 40, 10);
    expect(g.level).toBe(1);
    feed(g, 40, 10);
    expect(g.level).toBe(2);
    feed(g, 40, 100);
    expect(g.level).toBe(LEVELS.length - 1);
  });
  it('never returns to a level that proved too slow', () => {
    const g = new QualityGovernor({ window: 10, upWindows: 2 });
    feed(g, 40, 10); // 0 -> 1, level 0 is now ruled out
    feed(g, 8, 500);
    expect(g.level).toBe(1);
  });
  it('steps back up after sustained fast frames, a bounded number of times', () => {
    const g = new QualityGovernor({ start: 3, window: 10, upWindows: 2, maxUps: 2 });
    feed(g, 8, 20);
    expect(g.level).toBe(2);
    feed(g, 8, 2000);
    expect(g.level).toBe(1);
  });
  it('ignores stalls such as a tab switch', () => {
    const g = new QualityGovernor({ window: 10 });
    feed(g, 5000, 50);
    expect(g.level).toBe(0);
  });
  it('orders levels from most to least expensive', () => {
    for (let i = 1; i < LEVELS.length; i++) {
      expect(LEVELS[i].dpr).toBeLessThanOrEqual(LEVELS[i - 1].dpr);
      expect(LEVELS[i].particles).toBeLessThanOrEqual(LEVELS[i - 1].particles);
    }
    expect(LEVELS[LEVELS.length - 1].bloom).toBe(false);
  });
});

describe('3D book layout', () => {
  const lvl = (price: number, orders: Array<[number, number, number]>): LevelView => ({
    price, totalQty: orders.reduce((a, o) => a + o[2], 0),
    orders: orders.map(([orderId, accountId, q]) => ({ orderId, accountId, side: 'BUY', price, originalQty: q, remainingQty: q })),
  });
  const asks = [lvl(101, [[1, 1, 5], [2, 2, 10]]), lvl(103, [[3, 3, 4]])];
  const bids = [lvl(99, [[4, 4, 6]]), lvl(98, [[5, 1, 2], [6, 2, 2]])];
  const out = layoutBook(asks, bids);

  it('places one block per resting order and one lane per level', () => {
    expect(out.blocks.map((b) => b.orderId).sort()).toEqual([1, 2, 3, 4, 5, 6]);
    expect(out.lanes).toHaveLength(4);
    expect(out.hidden).toBe(0);
  });
  it('puts asks and bids on opposite sides of the spread, best price nearest', () => {
    const z = (id: number) => out.blocks.find((b) => b.orderId === id)!.z;
    expect(z(1)).toBeGreaterThan(0);
    expect(z(4)).toBeLessThan(0);
    expect(Math.abs(z(3))).toBeGreaterThan(Math.abs(z(1)));
    expect(Math.abs(z(5))).toBeGreaterThan(Math.abs(z(4)));
    expect(laneZ('SELL', 0)).toBe(-laneZ('BUY', 0));
    expect(laneY(1)).toBeGreaterThan(laneY(0));
    expect(laneY(0)).toBeGreaterThan(BLOCK_HEIGHT / 2);
  });
  it('queues first in, first out along x without overlap, length growing with quantity', () => {
    const a = out.blocks.find((b) => b.orderId === 1)!;
    const b = out.blocks.find((x) => x.orderId === 2)!;
    expect(a.place).toBe(0);
    expect(b.place).toBe(1);
    expect(a.x - a.len / 2).toBeCloseTo(-6);
    expect(b.x - b.len / 2).toBeGreaterThan(a.x + a.len / 2);
    expect(b.len).toBeGreaterThan(a.len);
  });
  it('caps what it draws and reports the rest', () => {
    const many = lvl(100, Array.from({ length: 40 }, (_, i) => [100 + i, 1, 20] as [number, number, number]));
    const big = layoutBook([many], [], { maxRun: 12 });
    expect(big.blocks.length + big.hidden).toBe(40);
    expect(big.hidden).toBeGreaterThan(0);
    for (const blk of big.blocks) expect(blk.x + blk.len / 2).toBeLessThanOrEqual(-6 + 12 + 1e-9);
    const levels = Array.from({ length: 10 }, (_, i) => lvl(100 + i, [[i + 1, 1, 1]]));
    expect(layoutBook(levels, []).lanes).toHaveLength(6);
  });
});

describe('quality governor on a very slow device', () => {
  it('decides after about a second instead of waiting for a full frame window', () => {
    const g = new QualityGovernor({ start: 1 });
    // 100 ms frames: 45 of them would take 4.5 s; the time limit closes the window after 12
    for (let i = 0; i < 12; i++) g.sample(100);
    expect(g.level).toBe(2);
    expect(g.windows).toBe(1);
  });
});

describe('quality budgets', () => {
  it('holds a bloom level at 20 ms a frame but gives up the top level', () => {
    const top = new QualityGovernor({ start: 0, window: 10, windowMs: 1e9 });
    for (let i = 0; i < 10; i++) top.sample(23);
    expect(top.level).toBe(1);
    const mid = new QualityGovernor({ start: 1, window: 10, windowMs: 1e9, fastMs: 0 });
    for (let i = 0; i < 100; i++) mid.sample(20.5);
    expect(mid.level).toBe(1);
    for (let i = 0; i < 10; i++) mid.sample(30);
    expect(mid.level).toBe(2);
  });
});

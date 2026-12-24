import { describe, expect, it } from 'vitest';
import { AntiReplayWindow } from './antiReplay';

describe('AntiReplayWindow', () => {
  it('accepts each id once and drops the second copy', () => {
    const w = new AntiReplayWindow(8);
    expect(w.check(1001)).toBe('ACCEPT');
    expect(w.check(1001)).toBe('DUPLICATE');
    expect(w.check(1002)).toBe('ACCEPT');
    expect(w.check(1001)).toBe('DUPLICATE');
    expect(w.check(1002)).toBe('DUPLICATE');
  });

  it('accepts ids that arrive out of order inside the window', () => {
    const w = new AntiReplayWindow(8);
    expect(w.check(10)).toBe('ACCEPT');
    expect(w.check(13)).toBe('ACCEPT');
    expect(w.check(11)).toBe('ACCEPT');
    expect(w.check(12)).toBe('ACCEPT');
    expect(w.check(11)).toBe('DUPLICATE');
  });

  it('rejects ids older than the window as stale', () => {
    const w = new AntiReplayWindow(4);
    w.check(10);
    w.check(14); // window now covers 11..14
    expect(w.lowest()).toBe(11);
    expect(w.check(10)).toBe('STALE');
    expect(w.check(11)).toBe('ACCEPT');
    expect(w.check(11)).toBe('DUPLICATE');
  });

  it('a jump larger than the window clears it', () => {
    const w = new AntiReplayWindow(4);
    w.check(1); w.check(2);
    expect(w.check(100)).toBe('ACCEPT');
    expect(w.check(99)).toBe('ACCEPT');
    expect(w.check(2)).toBe('STALE');
  });

  it('peek does not record', () => {
    const w = new AntiReplayWindow(4);
    expect(w.peek(5)).toBe('ACCEPT');
    expect(w.check(5)).toBe('ACCEPT');
    expect(w.peek(5)).toBe('DUPLICATE');
  });

  it('state round-trips, so a snapshot can carry the window', () => {
    const a = new AntiReplayWindow(8);
    [3, 5, 4, 9].forEach((id) => a.check(id));
    const b = new AntiReplayWindow(8);
    b.restore(a.state());
    for (const id of [1, 2, 3, 4, 5, 6, 9, 10]) expect(b.peek(id)).toBe(a.peek(id));
  });

  it('never accepts the same id twice in a random stream', () => {
    const w = new AntiReplayWindow(16);
    const accepted = new Set<number>();
    let x = 7;
    for (let i = 0; i < 5000; i++) {
      x = (x * 1103515245 + 12345) & 0x7fffffff;
      const id = 1 + Math.floor(i / 3) + (x % 20);
      if (w.check(id) === 'ACCEPT') {
        expect(accepted.has(id)).toBe(false);
        accepted.add(id);
      }
    }
  });
});

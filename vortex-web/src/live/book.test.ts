import { describe, expect, it } from 'vitest';
import type { DiffFrame } from './api';
import { LiveBook } from './book';

const diff = (side: 'BUY' | 'SELL', price: number, qty: number, seq: number, symbol = 'BTC-USD'): DiffFrame =>
  ({ type: 'diff', symbol, side, price, qty, seq });

describe('LiveBook', () => {
  it('buffers diffs until the snapshot arrives, then applies only the newer ones', () => {
    const b = new LiveBook('BTC-USD');
    b.applyDiff(diff('BUY', 100, 5, 9)); // already in the snapshot
    b.applyDiff(diff('BUY', 101, 2, 11)); // newer
    expect(b.ready()).toBe(false);
    b.applySnapshot({ symbol: 'BTC-USD', sequence: 10, bids: [[100, 7], [99, 1]], asks: [[103, 4]] });
    expect(b.levels('BUY')).toEqual([[101, 2], [100, 7], [99, 1]]);
    expect(b.levels('SELL')).toEqual([[103, 4]]);
    expect(b.lastSeq).toBe(11);
  });

  it('qty is the new total and 0 removes the level', () => {
    const b = new LiveBook('BTC-USD');
    b.applySnapshot({ symbol: 'BTC-USD', sequence: 0, bids: [], asks: [] });
    b.applyDiff(diff('SELL', 105, 3, 1));
    b.applyDiff(diff('SELL', 104, 9, 2));
    b.applyDiff(diff('SELL', 105, 8, 3));
    expect(b.levels('SELL')).toEqual([[104, 9], [105, 8]]);
    b.applyDiff(diff('SELL', 104, 0, 4));
    expect(b.levels('SELL')).toEqual([[105, 8]]);
  });

  it('several diffs may share one sequence number', () => {
    const b = new LiveBook('BTC-USD');
    b.applySnapshot({ symbol: 'BTC-USD', sequence: 4, bids: [], asks: [[100, 5]] });
    expect(b.applyDiff(diff('SELL', 100, 0, 5))).toBe(true);
    expect(b.applyDiff(diff('BUY', 100, 2, 5))).toBe(true);
    expect(b.levels('SELL')).toEqual([]);
    expect(b.levels('BUY')).toEqual([[100, 2]]);
  });

  it('ignores other symbols and re-buffers after a reconnect', () => {
    const b = new LiveBook('BTC-USD');
    b.applySnapshot({ symbol: 'BTC-USD', sequence: 1, bids: [[10, 1]], asks: [] });
    expect(b.applyDiff(diff('BUY', 11, 1, 2, 'ETH-USD'))).toBe(false);
    b.awaitSnapshot();
    expect(b.applyDiff(diff('BUY', 12, 1, 3))).toBe(false);
    expect(b.levels('BUY')).toEqual([[10, 1]]); // stale view stays visible until the new snapshot
    b.applySnapshot({ symbol: 'BTC-USD', sequence: 2, bids: [[10, 1]], asks: [] });
    expect(b.levels('BUY')).toEqual([[12, 1], [10, 1]]);
  });
});

import { describe, expect, it } from 'vitest';
import type { DiffFrame } from './api';
import { LiveBook } from './book';

const diff = (side: 'BUY' | 'SELL', price: number, qty: number, seq: number, symbol = 'BTC-USD'): DiffFrame =>
  ({ type: 'diff', symbol, side, price, qty, seq });

describe('LiveBook', () => {
  it('buffers diffs until the snapshot arrives, then applies only the newer ones', () => {
    const b = new LiveBook('BTC-USD');
    b.applyDiff(diff('BUY', 98, 5, 9)); // an older command: already in the snapshot (which has no level 98)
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

  it('applies diffs that carry the snapshot\'s own sequence: the snapshot may hold only part of that command', () => {
    // Command 10 was a buy that took the whole 103 ask and rested its remainder at 103 on the bid side: two
    // diffs with sequence 10. The snapshot was taken between them, so it carries sequence 10 with only the first.
    const b = new LiveBook('BTC-USD');
    b.applyDiff(diff('SELL', 103, 0, 10)); // buffered: arrived before the snapshot
    b.applyDiff(diff('BUY', 103, 2, 10));
    b.applySnapshot({ symbol: 'BTC-USD', sequence: 10, bids: [[100, 7]], asks: [] });
    expect(b.levels('SELL')).toEqual([]);
    expect(b.levels('BUY')).toEqual([[103, 2], [100, 7]]);

    // The same when the rest of the command arrives after the snapshot.
    const c = new LiveBook('BTC-USD');
    c.applySnapshot({ symbol: 'BTC-USD', sequence: 10, bids: [[100, 7]], asks: [] });
    expect(c.applyDiff(diff('BUY', 103, 2, 10))).toBe(true);
    expect(c.levels('BUY')).toEqual([[103, 2], [100, 7]]);
  });

  it('re-applying a diff the snapshot already contains changes nothing', () => {
    const b = new LiveBook('BTC-USD');
    b.applySnapshot({ symbol: 'BTC-USD', sequence: 10, bids: [[100, 7]], asks: [[103, 4]] });
    b.applyDiff(diff('BUY', 100, 7, 10));
    b.applyDiff(diff('SELL', 103, 4, 10));
    expect(b.levels('BUY')).toEqual([[100, 7]]);
    expect(b.levels('SELL')).toEqual([[103, 4]]);
    expect(b.lastSeq).toBe(10);
    expect(b.applyDiff(diff('BUY', 100, 1, 9))).toBe(false); // older than the snapshot: still ignored
    expect(b.levels('BUY')).toEqual([[100, 7]]);
  });
});

// Client-side L2 book: a REST snapshot plus WebSocket diffs.
// Diffs that arrive before the snapshot are buffered; once the snapshot is in, only diffs with a
// sequence greater than the snapshot's are applied.

import type { BookSnapshot, DiffFrame } from './api';

export class LiveBook {
  private bids = new Map<number, number>();
  private asks = new Map<number, number>();
  private pending: DiffFrame[] = [];
  private snapshotSeq: number | null = null;
  lastSeq = -1;

  constructor(readonly symbol: string) {}

  /** Call when the socket (re)connects: everything known is now suspect until a new snapshot arrives. */
  awaitSnapshot(): void {
    this.snapshotSeq = null;
    this.pending = [];
  }

  applySnapshot(s: BookSnapshot): void {
    this.bids = new Map(s.bids);
    this.asks = new Map(s.asks);
    this.snapshotSeq = s.sequence;
    this.lastSeq = s.sequence;
    const buffered = this.pending;
    this.pending = [];
    for (const d of buffered) this.applyDiff(d);
  }

  /** Returns true if the visible book changed. */
  applyDiff(d: DiffFrame): boolean {
    if (d.symbol !== this.symbol) return false;
    if (this.snapshotSeq == null) {
      this.pending.push(d);
      return false;
    }
    if (d.seq <= this.snapshotSeq) return false; // already inside the snapshot
    const side = d.side === 'BUY' ? this.bids : this.asks;
    if (d.qty <= 0) side.delete(d.price);
    else side.set(d.price, d.qty);
    if (d.seq > this.lastSeq) this.lastSeq = d.seq;
    return true;
  }

  ready(): boolean { return this.snapshotSeq != null; }

  /** [price, qty], best first. */
  levels(side: 'BUY' | 'SELL', depth = 25): Array<[number, number]> {
    const rows = [...(side === 'BUY' ? this.bids : this.asks).entries()];
    rows.sort((a, b) => (side === 'BUY' ? b[0] - a[0] : a[0] - b[0]));
    return rows.slice(0, depth);
  }
}

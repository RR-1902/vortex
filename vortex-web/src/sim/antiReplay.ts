// Anti-replay window over order ids, the same idea as IPsec's sequence-number window (RFC 4303 §3.4.3).
//
// The gateway hands out order ids from one increasing counter, so the engine can remember "which of the
// most recent ids have I already seen" in a fixed-size bitmap that slides forward as ids grow:
//   - id above the top of the window  -> new: slide the window up to it and accept
//   - id inside the window, bit clear -> new (arrived slightly out of order): set the bit and accept
//   - id inside the window, bit set   -> a second copy: drop it
//   - id below the window             -> too old to tell: reject as stale
// Because of this, publishing the same order command twice is always safe, even when the first copy
// has already filled and left the book.

export type ReplayVerdict = 'ACCEPT' | 'DUPLICATE' | 'STALE';

export interface AntiReplayState {
  size: number;
  top: number;
  /** seen[i] is the bit for id (top - i). */
  seen: boolean[];
}

export class AntiReplayWindow {
  private top = 0;
  private seen: boolean[];

  constructor(readonly size: number = 64) {
    if (size <= 0) throw new Error('window size must be positive');
    this.seen = new Array<boolean>(size).fill(false);
  }

  /** Classifies an id without changing the window. */
  peek(id: number): ReplayVerdict {
    if (id > this.top) return 'ACCEPT';
    const back = this.top - id;
    if (back >= this.size) return 'STALE';
    return this.seen[back] ? 'DUPLICATE' : 'ACCEPT';
  }

  /** Classifies an id and, if it is new, records it. */
  check(id: number): ReplayVerdict {
    const verdict = this.peek(id);
    if (verdict !== 'ACCEPT') return verdict;
    if (id > this.top) {
      const shift = id - this.top;
      if (shift >= this.size) {
        this.seen.fill(false);
      } else {
        for (let i = this.size - 1; i >= shift; i--) this.seen[i] = this.seen[i - shift];
        for (let i = 0; i < shift; i++) this.seen[i] = false;
      }
      this.top = id;
      this.seen[0] = true;
    } else {
      this.seen[this.top - id] = true;
    }
    return 'ACCEPT';
  }

  highest(): number { return this.top; }
  /** Lowest id the window can still judge. */
  lowest(): number { return this.top - this.size + 1; }

  state(): AntiReplayState {
    return { size: this.size, top: this.top, seen: [...this.seen] };
  }

  restore(s: AntiReplayState): void {
    if (s.size !== this.size) throw new Error('window size mismatch');
    this.top = s.top;
    this.seen = [...s.seen];
  }
}

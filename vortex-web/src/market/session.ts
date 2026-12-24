// One market, running in the browser on the simulator in src/sim. It records what the book looked like after
// every record of the order log, so the map can be drawn, and it can kill and restart the matching engine.

import { bookFingerprint, Exchange } from '../sim/exchange';
import { mulberry32, pick, randInt } from '../sim/rng';
import type { Side } from '../sim/types';

/** The account of the person at the screen. */
export const YOU = 1;
const OTHERS = [2, 3, 4, 5, 6] as const;
const EVERYONE = [YOU, ...OTHERS] as const;
const USD_EACH = 90_000_000; // cents
const VTX_EACH = 9_000;
const SNAPSHOT_EVERY = 60;
const HOME_PRICE = 10_042;

/** [price in cents, quantity waiting, number of orders] */
export type Level = readonly [price: number, qty: number, orders: number];
export interface Book { bids: Level[]; asks: Level[] }

export interface Crash {
  /** The first record nobody matched. */
  killedAt: number;
  /** The first record matched by the new engine as it arrived; null while the engine is down. */
  restartedAt: number | null;
  /** Records older than the kill that were read again from the snapshot on. */
  replayed: number;
  /** Compared with an engine that read the same log and never stopped. */
  identical: boolean | null;
}

export interface OpeningScript { records: number; orderAt: number; killAt: number; downFor: number }
const OPENING: OpeningScript = { records: 480, orderAt: 318, killAt: 402, downFor: 16 };

export type PlaceResult = { ok: true; orderId: number; offset: number } | { ok: false; error: string };

export class MarketSession {
  readonly ex = new Exchange({ snapshotInterval: SNAPSHOT_EVERY, replayWindow: 4096, traceLimit: 50 });
  /** The book after each record; null where no engine was running. */
  readonly books: Array<Book | null> = [];
  readonly crashes: Crash[] = [];
  readonly yourOrders: number[] = [];
  readonly snapshotEvery = SNAPSHOT_EVERY;
  private readonly rng: () => number;
  private mid = HOME_PRICE;
  private version = 0;
  private readonly listeners = new Set<() => void>();

  constructor(seed = 10, opening: OpeningScript | null = OPENING) {
    this.rng = mulberry32(seed);
    fund(this.ex);
    if (opening) this.open(opening);
  }

  subscribe = (cb: () => void): (() => void) => {
    this.listeners.add(cb);
    return () => { this.listeners.delete(cb); };
  };
  getVersion = (): number => this.version;

  get length(): number { return this.ex.log.length; }
  get down(): boolean { return !this.ex.engineUp(); }
  get lastCrash(): Crash | null { return this.crashes[this.crashes.length - 1] ?? null; }
  /** Records written to the log that no engine has matched yet. */
  get waiting(): number { return this.down ? this.length - this.lastCrash!.killedAt : 0; }

  /** One more record from the other accounts. */
  step(): void {
    const before = this.length;
    // An attempt can be refused before it reaches the log, for example when an account is out of funds.
    for (let i = 0; i < 20 && this.length === before; i++) this.someoneActs();
    this.settle();
  }

  place(side: Side, price: number, quantity: number): PlaceResult {
    const r = this.ex.submit({
      accountId: YOU, side, orderType: 'LIMIT', timeInForce: 'GTC', stpMode: 'CANCEL_RESTING', price, quantity,
    });
    if (!r.ok) return { ok: false, error: r.error };
    this.yourOrders.push(r.orderId);
    this.settle();
    return { ok: true, orderId: r.orderId, offset: r.offset };
  }

  cancel(orderId: number): void {
    this.ex.cancel(YOU, orderId);
    this.settle();
  }

  kill(): void {
    if (this.down) return;
    this.ex.kill();
    this.crashes.push({ killedAt: this.length, restartedAt: null, replayed: 0, identical: null });
    this.changed();
  }

  restart(): void {
    const crash = this.lastCrash;
    if (!this.down || !crash) return;
    const r = this.ex.restart();
    if (!r.ok) throw new Error(`engine refused to start: ${r.error}`); // this session never truncates its log
    this.ex.drain();
    crash.restartedAt = this.length;
    crash.replayed = crash.killedAt - r.resumeOffset;
    crash.identical = this.matchesAnEngineThatNeverStopped();
    this.changed();
  }

  /** Plays the whole log into a second exchange and compares the two books, order by order. */
  matchesAnEngineThatNeverStopped(): boolean {
    const other = new Exchange({ snapshotInterval: Number.MAX_SAFE_INTEGER, replayWindow: 4096, traceLimit: 1 });
    fund(other);
    for (const c of this.ex.log) other.appendRaw(c);
    other.drain();
    return bookFingerprint(this.ex.bookSnapshot()) === bookFingerprint(other.bookSnapshot());
  }

  private open(s: OpeningScript): void {
    while (this.length < s.records) {
      const at = this.length;
      if (at === s.killAt && this.crashes.length === 0) this.kill();
      if (this.down && at >= s.killAt + s.downFor) this.restart();
      if (at === s.orderAt) this.place('BUY', this.mid - 1, 24);
      else this.step();
    }
  }

  private someoneActs(): void {
    const { ex, rng } = this;
    if (rng() < 0.3) this.mid += rng() < 0.5 + (HOME_PRICE - this.mid) / 60 ? 1 : -1;
    const mid = this.mid;
    const theirs = ex.openOrders().filter((o) => o.accountId !== YOU && Math.abs(o.price - mid) > 3);
    if ((theirs.length > 70 && rng() < 0.45) || (theirs.length > 0 && rng() < 0.08)) {
      const o = pick(rng, theirs);
      ex.cancel(o.accountId, o.orderId);
      return;
    }
    const accountId = pick(rng, OTHERS);
    const side: Side = rng() < 0.5 ? 'BUY' : 'SELL';
    // About a quarter want to trade now; the rest wait, most of them close to the middle.
    const takes = this.length > 60 && rng() < 0.26;
    const away = takes ? -randInt(rng, 0, 2) : 1 + Math.floor(Math.pow(rng(), 1.7) * 18);
    ex.submit({
      accountId, side, orderType: 'LIMIT', timeInForce: takes ? 'IOC' : 'GTC', stpMode: 'CANCEL_RESTING',
      price: side === 'BUY' ? mid - away : mid + away, quantity: takes ? randInt(rng, 2, 14) : randInt(rng, 3, 28),
    });
  }

  private settle(): void {
    this.ex.drain();
    while (this.books.length < this.length) this.books.push(this.down ? null : this.bookNow());
    this.changed();
  }

  private bookNow(): Book {
    const side = (s: Side): Level[] => this.ex.bookLevels(s).map((l) => [l.price, l.totalQty, l.orders.length] as const);
    return { bids: side('BUY'), asks: side('SELL') };
  }

  private changed(): void {
    this.version++;
    this.listeners.forEach((cb) => cb());
  }
}

function fund(ex: Exchange): void {
  for (const id of EVERYONE) {
    ex.deposit(id, 'USD', USD_EACH);
    ex.deposit(id, 'VTX', VTX_EACH);
  }
}
export const PAID_IN = { USD: USD_EACH * EVERYONE.length, VTX: VTX_EACH * EVERYONE.length };

let shared: MarketSession | null = null;
/** The one session every page looks at, made on first use. */
export function marketSession(): MarketSession {
  shared ??= new MarketSession();
  return shared;
}

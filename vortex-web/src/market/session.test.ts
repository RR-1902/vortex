import { describe, expect, it } from 'vitest';
import { deliverAgain, orderAccount, tradeRows } from './account';
import { MarketSession, PAID_IN, YOU } from './session';

const conserved = (s: MarketSession) => {
  for (const asset of ['USD', 'VTX'] as const) {
    expect(s.ex.total('ledger', asset)).toBe(PAID_IN[asset]);
    expect(s.ex.total('risk', asset)).toBe(PAID_IN[asset]);
  }
};

describe('the opening session', () => {
  const s = new MarketSession();

  it('has one crash that was recovered to the same book', () => {
    expect(s.length).toBe(480);
    expect(s.crashes).toHaveLength(1);
    expect(s.lastCrash).toMatchObject({ killedAt: 402, restartedAt: 418, replayed: 42, identical: true });
    conserved(s);
  });

  it('has no book for the records written while no engine ran, and one for every other', () => {
    s.books.forEach((b, i) => expect(b === null).toBe(i >= 402 && i < 418));
  });

  it('has an order of yours that waited through the crash and filled after it', () => {
    const a = orderAccount(s, s.yourOrders[0])!;
    expect(a.order).toMatchObject({ offset: 318, status: 'FILLED', quantity: 24 });
    const kinds = a.rows.map((r) => r.kind);
    expect(kinds.slice(0, 3)).toEqual(['hold', 'killed', 'back']);
    expect(kinds).toContain('trade');
    expect(a.received).toBe(24);
    expect(a.left).toBe(0);
  });
});

describe('a market session', () => {
  it('is the same for the same seed', () => {
    const a = new MarketSession(7), b = new MarketSession(7);
    expect(a.ex.log).toEqual(b.ex.log);
  });

  it.each([1, 2, 3, 4, 5, 6, 7, 8])('keeps every cent through crashes at random points, seed %i', (seed) => {
    const s = new MarketSession(seed, null);
    for (let i = 0; i < 500; i++) {
      s.step();
      if (i % 97 === 50 + seed) s.kill();
      if (i % 97 === 60 + seed) s.restart();
    }
    if (s.down) s.restart();
    expect(s.crashes.length).toBeGreaterThan(3);
    expect(s.crashes.every((c) => c.identical)).toBe(true);
    conserved(s);
  });

  it('accepts your order while the engine is down, and matches it after the restart', () => {
    const s = new MarketSession();
    s.kill();
    const best = s.books[s.length - 1]!.asks[0];
    const r = s.place('BUY', best[0], 1);
    expect(r.ok).toBe(true);
    if (!r.ok) return;
    expect(s.waiting).toBe(1);
    expect(s.ex.orders.get(r.orderId)!.status).toBe('PENDING');
    expect(orderAccount(s, r.orderId)!.held).toBe(0); // the ledger hears of the hold from the engine
    s.restart();
    expect(s.ex.orders.get(r.orderId)!.status).toBe('FILLED');
    expect(s.waiting).toBe(0);
    conserved(s);
  });

  it('refuses an order you cannot pay for before it reaches the log', () => {
    const s = new MarketSession();
    const n = s.length;
    expect(s.place('BUY', 10_000, 1_000_000)).toEqual({ ok: false, error: 'INSUFFICIENT_FUNDS' });
    expect(s.length).toBe(n);
  });

  it('returns what a cancelled order had locked', () => {
    const s = new MarketSession();
    const r = s.place('BUY', 9_000, 10);
    if (!r.ok) throw new Error(r.error);
    expect(orderAccount(s, r.orderId)!.left).toBe(90_000);
    s.cancel(r.orderId);
    const a = orderAccount(s, r.orderId)!;
    expect(a.left).toBe(0);
    expect(a.rows.at(-1)).toMatchObject({ kind: 'returned', amount: 90_000 });
    conserved(s);
  });

  it('accounts for a sell in VTX', () => {
    const s = new MarketSession();
    const best = s.books[s.length - 1]!.bids[0];
    const r = s.place('SELL', best[0], 2);
    if (!r.ok) throw new Error(r.error);
    const a = orderAccount(s, r.orderId)!;
    expect(a).toMatchObject({ asset: 'VTX', held: 2, left: 0, received: best[0] * 2 });
  });

  it('writes a trade once, in four rows that cancel out', () => {
    const s = new MarketSession();
    const id = orderAccount(s, s.yourOrders[0])!.lastTradeId!;
    const rows = tradeRows(s, id);
    expect(rows).toHaveLength(4);
    for (const asset of ['USD', 'VTX']) {
      expect(rows.filter((e) => e.asset === asset).reduce((n, e) => n + e.delta, 0)).toBe(0);
    }
    expect(rows.some((e) => e.accountId === YOU)).toBe(true);
    expect(deliverAgain(s, id)).toBe(0);
    conserved(s);
  });
});

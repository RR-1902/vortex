import { describe, expect, it } from 'vitest';
import { bookFingerprint, Exchange, HoldBook, releasesHold, type OrderRequest } from './exchange';
import { nextAction, perform } from './flow';
import { mulberry32 } from './rng';
import { limit } from './types';

const ACCOUNTS = [1, 2, 3, 4];
const USD0 = 100_000;
const VTX0 = 1_000;

function funded(opts: ConstructorParameters<typeof Exchange>[0] = {}): Exchange {
  const ex = new Exchange(opts);
  for (const a of ACCOUNTS) {
    ex.deposit(a, 'USD', USD0);
    ex.deposit(a, 'VTX', VTX0);
  }
  return ex;
}

const order = (accountId: number, side: 'BUY' | 'SELL', price: number, quantity: number, more: Partial<OrderRequest> = {}): OrderRequest => ({
  accountId, side, orderType: 'LIMIT', timeInForce: 'GTC', stpMode: 'CANCEL_RESTING', price, quantity, ...more,
});

function submitOk(ex: Exchange, req: OrderRequest): number {
  const r = ex.submit(req);
  if (!r.ok) throw new Error(`submit failed: ${r.error}`);
  return r.orderId;
}

function expectNoNegatives(ex: Exchange) {
  for (const book of [ex.risk, ex.ledger]) {
    for (const e of book.entries()) {
      if (e.available < 0 || e.locked < 0) throw new Error(`negative balance: ${JSON.stringify(e)}`);
    }
  }
}

/** Only meaningful when the pipeline is drained. */
function expectBooksEqualAndConserved(ex: Exchange) {
  for (const a of ACCOUNTS) {
    for (const asset of ['USD', 'VTX']) {
      expect(ex.risk.balance(a, asset), `account ${a} ${asset}`).toEqual(ex.ledger.balance(a, asset));
    }
  }
  const byId = (h: { orderId: number }[]) => [...h].sort((x, y) => x.orderId - y.orderId);
  expect(byId(ex.risk.allHolds())).toEqual(byId(ex.ledger.allHolds()));
  for (const book of ['risk', 'ledger'] as const) {
    expect(ex.total(book, 'USD')).toBe(USD0 * ACCOUNTS.length);
    expect(ex.total(book, 'VTX')).toBe(VTX0 * ACCOUNTS.length);
  }
}

function expectL2MatchesBook(ex: Exchange) {
  for (const side of ['BUY', 'SELL'] as const) {
    expect(ex.l2View(side)).toEqual(ex.bookLevels(side).map((l) => [l.price, l.totalQty]));
  }
}

describe('hold accounting (mirrors HoldAccountingTest)', () => {
  it('locks price × qty for a limit buy and qty of base for a sell', () => {
    const ex = funded();
    submitOk(ex, order(1, 'BUY', 100, 10));
    submitOk(ex, order(2, 'SELL', 105, 7));
    expect(ex.risk.balance(1, 'USD')).toEqual({ available: USD0 - 1000, locked: 1000 });
    expect(ex.risk.balance(2, 'VTX')).toEqual({ available: VTX0 - 7, locked: 7 });
    // The ledger only learns about the hold once the engine has logged it on the settlement stream.
    expect(ex.ledger.balance(1, 'USD')).toEqual({ available: USD0, locked: 0 });
    ex.drain();
    expectBooksEqualAndConserved(ex);
  });

  it('refuses an order the account cannot fund, before it reaches the log', () => {
    const ex = funded();
    const r = ex.submit(order(1, 'BUY', 100, 1001));
    expect(r).toMatchObject({ ok: false, http: 422, error: 'INSUFFICIENT_FUNDS' });
    expect(ex.log).toHaveLength(0);
    expect(ex.risk.balance(1, 'USD').locked).toBe(0);
  });

  it('partial fill then cancel: the trade spends, the cancel releases the rest', () => {
    const ex = funded();
    const buy = submitOk(ex, order(1, 'BUY', 100, 10));
    submitOk(ex, order(2, 'SELL', 100, 4));
    ex.drain();
    expect(ex.ledger.balance(1, 'USD')).toEqual({ available: USD0 - 1000, locked: 600 });
    expect(ex.ledger.balance(1, 'VTX').available).toBe(VTX0 + 4);
    expect(ex.ledger.balance(2, 'USD').available).toBe(USD0 + 400);

    ex.cancel(1, buy);
    ex.drain();
    expect(ex.ledger.balance(1, 'USD')).toEqual({ available: USD0 - 400, locked: 0 });
    expect(ex.risk.allHolds()).toEqual([]);
    expectBooksEqualAndConserved(ex);
  });

  it('price improvement: the surplus of the hold comes back when the order finishes', () => {
    const ex = funded();
    submitOk(ex, order(2, 'SELL', 100, 5));
    submitOk(ex, order(1, 'BUY', 102, 5)); // holds 510, trades at 100 -> spends 500
    ex.drain();
    expect(ex.trades[0].price).toBe(100);
    expect(ex.ledger.balance(1, 'USD')).toEqual({ available: USD0 - 500, locked: 0 });
    expectBooksEqualAndConserved(ex);
  });

  it('a capped market buy never spends past its cap and gets the change back', () => {
    const ex = funded();
    submitOk(ex, order(2, 'SELL', 100, 5));
    submitOk(ex, order(3, 'SELL', 110, 5));
    const id = submitOk(ex, order(1, 'BUY', 945, 10, { orderType: 'MARKET', timeInForce: 'IOC' }));
    expect(ex.risk.balance(1, 'USD').locked).toBe(945);
    ex.drain();
    const rec = ex.orders.get(id)!;
    expect(rec.status).toBe('CANCELLED');
    expect(rec.rejectReason).toBe('MARKET_NOTIONAL_CAP');
    expect(rec.filledQty).toBe(9);
    expect(ex.ledger.balance(1, 'USD')).toEqual({ available: USD0 - 940, locked: 0 });
    expectBooksEqualAndConserved(ex);
  });

  it('a cancel sent by the wrong account frees nothing', () => {
    const ex = funded();
    const id = submitOk(ex, order(1, 'BUY', 100, 10));
    ex.drain();
    ex.cancel(2, id);
    ex.drain();
    expect(ex.orders.get(id)!.status).toBe('ACCEPTED');
    expect(ex.ledger.balance(1, 'USD').locked).toBe(1000);
    expect(ex.risk.balance(1, 'USD').locked).toBe(1000);
    expect(ex.restingOrderCount()).toBe(1);
    expectBooksEqualAndConserved(ex);
  });

  it('a rejected order (FOK unfillable) gets its whole hold back', () => {
    const ex = funded();
    const id = submitOk(ex, order(1, 'BUY', 100, 10, { timeInForce: 'FOK' }));
    ex.drain();
    expect(ex.orders.get(id)!.rejectReason).toBe('FOK_UNFILLABLE');
    expect(ex.ledger.balance(1, 'USD')).toEqual({ available: USD0, locked: 0 });
    expectBooksEqualAndConserved(ex);
  });

  it('a self-trade (STP mode NONE) settles correctly', () => {
    const ex = funded();
    submitOk(ex, order(1, 'SELL', 100, 5, { stpMode: 'NONE' }));
    submitOk(ex, order(1, 'BUY', 100, 5, { stpMode: 'NONE' }));
    ex.drain();
    expect(ex.trades).toHaveLength(1);
    expect(ex.ledger.balance(1, 'USD')).toEqual({ available: USD0, locked: 0 });
    expect(ex.ledger.balance(1, 'VTX')).toEqual({ available: VTX0, locked: 0 });
    expectBooksEqualAndConserved(ex);
  });

  it('the release rule matches HoldReleaseRule.java', () => {
    expect(releasesHold('FILLED', 'NONE')).toBe(true);
    expect(releasesHold('CANCELLED', 'SELF_TRADE_PREVENTED')).toBe(true);
    expect(releasesHold('REJECTED', 'FOK_UNFILLABLE')).toBe(true);
    expect(releasesHold('REJECTED', null)).toBe(true);
    expect(releasesHold('REJECTED', 'DUPLICATE_ORDER_ID')).toBe(false);
    expect(releasesHold('REJECTED', 'ORDER_NOT_FOUND')).toBe(false);
    expect(releasesHold('REJECTED', 'INVALID_ORDER_ID')).toBe(false);
    expect(releasesHold('ACCEPTED', 'NONE')).toBe(false);
    expect(releasesHold('PARTIALLY_FILLED', 'NONE')).toBe(false);
  });

  it('an existing hold is reused only if account, asset and amount all match', () => {
    const b = new HoldBook();
    b.deposit(1, 'USD', 1000);
    b.deposit(2, 'USD', 1000);
    expect(b.reserve(7, 1, 'USD', 300)).toBe('RESERVED');
    expect(b.reserve(7, 1, 'USD', 300)).toBe('DUPLICATE_HOLD');
    expect(b.reserve(7, 1, 'USD', 301)).toBe('HOLD_MISMATCH');
    expect(b.reserve(7, 2, 'USD', 300)).toBe('HOLD_MISMATCH');
    expect(b.reserve(7, 1, 'VTX', 300)).toBe('HOLD_MISMATCH');
    expect(b.balance(1, 'USD')).toEqual({ available: 700, locked: 300 });
    expect(b.balance(2, 'USD')).toEqual({ available: 1000, locked: 0 });
  });
});

describe('double-entry ledger', () => {
  it('writes four rows per trade that sum to zero per asset', () => {
    const ex = funded();
    submitOk(ex, order(2, 'SELL', 100, 5));
    submitOk(ex, order(1, 'BUY', 100, 5));
    ex.drain();
    const rows = ex.ledgerEntries.filter((e) => e.tradeId === ex.trades[0].tradeId);
    expect(rows).toHaveLength(4);
    for (const asset of ['USD', 'VTX']) {
      expect(rows.filter((r) => r.asset === asset).reduce((s, r) => s + r.delta, 0)).toBe(0);
    }
  });

  it('every reason group in the whole ledger nets to zero per asset (deposits aside)', () => {
    const ex = funded();
    const rng = mulberry32(5);
    for (let i = 0; i < 300; i++) perform(ex, nextAction(ex, rng, { accounts: ACCOUNTS, mid: 100 }));
    ex.drain();
    for (const asset of ['USD', 'VTX']) {
      const net = ex.ledgerEntries.filter((e) => e.asset === asset && e.reason !== 'DEPOSIT').reduce((s, e) => s + e.delta, 0);
      expect(net).toBe(0);
    }
  });

  it('a redelivered event is ignored (processed_events)', () => {
    const ex = funded();
    submitOk(ex, order(2, 'SELL', 100, 5));
    submitOk(ex, order(1, 'BUY', 100, 5));
    ex.drain();
    const before = JSON.stringify(ex.ledger.entries());
    const rows = ex.ledgerEntries.length;
    for (const ev of ex.settlementStream) {
      expect(ex.applyToLedger(ev)).toBe(false);
      expect(ex.applyToRisk(ev)).toBe(false);
    }
    expect(JSON.stringify(ex.ledger.entries())).toBe(before);
    expect(ex.ledgerEntries).toHaveLength(rows);
    expect(ex.ledgerDuplicatesIgnored).toBe(ex.settlementStream.length);
    expectBooksEqualAndConserved(ex);
  });
});

describe('invariants under random flow', () => {
  for (let seed = 1; seed <= 40; seed++) {
    it(`seed ${seed}: no negative balance, funds conserved, risk store = ledger, holds end at zero`, () => {
      const ex = funded({ snapshotInterval: 5 });
      const rng = mulberry32(seed);
      for (let i = 0; i < 400; i++) {
        perform(ex, nextAction(ex, rng, { accounts: ACCOUNTS, mid: 100 }));
        // Let the pipeline lag by a random amount, like real consumers do.
        const steps = Math.floor(rng() * 12);
        for (let s = 0; s < steps; s++) ex.step();
        expectNoNegatives(ex);
      }
      ex.drain();
      expectNoNegatives(ex);
      expectBooksEqualAndConserved(ex);
      expectL2MatchesBook(ex);
      // every hold belongs to an order still resting on the book
      expect(ex.risk.allHolds().map((h) => h.orderId).sort()).toEqual(ex.openOrders().map((o) => o.orderId).sort());

      // Empty the book with cancels from the owners: nothing may stay locked.
      for (const o of ex.openOrders()) ex.cancel(o.accountId, o.orderId);
      ex.drain();
      expect(ex.restingOrderCount()).toBe(0);
      expect(ex.risk.allHolds()).toEqual([]);
      expect(ex.ledger.allHolds()).toEqual([]);
      for (const book of [ex.risk, ex.ledger]) for (const e of book.entries()) expect(e.locked).toBe(0);
      expectBooksEqualAndConserved(ex);
      expectL2MatchesBook(ex);
    });
  }
});

describe('crash recovery', () => {
  function scripted(seed: number, n: number) {
    // Decide the whole input up front so two exchanges can be fed the identical log.
    const probe = funded();
    const rng = mulberry32(seed);
    const actions = [];
    for (let i = 0; i < n; i++) {
      const a = nextAction(probe, rng, { accounts: ACCOUNTS, mid: 100 });
      perform(probe, a);
      probe.drain();
      actions.push(a);
    }
    return actions;
  }

  for (const seed of [3, 11, 29]) {
    it(`seed ${seed}: kill mid-stream, restore snapshot + replay, identical book and balances`, () => {
      const actions = scripted(seed, 200);
      const reference = funded({ snapshotInterval: 16 });
      const crashed = funded({ snapshotInterval: 16 });
      actions.forEach((a, i) => {
        perform(reference, a);
        reference.drain();
        perform(crashed, a);
        if (i < 110) crashed.drain();
        if (i === 110) crashed.kill(); // orders keep arriving while the engine is down
      });
      expect(crashed.engineUp()).toBe(false);
      expect(crashed.snapshotOffset()).not.toBeNull();
      const r = crashed.restart('snapshot-then-replay');
      expect(r.ok).toBe(true);
      crashed.drain();

      expect(bookFingerprint(crashed.bookSnapshot())).toBe(bookFingerprint(reference.bookSnapshot()));
      expect(crashed.trades.map((t) => t.tradeId)).toEqual(reference.trades.map((t) => t.tradeId));
      expect(crashed.ledger.entries()).toEqual(reference.ledger.entries());
      expect(crashed.risk.entries()).toEqual(reference.risk.entries());
      expect(crashed.ledgerEntries).toHaveLength(reference.ledgerEntries.length);
      // the replay really did re-send events, and they really were ignored downstream
      expect(crashed.ledgerDuplicatesIgnored).toBeGreaterThan(0);
      expectBooksEqualAndConserved(crashed);
      expectL2MatchesBook(crashed);
    });
  }

  it('trusting the committed offset instead loses the orders between snapshot and crash', () => {
    const ex = funded({ snapshotInterval: 4 });
    const ids = [];
    for (let i = 0; i < 7; i++) ids.push(submitOk(ex, order(1, 'BUY', 90 + i, 1)));
    ex.drain(); // snapshot at offset 3; offsets 4..6 applied and committed, in no snapshot
    expect(ex.snapshotOffset()).toBe(3);
    expect(ex.committedOffset).toBe(6);
    const before = bookFingerprint(ex.bookSnapshot());

    ex.kill();
    ex.restart('trust-committed-offset');
    ex.drain();
    expect(ex.restingOrderCount()).toBe(4); // three resting orders silently gone
    expect(bookFingerprint(ex.bookSnapshot())).not.toBe(before);

    ex.kill();
    ex.restart('snapshot-then-replay');
    ex.drain();
    expect(ex.restingOrderCount()).toBe(7);
    expect(bookFingerprint(ex.bookSnapshot())).toBe(before);
  });

  it('refuses to start when retention deleted the offset it must resume from', () => {
    const ex = funded({ snapshotInterval: 4 });
    for (let i = 0; i < 7; i++) submitOk(ex, order(1, 'BUY', 90 + i, 1));
    ex.drain();
    ex.kill();
    ex.truncateLog(6); // offsets 0..5 deleted; the engine needs offset 4
    const r = ex.restart('snapshot-then-replay');
    expect(r).toEqual({ ok: false, error: 'LOG_TRUNCATED', resumeOffset: 4, logStart: 6 });
    expect(ex.engineUp()).toBe(false);
  });

  it('starts fine when retention only deleted records the snapshot already covers', () => {
    const ex = funded({ snapshotInterval: 4 });
    for (let i = 0; i < 7; i++) submitOk(ex, order(1, 'BUY', 90 + i, 1));
    ex.drain();
    ex.kill();
    ex.truncateLog(4);
    expect(ex.restart('snapshot-then-replay').ok).toBe(true);
    ex.drain();
    expect(ex.restingOrderCount()).toBe(7);
  });
});

describe('safe retries', () => {
  it('the same Idempotency-Key returns the same order without re-sending', () => {
    const ex = funded();
    const a = ex.submit(order(1, 'BUY', 100, 5, { idempotencyKey: 'k1' }));
    const b = ex.submit(order(1, 'BUY', 100, 5, { idempotencyKey: 'k1' }));
    expect(a.ok && b.ok && a.orderId === b.orderId).toBe(true);
    expect(b.ok && b.replayed).toBe(true);
    expect(ex.log).toHaveLength(1);
    expect(ex.risk.balance(1, 'USD').locked).toBe(500);
  });

  it('timeout where the write landed: the retry is a second copy and the engine drops it', () => {
    const ex = funded();
    submitOk(ex, order(2, 'SELL', 100, 5));
    ex.logFault = 'timeout-landed';
    const first = ex.submit(order(1, 'BUY', 100, 5, { idempotencyKey: 'k2' }));
    expect(first).toMatchObject({ ok: false, http: 503, error: 'ORDER_LOG_UNAVAILABLE' });
    expect(ex.risk.balance(1, 'USD').locked).toBe(500); // hold kept: the order may be in the log
    ex.drain(); // the first copy fills completely and leaves the book

    const retry = ex.submit(order(1, 'BUY', 100, 5, { idempotencyKey: 'k2' }));
    expect(retry.ok).toBe(true);
    expect(ex.log).toHaveLength(3);
    expect(ex.log[1].orderId).toBe(ex.log[2].orderId);
    ex.drain();

    expect(ex.duplicatesDropped).toBe(1);
    expect(ex.trades).toHaveLength(1); // filled once, not twice
    expect(ex.ledger.balance(1, 'VTX').available).toBe(VTX0 + 5);
    expect(ex.risk.allHolds()).toEqual([]);
    expectBooksEqualAndConserved(ex);
  });

  it('timeout where the write was lost: the retry is the only copy', () => {
    const ex = funded();
    ex.logFault = 'timeout-lost';
    const first = ex.submit(order(1, 'BUY', 100, 5, { idempotencyKey: 'k3' }));
    expect(first.ok).toBe(false);
    expect(ex.log).toHaveLength(0);
    expect(ex.risk.balance(1, 'USD').locked).toBe(500);

    const retry = ex.submit(order(1, 'BUY', 100, 5, { idempotencyKey: 'k3' }));
    expect(retry.ok).toBe(true);
    ex.drain();
    expect(ex.duplicatesDropped).toBe(0);
    expect(ex.restingOrderCount()).toBe(1);
    expect(ex.risk.balance(1, 'USD').locked).toBe(500); // one hold, not two
    expectBooksEqualAndConserved(ex);
  });

  it('an order id older than the anti-replay window is rejected as stale', () => {
    const ex = funded({ replayWindow: 4, firstOrderId: 1 });
    for (let i = 0; i < 6; i++) submitOk(ex, order(1, 'BUY', 90, 1));
    ex.drain();
    ex.appendRaw(limit(1, 1, 'BUY', 90, 1));
    ex.drain();
    expect(ex.staleRejected).toBe(1);
    expect(ex.restingOrderCount()).toBe(6);
    expectBooksEqualAndConserved(ex);
  });
});

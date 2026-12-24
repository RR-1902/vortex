// Mirrors vortex-matching-engine/src/test/java/com/vortex/matching/book/OrderBookTest.java case by case.
import { beforeEach, describe, expect, it } from 'vitest';
import { OrderBook } from './orderBook';
import {
  cancel, limit, market, UNCAPPED,
  type BookDiffEvent, type OrderEvent, type Side, type StpMode, type TimeInForce, type TradeEvent,
} from './types';

class Recorder {
  trades: TradeEvent[] = [];
  events: OrderEvent[] = [];
  diffs: BookDiffEvent[] = [];
  onTrade = (t: TradeEvent) => { this.trades.push({ ...t }); };
  onOrderEvent = (e: OrderEvent) => { this.events.push({ ...e }); };
  onBookDiff = (d: BookDiffEvent) => { this.diffs.push({ ...d }); };
  clear() { this.trades = []; this.events = []; this.diffs = []; }
}

let listener: Recorder;
let book: OrderBook;
let seq: number;

beforeEach(() => {
  listener = new Recorder();
  book = new OrderBook(listener, 128, 64);
  seq = 0;
});

const submitLimit = (id: number, acct: number, side: Side, price: number, qty: number, tif: TimeInForce, stp: StpMode = 'CANCEL_RESTING') =>
  book.process(limit(id, acct, side, price, qty, tif, stp), seq++);
const submitMarket = (id: number, acct: number, side: Side, qty: number, tif: TimeInForce, budget: number = side === 'BUY' ? UNCAPPED : 0) =>
  book.process(market(id, acct, side, qty, tif, budget), seq++);
const submitCancel = (id: number, acct: number) => book.process(cancel(id, acct), seq++);

function lastEventFor(orderId: number): OrderEvent {
  for (let i = listener.events.length - 1; i >= 0; i--) if (listener.events[i].orderId === orderId) return listener.events[i];
  throw new Error(`No OrderEvent recorded for orderId=${orderId}`);
}
function expectTrade(t: TradeEvent, takerId: number, makerId: number, price: number, qty: number, aggressor: Side) {
  expect(t.takerOrderId).toBe(takerId);
  expect(t.makerOrderId).toBe(makerId);
  expect(t.price).toBe(price);
  expect(t.quantity).toBe(qty);
  expect(t.aggressorSide).toBe(aggressor);
}

describe('OrderBook (port of OrderBook.java)', () => {
  it('enforces price-time priority and executes at the maker price', () => {
    submitLimit(1, 10, 'SELL', 101_00, 5, 'GTC');
    submitLimit(2, 11, 'SELL', 100_00, 4, 'GTC');
    submitLimit(3, 12, 'SELL', 100_00, 6, 'GTC');
    listener.clear();

    submitLimit(4, 20, 'BUY', 102_00, 7, 'GTC');

    expect(listener.trades).toHaveLength(2);
    expectTrade(listener.trades[0], 4, 2, 100_00, 4, 'BUY');
    expectTrade(listener.trades[1], 4, 3, 100_00, 3, 'BUY');
    expect(book.bestAskPrice()).toBe(100_00);
    expect(book.bestAskQty()).toBe(3);
    expect(book.restingOrderCount()).toBe(2);
    expect(book.bestBidPrice()).toBe(0);
  });

  it('rests the taker remainder after a partial fill', () => {
    submitLimit(1, 10, 'SELL', 100_00, 5, 'GTC');
    listener.clear();
    submitLimit(2, 20, 'BUY', 100_00, 12, 'GTC');

    expect(listener.trades).toHaveLength(1);
    expectTrade(listener.trades[0], 2, 1, 100_00, 5, 'BUY');
    const taker = lastEventFor(2);
    expect(taker.status).toBe('PARTIALLY_FILLED');
    expect(taker.filledQty).toBe(5);
    expect(taker.remainingQty).toBe(7);
    expect(book.bestBidPrice()).toBe(100_00);
    expect(book.bestBidQty()).toBe(7);
    expect(book.bestAskPrice()).toBe(0);
    expect(book.restingOrderCount()).toBe(1);
  });

  it('sweeps several levels and emits zero-depth diffs', () => {
    submitLimit(1, 10, 'SELL', 100_00, 3, 'GTC');
    submitLimit(2, 11, 'SELL', 101_00, 4, 'GTC');
    submitLimit(3, 12, 'SELL', 102_00, 5, 'GTC');
    listener.clear();
    submitLimit(4, 20, 'BUY', 101_00, 10, 'GTC');

    expect(listener.trades).toHaveLength(2);
    expect(listener.trades[0].price).toBe(100_00);
    expect(listener.trades[1].price).toBe(101_00);
    expect(book.bestAskPrice()).toBe(102_00);
    expect(book.bestBidPrice()).toBe(101_00);
    expect(book.bestBidQty()).toBe(3);
    expect(listener.diffs.some((d) => d.side === 'SELL' && d.price === 100_00 && d.newTotalQty === 0)).toBe(true);
    expect(listener.diffs.some((d) => d.side === 'SELL' && d.price === 101_00 && d.newTotalQty === 0)).toBe(true);
  });

  it('IOC matches what is available and cancels the remainder without resting', () => {
    submitLimit(1, 10, 'SELL', 100_00, 4, 'GTC');
    listener.clear();
    submitLimit(2, 20, 'BUY', 100_00, 10, 'IOC');

    expect(listener.trades).toHaveLength(1);
    expect(listener.trades[0].quantity).toBe(4);
    const taker = lastEventFor(2);
    expect(taker.status).toBe('CANCELLED');
    expect(taker.filledQty).toBe(4);
    expect(taker.remainingQty).toBe(6);
    expect(book.restingOrderCount()).toBe(0);
  });

  it('FOK rejects an unfillable order without touching the book', () => {
    submitLimit(1, 10, 'SELL', 100_00, 4, 'GTC');
    submitLimit(2, 11, 'SELL', 101_00, 5, 'GTC');
    listener.clear();

    submitLimit(3, 20, 'BUY', 101_00, 10, 'FOK'); // wants 10, only 9 there
    expect(listener.trades).toHaveLength(0);
    expect(lastEventFor(3).status).toBe('REJECTED');
    expect(lastEventFor(3).rejectReason).toBe('FOK_UNFILLABLE');
    expect(listener.diffs).toHaveLength(0);
    expect(book.restingOrderCount()).toBe(2);
    expect(book.bestAskPrice()).toBe(100_00);
    expect(book.bestAskQty()).toBe(4);

    listener.clear();
    submitLimit(4, 20, 'BUY', 101_00, 9, 'FOK');
    expect(listener.trades).toHaveLength(2);
    expect(lastEventFor(4).status).toBe('FILLED');
    expect(book.restingOrderCount()).toBe(0);
  });

  it('market orders: no liquidity, GTC not allowed, sweep then cancel the rest', () => {
    submitMarket(1, 20, 'BUY', 5, 'IOC');
    expect(lastEventFor(1).status).toBe('REJECTED');
    expect(lastEventFor(1).rejectReason).toBe('NO_LIQUIDITY');

    submitMarket(2, 20, 'BUY', 5, 'GTC');
    expect(lastEventFor(2).status).toBe('REJECTED');
    expect(lastEventFor(2).rejectReason).toBe('INVALID_TIME_IN_FORCE');

    submitLimit(3, 10, 'SELL', 100_00, 3, 'GTC');
    submitLimit(4, 11, 'SELL', 105_00, 2, 'GTC');
    listener.clear();

    submitMarket(5, 20, 'BUY', 8, 'IOC');
    expect(listener.trades).toHaveLength(2);
    expect(listener.trades[0].quantity).toBe(3);
    expect(listener.trades[1].quantity).toBe(2);
    const taker = lastEventFor(5);
    expect(taker.status).toBe('CANCELLED');
    expect(taker.rejectReason).toBe('NO_LIQUIDITY');
    expect(taker.filledQty).toBe(5);
    expect(taker.remainingQty).toBe(3);
    expect(book.restingOrderCount()).toBe(0);
  });

  it('a market buy stops filling at its spending cap', () => {
    submitLimit(1, 10, 'SELL', 100_00, 5, 'GTC');
    submitLimit(2, 11, 'SELL', 110_00, 5, 'GTC');
    listener.clear();

    // 5 @ 100.00 (500.00) + 4 @ 110.00 (440.00) + 0.50 spare, not a 10th unit.
    submitMarket(3, 20, 'BUY', 10, 'IOC', 94_050);

    expect(listener.trades).toHaveLength(2);
    expectTrade(listener.trades[0], 3, 1, 100_00, 5, 'BUY');
    expectTrade(listener.trades[1], 3, 2, 110_00, 4, 'BUY');
    const taker = lastEventFor(3);
    expect(taker.status).toBe('CANCELLED');
    expect(taker.rejectReason).toBe('MARKET_NOTIONAL_CAP');
    expect(taker.filledQty).toBe(9);
    expect(taker.remainingQty).toBe(1);
    expect(book.bestAskPrice()).toBe(110_00);
    expect(book.bestAskQty()).toBe(1);
  });

  it('a market buy without a spending cap is rejected', () => {
    submitLimit(1, 10, 'SELL', 100_00, 5, 'GTC');
    listener.clear();
    submitMarket(2, 20, 'BUY', 1, 'IOC', 0);
    expect(listener.trades).toHaveLength(0);
    expect(lastEventFor(2).status).toBe('REJECTED');
    expect(lastEventFor(2).rejectReason).toBe('INVALID_PRICE');
    expect(book.bestAskQty()).toBe(5);
  });

  it('a fill-or-kill market buy respects its spending cap', () => {
    submitLimit(1, 10, 'SELL', 100_00, 5, 'GTC');
    listener.clear();

    submitMarket(2, 20, 'BUY', 5, 'FOK', 49_999); // one cent short
    expect(listener.trades).toHaveLength(0);
    expect(lastEventFor(2).rejectReason).toBe('FOK_UNFILLABLE');
    expect(book.bestAskQty()).toBe(5);

    submitMarket(3, 20, 'BUY', 5, 'FOK', 50_000);
    expect(listener.trades).toHaveLength(1);
    expect(lastEventFor(3).status).toBe('FILLED');
  });

  it('cancel unlinks head, middle and tail and enforces ownership', () => {
    submitLimit(1, 10, 'BUY', 100_00, 2, 'GTC');
    submitLimit(2, 11, 'BUY', 100_00, 3, 'GTC');
    submitLimit(3, 12, 'BUY', 100_00, 4, 'GTC');

    submitCancel(2, 999); // wrong owner
    expect(lastEventFor(2).status).toBe('REJECTED');
    expect(lastEventFor(2).rejectReason).toBe('ORDER_NOT_FOUND');
    expect(book.bestBidQty()).toBe(9);

    submitCancel(2, 11);
    expect(lastEventFor(2).status).toBe('CANCELLED');
    expect(book.bestBidQty()).toBe(6);

    submitCancel(1, 10);
    expect(book.bestBidQty()).toBe(4);

    submitCancel(3, 12);
    expect(book.bestBidPrice()).toBe(0);
    expect(book.bestBidQty()).toBe(0);
    expect(book.restingOrderCount()).toBe(0);
    expect(book.bidLevelCount()).toBe(0);
    expect(book.availableOrderNodes()).toBe(128);
    expect(book.availablePriceLevels()).toBe(64);
  });

  it('self-trade prevention modes work, including the FOK pre-check', () => {
    // CANCEL_RESTING: cancels own ask (1), fills against order 2 from another account.
    submitLimit(1, 50, 'SELL', 100_00, 5, 'GTC');
    submitLimit(2, 60, 'SELL', 100_00, 5, 'GTC');
    listener.clear();
    submitLimit(3, 50, 'BUY', 100_00, 5, 'GTC', 'CANCEL_RESTING');
    expect(listener.trades).toHaveLength(1);
    expect(listener.trades[0].sellOrderId).toBe(2);
    expect(lastEventFor(1).status).toBe('CANCELLED');
    expect(lastEventFor(1).rejectReason).toBe('SELF_TRADE_PREVENTED');
    expect(book.restingOrderCount()).toBe(0);

    // CANCEL_RESTING + FOK: own 5 are skipped, only 3 fillable -> FOK rejected.
    submitLimit(10, 50, 'SELL', 100_00, 5, 'GTC');
    submitLimit(11, 60, 'SELL', 100_00, 3, 'GTC');
    listener.clear();
    submitLimit(12, 50, 'BUY', 100_00, 5, 'FOK', 'CANCEL_RESTING');
    expect(listener.trades).toHaveLength(0);
    expect(lastEventFor(12).rejectReason).toBe('FOK_UNFILLABLE');
    expect(book.restingOrderCount()).toBe(2);

    // CANCEL_INCOMING: resting order 10 stays, incoming 13 is cancelled.
    listener.clear();
    submitLimit(13, 50, 'BUY', 100_00, 5, 'GTC', 'CANCEL_INCOMING');
    expect(listener.trades).toHaveLength(0);
    expect(lastEventFor(13).status).toBe('CANCELLED');
    expect(lastEventFor(13).rejectReason).toBe('SELF_TRADE_PREVENTED');
    expect(book.restingOrderCount()).toBe(2);

    // CANCEL_BOTH: resting 10 and incoming 14 both cancelled.
    listener.clear();
    submitLimit(14, 50, 'BUY', 100_00, 5, 'GTC', 'CANCEL_BOTH');
    expect(listener.trades).toHaveLength(0);
    expect(lastEventFor(10).status).toBe('CANCELLED');
    expect(lastEventFor(14).status).toBe('CANCELLED');
    expect(book.restingOrderCount()).toBe(1);
    expect(book.bestAskQty()).toBe(3);
  });

  it('STP mode NONE lets an account trade with itself', () => {
    submitLimit(1, 50, 'SELL', 100_00, 5, 'GTC', 'NONE');
    listener.clear();
    submitLimit(2, 50, 'BUY', 100_00, 5, 'GTC', 'NONE');
    expect(listener.trades).toHaveLength(1);
    expect(listener.trades[0].buyerAccountId).toBe(50);
    expect(listener.trades[0].sellerAccountId).toBe(50);
  });

  it('rejects invalid and duplicate orders, in the Java validation order', () => {
    submitLimit(0, 1, 'BUY', 100_00, 1, 'GTC');
    expect(lastEventFor(0).rejectReason).toBe('INVALID_ORDER_ID');
    submitLimit(1, 1, 'BUY', 0, 1, 'GTC');
    expect(lastEventFor(1).rejectReason).toBe('INVALID_PRICE');
    submitLimit(2, 1, 'BUY', 100_00, 0, 'GTC');
    expect(lastEventFor(2).rejectReason).toBe('INVALID_QUANTITY');
    // quantity is checked before price
    submitLimit(5, 1, 'BUY', 0, 0, 'GTC');
    expect(lastEventFor(5).rejectReason).toBe('INVALID_QUANTITY');

    submitLimit(3, 1, 'BUY', 100_00, 5, 'GTC');
    submitLimit(3, 2, 'SELL', 101_00, 5, 'GTC');
    expect(lastEventFor(3).rejectReason).toBe('DUPLICATE_ORDER_ID');

    submitCancel(0, 1);
    expect(lastEventFor(0).rejectReason).toBe('INVALID_ORDER_ID');
    submitCancel(77, 1);
    expect(lastEventFor(77).rejectReason).toBe('ORDER_NOT_FOUND');
  });

  it('pool exhaustion cancels cleanly without leaking capacity', () => {
    const tiny = new OrderBook(listener, 2, 2);
    tiny.process(limit(1, 1, 'BUY', 100, 1, 'GTC', 'NONE'), 1);
    tiny.process(limit(2, 1, 'BUY', 101, 1, 'GTC', 'NONE'), 2);
    expect(tiny.availableOrderNodes()).toBe(0);
    expect(tiny.availablePriceLevels()).toBe(0);

    tiny.process(limit(3, 1, 'BUY', 102, 1, 'GTC', 'NONE'), 3);
    expect(lastEventFor(3).status).toBe('CANCELLED');
    expect(lastEventFor(3).rejectReason).toBe('POOL_EXHAUSTED');
    expect(tiny.restingOrderCount()).toBe(2);

    tiny.process(cancel(1, 1), 4);
    tiny.process(cancel(2, 1), 5);
    expect(tiny.availableOrderNodes()).toBe(2);
    expect(tiny.availablePriceLevels()).toBe(2);
  });

  it('snapshot, restore and replay produce identical state', () => {
    const log = [
      limit(1, 10, 'BUY', 99_00, 5), limit(2, 11, 'BUY', 99_00, 7), limit(3, 12, 'SELL', 101_00, 6),
      limit(4, 13, 'SELL', 99_00, 4), // partial fill of order 1
      limit(5, 14, 'SELL', 102_00, 3),
    ];
    log.forEach((c, i) => book.process(c, i));
    const snap = book.snapshot();

    const replayListener = new Recorder();
    const restored = new OrderBook(replayListener, 128, 64);
    restored.restoreFrom(snap);
    expect(restored.snapshot()).toEqual(snap);

    const next = limit(6, 20, 'BUY', 102_00, 8);
    listener.clear();
    replayListener.clear();
    book.process(next, 5);
    restored.process(next, 5);
    expect(replayListener.trades).toEqual(listener.trades);
    expect(restored.snapshot()).toEqual(book.snapshot());
  });
});

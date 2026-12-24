// The money of one order, read from the ledger's own rows.

import type { LedgerEntry, OrderRecord } from '../sim/exchange';
import type { MarketSession } from './session';

export type AccountRow =
  | { kind: 'hold'; offset: number | null; amount: number; left: number }
  | { kind: 'killed'; offset: number; left: number }
  | { kind: 'back'; offset: number; left: number }
  | { kind: 'trade'; offset: number; tradeId: number; price: number; qty: number; spent: number; left: number }
  | { kind: 'returned'; offset: null; amount: number; left: number };

export interface OrderAccount {
  order: OrderRecord;
  /** What was locked: USD for a buy, VTX for a sell. */
  asset: 'USD' | 'VTX';
  held: number;
  /** Still locked now. */
  left: number;
  /** What the trades brought in: VTX for a buy, USD for a sell. */
  received: number;
  rows: AccountRow[];
  lastTradeId: number | null;
}

export function orderAccount(s: MarketSession, orderId: number): OrderAccount | null {
  const order = s.ex.orders.get(orderId);
  if (!order) return null;
  const buy = order.side === 'BUY';
  const own = s.ex.ledgerEntries.filter((e) => e.orderId === orderId && e.bucket === 'LOCKED');
  const held = own.find((e) => e.reason === 'ORDER_HOLD')?.delta ?? 0;
  const returned = -(own.find((e) => e.reason === 'ORDER_RELEASE')?.delta ?? 0);
  const trades = s.ex.trades.filter((t) => (buy ? t.buyOrderId : t.sellOrderId) === orderId);
  let left = held;
  let received = 0;
  const rows: AccountRow[] = [{ kind: 'hold', offset: order.offset, amount: held, left }];
  // While the order was open, a crash is part of its history. It ends at its last trade, or not yet.
  const open = order.status === 'ACCEPTED' || order.status === 'PARTIALLY_FILLED' || order.status === 'PENDING';
  const until = open ? Infinity : trades[trades.length - 1]?.sequence ?? -1;
  const crashes = s.crashes
    .filter((c) => c.killedAt > (order.offset ?? 0) && c.killedAt <= until)
    .flatMap((c) => [
      { kind: 'killed' as const, offset: c.killedAt },
      ...(c.restartedAt == null ? [] : [{ kind: 'back' as const, offset: c.restartedAt }]),
    ]);
  const events = [...crashes, ...trades.map((t) => ({ kind: 'trade' as const, offset: t.sequence, t }))]
    .sort((a, b) => a.offset - b.offset);
  for (const e of events) {
    if (e.kind !== 'trade') { rows.push({ ...e, left }); continue; }
    const { t } = e;
    const spent = buy ? t.price * t.quantity : t.quantity;
    left -= spent;
    received += buy ? t.quantity : t.price * t.quantity;
    rows.push({ kind: 'trade', offset: t.sequence, tradeId: t.tradeId, price: t.price, qty: t.quantity, spent, left });
  }
  if (returned > 0) {
    left -= returned;
    rows.push({ kind: 'returned', offset: null, amount: returned, left });
  }
  return { order, asset: buy ? 'USD' : 'VTX', held, left, received, rows, lastTradeId: trades[trades.length - 1]?.tradeId ?? null };
}

/** The four ledger rows of one trade. */
export function tradeRows(s: MarketSession, tradeId: number): LedgerEntry[] {
  return s.ex.ledgerEntries.filter((e) => e.tradeId === tradeId);
}

/** Hands the ledger a trade it has already applied, as Kafka may. Returns how many rows that wrote. */
export function deliverAgain(s: MarketSession, tradeId: number): number {
  const ev = s.ex.settlementStream.find((e) => e.kind === 'TRADE' && e.trade.tradeId === tradeId);
  if (!ev) return 0;
  const before = s.ex.ledgerEntries.length;
  s.ex.applyToLedger(ev);
  return s.ex.ledgerEntries.length - before;
}

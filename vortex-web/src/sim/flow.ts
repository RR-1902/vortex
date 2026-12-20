// Random but plausible order flow for the playground and for the invariant tests.

import type { Exchange, OrderRequest } from './exchange';
import { pick, randInt } from './rng';
import type { StpMode, TimeInForce } from './types';

export type FlowAction =
  | { kind: 'submit'; request: OrderRequest }
  | { kind: 'cancel'; accountId: number; orderId: number };

export interface FlowOptions {
  accounts: readonly number[];
  /** Price the flow hovers around. */
  mid: number;
  spread?: number;
  maxQty?: number;
  cancelChance?: number;
}

export function nextAction(ex: Exchange, rng: () => number, o: FlowOptions): FlowAction {
  const spread = o.spread ?? 6;
  const maxQty = o.maxQty ?? 12;
  const open = ex.openOrders();
  if (open.length > 0 && rng() < (o.cancelChance ?? 0.2)) {
    const target = pick(rng, open);
    // Now and then somebody tries to cancel an order that is not theirs; the engine must refuse.
    const accountId = rng() < 0.1 ? pick(rng, o.accounts) : target.accountId;
    return { kind: 'cancel', accountId, orderId: target.orderId };
  }
  const accountId = pick(rng, o.accounts);
  const side = rng() < 0.5 ? 'BUY' : 'SELL';
  const quantity = randInt(rng, 1, maxQty);
  const stpMode: StpMode = pick(rng, ['CANCEL_RESTING', 'CANCEL_RESTING', 'CANCEL_INCOMING', 'CANCEL_BOTH', 'NONE'] as const);
  const roll = rng();
  if (roll < 0.14) {
    // MARKET: a buy carries a quote spending cap, sometimes deliberately too small.
    const cap = side === 'BUY' ? Math.max(1, Math.round(o.mid * quantity * (rng() < 0.3 ? 0.6 : 1.1))) : 0;
    const tif: TimeInForce = rng() < 0.2 ? 'FOK' : 'IOC';
    return { kind: 'submit', request: { accountId, side, orderType: 'MARKET', timeInForce: tif, stpMode, price: cap, quantity } };
  }
  // LIMIT: mostly passive, sometimes crossing the spread.
  const cross = rng() < 0.35;
  const offset = randInt(rng, 0, spread);
  const price = Math.max(1, side === 'BUY' ? o.mid + (cross ? offset : -offset - 1) : o.mid + (cross ? -offset : offset + 1));
  const tif: TimeInForce = roll < 0.74 ? 'GTC' : roll < 0.9 ? 'IOC' : 'FOK';
  return { kind: 'submit', request: { accountId, side, orderType: 'LIMIT', timeInForce: tif, stpMode, price, quantity } };
}

export function perform(ex: Exchange, a: FlowAction): void {
  if (a.kind === 'submit') ex.submit(a.request);
  else ex.cancel(a.accountId, a.orderId);
}

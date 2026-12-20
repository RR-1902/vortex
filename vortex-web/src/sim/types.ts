// Shared vocabulary of the simulator. Names mirror the Java enums in vortex-matching-engine.

export type Side = 'BUY' | 'SELL';
export type OrderType = 'LIMIT' | 'MARKET';
export type TimeInForce = 'GTC' | 'IOC' | 'FOK';
export type StpMode = 'CANCEL_RESTING' | 'CANCEL_INCOMING' | 'CANCEL_BOTH' | 'NONE';
export type OrderStatus = 'ACCEPTED' | 'PARTIALLY_FILLED' | 'FILLED' | 'CANCELLED' | 'REJECTED';
export type RejectReason =
  | 'NONE'
  | 'INVALID_ORDER_ID'
  | 'INVALID_QUANTITY'
  | 'INVALID_PRICE'
  | 'INVALID_TIME_IN_FORCE'
  | 'DUPLICATE_ORDER_ID'
  | 'ORDER_NOT_FOUND'
  | 'FOK_UNFILLABLE'
  | 'NO_LIQUIDITY'
  | 'SELF_TRADE_PREVENTED'
  | 'MARKET_NOTIONAL_CAP'
  | 'POOL_EXHAUSTED';

export type CommandType = 'NEW_ORDER' | 'CANCEL_ORDER';

/** One record of the input log. For a MARKET BUY, `price` is the quote spending cap. */
export interface OrderCommand {
  commandType: CommandType;
  orderId: number;
  accountId: number;
  side: Side | null;
  orderType: OrderType | null;
  /** null picks the engine default: IOC for MARKET, GTC for LIMIT. */
  timeInForce: TimeInForce | null;
  /** null picks the engine default: CANCEL_RESTING. */
  stpMode: StpMode | null;
  price: number;
  quantity: number;
}

export interface TradeEvent {
  tradeId: number;
  buyOrderId: number;
  sellOrderId: number;
  buyerAccountId: number;
  sellerAccountId: number;
  makerOrderId: number;
  takerOrderId: number;
  price: number;
  quantity: number;
  aggressorSide: Side;
  sequence: number;
}

export interface OrderEvent {
  orderId: number;
  accountId: number;
  side: Side | null;
  status: OrderStatus;
  rejectReason: RejectReason;
  price: number;
  originalQty: number;
  filledQty: number;
  remainingQty: number;
  sequence: number;
}

export interface BookDiffEvent {
  side: Side;
  price: number;
  /** New total quantity at this price; 0 removes the level. */
  newTotalQty: number;
  orderCount: number;
  sequence: number;
}

export interface OrderBookListener {
  onTrade(t: TradeEvent): void;
  onOrderEvent(e: OrderEvent): void;
  onBookDiff(d: BookDiffEvent): void;
}

export interface RestingOrder {
  orderId: number;
  accountId: number;
  side: Side;
  price: number;
  originalQty: number;
  remainingQty: number;
}

export interface OrderBookSnapshot {
  lastSequence: number;
  lastTradeId: number;
  /** Best price first, FIFO within a level. */
  bids: RestingOrder[];
  asks: RestingOrder[];
}

export interface LevelView {
  price: number;
  totalQty: number;
  orders: RestingOrder[];
}

/** Effectively no spending cap (the Java tests use Long.MAX_VALUE). */
export const UNCAPPED = Number.MAX_SAFE_INTEGER;

export function limit(
  orderId: number,
  accountId: number,
  side: Side,
  price: number,
  quantity: number,
  timeInForce: TimeInForce = 'GTC',
  stpMode: StpMode = 'CANCEL_RESTING',
): OrderCommand {
  return { commandType: 'NEW_ORDER', orderId, accountId, side, orderType: 'LIMIT', timeInForce, stpMode, price, quantity };
}

export function market(
  orderId: number,
  accountId: number,
  side: Side,
  quantity: number,
  timeInForce: TimeInForce = 'IOC',
  quoteBudget: number = side === 'BUY' ? UNCAPPED : 0,
  stpMode: StpMode = 'CANCEL_RESTING',
): OrderCommand {
  return {
    commandType: 'NEW_ORDER', orderId, accountId, side, orderType: 'MARKET', timeInForce, stpMode,
    price: quoteBudget, quantity,
  };
}

export function cancel(orderId: number, accountId: number): OrderCommand {
  return {
    commandType: 'CANCEL_ORDER', orderId, accountId, side: null, orderType: null, timeInForce: null, stpMode: null,
    price: 0, quantity: 0,
  };
}

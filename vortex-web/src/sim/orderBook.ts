// A TypeScript port of vortex-matching-engine's OrderBook.java.
//
// The rules are ported line for line: validation order, price-time priority, self-trade prevention,
// the Fill-Or-Kill pre-check, IOC, the MARKET buy spending cap, reject reasons and statuses.
// What is NOT ported is the machinery that makes the Java version fast (object pools, the intrusive
// linked list, the primitive price ladder): here a level is a plain array, which is fine for teaching.

import type {
  BookDiffEvent, LevelView, OrderBookListener, OrderBookSnapshot, OrderCommand, OrderEvent, OrderStatus,
  OrderType, RejectReason, RestingOrder, Side, StpMode, TimeInForce,
} from './types';

interface Level {
  price: number;
  totalQty: number;
  orders: RestingOrder[]; // FIFO: index 0 is the oldest
}

export const DEFAULT_ORDER_CAPACITY = 1 << 18;
export const DEFAULT_PRICE_LEVEL_CAPACITY = 1 << 16;

export class OrderBook {
  /** Best first: bids high to low, asks low to high. */
  private bids: Level[] = [];
  private asks: Level[] = [];
  private index = new Map<number, RestingOrder>();
  private nextTradeIdValue = 1;
  private lastSequence = -1;
  private levelCount = 0;

  constructor(
    private readonly listener: OrderBookListener,
    private readonly orderCapacity: number = DEFAULT_ORDER_CAPACITY,
    private readonly priceLevelCapacity: number = DEFAULT_PRICE_LEVEL_CAPACITY,
  ) {}

  process(cmd: OrderCommand, sequence: number): void {
    try {
      if (cmd.commandType === 'NEW_ORDER') {
        this.processNewOrder(cmd, sequence);
      } else if (cmd.commandType === 'CANCEL_ORDER') {
        this.processCancelOrder(cmd, sequence);
      } else {
        this.emitOrderEvent(cmd.orderId, cmd.accountId, cmd.side, 'REJECTED', 'INVALID_ORDER_ID',
          cmd.price, cmd.quantity, 0, 0, sequence);
      }
    } finally {
      this.lastSequence = sequence;
    }
  }

  private processNewOrder(cmd: OrderCommand, sequence: number): void {
    const { orderId, accountId, side, orderType } = cmd;
    const tif: TimeInForce = cmd.timeInForce ?? (orderType === 'MARKET' ? 'IOC' : 'GTC');
    const stpMode: StpMode = cmd.stpMode ?? 'CANCEL_RESTING';
    const price = cmd.price;
    const qty = cmd.quantity;
    const reject = (reason: RejectReason) =>
      this.emitOrderEvent(orderId, accountId, side, 'REJECTED', reason, price, qty, 0, 0, sequence);

    if (orderId <= 0) return reject('INVALID_ORDER_ID');
    if (side == null || orderType == null || qty <= 0) return reject('INVALID_QUANTITY');
    if (orderType === 'LIMIT' && price <= 0) return reject('INVALID_PRICE');
    // A MARKET BUY carries its quote spending cap in the price field (the amount risk reserved).
    const cappedBuy = orderType === 'MARKET' && side === 'BUY';
    if (cappedBuy && price <= 0) return reject('INVALID_PRICE');
    if (orderType === 'MARKET' && tif === 'GTC') return reject('INVALID_TIME_IN_FORCE');
    if (this.index.has(orderId)) return reject('DUPLICATE_ORDER_ID');

    // Fill-Or-Kill is checked before the book is touched, so a failed FOK leaves no trace.
    if (tif === 'FOK' && !this.canFillCompletely(side, orderType, price, qty, accountId, stpMode)) {
      return reject('FOK_UNFILLABLE');
    }
    // A MARKET order into an empty opposite side is rejected outright.
    if (orderType === 'MARKET' && this.bestOppositeLevel(side) == null) return reject('NO_LIQUIDITY');

    let remaining = qty;
    let cancelledByStp = false;
    let budgetLeft = cappedBuy ? price : Number.MAX_SAFE_INTEGER;
    let budgetExhausted = false;
    const oppSide: Side = side === 'BUY' ? 'SELL' : 'BUY';

    let oppLevel = this.bestOppositeLevel(side);
    while (remaining > 0 && oppLevel != null && crosses(side, orderType, price, oppLevel.price)) {
      const levelPrice = oppLevel.price;
      let levelModified = false;

      // Walk the level's FIFO queue from the oldest order. `i` only advances past a maker that stays.
      let i = 0;
      while (remaining > 0 && i < oppLevel.orders.length) {
        const maker = oppLevel.orders[i];

        if (isSelfTrade(accountId, maker.accountId, stpMode)) {
          if (stpMode === 'CANCEL_RESTING') {
            this.cancelMaker(oppLevel, i, 'SELF_TRADE_PREVENTED', sequence);
            levelModified = true;
            continue; // the next maker slid into index i
          } else if (stpMode === 'CANCEL_INCOMING') {
            cancelledByStp = true;
            break;
          } else if (stpMode === 'CANCEL_BOTH') {
            this.cancelMaker(oppLevel, i, 'SELF_TRADE_PREVENTED', sequence);
            levelModified = true;
            cancelledByStp = true;
            break;
          }
        }

        let fillQty = Math.min(remaining, maker.remainingQty);
        if (cappedBuy) {
          const affordable = Math.floor(budgetLeft / levelPrice);
          if (affordable === 0) {
            budgetExhausted = true;
            break;
          }
          fillQty = Math.min(fillQty, affordable);
          budgetLeft -= levelPrice * fillQty;
        }
        remaining -= fillQty;
        maker.remainingQty -= fillQty;
        oppLevel.totalQty -= fillQty;
        levelModified = true;

        const tradeId = this.nextTradeIdValue++;
        this.listener.onTrade({
          tradeId,
          buyOrderId: side === 'BUY' ? orderId : maker.orderId,
          sellOrderId: side === 'SELL' ? orderId : maker.orderId,
          buyerAccountId: side === 'BUY' ? accountId : maker.accountId,
          sellerAccountId: side === 'SELL' ? accountId : maker.accountId,
          makerOrderId: maker.orderId,
          takerOrderId: orderId,
          price: levelPrice, // always the resting (maker) price
          quantity: fillQty,
          aggressorSide: side,
          sequence,
        });

        if (maker.remainingQty === 0) {
          oppLevel.orders.splice(i, 1);
          this.index.delete(maker.orderId);
          this.emitOrderEvent(maker.orderId, maker.accountId, maker.side, 'FILLED', 'NONE',
            maker.price, maker.originalQty, maker.originalQty, 0, sequence);
        } else {
          this.emitOrderEvent(maker.orderId, maker.accountId, maker.side, 'PARTIALLY_FILLED', 'NONE',
            maker.price, maker.originalQty, maker.originalQty - maker.remainingQty, maker.remainingQty, sequence);
          i++;
        }
      }

      if (oppLevel.orders.length === 0) {
        this.removeLevel(oppSide, oppLevel);
        this.emitBookDiff(oppSide, levelPrice, 0, 0, sequence);
      } else if (levelModified) {
        this.emitBookDiff(oppSide, levelPrice, oppLevel.totalQty, oppLevel.orders.length, sequence);
      }

      if (cancelledByStp || budgetExhausted) break;
      oppLevel = this.bestOppositeLevel(side);
    }

    const filledQty = qty - remaining;
    const finish = (status: OrderStatus, reason: RejectReason) =>
      this.emitOrderEvent(orderId, accountId, side, status, reason, price, qty, filledQty, remaining, sequence);

    if (remaining === 0) return finish('FILLED', 'NONE');
    if (cancelledByStp) return finish('CANCELLED', 'SELF_TRADE_PREVENTED');
    if (orderType === 'MARKET') return finish('CANCELLED', budgetExhausted ? 'MARKET_NOTIONAL_CAP' : 'NO_LIQUIDITY');
    if (tif === 'IOC') return finish('CANCELLED', 'NONE');

    // Rest the unfilled GTC LIMIT remainder on the book.
    const rested = this.addRestingOrder(
      { orderId, accountId, side, price, originalQty: qty, remainingQty: remaining }, sequence);
    if (!rested) return finish('CANCELLED', 'POOL_EXHAUSTED');
    finish(filledQty > 0 ? 'PARTIALLY_FILLED' : 'ACCEPTED', 'NONE');
  }

  private processCancelOrder(cmd: OrderCommand, sequence: number): void {
    const orderId = cmd.orderId;
    if (orderId <= 0) {
      this.emitOrderEvent(orderId, cmd.accountId, null, 'REJECTED', 'INVALID_ORDER_ID', 0, 0, 0, 0, sequence);
      return;
    }
    const node = this.index.get(orderId);
    // Unknown id, or somebody else's order: both look the same to the sender.
    if (node == null || (cmd.accountId > 0 && node.accountId !== cmd.accountId)) {
      this.emitOrderEvent(orderId, cmd.accountId, null, 'REJECTED', 'ORDER_NOT_FOUND', 0, 0, 0, 0, sequence);
      return;
    }
    const level = this.findLevel(node.side, node.price)!;
    level.orders.splice(level.orders.indexOf(node), 1);
    level.totalQty -= node.remainingQty;
    this.index.delete(orderId);

    if (level.orders.length === 0) {
      this.removeLevel(node.side, level);
      this.emitBookDiff(node.side, node.price, 0, 0, sequence);
    } else {
      this.emitBookDiff(node.side, node.price, level.totalQty, level.orders.length, sequence);
    }
    this.emitOrderEvent(orderId, node.accountId, node.side, 'CANCELLED', 'NONE',
      node.price, node.originalQty, node.originalQty - node.remainingQty, node.remainingQty, sequence);
  }

  private cancelMaker(level: Level, i: number, reason: RejectReason, sequence: number): void {
    const maker = level.orders[i];
    level.orders.splice(i, 1);
    level.totalQty -= maker.remainingQty;
    this.index.delete(maker.orderId);
    this.emitOrderEvent(maker.orderId, maker.accountId, maker.side, 'CANCELLED', reason,
      maker.price, maker.originalQty, maker.originalQty - maker.remainingQty, maker.remainingQty, sequence);
  }

  private addRestingOrder(order: RestingOrder, sequence: number): boolean {
    if (this.index.size >= this.orderCapacity) return false;
    let level = this.findLevel(order.side, order.price);
    if (level == null) {
      if (this.levelCount >= this.priceLevelCapacity) return false;
      level = { price: order.price, totalQty: 0, orders: [] };
      const ladder = order.side === 'BUY' ? this.bids : this.asks;
      const better = (a: number, b: number) => (order.side === 'BUY' ? a > b : a < b);
      let at = 0;
      while (at < ladder.length && better(ladder[at].price, order.price)) at++;
      ladder.splice(at, 0, level);
      this.levelCount++;
    }
    level.orders.push(order);
    level.totalQty += order.remainingQty;
    this.index.set(order.orderId, order);
    this.emitBookDiff(order.side, order.price, level.totalQty, level.orders.length, sequence);
    return true;
  }

  private removeLevel(side: Side, level: Level): void {
    const ladder = side === 'BUY' ? this.bids : this.asks;
    ladder.splice(ladder.indexOf(level), 1);
    this.levelCount--;
  }

  private findLevel(side: Side, price: number): Level | undefined {
    return (side === 'BUY' ? this.bids : this.asks).find((l) => l.price === price);
  }

  private canFillCompletely(
    side: Side, orderType: OrderType, price: number, qty: number, accountId: number, stpMode: StpMode,
  ): boolean {
    const oppBook = side === 'BUY' ? this.asks : this.bids;
    const cappedBuy = orderType === 'MARKET' && side === 'BUY';
    let budgetLeft = cappedBuy ? price : Number.MAX_SAFE_INTEGER;
    let available = 0;
    for (const level of oppBook) {
      if (!crosses(side, orderType, price, level.price)) break;
      for (const node of level.orders) {
        if (isSelfTrade(accountId, node.accountId, stpMode)) {
          if (stpMode === 'CANCEL_RESTING') continue; // own orders will be cancelled, not filled
          return false; // CANCEL_INCOMING / CANCEL_BOTH stop matching before a full fill
        }
        const take = Math.min(node.remainingQty, qty - available);
        if (cappedBuy) {
          const affordable = Math.floor(budgetLeft / level.price);
          if (affordable < take) return false; // the cap runs out before the order is complete
          budgetLeft -= level.price * take;
        }
        available += take;
        if (available === qty) return true;
      }
    }
    return false;
  }

  private bestOppositeLevel(side: Side): Level | undefined {
    return side === 'BUY' ? this.asks[0] : this.bids[0];
  }

  private emitOrderEvent(
    orderId: number, accountId: number, side: Side | null, status: OrderStatus, rejectReason: RejectReason,
    price: number, originalQty: number, filledQty: number, remainingQty: number, sequence: number,
  ): void {
    const e: OrderEvent = { orderId, accountId, side, status, rejectReason, price, originalQty, filledQty, remainingQty, sequence };
    this.listener.onOrderEvent(e);
  }

  private emitBookDiff(side: Side, price: number, newTotalQty: number, orderCount: number, sequence: number): void {
    const d: BookDiffEvent = { side, price, newTotalQty, orderCount, sequence };
    this.listener.onBookDiff(d);
  }

  // ---- read side -------------------------------------------------------------------------------

  bestBidPrice(): number { return this.bids[0]?.price ?? 0; }
  bestBidQty(): number { return this.bids[0]?.totalQty ?? 0; }
  bestAskPrice(): number { return this.asks[0]?.price ?? 0; }
  bestAskQty(): number { return this.asks[0]?.totalQty ?? 0; }
  restingOrderCount(): number { return this.index.size; }
  bidLevelCount(): number { return this.bids.length; }
  askLevelCount(): number { return this.asks.length; }
  lastProcessedSequence(): number { return this.lastSequence; }
  nextTradeId(): number { return this.nextTradeIdValue; }
  tradeCount(): number { return this.nextTradeIdValue - 1; }
  availableOrderNodes(): number { return this.orderCapacity - this.index.size; }
  availablePriceLevels(): number { return this.priceLevelCapacity - this.levelCount; }
  restingOrder(orderId: number): RestingOrder | undefined {
    const o = this.index.get(orderId);
    return o ? { ...o } : undefined;
  }

  /** Copy of one side for rendering: best price first, FIFO inside each level. */
  levels(side: Side): LevelView[] {
    return (side === 'BUY' ? this.bids : this.asks).map((l) => ({
      price: l.price, totalQty: l.totalQty, orders: l.orders.map((o) => ({ ...o })),
    }));
  }

  snapshot(): OrderBookSnapshot {
    const collect = (ladder: Level[]) => ladder.flatMap((l) => l.orders.map((o) => ({ ...o })));
    return {
      lastSequence: this.lastSequence,
      lastTradeId: this.nextTradeIdValue - 1,
      bids: collect(this.bids),
      asks: collect(this.asks),
    };
  }

  restoreFrom(snapshot: OrderBookSnapshot): void {
    this.clear();
    this.lastSequence = snapshot.lastSequence;
    this.nextTradeIdValue = snapshot.lastTradeId + 1;
    for (const o of [...snapshot.bids, ...snapshot.asks]) {
      if (!this.addRestingOrder({ ...o }, snapshot.lastSequence)) {
        throw new Error(`Pool exhausted restoring order ${o.orderId}`);
      }
    }
  }

  clear(): void {
    this.bids = [];
    this.asks = [];
    this.index.clear();
    this.levelCount = 0;
    this.nextTradeIdValue = 1;
    this.lastSequence = -1;
  }
}

function crosses(side: Side, orderType: OrderType, orderPrice: number, restingPrice: number): boolean {
  if (orderType === 'MARKET') return true;
  return side === 'BUY' ? orderPrice >= restingPrice : orderPrice <= restingPrice;
}

function isSelfTrade(incomingAccountId: number, restingAccountId: number, stpMode: StpMode): boolean {
  return stpMode !== 'NONE' && incomingAccountId > 0 && incomingAccountId === restingAccountId;
}

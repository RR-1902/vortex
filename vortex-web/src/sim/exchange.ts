// The whole Vortex pipeline as one in-browser object, staged so the UI can advance it one step at a time:
//
//   gateway (ids, idempotency) -> risk store hold -> input log -> matching engine (anti-replay, book,
//   snapshots) -> settlement stream -> ledger + risk sync, and -> market-data stream -> L2 view + tape
//
// Each stage keeps its own position in the stream it reads, exactly like a Kafka consumer, so stages can
// lag, crash and catch up independently.

import { AntiReplayWindow, type AntiReplayState } from './antiReplay';
import { OrderBook } from './orderBook';
import type {
  LevelView, OrderBookSnapshot, OrderCommand, OrderEvent, OrderStatus, OrderType, RejectReason, Side,
  StpMode, TimeInForce, TradeEvent,
} from './types';

export interface SymbolSpec { symbol: string; baseAsset: string; quoteAsset: string }
export interface Balance { available: number; locked: number }
export interface Hold { orderId: number; accountId: number; asset: string; amount: number }

/** HoldReleaseRule.java: which order events end an order's hold. */
export function releasesHold(status: string, rejectReason: string | null): boolean {
  const terminal = status === 'FILLED' || status === 'CANCELLED' || status === 'REJECTED';
  const notTheOrdersOwnEvent =
    rejectReason === 'DUPLICATE_ORDER_ID' || rejectReason === 'ORDER_NOT_FOUND' || rejectReason === 'INVALID_ORDER_ID';
  return terminal && !notTheOrdersOwnEvent;
}

/** PreTradeRiskService.java: what an order must lock before it is accepted. */
export function holdFor(
  sym: SymbolSpec, side: Side | null, orderType: OrderType | null, price: number, quantity: number,
): { asset: string; amount: number } | { reject: string } {
  if (quantity <= 0) return { reject: 'INVALID_QUANTITY' };
  if (side === 'BUY') {
    if (orderType === 'MARKET') {
      if (price <= 0) return { reject: 'MISSING_MARKET_BUY_CAP' };
      return { asset: sym.quoteAsset, amount: price }; // the cap itself
    }
    if (price <= 0) return { reject: 'INVALID_PRICE' };
    const amount = price * quantity;
    if (!Number.isSafeInteger(amount)) return { reject: 'NOTIONAL_OVERFLOW' };
    return { asset: sym.quoteAsset, amount };
  }
  if (side === 'SELL') return { asset: sym.baseAsset, amount: quantity };
  return { reject: 'INVALID_SIDE' };
}

// ---- balances with holds: used twice, once as the risk store (Redis) and once as the ledger (PostgreSQL)

export type ReserveStatus = 'RESERVED' | 'DUPLICATE_HOLD' | 'INSUFFICIENT_FUNDS' | 'HOLD_MISMATCH' | 'INVALID_AMOUNT';

export class HoldBook {
  private balances = new Map<string, Balance>();
  private holds = new Map<number, Hold>();

  private bal(accountId: number, asset: string): Balance {
    const k = `${accountId}:${asset}`;
    let b = this.balances.get(k);
    if (!b) this.balances.set(k, (b = { available: 0, locked: 0 }));
    return b;
  }

  deposit(accountId: number, asset: string, amount: number): void {
    this.bal(accountId, asset).available += amount;
  }

  /** reserve_balance.lua. An existing hold is reused only if account, asset and amount all match. */
  reserve(orderId: number, accountId: number, asset: string, amount: number): ReserveStatus {
    if (!(amount > 0)) return 'INVALID_AMOUNT';
    const existing = this.holds.get(orderId);
    if (existing) {
      return existing.accountId === accountId && existing.asset === asset && existing.amount === amount
        ? 'DUPLICATE_HOLD'
        : 'HOLD_MISMATCH';
    }
    const b = this.bal(accountId, asset);
    if (b.available < amount) return 'INSUFFICIENT_FUNDS';
    b.available -= amount;
    b.locked += amount;
    this.holds.set(orderId, { orderId, accountId, asset, amount });
    return 'RESERVED';
  }

  /** A trade spent part of a hold: the money leaves `locked` for good. Returns what was taken. */
  spend(orderId: number, amount: number): number {
    const h = this.holds.get(orderId);
    if (!h) return 0;
    const take = Math.min(h.amount, amount);
    this.bal(h.accountId, h.asset).locked -= take;
    h.amount -= take;
    if (h.amount === 0) this.holds.delete(orderId);
    return take;
  }

  credit(accountId: number, asset: string, amount: number): void {
    this.bal(accountId, asset).available += amount;
  }

  /** release_balance.lua with amount 0: the whole unspent remainder goes back to `available`. */
  release(orderId: number): number {
    const h = this.holds.get(orderId);
    if (!h) return 0;
    const b = this.bal(h.accountId, h.asset);
    b.locked -= h.amount;
    b.available += h.amount;
    this.holds.delete(orderId);
    return h.amount;
  }

  balance(accountId: number, asset: string): Balance {
    return { ...this.bal(accountId, asset) };
  }
  hold(orderId: number): Hold | undefined {
    const h = this.holds.get(orderId);
    return h ? { ...h } : undefined;
  }
  allHolds(): Hold[] { return [...this.holds.values()].map((h) => ({ ...h })); }
  entries(): Array<{ accountId: number; asset: string } & Balance> {
    return [...this.balances.entries()].map(([k, b]) => {
      const [acct, asset] = k.split(':');
      return { accountId: Number(acct), asset, ...b };
    });
  }
}

// ---- streams --------------------------------------------------------------------------------------

export type SettlementEvent =
  | { kind: 'HOLD'; eventId: string; offset: number; orderId: number; accountId: number; asset: string; amount: number }
  | { kind: 'TRADE'; eventId: string; offset: number; trade: TradeEvent }
  | { kind: 'ORDER'; eventId: string; offset: number; event: OrderEvent };

export type MarketDataEvent =
  | { kind: 'diff'; offset: number; n: number; side: Side; price: number; qty: number }
  | { kind: 'trade'; offset: number; n: number; tradeId: number; price: number; qty: number; aggressor: Side };

export interface LedgerEntry {
  entryId: number;
  tradeId: number | null;
  orderId: number | null;
  accountId: number;
  asset: string;
  bucket: 'AVAILABLE' | 'LOCKED';
  delta: number;
  reason: 'DEPOSIT' | 'ORDER_HOLD' | 'TRADE_SETTLE' | 'ORDER_RELEASE';
}

export type Stage = 'gateway' | 'risk' | 'log' | 'engine' | 'trade' | 'ledger' | 'risksync' | 'marketdata';
export type Tone = 'info' | 'ok' | 'warn' | 'bad';
export interface TraceEntry { n: number; stage: Stage; orderId: number | null; text: string; tone: Tone }

export interface OrderRecord {
  orderId: number;
  accountId: number;
  side: Side;
  orderType: OrderType;
  timeInForce: TimeInForce;
  stpMode: StpMode;
  price: number;
  quantity: number;
  /** PENDING until the engine has reported on it. */
  status: OrderStatus | 'PENDING';
  rejectReason: RejectReason;
  filledQty: number;
  remainingQty: number;
  offset: number | null;
}

export interface OrderRequest {
  accountId: number;
  side: Side;
  orderType: OrderType;
  timeInForce: TimeInForce;
  stpMode: StpMode;
  /** LIMIT: limit price. MARKET BUY: the quote spending cap. MARKET SELL: ignored. */
  price: number;
  quantity: number;
  idempotencyKey?: string;
}

export type SubmitResult =
  | { ok: true; http: 202; orderId: number; offset: number; replayed: boolean }
  | { ok: false; http: 422 | 503; error: string; orderId: number | null };

/** What happens to the next write to the input log. One-shot. */
export type LogFault = 'none' | 'timeout-landed' | 'timeout-lost';

interface EngineSnapshot { offset: number; book: OrderBookSnapshot; window: AntiReplayState }
interface Engine { book: OrderBook; window: AntiReplayWindow; lastOffset: number; sinceSnapshot: number }
interface IdemRecord { state: 'PENDING' | 'DONE'; orderId: number; command: OrderCommand; offset: number | null }

export interface ExchangeOptions {
  symbol?: SymbolSpec;
  snapshotInterval?: number;
  replayWindow?: number;
  firstOrderId?: number;
  traceLimit?: number;
}

export type RestartMode = 'snapshot-then-replay' | 'trust-committed-offset';
export type RestartResult =
  | { ok: true; resumeOffset: number; restoredFrom: number | null }
  | { ok: false; error: 'LOG_TRUNCATED'; resumeOffset: number; logStart: number };

export const DEFAULT_SYMBOL: SymbolSpec = { symbol: 'VTX-USD', baseAsset: 'VTX', quoteAsset: 'USD' };

export class Exchange {
  readonly symbol: SymbolSpec;
  readonly risk = new HoldBook();
  readonly ledger = new HoldBook();

  /** orders.inbound. Index = offset. */
  readonly log: OrderCommand[] = [];
  /** First offset still present (everything below was deleted by retention). */
  logStart = 0;
  readonly settlementStream: SettlementEvent[] = [];
  readonly marketDataStream: MarketDataEvent[] = [];

  readonly ledgerEntries: LedgerEntry[] = [];
  /** processed_events: every settlement event id the ledger has applied. */
  readonly processedEvents = new Set<string>();
  ledgerDuplicatesIgnored = 0;
  private riskApplied = new Set<string>();
  riskDuplicatesIgnored = 0;

  readonly orders = new Map<number, OrderRecord>();
  readonly trades: TradeEvent[] = [];
  readonly trace: TraceEntry[] = [];
  private traceN = 0;

  // consumer positions (next index to read)
  ledgerPos = 0;
  riskSyncPos = 0;
  marketDataPos = 0;

  // market-data view
  private l2 = { BUY: new Map<number, number>(), SELL: new Map<number, number>() };
  readonly tape: Array<{ tradeId: number; price: number; qty: number; aggressor: Side }> = [];
  private mdSeen = { offset: -1, n: -1 };
  mdDuplicatesIgnored = 0;

  // engine
  private engine: Engine | null;
  private snapshotStore: EngineSnapshot | null = null;
  /** The consumer group's committed offset: last input offset whose outputs were flushed. */
  committedOffset = -1;
  readonly snapshotInterval: number;
  readonly replayWindow: number;
  duplicatesDropped = 0;
  staleRejected = 0;

  // gateway
  private nextOrderId: number;
  private idem = new Map<string, IdemRecord>();
  logFault: LogFault = 'none';
  private readonly traceLimit: number;

  constructor(opts: ExchangeOptions = {}) {
    this.symbol = opts.symbol ?? DEFAULT_SYMBOL;
    this.snapshotInterval = opts.snapshotInterval ?? 8;
    this.replayWindow = opts.replayWindow ?? 64;
    this.nextOrderId = opts.firstOrderId ?? 1001;
    this.traceLimit = opts.traceLimit ?? 400;
    this.engine = this.newEngine();
  }

  // ---- funding ----------------------------------------------------------------------------------

  /** Credits both books, as an admin deposit would. */
  deposit(accountId: number, asset: string, amount: number): void {
    this.risk.deposit(accountId, asset, amount);
    this.ledger.deposit(accountId, asset, amount);
    this.addEntry(null, null, accountId, asset, 'AVAILABLE', amount, 'DEPOSIT');
  }

  // ---- gateway ----------------------------------------------------------------------------------

  submit(req: OrderRequest): SubmitResult {
    const key = req.idempotencyKey;
    if (key) {
      const seen = this.idem.get(key);
      if (seen?.state === 'DONE') {
        this.say('gateway', seen.orderId, `Idempotency-Key ${key} already answered: returning order ${seen.orderId} again, nothing re-sent`, 'info');
        return { ok: true, http: 202, orderId: seen.orderId, offset: seen.offset!, replayed: true };
      }
      if (seen?.state === 'PENDING') {
        // The earlier attempt timed out talking to the log. Same key -> same order id, same command,
        // and the hold from the first attempt is still in place, so nothing is reserved twice.
        this.say('gateway', seen.orderId, `retry of ${key}: re-publishing the same command for order ${seen.orderId}`, 'warn');
        return this.publish(seen.command, key);
      }
    }

    const h = holdFor(this.symbol, req.side, req.orderType, req.price, req.quantity);
    if ('reject' in h) {
      this.say('risk', null, `rejected before any id or hold: ${h.reject}`, 'bad');
      return { ok: false, http: 422, error: h.reject, orderId: null };
    }
    const orderId = this.nextOrderId++;
    const status = this.risk.reserve(orderId, req.accountId, h.asset, h.amount);
    if (status !== 'RESERVED') {
      this.say('risk', orderId, `hold of ${h.amount} ${h.asset} refused: ${status}`, 'bad');
      return { ok: false, http: 422, error: status, orderId: null };
    }
    this.say('gateway', orderId, `accepted from account ${req.accountId}; gateway assigned order id ${orderId}`, 'info');
    this.say('risk', orderId, `risk store holds ${h.amount} ${h.asset} (available → locked)`, 'ok');

    const command: OrderCommand = {
      commandType: 'NEW_ORDER', orderId, accountId: req.accountId, side: req.side, orderType: req.orderType,
      timeInForce: req.timeInForce, stpMode: req.stpMode,
      price: req.orderType === 'MARKET' && req.side === 'SELL' ? 0 : req.price, quantity: req.quantity,
    };
    this.orders.set(orderId, {
      orderId, accountId: req.accountId, side: req.side, orderType: req.orderType, timeInForce: req.timeInForce,
      stpMode: req.stpMode, price: command.price, quantity: req.quantity, status: 'PENDING', rejectReason: 'NONE',
      filledQty: 0, remainingQty: req.quantity, offset: null,
    });
    if (key) this.idem.set(key, { state: 'PENDING', orderId, command, offset: null });
    return this.publish(command, key);
  }

  /** The durable write. 202 only after the log has the record; a timeout means "unknown", never "no". */
  private publish(command: OrderCommand, key: string | undefined): SubmitResult {
    const fault = this.logFault;
    this.logFault = 'none';
    if (fault === 'timeout-lost') {
      this.say('log', command.orderId, 'write to orders.inbound timed out (it never arrived). Hold kept. 503', 'bad');
      return { ok: false, http: 503, error: 'ORDER_LOG_UNAVAILABLE', orderId: command.orderId };
    }
    const offset = this.log.length;
    this.log.push(command);
    const rec = this.orders.get(command.orderId);
    if (rec && rec.offset == null) rec.offset = offset;
    if (fault === 'timeout-landed') {
      this.say('log', command.orderId, `write timed out, but the record did land at offset ${offset}. The gateway cannot know. Hold kept. 503`, 'bad');
      return { ok: false, http: 503, error: 'ORDER_LOG_UNAVAILABLE', orderId: command.orderId };
    }
    this.say('log', command.orderId, `logged at offset ${offset}; gateway answers 202`, 'ok');
    if (key) this.idem.set(key, { state: 'DONE', orderId: command.orderId, command, offset });
    return { ok: true, http: 202, orderId: command.orderId, offset, replayed: false };
  }

  /** A cancel needs no hold; it goes straight to the log. The engine decides whether it is allowed. */
  cancel(accountId: number, orderId: number): number {
    const offset = this.log.length;
    this.log.push({
      commandType: 'CANCEL_ORDER', orderId, accountId, side: null, orderType: null, timeInForce: null, stpMode: null,
      price: 0, quantity: 0,
    });
    this.say('log', orderId, `cancel from account ${accountId} logged at offset ${offset}`, 'info');
    return offset;
  }

  /** Appends a raw command, bypassing the gateway. For lessons that need to inject duplicates. */
  appendRaw(command: OrderCommand): number {
    this.log.push(command);
    return this.log.length - 1;
  }

  // ---- matching engine --------------------------------------------------------------------------

  private newEngine(): Engine {
    let outN = 0;
    let offset = -1;
    const engine: Engine = {
      window: new AntiReplayWindow(this.replayWindow),
      lastOffset: -1,
      sinceSnapshot: 0,
      book: new OrderBook({
        onTrade: (t) => {
          if (restoring.on) return;
          offset = t.sequence;
          this.settlementStream.push({ kind: 'TRADE', eventId: `trade-${t.tradeId}`, offset, trade: t });
          this.marketDataStream.push({
            kind: 'trade', offset, n: outN++, tradeId: t.tradeId, price: t.price, qty: t.quantity, aggressor: t.aggressorSide,
          });
          if (!this.trades.some((x) => x.tradeId === t.tradeId)) this.trades.push(t);
          this.say('trade', t.takerOrderId,
            `trade ${t.tradeId}: ${t.quantity} @ ${t.price}, taker ${t.takerOrderId} × maker ${t.makerOrderId}`, 'ok');
        },
        onOrderEvent: (e) => {
          if (restoring.on) return;
          offset = e.sequence;
          this.settlementStream.push({ kind: 'ORDER', eventId: `order-${e.orderId}-${offset}-${outN++}`, offset, event: e });
          this.noteOrderEvent(e);
        },
        onBookDiff: (d) => {
          if (restoring.on) return;
          this.marketDataStream.push({ kind: 'diff', offset: d.sequence, n: outN++, side: d.side, price: d.price, qty: d.newTotalQty });
        },
      }),
    };
    const restoring = { on: false };
    this.engineHooks.set(engine, {
      resetCounter: () => { outN = 0; },
      restoring,
    });
    return engine;
  }

  private engineHooks = new WeakMap<Engine, { resetCounter: () => void; restoring: { on: boolean } }>();

  private noteOrderEvent(e: OrderEvent): void {
    const own = e.rejectReason !== 'DUPLICATE_ORDER_ID' && e.rejectReason !== 'ORDER_NOT_FOUND' && e.rejectReason !== 'INVALID_ORDER_ID';
    const rec = this.orders.get(e.orderId);
    if (rec && own) {
      rec.status = e.status;
      rec.rejectReason = e.rejectReason;
      rec.filledQty = e.filledQty;
      rec.remainingQty = e.remainingQty;
    }
    const why = e.rejectReason !== 'NONE' ? ` (${e.rejectReason})` : '';
    const tone: Tone = e.status === 'REJECTED' ? 'bad' : e.status === 'CANCELLED' ? 'warn' : 'ok';
    const text = own
      ? `order ${e.orderId} is ${e.status}${why}: filled ${e.filledQty}, remaining ${e.remainingQty}`
      : `command about order ${e.orderId} rejected${why}; the order itself is untouched`;
    this.say('engine', e.orderId, text, tone);
  }

  engineUp(): boolean { return this.engine != null; }
  engineLag(): number { return this.engine ? this.log.length - 1 - this.engine.lastOffset : 0; }
  engineOffset(): number { return this.engine ? this.engine.lastOffset : -1; }
  snapshotOffset(): number | null { return this.snapshotStore ? this.snapshotStore.offset : null; }

  /** Applies the next input record. Returns false if there was nothing to do. */
  private engineStep(): boolean {
    const eng = this.engine;
    if (!eng) return false;
    const offset = eng.lastOffset + 1;
    if (offset >= this.log.length) return false;
    const cmd = this.log[offset];
    this.engineHooks.get(eng)!.resetCounter();

    if (cmd.commandType === 'NEW_ORDER') {
      const verdict = cmd.orderId > 0 ? eng.window.check(cmd.orderId) : 'ACCEPT';
      if (verdict === 'DUPLICATE') {
        this.duplicatesDropped++;
        this.say('engine', cmd.orderId, `offset ${offset}: order ${cmd.orderId} was already seen (anti-replay window). Second copy dropped`, 'warn');
      } else if (verdict === 'STALE') {
        this.staleRejected++;
        this.say('engine', cmd.orderId, `offset ${offset}: order ${cmd.orderId} is older than the anti-replay window (lowest judged id ${eng.window.lowest()}). Rejected as stale`, 'bad');
      } else {
        // The hold goes onto the settlement stream BEFORE any trade it could fund.
        const h = holdFor(this.symbol, cmd.side, cmd.orderType, cmd.price, cmd.quantity);
        if (!('reject' in h)) {
          this.settlementStream.push({
            kind: 'HOLD', eventId: `hold-${cmd.orderId}`, offset, orderId: cmd.orderId, accountId: cmd.accountId,
            asset: h.asset, amount: h.amount,
          });
        }
        this.say('engine', cmd.orderId, `offset ${offset}: hold announced on settlement.events, then matching order ${cmd.orderId}`, 'info');
        eng.book.process(cmd, offset);
      }
    } else {
      eng.book.process(cmd, offset);
    }

    eng.lastOffset = offset;
    eng.sinceSnapshot++;
    if (eng.sinceSnapshot >= this.snapshotInterval) this.takeSnapshot();
    // Outputs are flushed, so the consumer group may now say "this input is done".
    this.committedOffset = Math.max(this.committedOffset, offset);
    return true;
  }

  takeSnapshot(): void {
    const eng = this.engine;
    if (!eng || eng.lastOffset < 0) return;
    this.snapshotStore = { offset: eng.lastOffset, book: eng.book.snapshot(), window: eng.window.state() };
    eng.sinceSnapshot = 0;
    this.say('engine', null, `snapshot written at offset ${eng.lastOffset} (${eng.book.restingOrderCount()} resting orders)`, 'info');
  }

  /** kill -9: everything the engine held in memory is gone. Snapshot file and logs survive. */
  kill(): void {
    if (!this.engine) return;
    this.engine = null;
    this.say('engine', null, 'engine process killed: in-memory book lost', 'bad');
  }

  restart(mode: RestartMode = 'snapshot-then-replay'): RestartResult {
    const snap = this.snapshotStore;
    const afterSnapshot = snap ? snap.offset + 1 : 0;
    const resumeOffset = mode === 'snapshot-then-replay' ? afterSnapshot : Math.max(afterSnapshot, this.committedOffset + 1);
    // Retention guard: starting mid-history would silently build a wrong book, so refuse instead.
    if (resumeOffset < this.logStart) {
      this.say('engine', null, `refusing to start: must resume at offset ${resumeOffset} but the log now begins at ${this.logStart}`, 'bad');
      return { ok: false, error: 'LOG_TRUNCATED', resumeOffset, logStart: this.logStart };
    }
    const eng = this.newEngine();
    if (snap) {
      const hooks = this.engineHooks.get(eng)!;
      hooks.restoring.on = true;
      eng.book.restoreFrom(snap.book);
      hooks.restoring.on = false;
      eng.window.restore(snap.window);
    }
    eng.lastOffset = resumeOffset - 1;
    this.engine = eng;
    this.say('engine', null,
      `engine started: ${snap ? `restored snapshot of offset ${snap.offset}` : 'no snapshot'}, reading from offset ${resumeOffset}` +
      (mode === 'trust-committed-offset' && resumeOffset > afterSnapshot ? ` (skipping ${resumeOffset - afterSnapshot} records)` : ''),
      mode === 'trust-committed-offset' && resumeOffset > afterSnapshot ? 'bad' : 'ok');
    return { ok: true, resumeOffset, restoredFrom: snap ? snap.offset : null };
  }

  /** Retention deletes the oldest records: everything below `firstKept` is gone. */
  truncateLog(firstKept: number): void {
    this.logStart = Math.max(this.logStart, Math.min(firstKept, this.log.length));
  }

  // ---- ledger (settlement) ----------------------------------------------------------------------

  private addEntry(
    tradeId: number | null, orderId: number | null, accountId: number, asset: string,
    bucket: 'AVAILABLE' | 'LOCKED', delta: number, reason: LedgerEntry['reason'],
  ): void {
    this.ledgerEntries.push({ entryId: this.ledgerEntries.length + 1, tradeId, orderId, accountId, asset, bucket, delta, reason });
  }

  /** Applies one settlement event to the ledger, at most once per event id. */
  applyToLedger(ev: SettlementEvent): boolean {
    if (this.processedEvents.has(ev.eventId)) {
      this.ledgerDuplicatesIgnored++;
      return false;
    }
    this.processedEvents.add(ev.eventId);
    if (ev.kind === 'HOLD') {
      const status = this.ledger.reserve(ev.orderId, ev.accountId, ev.asset, ev.amount);
      if (status !== 'RESERVED') throw new Error(`ledger could not lock hold for order ${ev.orderId}: ${status}`);
      this.addEntry(null, ev.orderId, ev.accountId, ev.asset, 'AVAILABLE', -ev.amount, 'ORDER_HOLD');
      this.addEntry(null, ev.orderId, ev.accountId, ev.asset, 'LOCKED', ev.amount, 'ORDER_HOLD');
      this.say('ledger', ev.orderId, `ledger locks ${ev.amount} ${ev.asset} for order ${ev.orderId}`, 'ok');
    } else if (ev.kind === 'TRADE') {
      const t = ev.trade;
      const { baseAsset, quoteAsset } = this.symbol;
      const notional = t.price * t.quantity;
      this.ledger.spend(t.buyOrderId, notional);
      this.ledger.credit(t.sellerAccountId, quoteAsset, notional);
      this.ledger.spend(t.sellOrderId, t.quantity);
      this.ledger.credit(t.buyerAccountId, baseAsset, t.quantity);
      this.addEntry(t.tradeId, null, t.buyerAccountId, quoteAsset, 'LOCKED', -notional, 'TRADE_SETTLE');
      this.addEntry(t.tradeId, null, t.sellerAccountId, quoteAsset, 'AVAILABLE', notional, 'TRADE_SETTLE');
      this.addEntry(t.tradeId, null, t.sellerAccountId, baseAsset, 'LOCKED', -t.quantity, 'TRADE_SETTLE');
      this.addEntry(t.tradeId, null, t.buyerAccountId, baseAsset, 'AVAILABLE', t.quantity, 'TRADE_SETTLE');
      this.say('ledger', t.takerOrderId, `trade ${t.tradeId} settled: four ledger rows, ${notional} ${quoteAsset} ↔ ${t.quantity} ${baseAsset}`, 'ok');
    } else if (releasesHold(ev.event.status, ev.event.rejectReason)) {
      const before = this.ledger.hold(ev.event.orderId);
      const released = this.ledger.release(ev.event.orderId);
      if (before && released > 0) {
        this.addEntry(null, before.orderId, before.accountId, before.asset, 'LOCKED', -released, 'ORDER_RELEASE');
        this.addEntry(null, before.orderId, before.accountId, before.asset, 'AVAILABLE', released, 'ORDER_RELEASE');
        this.say('ledger', before.orderId, `order ${before.orderId} finished: ${released} ${before.asset} unspent hold released`, 'ok');
      }
    }
    return true;
  }

  /** Applies one settlement event to the risk store (the risk-sync consumer). */
  applyToRisk(ev: SettlementEvent): boolean {
    if (this.riskApplied.has(ev.eventId)) {
      this.riskDuplicatesIgnored++;
      return false;
    }
    this.riskApplied.add(ev.eventId);
    if (ev.kind === 'TRADE') {
      const t = ev.trade;
      const notional = t.price * t.quantity;
      this.risk.spend(t.buyOrderId, notional);
      this.risk.spend(t.sellOrderId, t.quantity);
      this.risk.credit(t.sellerAccountId, this.symbol.quoteAsset, notional);
      this.risk.credit(t.buyerAccountId, this.symbol.baseAsset, t.quantity);
      this.say('risksync', t.takerOrderId, `risk store applied trade ${t.tradeId}`, 'ok');
    } else if (ev.kind === 'ORDER' && releasesHold(ev.event.status, ev.event.rejectReason)) {
      const before = this.risk.hold(ev.event.orderId);
      const released = this.risk.release(ev.event.orderId);
      if (before && released > 0) {
        this.say('risksync', before.orderId, `risk store released ${released} ${before.asset} for order ${before.orderId}`, 'ok');
      }
    }
    // HOLD needs nothing here: the gateway already reserved it in the risk store.
    return true;
  }

  // ---- market data ------------------------------------------------------------------------------

  private applyMarketData(ev: MarketDataEvent): void {
    // Replays after a crash re-send events with the same (offset, n); the view applies each once.
    if (ev.offset < this.mdSeen.offset || (ev.offset === this.mdSeen.offset && ev.n <= this.mdSeen.n)) {
      this.mdDuplicatesIgnored++;
      return;
    }
    this.mdSeen = { offset: ev.offset, n: ev.n };
    if (ev.kind === 'diff') {
      if (ev.qty <= 0) this.l2[ev.side].delete(ev.price);
      else this.l2[ev.side].set(ev.price, ev.qty);
    } else {
      this.tape.push({ tradeId: ev.tradeId, price: ev.price, qty: ev.qty, aggressor: ev.aggressor });
    }
  }

  /** The L2 view built only from the market-data stream. [price, qty], best first. */
  l2View(side: Side): Array<[number, number]> {
    const rows = [...this.l2[side].entries()];
    rows.sort((a, b) => (side === 'BUY' ? b[0] - a[0] : a[0] - b[0]));
    return rows;
  }

  // ---- driving the pipeline ---------------------------------------------------------------------

  /** Work waiting at each stage. */
  pending(): { engine: number; ledger: number; riskSync: number; marketData: number; total: number } {
    const engine = this.engineLag();
    const ledger = this.settlementStream.length - this.ledgerPos;
    const riskSync = this.settlementStream.length - this.riskSyncPos;
    const marketData = this.marketDataStream.length - this.marketDataPos;
    return { engine, ledger, riskSync, marketData, total: engine + ledger + riskSync + marketData };
  }

  /**
   * Does one unit of work. Downstream stages go first, so one order visibly flows all the way through
   * before the engine picks up the next record. Returns the stage that worked, or null when idle.
   */
  step(): Stage | null {
    if (this.marketDataPos < this.marketDataStream.length) {
      // Fan-out is not the interesting part of a step: drain everything the last record produced.
      while (this.marketDataPos < this.marketDataStream.length) this.applyMarketData(this.marketDataStream[this.marketDataPos++]);
      return 'marketdata';
    }
    if (this.ledgerPos < this.settlementStream.length) {
      this.applyToLedger(this.settlementStream[this.ledgerPos++]);
      return 'ledger';
    }
    if (this.riskSyncPos < this.settlementStream.length) {
      this.applyToRisk(this.settlementStream[this.riskSyncPos++]);
      return 'risksync';
    }
    if (this.engineStep()) return 'engine';
    return null;
  }

  /** Runs until every stage is idle (or the engine is down and the rest has caught up). */
  drain(maxSteps = 1_000_000): number {
    let n = 0;
    while (n < maxSteps && this.step() != null) n++;
    return n;
  }

  // ---- read side --------------------------------------------------------------------------------

  /** The engine's own book. Empty while the engine is down. */
  bookLevels(side: Side): LevelView[] { return this.engine ? this.engine.book.levels(side) : []; }
  bookSnapshot(): OrderBookSnapshot | null { return this.engine ? this.engine.book.snapshot() : null; }
  restingOrderCount(): number { return this.engine ? this.engine.book.restingOrderCount() : 0; }
  bestBid(): number { return this.engine ? this.engine.book.bestBidPrice() : 0; }
  bestAsk(): number { return this.engine ? this.engine.book.bestAskPrice() : 0; }
  replayState(): AntiReplayState | null { return this.engine ? this.engine.window.state() : null; }
  openOrders(accountId?: number): OrderRecord[] {
    return [...this.orders.values()].filter(
      (o) => (accountId == null || o.accountId === accountId) && (o.status === 'ACCEPTED' || o.status === 'PARTIALLY_FILLED'));
  }
  accountIds(): number[] {
    return [...new Set(this.ledger.entries().map((e) => e.accountId))].sort((a, b) => a - b);
  }
  /** Sum of available + locked across all accounts for one asset, in one of the two books. */
  total(book: 'risk' | 'ledger', asset: string): number {
    return this[book].entries().filter((e) => e.asset === asset).reduce((s, e) => s + e.available + e.locked, 0);
  }

  private say(stage: Stage, orderId: number | null, text: string, tone: Tone): void {
    this.trace.push({ n: this.traceN++, stage, orderId, text, tone });
    if (this.trace.length > this.traceLimit) this.trace.splice(0, this.trace.length - this.traceLimit);
  }
}

/** Resting orders reduced to what must match for two books to be "identical". */
export function bookFingerprint(s: OrderBookSnapshot | null): string {
  if (!s) return 'down';
  const f = (o: { orderId: number; price: number; remainingQty: number }) => `${o.orderId}@${o.price}x${o.remainingQty}`;
  return `T${s.lastTradeId}|B:${s.bids.map(f).join(',')}|A:${s.asks.map(f).join(',')}`;
}

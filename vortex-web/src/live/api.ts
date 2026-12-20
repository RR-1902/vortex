// The one place that knows the live HTTP and WebSocket contract. If the server's contract drifts, fix it here.
//
// All URLs are relative (/api/..., /ws/...): in development Vite proxies them to the gateway (8080) and
// the market-data gateway (8081); in production nginx does the same (see ../../nginx.conf).
// Prices and quantities are fixed-point integers; use priceScale / qtyScale from /symbols to format them.

import type { OrderStatus, OrderType, Side, StpMode, TimeInForce } from '../sim/types';

export interface SymbolInfo {
  symbolId: number; symbol: string; baseAsset: string; quoteAsset: string; priceScale: number; qtyScale: number;
}
/** Integers with at least this many digits are delivered as strings (2^53 has 16 digits). */
const BIG_INTEGER_DIGITS = 16;

/**
 * Puts quotes around every integer literal of 16 or more digits that stands where a JSON value stands, and
 * leaves everything else byte for byte as it was. It walks the text once and knows when it is inside a string
 * (including escaped quotes and backslashes), so digits inside a string value or a key are never touched.
 * Numbers with a fraction or an exponent are left alone: they are not amounts.
 * Returns the same string object when there was nothing to quote.
 */
export function quoteBigIntegers(text: string): string {
  let out = '';
  let copied = 0; // text[0..copied) is already in `out`
  const n = text.length;
  let i = 0;
  while (i < n) {
    const c = text.charCodeAt(i);
    if (c === 0x22 /* " */) {
      i++;
      while (i < n) {
        const s = text.charCodeAt(i);
        if (s === 0x5c /* \ */) i += 2;
        else if (s === 0x22) break;
        else i++;
      }
      i++; // past the closing quote (or the end of a broken document, which JSON.parse will reject)
      continue;
    }
    const isDigit = c >= 0x30 && c <= 0x39;
    if (isDigit || c === 0x2d /* - */) {
      const start = i;
      if (c === 0x2d) i++;
      const digitsFrom = i;
      while (i < n && text.charCodeAt(i) >= 0x30 && text.charCodeAt(i) <= 0x39) i++;
      const digits = i - digitsFrom;
      const next = i < n ? text.charCodeAt(i) : 0;
      const integer = next !== 0x2e /* . */ && next !== 0x65 /* e */ && next !== 0x45 /* E */;
      if (!integer) {
        // skip the rest of the number: fraction and exponent characters are never the start of a string
        while (i < n && /[0-9.eE+-]/.test(text[i])) i++;
      } else if (digits >= BIG_INTEGER_DIGITS) {
        out += text.slice(copied, start) + '"' + text.slice(start, i) + '"';
        copied = i;
      }
      if (i === start) i++; // a lone "-": not ours to judge
      continue;
    }
    i++;
  }
  return copied === 0 ? text : out + text.slice(copied);
}

/**
 * JSON.parse that does not round large integers: any integer of 16 or more digits is delivered as a string.
 *
 * The text is first parsed as it is, so a document that is not valid JSON fails exactly as JSON.parse fails
 * (quoting can never turn an invalid document into a valid one). Only then, and only if it contains such an
 * integer, is it parsed again with those literals quoted by {@link quoteBigIntegers}; that pass cannot break
 * a valid document, so there is no fallback to a parse that rounds.
 */
export function parseJson(text: string): unknown {
  const plain: unknown = JSON.parse(text);
  const quoted = quoteBigIntegers(text);
  return quoted === text ? plain : JSON.parse(quoted);
}

/**
 * Amounts are integers in the asset's smallest unit and can exceed 2^53, which a JSON number cannot hold
 * exactly. {@link parseJson} delivers integers of 16 or more digits as strings; format them with
 * `src/live/amounts.ts`, never with arithmetic on a `number`.
 */
export interface BalanceRow { asset: string; available: number | string; locked: number | string }
export interface DemoSession { accountId: number; token: string; expiresAt: number; balances: BalanceRow[] }
export interface PlaceOrderBody {
  symbol: string; side: Side; orderType: OrderType; timeInForce: TimeInForce; stpMode: StpMode;
  /** LIMIT: limit price. MARKET BUY: the quote spending cap. */
  price: number; quantity: number;
}
export interface OrderAck { orderId: number; status: 'ACCEPTED' }
export interface CancelAck { orderId: number; status: 'CANCEL_ACCEPTED' }
export interface OrderView {
  orderId: number; symbol: string; side: Side; status: OrderStatus; rejectReason: string;
  price: number; originalQty: number; filledQty: number; remainingQty: number; sequence: number;
}
export interface BookSnapshot { symbol: string; sequence: number; bids: Array<[number, number]>; asks: Array<[number, number]> }

export interface DiffFrame { type: 'diff'; symbol: string; side: Side; price: number; qty: number; seq: number }
export interface TradeFrame { type: 'trade'; symbol: string; tradeId: number; price: number; qty: number; aggressor: Side; seq: number }
export type Frame = DiffFrame | TradeFrame;

/** A non-2xx answer. `code` is the server's `error` field (e.g. INSUFFICIENT_FUNDS) or HTTP_<status>. */
export class ApiError extends Error {
  constructor(readonly status: number, readonly code: string, message: string) {
    super(message);
    this.name = 'ApiError';
  }
  /** 503 ORDER_LOG_UNAVAILABLE: the outcome is unknown; sending again with the same Idempotency-Key is safe. */
  get retryable(): boolean { return this.status === 503; }
}

const BASE = '/api';

async function call<T>(path: string, init: RequestInit = {}, token?: string): Promise<T> {
  const headers = new Headers(init.headers);
  headers.set('Accept', 'application/json');
  if (init.body != null) headers.set('Content-Type', 'application/json');
  if (token) headers.set('Authorization', `Bearer ${token}`);
  let res: Response;
  try {
    res = await fetch(BASE + path, { ...init, headers });
  } catch (e) {
    throw new ApiError(0, 'NETWORK', e instanceof Error ? e.message : 'network error');
  }
  const text = await res.text();
  let body: unknown = null;
  try { body = text ? parseJson(text) : null; } catch { /* not JSON: e.g. an HTML page from a static host */ }
  if (!res.ok) {
    const b = (body ?? {}) as { error?: string; message?: string };
    throw new ApiError(res.status, b.error ?? `HTTP_${res.status}`, b.message ?? res.statusText ?? 'request failed');
  }
  if (body == null) throw new ApiError(res.status, 'NOT_JSON', 'the server did not answer with JSON');
  return body as T;
}

export function newIdempotencyKey(): string {
  return typeof crypto !== 'undefined' && 'randomUUID' in crypto
    ? crypto.randomUUID()
    : `k-${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}`;
}

export const api = {
  /** Resolves true only for `200 {"status":"ok"}`. Never throws. */
  async health(signal?: AbortSignal): Promise<boolean> {
    try {
      const r = await call<{ status?: string }>('/health', { signal });
      return r.status === 'ok';
    } catch {
      return false;
    }
  },
  symbols: () => call<SymbolInfo[]>('/v1/symbols'),
  /** Creates a funded demo account. 404 when the server has demo mode off. */
  demoSession: () => call<DemoSession>('/v1/demo/session', { method: 'POST' }),
  balances: (token: string) => call<BalanceRow[]>('/v1/balances', {}, token),
  placeOrder: (token: string, body: PlaceOrderBody, idempotencyKey: string) =>
    call<OrderAck>('/v1/orders', { method: 'POST', body: JSON.stringify(body), headers: { 'Idempotency-Key': idempotencyKey } }, token),
  cancelOrder: (token: string, orderId: number, symbol: string, idempotencyKey: string) =>
    call<CancelAck>(`/v1/orders/${orderId}?symbol=${encodeURIComponent(symbol)}`, { method: 'DELETE', headers: { 'Idempotency-Key': idempotencyKey } }, token),
  orders: (token: string, limit = 50) => call<OrderView[]>(`/v1/orders?limit=${limit}`, {}, token),
  orderBook: (symbol: string, depth = 25) => call<BookSnapshot>(`/v1/orderbook/${encodeURIComponent(symbol)}?depth=${depth}`),
};

/**
 * Places an order and, if the gateway answers 503 (order log unreachable, outcome unknown), sends the
 * very same request again with the same Idempotency-Key. That is safe by design: see the "Safe retries" lesson.
 */
export async function placeOrderWithRetry(
  token: string, body: PlaceOrderBody, opts: { attempts?: number; onRetry?: (attempt: number) => void } = {},
): Promise<OrderAck> {
  const key = newIdempotencyKey();
  const attempts = opts.attempts ?? 4;
  for (let i = 1; ; i++) {
    try {
      return await api.placeOrder(token, body, key);
    } catch (e) {
      if (!(e instanceof ApiError) || !e.retryable || i >= attempts) throw e;
      opts.onRetry?.(i);
      await new Promise((r) => setTimeout(r, 300 * 2 ** (i - 1)));
    }
  }
}

export function marketDataUrl(): string {
  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${proto}//${location.host}/ws/market-data`;
}

export type FeedStatus = 'connecting' | 'open' | 'closed';

/**
 * The market-data WebSocket with reconnect and backoff. `onOpen` fires on every (re)connect so the caller
 * can fetch a fresh REST snapshot; frames that arrive meanwhile should be buffered by the caller (LiveBook does).
 */
export class MarketDataFeed {
  private ws: WebSocket | null = null;
  private timer: number | undefined;
  private attempt = 0;
  private stopped = false;

  constructor(private readonly handlers: {
    onFrame: (f: Frame) => void; onStatus: (s: FeedStatus) => void; onOpen: () => void;
  }, private readonly url: string = marketDataUrl()) {}

  start(): void {
    this.stopped = false;
    this.connect();
  }

  stop(): void {
    this.stopped = true;
    window.clearTimeout(this.timer);
    this.ws?.close();
    this.ws = null;
  }

  private connect(): void {
    if (this.stopped) return;
    this.handlers.onStatus('connecting');
    let ws: WebSocket;
    try {
      ws = new WebSocket(this.url);
    } catch {
      this.retryLater();
      return;
    }
    this.ws = ws;
    ws.onopen = () => {
      this.attempt = 0;
      this.handlers.onStatus('open');
      this.handlers.onOpen();
    };
    ws.onmessage = (ev) => {
      if (typeof ev.data !== 'string') return;
      try {
        const f = parseJson(String(ev.data)) as Frame;
        if (f && (f.type === 'diff' || f.type === 'trade')) this.handlers.onFrame(f);
      } catch { /* ignore a frame that is not JSON */ }
    };
    ws.onclose = () => {
      if (this.ws !== ws) return;
      this.ws = null;
      this.handlers.onStatus('closed');
      this.retryLater();
    };
    ws.onerror = () => ws.close();
  }

  private retryLater(): void {
    if (this.stopped) return;
    const delay = Math.min(10_000, 500 * 2 ** this.attempt++) * (0.75 + Math.random() * 0.5);
    this.timer = window.setTimeout(() => this.connect(), delay);
  }
}

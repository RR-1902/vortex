import { useCallback, useEffect, useRef, useState } from 'react';
import { Link } from 'react-router-dom';
import { Kinetic } from '../components/Kinetic';
import { OrderForm, type OrderDraft } from '../components/OrderForm';
import { DepthLadder, Tag, Tape } from '../components/ui';
import { balanceScale, formatScaled, isExact, isZero, parseScaledSafe, quoteScale, type Amount } from '../live/amounts';
import { useInterval, useTitle } from '../lib/hooks';
import {
  api, ApiError, MarketDataFeed, newIdempotencyKey, placeOrderWithRetry,
  type BalanceRow, type DemoSession, type FeedStatus, type OrderView, type SymbolInfo, type TradeFrame,
} from '../live/api';
import { LiveBook } from '../live/book';

type Health = 'checking' | 'up' | 'down';
const START_CMD = 'docker compose --profile app up -d --build';
const SESSION_KEY = 'vortex-demo-session';

function loadSession(): DemoSession | null {
  try {
    const s = JSON.parse(sessionStorage.getItem(SESSION_KEY) ?? 'null') as DemoSession | null;
    return s && s.token && s.expiresAt * 1000 > Date.now() ? s : null;
  } catch {
    return null;
  }
}

function explain(e: unknown): string {
  if (!(e instanceof ApiError)) return 'Something went wrong in the page. Try again.';
  switch (e.code) {
    case 'INSUFFICIENT_FUNDS': return 'Not enough available funds to cover the hold for this order. Lower the size or cancel an open order.';
    case 'ORDER_LOG_UNAVAILABLE': return 'The order log could not be reached after several tries. The order may or may not be in the log; check your orders below before sending it again.';
    case 'NETWORK': return 'The stack stopped answering. Check that it is still running.';
    default:
      if (e.status === 401) return 'The demo session has expired. Start a new one.';
      if (e.status === 429) return 'Too many requests. Wait a moment and try again.';
      if (e.status === 404) return 'The server does not offer this (demo mode may be switched off).';
      return `${e.code}: ${e.message}`;
  }
}

/** The desk's shape while the stack or its first data is still on the way. */
function DeskSkeleton({ label }: { label: string }) {
  const rows = (n: number) => Array.from({ length: n }, (_, i) => <div className="skel skel--row" key={i} style={{ width: `${92 - ((i * 13) % 30)}%` }} />);
  return (
    <div className="desk" aria-busy="true">
      <p className="sr-only" role="status">{label}</p>
      <div className="panel stack">{rows(5)}</div>
      <div className="panel stack">{rows(9)}</div>
      <div className="panel stack">{rows(6)}</div>
    </div>
  );
}

export function Live() {
  useTitle('Live');
  const [health, setHealth] = useState<Health>('checking');
  const [copied, setCopied] = useState(false);

  const check = useCallback(async () => {
    const ok = await api.health();
    setHealth(ok ? 'up' : 'down');
  }, []);
  useEffect(() => { void check(); }, [check]);
  useInterval(() => { void check(); }, 5000);

  return (
    <div className="stack-lg" style={{ gap: '1.25rem' }}>
      <header className="stack" style={{ gap: '0.5rem' }}>
        <Kinetic as="h1" className="page-title" text="Live" />
        <p className="lede">
          This page talks to a running Vortex stack: the real gateway, Kafka, the matching engine, PostgreSQL, Redis
          and the WebSocket feed. For the same thing without a server, use the <Link to="/playground">playground</Link>.
        </p>
      </header>

      <div className="row">
        <span className={`dot ${health === 'up' ? 'dot--ok' : health === 'down' ? 'dot--bad' : 'dot--warn'}`} aria-hidden="true" />
        {/* Only the state itself is a live region, so the 5-second poll says nothing unless it changes. */}
        <b role="status">{health === 'up' ? 'Connected to the stack' : health === 'down' ? 'Not connected' : 'Looking for the stack…'}</b>
        <span className="small muted"><code>GET /api/health</code>, checked every 5 seconds</span>
      </div>

      {health === 'down' ? (
        <section className="notice notice--bad" aria-labelledby="lv-down">
          <h2 className="h3" id="lv-down">No Vortex stack is answering at this address</h2>
          <p>
            That is expected on the hosted copy of this site, which is static files only. To use this page, clone the
            repository, copy <code>.env.example</code> to <code>.env</code>, and start everything from the repository root:
          </p>
          <div className="row">
            <pre style={{ flex: '1 1 18rem' }} tabIndex={0} aria-label="Start command"><code>{START_CMD}</code></pre>
            <button type="button" className="btn" onClick={() => { void navigator.clipboard?.writeText(START_CMD).then(() => setCopied(true)); }}>
              {copied ? 'Copied' : 'Copy the command'}
            </button>
          </div>
          <p className="small muted">
            Then open the web container's address, or run <code>npm run dev</code> in <code>vortex-web/</code>, which
            forwards <code>/api</code> to port 8080 and <code>/ws</code> to port 8081. This page reconnects by itself.
          </p>
          <div className="row">
            <button type="button" className="btn btn--primary" onClick={() => { setHealth('checking'); void check(); }}>Check again now</button>
            <Link className="btn" to="/playground">Use the in-browser playground instead</Link>
          </div>
        </section>
      ) : null}

      {health === 'checking' ? <DeskSkeleton label="Looking for the stack" /> : null}
      {health === 'up' ? <Desk /> : null}
    </div>
  );
}

function Desk() {
  const [symbols, setSymbols] = useState<SymbolInfo[]>([]);
  const [symbolName, setSymbolName] = useState<string | null>(null);
  const [session, setSession] = useState<DemoSession | null>(loadSession);
  const [balances, setBalances] = useState<BalanceRow[]>([]);
  const [orders, setOrders] = useState<OrderView[]>([]);
  const [feed, setFeed] = useState<FeedStatus>('connecting');
  const [trades, setTrades] = useState<TradeFrame[]>([]);
  const [, setTick] = useState(0);
  const [busy, setBusy] = useState(false);
  const [note, setNote] = useState<{ tone: 'ok' | 'bad' | 'warn'; text: string } | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const book = useRef<LiveBook | null>(null);

  useEffect(() => {
    let alive = true;
    api.symbols().then((s) => {
      if (!alive) return;
      setSymbols(s);
      setSymbolName((cur) => cur ?? s[0]?.symbol ?? null);
    }).catch((e) => alive && setLoadError(explain(e)));
    return () => { alive = false; };
  }, []);

  const sym = symbols.find((s) => s.symbol === symbolName) ?? null;

  // Market data: on every (re)connect, buffer diffs, fetch the REST snapshot, then apply newer diffs.
  useEffect(() => {
    if (!symbolName) return;
    const b = new LiveBook(symbolName);
    book.current = b;
    setTrades([]);
    let alive = true;
    const f = new MarketDataFeed({
      onStatus: (s) => alive && setFeed(s),
      onOpen: () => {
        b.awaitSnapshot();
        api.orderBook(symbolName, 25).then((snap) => { if (alive) { b.applySnapshot(snap); setTick((t) => t + 1); } })
          .catch((e) => alive && setLoadError(explain(e)));
      },
      onFrame: (frame) => {
        if (frame.symbol !== symbolName) return;
        if (frame.type === 'diff') { if (b.applyDiff(frame)) setTick((t) => t + 1); }
        else setTrades((t) => [...t.slice(-79), frame]);
      },
    });
    f.start();
    return () => { alive = false; f.stop(); };
  }, [symbolName]);

  const token = session?.token ?? null;
  const refresh = useCallback(async () => {
    if (!token) return;
    try {
      const [b, o] = await Promise.all([api.balances(token), api.orders(token, 50)]);
      setBalances(b);
      setOrders(o);
    } catch (e) {
      if (e instanceof ApiError && e.status === 401) {
        sessionStorage.removeItem(SESSION_KEY);
        setSession(null);
        setNote({ tone: 'warn', text: 'The demo session has expired. Start a new one.' });
      }
    }
  }, [token]);
  useEffect(() => { void refresh(); }, [refresh]);
  useInterval(() => { void refresh(); }, token ? 2000 : null);

  async function startSession() {
    setBusy(true);
    try {
      const s = await api.demoSession();
      // The token is a short-lived demo credential created by this page; it lives only in this tab.
      sessionStorage.setItem(SESSION_KEY, JSON.stringify(s));
      setSession(s);
      setBalances(s.balances);
      setNote({ tone: 'ok', text: `Demo account ${s.accountId} created and funded.` });
    } catch (e) {
      setNote({ tone: 'bad', text: explain(e) });
    } finally {
      setBusy(false);
    }
  }

  async function place(d: OrderDraft) {
    if (!token || !sym) return;
    const marketSell = d.orderType === 'MARKET' && d.side === 'SELL';
    // A limit price is in price units. A market buy's spending cap is an amount of quote currency, which
    // the engine counts in price * quantity units.
    const cap = d.orderType === 'MARKET' && d.side === 'BUY';
    const price = marketSell ? 0 : parseScaledSafe(d.price, cap ? quoteScale(sym.priceScale, sym.qtyScale) : sym.priceScale);
    const quantity = parseScaledSafe(d.quantity, sym.qtyScale);
    if (quantity == null || price == null) {
      setNote({ tone: 'bad', text: `Enter ${cap ? 'an amount' : 'a price'} and a quantity greater than zero, with no more decimal places than this market has, and small enough to send exactly.` });
      return;
    }
    setBusy(true);
    try {
      const ack = await placeOrderWithRetry(token, {
        symbol: sym.symbol, side: d.side, orderType: d.orderType, timeInForce: d.timeInForce, stpMode: d.stpMode, price, quantity,
      }, { onRetry: (i) => setNote({ tone: 'warn', text: `The order log did not confirm (attempt ${i}). Sending the same order again with the same Idempotency-Key.` }) });
      setNote({ tone: 'ok', text: `Accepted. The gateway assigned order id ${ack.orderId}.` });
      void refresh();
    } catch (e) {
      setNote({ tone: 'bad', text: explain(e) });
    } finally {
      setBusy(false);
    }
  }

  async function cancel(o: OrderView) {
    if (!token) return;
    try {
      await api.cancelOrder(token, o.orderId, o.symbol, newIdempotencyKey());
      setNote({ tone: 'ok', text: `Cancel for order ${o.orderId} accepted. The engine decides whether it is still open.` });
      void refresh();
    } catch (e) {
      setNote({ tone: 'bad', text: explain(e) });
    }
  }

  if (loadError && symbols.length === 0) {
    return <p className="notice notice--bad" role="alert">Could not load the list of markets. {loadError}</p>;
  }
  if (!sym) return <DeskSkeleton label="Loading markets" />;

  const fp = (v: Amount) => formatScaled(v, sym.priceScale);
  const fq = (v: Amount) => formatScaled(v, sym.qtyScale, 6);
  // A base balance counts in quantity units; a quote balance in price * quantity units. An asset no known
  // market trades has no scale to apply, so its raw integer is shown and marked as such.
  const balance = (asset: string, v: Amount) => {
    const scale = balanceScale(asset, symbols, sym);
    return scale == null ? `${formatScaled(v, 1)} (raw units)` : formatScaled(v, scale, 8);
  };
  const inexact = balances.some((x) => !isExact(x.available) || !isExact(x.locked));
  const b = book.current;
  const open = (o: OrderView) => o.status === 'ACCEPTED' || o.status === 'PARTIALLY_FILLED';

  return (
    <>
      <div className="toolbar" role="group" aria-label="Market and session">
        <label className="field" style={{ gridAutoFlow: 'column', alignItems: 'center', gap: '0.5rem' }}>
          <span>Market</span>
          <select value={sym.symbol} onChange={(e) => setSymbolName(e.target.value)}>
            {symbols.map((s) => <option key={s.symbol}>{s.symbol}</option>)}
          </select>
        </label>
        <span className="row small" role="status">
          <span className={`dot ${feed === 'open' ? 'dot--ok' : 'dot--warn'}`} aria-hidden="true" />
          {feed === 'open' ? 'Market data streaming' : feed === 'connecting' ? 'Connecting to market data…' : 'Market data disconnected, retrying'}
        </span>
        <span className="grow" />
        {session
          ? <span className="small">Demo account <b className="num">{session.accountId}</b></span>
          : <button type="button" className="btn btn--primary" onClick={() => { void startSession(); }} disabled={busy}>Create a demo account</button>}
      </div>

      <div role="status">
        {note ? <p className={`notice notice--in${note.tone === 'warn' ? '' : ` notice--${note.tone}`} small`} key={note.text}>{note.text}</p> : null}
      </div>

      <div className="desk">
        <section className="panel" aria-labelledby="lv-form">
          <h2 className="h3" id="lv-form">Place an order</h2>
          {session ? (
            <OrderForm quote={sym.quoteAsset} base={sym.baseAsset} busy={busy} onSubmit={(d) => { void place(d); }} />
          ) : (
            <div className="stack">
              <p className="muted">Create a demo account first. The server funds it with test balances and returns a short-lived token.</p>
              <button type="button" className="btn btn--primary" onClick={() => { void startSession(); }} disabled={busy}>Create a demo account</button>
            </div>
          )}
        </section>

        <section className="panel" aria-labelledby="lv-book">
          <div className="panel__head"><h2 className="h3" id="lv-book">Order book: {sym.symbol}</h2><span className="small muted num">sequence {b && b.ready() ? b.lastSeq : '–'}</span></div>
          {b && b.ready()
            ? <DepthLadder bids={b.levels('BUY', 12)} asks={b.levels('SELL', 12)} depth={12} fmtPrice={fp} fmtQty={fq} />
            : (
              <div className="stack" style={{ gap: '0.4rem' }} aria-busy="true">
                <p className="sr-only" role="status">Waiting for the first order book snapshot</p>
                {Array.from({ length: 10 }, (_, i) => <div className="skel skel--row" key={i} />)}
              </div>
            )}
        </section>

        <section className="panel" aria-labelledby="lv-tape">
          <h2 className="h3" id="lv-tape">Trades</h2>
          <Tape trades={trades.map((t) => ({ id: `${t.tradeId}`, price: t.price, qty: t.qty, aggressor: t.aggressor }))} fmtPrice={fp} fmtQty={fq} />
        </section>
      </div>

      {session ? (
        <div className="bench bench--2">
          <section className="panel" aria-labelledby="lv-bal">
            <h2 className="h3" id="lv-bal">Balances</h2>
            {balances.length === 0 ? <p className="muted">No balances yet.</p> : (
              <table className="t">
                <thead><tr><th>Asset</th><th className="r">Available</th><th className="r">Locked in open orders</th></tr></thead>
                <tbody>
                  {balances.map((x) => (
                    <tr key={x.asset}><td>{x.asset}</td><td className="r">{balance(x.asset, x.available)}</td><td className={`r${isZero(x.locked) ? '' : ' hold'}`}>{balance(x.asset, x.locked)}</td></tr>
                  ))}
                </tbody>
              </table>
            )}
            {inexact ? (
              <p className="small hold" style={{ marginTop: '0.5rem' }}>
                At least one amount is larger than 2^53 and arrived as a JSON number, so its last digits may be rounded.
              </p>
            ) : null}
            <p className="small muted" style={{ marginTop: '0.5rem' }}>
              A buy locks price × quantity until it trades or is cancelled. Why: <Link to="/learn/holds">holding funds before accepting an order</Link>.
            </p>
          </section>
          <section className="panel" aria-labelledby="lv-orders">
            <h2 className="h3" id="lv-orders">My recent orders</h2>
            {orders.length === 0 ? <p className="muted">No orders yet. Place one and it appears here.</p> : (
              <div className="scroll-x" style={{ maxHeight: '22rem', overflowY: 'auto' }} tabIndex={0} role="region" aria-label="My recent orders">
                <table className="t">
                  <thead><tr><th>Order</th><th>Side</th><th className="r">Price</th><th className="r">Filled / size</th><th>Status</th><th><span className="sr-only">Actions</span></th></tr></thead>
                  <tbody>
                    {orders.map((o) => (
                      <tr key={o.orderId}>
                        <td>#{o.orderId}</td>
                        <td className={o.side === 'BUY' ? 'buy' : 'sell'}>{o.side === 'BUY' ? 'buy' : 'sell'}</td>
                        <td className="r">{fp(o.price)}</td>
                        <td className="r">{fq(o.filledQty)} / {fq(o.originalQty)}</td>
                        <td>
                          <Tag tone={o.status === 'FILLED' ? 'ok' : o.status === 'REJECTED' ? 'bad' : o.status === 'CANCELLED' ? 'warn' : 'info'}>{o.status.replace('_', ' ').toLowerCase()}</Tag>
                          {o.rejectReason && o.rejectReason !== 'NONE' ? <span className="small muted"> {o.rejectReason}</span> : null}
                        </td>
                        <td className="r">{open(o) ? <button type="button" className="btn btn--sm btn--danger" onClick={() => { void cancel(o); }}>Cancel</button> : null}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>
        </div>
      ) : null}
    </>
  );
}

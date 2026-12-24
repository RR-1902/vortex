import { useState, useSyncExternalStore } from 'react';
import { Link } from 'react-router-dom';
import { LESSONS } from '../lessons/list';
import { BENCH, figure, unitLabel } from '../lib/bench';
import { n } from '../lib/format';
import { useInterval, useReducedMotion, useTitle, type Theme } from '../lib/hooks';
import { LogMap, price, WINDOW } from '../market/LogMap';
import { marketSession, type Level, type MarketSession } from '../market/session';
import type { Side } from '../sim/types';

const ROWS = 8;

export function Market({ theme }: { theme: Theme }) {
  useTitle('');
  const s = marketSession();
  const version = useSyncExternalStore(s.subscribe, s.getVersion);
  const reduced = useReducedMotion();
  const [running, setRunning] = useState(!reduced);
  const [picked, setPicked] = useState<number | null>(null); // null follows the newest record
  const last = s.length - 1;
  const first = Math.max(0, s.length - WINDOW);
  const cursor = picked == null ? last : Math.min(last, Math.max(first, picked));

  // With no engine the orders keep coming even if the market was paused: that is the point being shown.
  useInterval(() => { if (!document.hidden) s.step(); }, running || s.down ? 600 : null);

  const crash = s.lastCrash;
  const kill = () => { setPicked(null); s.kill(); };
  const restart = () => { setPicked(null); s.restart(); };

  return (
    <div className="market">
      <div className="market__top">
        <h1>{s.down ? <>The engine is dead.<br />Orders still arrive.</> : <>The engine died here.<br />The book did not.</>}</h1>
        {crash ? (
          <dl className="market__facts" aria-label={s.down ? 'This outage' : 'The last crash'}>
            <div><dd>{s.down ? s.waiting : (crash.restartedAt ?? 0) - crash.killedAt}</dd><dt>orders arrived while the engine was dead</dt></div>
            <div><dd>{s.down ? '–' : crash.replayed}</dd><dt>older ones replayed from the snapshot</dt></div>
            <div><dd>{crash.identical == null ? '–' : crash.identical ? 0 : 'Some'}</dd><dt>differences from an engine that never died</dt></div>
          </dl>
        ) : null}
      </div>

      <section className="plate" aria-label="Order book over the order log">
        <div className="map"><LogMap session={s} cursor={cursor} onPick={(r) => setPicked(r >= last ? null : r)} version={version} theme={theme} /></div>
        <BookAt session={s} record={cursor} />
      </section>

      <div className="market__controls">
        {s.down
          ? <button type="button" className="btn btn--primary" onClick={restart}>Start the engine again</button>
          : <button type="button" className="btn btn--kill" onClick={kill}>Kill the matching engine</button>}
        <button type="button" className="btn" onClick={() => setRunning(!running)} disabled={s.down}>{running ? 'Pause the market' : 'Run the market'}</button>
        <label className="market__scrub"><span className="sr-only">Record in the order log</span>
          <input type="range" min={first} max={last} value={cursor} onChange={(e) => { const v = +e.target.value; setPicked(v >= last ? null : v); }} />
        </label>
        {picked != null ? <button type="button" className="btn" onClick={() => setPicked(null)}>Back to now</button> : null}
      </div>
      <p className="sr-only" role="status">{s.down ? 'The matching engine is down.' : crash?.identical ? 'The matching engine is running. Its book is identical to one that never stopped.' : ''}</p>

      <ul className="market__key" aria-label="Key">
        <li><i className="k-heat k-heat--bid" />buy quantity waiting</li><li><i className="k-heat k-heat--ask" />sell quantity waiting</li>
        <li><i className="k-trade" />trade, area is quantity</li><li><i className="k-snap" />snapshot of the book</li>
        <li><i className="k-dead" />no engine</li><li><i className="k-you" />your order, waiting</li>
      </ul>

      <div className="market__two">
        <PlaceOrder session={s} />
        <YourOrders session={s} />
      </div>

      <Below />
    </div>
  );
}

function BookAt({ session: s, record }: { session: MarketSession; record: number }) {
  const b = s.books[record];
  if (!b) {
    const crash = s.crashes.find((c) => record >= c.killedAt && record < (c.restartedAt ?? Infinity));
    const waiting = record - (crash?.killedAt ?? record) + 1;
    return (
      <aside className="plate__side">
        <h2>Record {n(record)}</h2><p>No engine, so no book.</p>
        <div className="plate__dead"><p>{waiting === 1 ? '1 order is' : `${waiting} orders are`} safe in the log and waiting. Nothing is matched until the engine is back.</p></div>
      </aside>
    );
  }
  const asks = b.asks.slice(0, ROWS), bids = b.bids.slice(0, ROWS);
  const max = Math.max(1, ...asks.map((l) => l[1]), ...bids.map((l) => l[1]));
  const row = (l: Level, side: Side) => (
    <tr key={l[0]} data-side={side}><th scope="row">{price(l[0])}</th><td aria-hidden="true"><i style={{ transform: `scaleX(${l[1] / max})` }} /></td><td>{l[1]}</td></tr>
  );
  return (
    <aside className="plate__side">
      <h2>Record {n(record)}</h2>
      <p>{b.bids.length + b.asks.length} prices have orders waiting.</p>
      <table className="lad">
        <caption className="sr-only">Best prices and the quantity waiting at each</caption>
        <tbody>{[...asks].reverse().map((l) => row(l, 'SELL'))}</tbody>
        <tbody><tr className="lad__mid"><th scope="row">Spread</th><td /><td>{asks[0] && bids[0] ? price(asks[0][0] - bids[0][0]) : '–'}</td></tr></tbody>
        <tbody>{bids.map((l) => row(l, 'BUY'))}</tbody>
      </table>
    </aside>
  );
}

const usd = new Intl.NumberFormat('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const ERRORS: Record<string, string> = { INSUFFICIENT_FUNDS: 'You do not have enough for this order. Nothing was sent.' };

function PlaceOrder({ session: s }: { session: MarketSession }) {
  const latest = [...s.books].reverse().find((b) => b != null);
  const [side, setSide] = useState<Side>('BUY');
  const [at, setAt] = useState(() => price(latest?.bids[0]?.[0] ?? 10_042));
  const [qty, setQty] = useState('10');
  const [said, setSaid] = useState<{ ok: boolean; text: string; id?: number } | null>(null);
  const cents = Math.round(Number(at) * 100), quantity = Number(qty);
  const valid = Number.isSafeInteger(cents) && cents > 0 && Number.isSafeInteger(quantity) && quantity > 0;
  const submit = (e: React.FormEvent) => {
    e.preventDefault();
    if (!valid) { setSaid({ ok: false, text: 'Enter a price above 0 and a whole quantity.' }); return; }
    const r = s.place(side, cents, quantity);
    setSaid(r.ok
      ? { ok: true, id: r.orderId, text: `Order ${r.orderId} is record ${n(r.offset)} of the log.${s.down ? ' It waits until the engine is back.' : ''}` }
      : { ok: false, text: ERRORS[r.error] ?? r.error });
  };
  return (
    <section aria-labelledby="place-h">
      <h2 id="place-h">Place an order</h2>
      <form className="ticketform" onSubmit={submit} noValidate>
        <fieldset className="seg seg--side"><legend className="sr-only">Side</legend>
          {(['BUY', 'SELL'] as const).map((v) => <label key={v}><input type="radio" name="side" checked={side === v} onChange={() => setSide(v)} /><span data-v={v}>{v === 'BUY' ? 'Buy' : 'Sell'}</span></label>)}
        </fieldset>
        <label className="field"><span>Price, USD</span><input inputMode="decimal" value={at} onChange={(e) => setAt(e.target.value)} /></label>
        <label className="field"><span>Quantity, VTX</span><input inputMode="numeric" value={qty} onChange={(e) => setQty(e.target.value)} /></label>
        <button type="submit" className={`btn ${side === 'BUY' ? 'btn--buy' : 'btn--sell'}`}>{side === 'BUY' ? 'Buy' : 'Sell'} {valid ? quantity : ''} VTX</button>
      </form>
      <p className="ticketform__hold">{valid ? <>Locked until it trades: <b>{side === 'BUY' ? `${usd.format(cents * quantity / 100)} USD` : `${n(quantity)} VTX`}</b></> : 'Enter a price and a whole quantity.'}</p>
      <p role="status" className={said ? (said.ok ? undefined : 'sell') : 'sr-only'}>{said?.text}{said?.id ? <> <Link to={`/orders/${said.id}`}>Follow its money</Link></> : null}</p>
    </section>
  );
}

const STATUS: Record<string, string> = { PENDING: 'in the log', ACCEPTED: 'waiting', PARTIALLY_FILLED: 'partly filled', FILLED: 'filled', CANCELLED: 'cancelled', REJECTED: 'rejected' };

export function YourOrders({ session: s }: { session: MarketSession }) {
  return (
    <section aria-labelledby="yours-h">
      <h2 id="yours-h">Your orders</h2>
      <div className="scroll-x"><table className="t">
        <thead><tr><th>Order</th><th>Side</th><th className="r">Price</th><th className="r">Filled</th><th>State</th><th><span className="sr-only">Action</span></th></tr></thead>
        <tbody>{[...s.yourOrders].reverse().slice(0, 8).map((id) => {
          const o = s.ex.orders.get(id)!;
          const open = o.status === 'ACCEPTED' || o.status === 'PARTIALLY_FILLED';
          return (
            <tr key={id}><td><Link to={`/orders/${id}`}>{id}</Link></td><td className={o.side === 'BUY' ? 'buy' : 'sell'}>{o.side === 'BUY' ? 'buy' : 'sell'}</td>
              <td className="r">{price(o.price)}</td><td className="r">{o.filledQty} of {o.quantity}</td><td>{STATUS[o.status]}</td>
              <td className="r">{open && !s.down ? <button type="button" className="btn btn--sm" onClick={() => s.cancel(id)}>Cancel<span className="sr-only"> order {id}</span></button> : null}</td></tr>
          );
        })}</tbody>
      </table></div>
    </section>
  );
}

/** Newest measurement of each claim, all on the one laptop. Worse and older runs are on the Benchmarks page. */
const HEADLINE = ['trade-script-after', 'final-raw', 'final-ws-rate', 'final-replay', 'recovery-diff', 'e2e-drift', 'risk-contention', 'settle-lag-after'];

function Below() {
  const featured = HEADLINE.map((id) => BENCH.results.find((r) => r.id === id)).filter((r) => r != null);
  return (
    <>
      <section className="stack" aria-labelledby="res-h">
        <h2 id="res-h">The real one, measured</h2>
        <p className="lede">This page runs a small copy of Vortex in your browser. The full system is seven Java modules around Kafka, PostgreSQL and Redis. Each figure names the test that produced it.</p>
        <div className="results">{featured.map((r) => (
          <div className="result" key={r.id}><span className="result__v">{figure(r)} <small>{unitLabel(r.unit)}</small></span><span>{r.name}</span><span className="small muted"><code>{r.test}</code></span></div>
        ))}</div>
        <p className="row"><Link to="/benchmarks">Every result and how it was measured</Link></p>
      </section>
      <section className="stack" aria-labelledby="les-h">
        <h2 id="les-h">How it works, one idea at a time</h2>
        <p><Link to="/tour">Or follow one order through the whole system in 3D</Link></p>
        <ol className="lessons-list">{LESSONS.map((l) => (
          <li key={l.slug}><Link to={`/learn/${l.slug}`}><span><b>{l.title}</b><span>{l.blurb}</span></span></Link></li>
        ))}</ol>
      </section>
    </>
  );
}

import { lazy, Suspense, useRef, useState } from 'react';
import { Kinetic } from '../components/Kinetic';
import { OrderForm, type OrderDraft } from '../components/OrderForm';
import { Balances, BookQueues, DepthLadder, Owner, tabPanelProps, Tabs, Tag, Tape, TraceLog } from '../components/ui';
import { ACCOUNTS, accountName, fundedExchange } from '../lib/accounts';
import { n } from '../lib/format';
import { useInterval, useReducedMotion, useSim, useTitle } from '../lib/hooks';
import { nextAction, perform } from '../sim/flow';
import { mulberry32 } from '../sim/rng';

const IDS = ACCOUNTS.map((a) => a.id);
// three.js only arrives if someone opens the 3D tab.
const Book3DView = lazy(() => import('../components/Book3DView'));

function seeded() {
  const ex = fundedExchange({ snapshotInterval: 16 });
  const rng = mulberry32(2026);
  for (let i = 0; i < 30; i++) perform(ex, nextAction(ex, rng, { accounts: IDS, mid: 100, cancelChance: 0.05 }));
  ex.drain();
  return ex;
}

export function Playground() {
  const reduced = useReducedMotion();
  useTitle('Playground');
  const { sim: ex, touch, reset, version } = useSim(seeded);
  const [view, setView] = useState<'queues' | '3d'>('queues');
  // One polite live region for things a screen-reader user would otherwise miss. Random flow is not
  // announced trade by trade; that would be noise.
  const [said, setSaid] = useState('');
  const rng = useRef(mulberry32(77));
  const [account, setAccount] = useState(1);
  const [flow, setFlow] = useState(false);
  const [paused, setPaused] = useState(false);
  const [note, setNote] = useState<{ tone: 'ok' | 'bad'; text: string } | null>(null);
  const [focus, setFocus] = useState<number | null>(null);

  useInterval(() => {
    if (flow) perform(ex, nextAction(ex, rng.current, { accounts: IDS, mid: 100 }));
    if (!paused) ex.drain();
    touch();
  }, flow ? (reduced ? 1500 : 650) : null);

  const settle = () => { if (!paused) ex.drain(); touch(); };

  const say = (x: { tone: 'ok' | 'bad'; text: string }) => { setNote(x); setSaid(x.text); };

  function submit(d: OrderDraft) {
    const price = d.orderType === 'MARKET' && d.side === 'SELL' ? 0 : Math.floor(Number(d.price));
    const quantity = Math.floor(Number(d.quantity));
    if (!(quantity > 0) || (!(price > 0) && !(d.orderType === 'MARKET' && d.side === 'SELL'))) {
      say({ tone: 'bad', text: 'Enter whole numbers greater than zero. The simulator trades whole units.' });
      return;
    }
    const r = ex.submit({ accountId: account, side: d.side, orderType: d.orderType, timeInForce: d.timeInForce, stpMode: d.stpMode, price, quantity });
    if (r.ok) {
      setFocus(r.orderId);
      say({ tone: 'ok', text: `202 Accepted. The gateway assigned order id ${r.orderId} and logged it at offset ${r.offset}.` });
    } else {
      say({ tone: 'bad', text: `${r.http} ${r.error}. ${r.error === 'INSUFFICIENT_FUNDS' ? `${accountName(account)} does not have enough available funds to cover the hold.` : 'The order was not logged.'}` });
    }
    settle();
    const rec = r.ok ? ex.orders.get(r.orderId) : undefined;
    if (rec && rec.status !== 'PENDING') setSaid(`Order ${rec.orderId} accepted. Engine result: ${rec.status.replace('_', ' ').toLowerCase()}${rec.filledQty ? `, ${rec.filledQty} filled` : ''}.`);
  }

  const p = ex.pending();
  const up = ex.engineUp();
  const myOpen = ex.openOrders(account).sort((a, b) => b.orderId - a.orderId);
  const focused = focus != null ? ex.orders.get(focus) : undefined;

  return (
    <div className="stack-lg" style={{ gap: '1.25rem' }}>
      <header className="stack" style={{ gap: '0.5rem' }}>
        <Kinetic as="h1" className="page-title" text="Playground" />
        <p className="lede">
          A whole exchange in this browser tab: four funded accounts, the gateway, the risk store, the order log, the
          matching engine, the ledger and the market-data feed. The matching rules are a line-for-line port of the
          Java engine. Nothing here talks to a server.
        </p>
      </header>
      <p className="sr-only" role="status">{said}</p>

      <div className="toolbar" role="group" aria-label="Simulator controls">
        <button type="button" className="switch" role="switch" aria-checked={flow}
          onClick={() => { setFlow((f) => !f); setSaid(flow ? 'Random orders stopped.' : 'Random orders started.'); }}>
          <span className="switch__track" aria-hidden="true"><i /></span>Random orders
        </button>
        <button type="button" className="switch" role="switch" aria-checked={paused}
          onClick={() => { setPaused((x) => !x); setSaid(paused ? 'Pipeline running.' : 'Pipeline paused. New orders stop in the log.'); }}>
          <span className="switch__track" aria-hidden="true"><i /></span>Pause the pipeline
        </button>
        <button type="button" className="btn" disabled={!paused || p.total === 0} onClick={() => { ex.step(); touch(); }}>Step once</button>
        <button type="button" className="btn" disabled={!paused || p.total === 0} onClick={() => { ex.drain(); touch(); }}>Run to idle</button>
        <span className="grow" />
        {up
          ? <button type="button" className="btn btn--danger" onClick={() => { ex.kill(); touch(); setSaid('Engine killed. Its in-memory book is gone; orders are still accepted and logged.'); }}>Kill the engine</button>
          : <button type="button" className="btn btn--primary" onClick={() => { ex.restart(); settle(); setSaid(`Engine restarted from the snapshot and the log. ${ex.restingOrderCount()} orders resting.`); }}>Restart the engine</button>}
        <button type="button" className="btn btn--ghost" onClick={() => { reset(); setNote(null); setFocus(null); setFlow(false); setPaused(false); setSaid('Simulator reset.'); }}>Reset</button>
      </div>

      <div className="stagebar" role="group" aria-label="Work waiting at each stage">
        <div data-busy={p.engine > 0}><b>{up ? n(p.engine) : 'down'}</b>waiting for the engine (log at offset {n(ex.log.length - 1)})</div>
        <div data-busy={p.ledger > 0}><b>{n(p.ledger)}</b>events waiting for the ledger</div>
        <div data-busy={p.riskSync > 0}><b>{n(p.riskSync)}</b>events waiting for risk sync</div>
        <div><b>{n(ex.trades.length)}</b>trades, {n(ex.restingOrderCount())} orders resting</div>
      </div>
      {paused ? (
        <p className="small muted">
          The pipeline is paused: new orders get their hold and go into the log, and stop there. Use "Step once" to
          move one event one stage, and watch the risk store and the ledger drift apart and meet again.
        </p>
      ) : null}

      <div className="desk">
        <section className="panel" aria-labelledby="pg-form">
          <h2 className="h3" id="pg-form">Place an order</h2>
          <OrderForm quote={ex.symbol.quoteAsset} base={ex.symbol.baseAsset} initial={{ price: '100', quantity: '5' }} onSubmit={submit}>
            <label className="field">
              <span>Trading as</span>
              <select value={account} onChange={(e) => setAccount(Number(e.target.value))}>
                {ACCOUNTS.map((a) => <option key={a.id} value={a.id}>{a.name}</option>)}
              </select>
            </label>
          </OrderForm>
          {note ? <p className={`notice notice--in ${note.tone === 'ok' ? 'notice--ok' : 'notice--bad'} small`} key={note.text} style={{ marginTop: '0.8rem' }}>{note.text}</p> : null}
        </section>

        <section className="panel" aria-labelledby="pg-book">
          <div className="panel__head">
            <h2 className="h3" id="pg-book">Order book: {ex.symbol.symbol}</h2>
            <Tabs id="pg-view" label="Order book view" value={view} onChange={setView}
              tabs={[{ value: 'queues', label: 'Queues' }, { value: '3d', label: '3D' }]} />
          </div>
          <div {...tabPanelProps('pg-view', view)}>
            {!up
              ? <p className="notice notice--bad">The engine is down and its in-memory book is gone. Orders are still accepted and logged. Restart the engine to restore the snapshot and replay the log.</p>
              : view === 'queues' ? (
                <>
                  <BookQueues asks={ex.bookLevels('SELL')} bids={ex.bookLevels('BUY')} maxLevels={7}
                    fresh={focus != null ? new Set([focus]) : undefined}
                    onOrderClick={(orderId, owner) => { ex.cancel(owner, orderId); setFocus(orderId); settle(); setSaid(`Cancel sent for order ${orderId}.`); }} orderTitle="Cancel this order as its owner" />
                  <p className="small muted" style={{ marginTop: '0.6rem' }}>The engine's own book. Select a ticket to cancel that order.</p>
                </>
              ) : (
                <Suspense fallback={<div className="skel skel--block" role="status" aria-label="Loading the 3D view" />}>
                  <Book3DView asks={ex.bookLevels('SELL')} bids={ex.bookLevels('BUY')} focus={focus} version={version} />
                </Suspense>
              )}
          </div>
        </section>

        <div className="stack">
          <section className="panel" aria-labelledby="pg-l2">
            <div className="panel__head"><h2 className="h3" id="pg-l2">Depth</h2><span className="small muted">rebuilt from the market-data stream</span></div>
            <DepthLadder bids={ex.l2View('BUY')} asks={ex.l2View('SELL')} depth={7} />
          </section>
          <section className="panel" aria-labelledby="pg-tape">
            <h2 className="h3" id="pg-tape">Trades</h2>
            <Tape trades={ex.tape.map((t) => ({ id: t.tradeId, price: t.price, qty: t.qty, aggressor: t.aggressor }))} limit={30} />
          </section>
        </div>
      </div>

      <div className="bench bench--2">
        <section className="panel" aria-labelledby="pg-bal">
          <h2 className="h3" id="pg-bal">Balances</h2>
          <Balances ex={ex} />
          <p className="small muted num" style={{ marginTop: '0.5rem' }}>
            Total in the ledger: {n(ex.total('ledger', 'USD'))} USD and {n(ex.total('ledger', 'VTX'))} VTX. These never change.
          </p>
        </section>

        <section className="panel" aria-labelledby="pg-log">
          <div className="panel__head">
            <h2 className="h3" id="pg-log">{focused ? `Order ${focused.orderId}, stage by stage` : 'Everything, stage by stage'}</h2>
            {focused ? <button type="button" className="btn btn--sm" onClick={() => setFocus(null)}>Show all orders</button> : null}
          </div>
          {focused ? (
            <p className="row small" style={{ marginBottom: '0.5rem' }}>
              <Owner id={focused.accountId} />
              <span className="num">{focused.side === 'BUY' ? 'buy' : 'sell'} {n(focused.quantity)}{focused.orderType === 'LIMIT' ? ` at ${n(focused.price)}` : focused.side === 'BUY' ? `, cap ${n(focused.price)}` : ' at market'}</span>
              <Tag tone={focused.status === 'REJECTED' ? 'bad' : focused.status === 'CANCELLED' ? 'warn' : focused.status === 'PENDING' ? undefined : 'ok'}>
                {focused.status === 'PENDING' ? 'waiting for the engine' : focused.status.replace('_', ' ').toLowerCase()}
              </Tag>
              {focused.rejectReason !== 'NONE' ? <Tag>{focused.rejectReason}</Tag> : null}
            </p>
          ) : null}
          <TraceLog entries={ex.trace} orderId={focus} height="22rem" />
        </section>
      </div>

      <section className="panel" aria-labelledby="pg-open">
        <div className="panel__head"><h2 className="h3" id="pg-open">{accountName(account)}'s open orders</h2><span className="small muted num">{n(myOpen.length)} open</span></div>
        {myOpen.length === 0 ? <p className="muted">No open orders. Place a limit order away from the market and it will rest here.</p> : (
          <div className="scroll-x" tabIndex={0} role="region" aria-label="Open orders">
            <table className="t">
              <thead><tr><th>Order</th><th>Side</th><th className="r">Price</th><th className="r">Quantity</th><th className="r">Filled</th><th>Status</th><th className="r">Held</th><th><span className="sr-only">Actions</span></th></tr></thead>
              <tbody>
                {myOpen.map((o) => (
                  <tr key={o.orderId}>
                    <td>#{o.orderId}</td>
                    <td className={o.side === 'BUY' ? 'buy' : 'sell'}>{o.side === 'BUY' ? 'buy' : 'sell'}</td>
                    <td className="r">{n(o.price)}</td>
                    <td className="r">{n(o.quantity)}</td>
                    <td className="r">{n(o.filledQty)}</td>
                    <td>{o.status.replace('_', ' ').toLowerCase()}</td>
                    <td className="r hold">{n(ex.risk.hold(o.orderId)?.amount ?? 0)} {ex.risk.hold(o.orderId)?.asset ?? ''}</td>
                    <td className="r">
                      <span className="row" style={{ justifyContent: 'flex-end', flexWrap: 'nowrap' }}>
                        <button type="button" className="btn btn--sm" onClick={() => setFocus(o.orderId)} aria-label={`Trace order ${o.orderId}`}>Trace</button>
                        <button type="button" className="btn btn--sm btn--danger" onClick={() => { ex.cancel(account, o.orderId); setFocus(o.orderId); settle(); setSaid(`Cancel sent for order ${o.orderId}.`); }} aria-label={`Cancel order ${o.orderId}`}>Cancel</button>
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </div>
  );
}

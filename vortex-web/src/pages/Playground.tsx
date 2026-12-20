import { useRef, useState } from 'react';
import { OrderForm, type OrderDraft } from '../components/OrderForm';
import { Balances, BookQueues, DepthLadder, Owner, Tag, Tape, TraceLog } from '../components/ui';
import { ACCOUNTS, accountName, fundedExchange } from '../lib/accounts';
import { n } from '../lib/format';
import { useInterval, useReducedMotion, useSim } from '../lib/hooks';
import { nextAction, perform } from '../sim/flow';
import { mulberry32 } from '../sim/rng';

const IDS = ACCOUNTS.map((a) => a.id);

function seeded() {
  const ex = fundedExchange({ snapshotInterval: 16 });
  const rng = mulberry32(2026);
  for (let i = 0; i < 30; i++) perform(ex, nextAction(ex, rng, { accounts: IDS, mid: 100, cancelChance: 0.05 }));
  ex.drain();
  return ex;
}

export function Playground() {
  const reduced = useReducedMotion();
  const { sim: ex, touch, reset } = useSim(seeded);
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

  function submit(d: OrderDraft) {
    const price = d.orderType === 'MARKET' && d.side === 'SELL' ? 0 : Math.floor(Number(d.price));
    const quantity = Math.floor(Number(d.quantity));
    if (!(quantity > 0) || (!(price > 0) && !(d.orderType === 'MARKET' && d.side === 'SELL'))) {
      setNote({ tone: 'bad', text: 'Enter whole numbers greater than zero. The simulator trades whole units.' });
      return;
    }
    const r = ex.submit({ accountId: account, side: d.side, orderType: d.orderType, timeInForce: d.timeInForce, stpMode: d.stpMode, price, quantity });
    if (r.ok) {
      setFocus(r.orderId);
      setNote({ tone: 'ok', text: `202 Accepted. The gateway assigned order id ${r.orderId} and logged it at offset ${r.offset}.` });
    } else {
      setNote({ tone: 'bad', text: `${r.http} ${r.error}. ${r.error === 'INSUFFICIENT_FUNDS' ? `${accountName(account)} does not have enough available funds to cover the hold.` : 'The order was not logged.'}` });
    }
    settle();
  }

  const p = ex.pending();
  const up = ex.engineUp();
  const myOpen = ex.openOrders(account).sort((a, b) => b.orderId - a.orderId);
  const focused = focus != null ? ex.orders.get(focus) : undefined;

  return (
    <div className="stack-lg" style={{ gap: '1.25rem' }}>
      <header className="stack" style={{ gap: '0.5rem' }}>
        <h1 style={{ fontSize: 'clamp(2rem, 4.6vw, 3.1rem)' }}>Playground</h1>
        <p className="lede">
          A whole exchange in this browser tab: four funded accounts, the gateway, the risk store, the order log, the
          matching engine, the ledger and the market-data feed. The matching rules are a line-for-line port of the
          Java engine. Nothing here talks to a server.
        </p>
      </header>

      <div className="toolbar" role="group" aria-label="Simulator controls">
        <button type="button" className="btn" aria-pressed={flow} onClick={() => setFlow((f) => !f)}>
          {flow ? 'Stop random orders' : 'Start random orders'}
        </button>
        <button type="button" className="btn" aria-pressed={paused} onClick={() => { setPaused((x) => !x); }}>
          {paused ? 'Pipeline paused' : 'Pause the pipeline'}
        </button>
        <button type="button" className="btn" disabled={!paused || p.total === 0} onClick={() => { ex.step(); touch(); }}>Step once</button>
        <button type="button" className="btn" disabled={!paused || p.total === 0} onClick={() => { ex.drain(); touch(); }}>Run to idle</button>
        <span className="grow" />
        {up
          ? <button type="button" className="btn btn--danger" onClick={() => { ex.kill(); touch(); }}>Kill the engine</button>
          : <button type="button" className="btn btn--primary" onClick={() => { ex.restart(); settle(); }}>Restart the engine</button>}
        <button type="button" className="btn btn--ghost" onClick={() => { reset(); setNote(null); setFocus(null); setFlow(false); setPaused(false); }}>Reset</button>
      </div>

      <div className="stagebar" aria-label="Work waiting at each stage">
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
          <h3 id="pg-form">Place an order</h3>
          <OrderForm quote={ex.symbol.quoteAsset} base={ex.symbol.baseAsset} initial={{ price: '100', quantity: '5' }} onSubmit={submit}>
            <label className="field">
              <span>Trading as</span>
              <select value={account} onChange={(e) => setAccount(Number(e.target.value))}>
                {ACCOUNTS.map((a) => <option key={a.id} value={a.id}>{a.name}</option>)}
              </select>
            </label>
          </OrderForm>
          {note ? <p className={`notice ${note.tone === 'ok' ? 'notice--ok' : 'notice--bad'} small`} role="status" style={{ marginTop: '0.8rem' }}>{note.text}</p> : null}
        </section>

        <section className="panel" aria-labelledby="pg-book">
          <div className="panel__head">
            <h3 id="pg-book">Order book: {ex.symbol.symbol}</h3>
            <span className="small muted">the engine's own book</span>
          </div>
          {up
            ? <BookQueues asks={ex.bookLevels('SELL')} bids={ex.bookLevels('BUY')} maxLevels={7}
                fresh={focus != null ? new Set([focus]) : undefined}
                onOrderClick={(orderId, owner) => { ex.cancel(owner, orderId); setFocus(orderId); settle(); }} orderTitle="Cancel this order as its owner" />
            : <p className="notice notice--bad">The engine is down and its in-memory book is gone. Orders are still accepted and logged. Restart the engine to restore the snapshot and replay the log.</p>}
          <p className="small muted" style={{ marginTop: '0.6rem' }}>Select a ticket to cancel that order.</p>
        </section>

        <div className="stack">
          <section className="panel" aria-labelledby="pg-l2">
            <div className="panel__head"><h3 id="pg-l2">Depth</h3><span className="small muted">rebuilt from the market-data stream</span></div>
            <DepthLadder bids={ex.l2View('BUY')} asks={ex.l2View('SELL')} depth={7} />
          </section>
          <section className="panel" aria-labelledby="pg-tape">
            <h3 id="pg-tape">Trades</h3>
            <Tape trades={ex.tape.map((t) => ({ id: t.tradeId, price: t.price, qty: t.qty, aggressor: t.aggressor }))} limit={30} />
          </section>
        </div>
      </div>

      <div className="bench bench--2">
        <section className="panel" aria-labelledby="pg-bal">
          <h3 id="pg-bal">Balances</h3>
          <Balances ex={ex} />
          <p className="small muted num" style={{ marginTop: '0.5rem' }}>
            Total in the ledger: {n(ex.total('ledger', 'USD'))} USD and {n(ex.total('ledger', 'VTX'))} VTX. These never change.
          </p>
        </section>

        <section className="panel" aria-labelledby="pg-log">
          <div className="panel__head">
            <h3 id="pg-log">{focused ? `Order ${focused.orderId}, stage by stage` : 'Everything, stage by stage'}</h3>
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
        <div className="panel__head"><h3 id="pg-open">{accountName(account)}'s open orders</h3><span className="small muted num">{n(myOpen.length)} open</span></div>
        {myOpen.length === 0 ? <p className="muted">No open orders. Place a limit order away from the market and it will rest here.</p> : (
          <div className="scroll-x">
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
                        <button type="button" className="btn btn--sm" onClick={() => setFocus(o.orderId)}>Trace</button>
                        <button type="button" className="btn btn--sm btn--danger" onClick={() => { ex.cancel(account, o.orderId); setFocus(o.orderId); settle(); }}>Cancel</button>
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

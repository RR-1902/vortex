import { useState } from 'react';
import { Owner, Tag } from '../components/ui';
import { fundedExchange } from '../lib/accounts';
import { n } from '../lib/format';
import { useSim } from '../lib/hooks';

const QTYS = [5, 3, 8, 2, 6];

export function DoubleEntry() {
  const { sim: ex, touch, reset } = useSim(() => fundedExchange({ firstOrderId: 1 }, 10_000, 100, [1, 2]));
  const [msg, setMsg] = useState<string | null>(null);
  const [redelivered, setRedelivered] = useState(0);

  function trade() {
    const q = QTYS[ex.trades.length % QTYS.length];
    const p = 100 + (ex.trades.length % 3);
    ex.submit({ accountId: 2, side: 'SELL', orderType: 'LIMIT', timeInForce: 'GTC', stpMode: 'NONE', price: p, quantity: q });
    ex.submit({ accountId: 1, side: 'BUY', orderType: 'LIMIT', timeInForce: 'GTC', stpMode: 'NONE', price: p, quantity: q });
    ex.drain();
    setMsg(null);
    touch();
  }

  const last = ex.trades.at(-1);
  const lastEvent = last ? ex.settlementStream.find((e) => e.kind === 'TRADE' && e.trade.tradeId === last.tradeId) : undefined;
  const rows = last ? ex.ledgerEntries.filter((e) => e.tradeId === last.tradeId) : [];
  const sum = (asset: string) => rows.filter((r) => r.asset === asset).reduce((s, r) => s + r.delta, 0);

  function redeliver() {
    if (!lastEvent) return;
    const applied = ex.applyToLedger(lastEvent);
    setRedelivered((c) => c + 1);
    setMsg(applied
      ? 'Applied. That should not happen.'
      : `Event id ${lastEvent.eventId} is already in processed_events, so the whole transaction is skipped. Balances and ledger rows are unchanged.`);
    touch();
  }

  const keys = [...ex.processedEvents];
  return (
    <>
      <div className="prose">
        <p>
          A trade moves two things in opposite directions: the buyer pays quote currency and receives the asset; the
          seller does the reverse. The ledger records this as <b>four rows</b>. For each asset, one row takes an amount
          out of somebody's locked funds and another puts the same amount into somebody's available funds.
        </p>
        <p>
          Add the rows up per asset and you get zero, every time. Money is only ever moved, never created or lost.
          That one check catches a whole family of bugs.
        </p>
      </div>

      <section className="panel stack">
        <div className="spread">
          <h2 className="h3">{last ? `Trade ${last.tradeId}: Ada buys ${n(last.quantity)} VTX from Ben at ${n(last.price)}` : 'No trade yet'}</h2>
          <div className="row">
            <button type="button" className="btn btn--primary" onClick={trade}>{last ? 'Make another trade' : 'Make a trade'}</button>
            <button type="button" className="btn" onClick={redeliver} disabled={!last}>Deliver the same event again</button>
            <button type="button" className="btn btn--ghost" onClick={() => { reset(); setMsg(null); setRedelivered(0); }}>Reset</button>
          </div>
        </div>
        {last ? (
          <div className="scroll-x" tabIndex={0} role="region" aria-label="Ledger rows">
            <table className="t">
              <caption className="sr-only">Ledger rows written for the latest trade</caption>
              <thead><tr><th>Row</th><th>Account</th><th>Asset</th><th>Bucket</th><th className="r">Change</th><th>Meaning</th></tr></thead>
              <tbody>
                {rows.map((r, i) => (
                  <tr key={r.entryId}>
                    <td>{r.entryId}</td>
                    <td><Owner id={r.accountId} /></td>
                    <td>{r.asset}</td>
                    <td>{r.bucket === 'LOCKED' ? <span className="hold">locked</span> : 'available'}</td>
                    <td className={`r ${r.delta < 0 ? 'sell' : 'buy'}`}>{r.delta > 0 ? '+' : '−'}{n(Math.abs(r.delta))}</td>
                    <td className="muted">{['Buyer pays out of the hold', 'Seller receives the payment', 'Seller delivers out of the hold', 'Buyer receives the asset'][i]}</td>
                  </tr>
                ))}
              </tbody>
              <tfoot>
                <tr><td colSpan={4}>Sum of USD rows</td><td className="r">{n(sum('USD'))}</td><td><Tag tone={sum('USD') === 0 ? 'ok' : 'bad'}>{sum('USD') === 0 ? 'balanced' : 'broken'}</Tag></td></tr>
                <tr><td colSpan={4}>Sum of VTX rows</td><td className="r">{n(sum('VTX'))}</td><td><Tag tone={sum('VTX') === 0 ? 'ok' : 'bad'}>{sum('VTX') === 0 ? 'balanced' : 'broken'}</Tag></td></tr>
              </tfoot>
            </table>
          </div>
        ) : <p className="muted">Make a trade to see the rows it writes.</p>}
        {msg ? <p className="notice notice--ok" role="status">{msg}</p> : null}
      </section>

      <div className="prose">
        <h2 className="h3">Exactly once, on a network that delivers at least once</h2>
        <p>
          Kafka may deliver a message twice: after a consumer restart, or when the engine replays its log after a crash.
          Settling a trade twice would pay the seller twice. So every event carries a deterministic id, and the ledger
          inserts that id into a <code>processed_events</code> table <b>in the same database transaction</b> as the
          balance changes. The id is the primary key. If it is already there, the insert does nothing and the
          transaction stops; if the transaction fails halfway, the id is rolled back with everything else.
        </p>
      </div>

      <div className="bench bench--2">
        <section className="panel">
          <div className="panel__head"><h2 className="h3">processed_events</h2><span className="num small muted">{n(keys.length)} keys, {n(redelivered)} redeliveries ignored</span></div>
          {keys.length === 0 ? <p className="muted">Empty.</p> : (
            <div className="row">
              {keys.slice(-14).map((k) => <code key={k} style={k === lastEvent?.eventId ? { outline: '2px solid var(--accent)' } : undefined}>{k}</code>)}
            </div>
          )}
          <p className="small muted" style={{ marginTop: '0.7rem' }}>Holds, trades and order events each have their own key. The highlighted one is the latest trade.</p>
        </section>
        <section className="panel">
          <h2 className="h3">Balances in the ledger</h2>
          <table className="t">
            <thead><tr><th>Account</th><th>Asset</th><th className="r">available</th><th className="r">locked</th></tr></thead>
            <tbody>
              {[1, 2].flatMap((id) => ['USD', 'VTX'].map((a) => {
                const b = ex.ledger.balance(id, a);
                return <tr key={id + a}><td><Owner id={id} /></td><td>{a}</td><td className="r">{n(b.available)}</td><td className="r">{n(b.locked)}</td></tr>;
              }))}
            </tbody>
            <tfoot>
              <tr><td colSpan={2}>Total USD / VTX</td><td className="r" colSpan={2}>{n(ex.total('ledger', 'USD'))} / {n(ex.total('ledger', 'VTX'))}</td></tr>
            </tfoot>
          </table>
        </section>
      </div>

      <p className="takeaway">
        Under load the hard part is locking. Two trades that touch the same accounts in opposite order can deadlock.
        Vortex locks exactly the rows a trade changes, always in <code>(account, asset)</code> order, so two
        transactions can wait for each other but never in a circle: 2,000 concurrent settlements on 20 shared accounts
        ran with no deadlocks.
      </p>
      <p className="src">
        In the code: <code>schema.sql</code> (tables <code>ledger_entries</code>, <code>processed_events</code>,{' '}
        <code>order_holds</code>) and <code>PostgresSettlementRepository</code>. The reasoning for row locks instead of
        SERIALIZABLE is in ADR 0009.
      </p>
    </>
  );
}

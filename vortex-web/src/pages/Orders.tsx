import { useState, useSyncExternalStore } from 'react';
import { Link, useParams } from 'react-router-dom';
import { n } from '../lib/format';
import { useTitle } from '../lib/hooks';
import { deliverAgain, orderAccount, tradeRows, type AccountRow, type OrderAccount } from '../market/account';
import { price } from '../market/LogMap';
import { marketSession, PAID_IN, YOU } from '../market/session';
import { YourOrders } from './Market';

const cents = new Intl.NumberFormat('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const amount = (asset: string, v: number): string => (v < 0 ? '−' : '') + (asset === 'USD' ? cents.format(Math.abs(v) / 100) : n(Math.abs(v)));

export function Orders() {
  const s = marketSession();
  useSyncExternalStore(s.subscribe, s.getVersion);
  const { id } = useParams();
  const a = orderAccount(s, id ? Number(id) : s.yourOrders[0]);
  useTitle(a ? `Order ${a.order.orderId}` : 'Orders');
  if (!a || a.order.accountId !== YOU) {
    return <div className="stack"><h1 className="page-title">No such order</h1><p>Orders live as long as this page is open. <Link to="/">Back to the market</Link></p><YourOrders session={s} /></div>;
  }
  return (
    <div className="account">
      <h1>{title(a)}</h1>
      <p className="lede">{lead(a)}</p>
      <div className="account__main">
        <div className="scroll-x"><table className="sheet">
          <caption className="sr-only">How the locked {a.asset} was spent</caption>
          <thead><tr><th>Record</th><th>What happened</th><th className="sheet__bar">Still locked</th><th className="r">{a.asset}</th><th className="r">{a.asset === 'USD' ? 'VTX' : 'USD'}</th></tr></thead>
          <tbody>{a.rows.map((r, i) => <Row key={i} r={r} a={a} before={i ? a.rows[i - 1].left : a.held} />)}</tbody>
          <tfoot><tr><td /><td>Still locked</td><td className="sheet__bar" /><td className="r">{amount(a.asset, a.left)}</td><td className="r">{amount(a.asset === 'USD' ? 'VTX' : 'USD', a.received)}</td></tr></tfoot>
        </table></div>
        {a.lastTradeId != null ? <TradeRows id={a.lastTradeId} /> : null}
      </div>
      <aside className="account__side">
        <section><h2>Both books agree</h2>
          <dl className="agree">
            <div><dt>Paid in, all accounts</dt><dd>{amount('USD', PAID_IN.USD)}</dd></div>
            <div><dt>Ledger</dt><dd>{amount('USD', s.ex.total('ledger', 'USD'))}</dd></div>
            <div><dt>Risk store</dt><dd>{amount('USD', s.ex.total('risk', 'USD'))}</dd></div>
            <div className="agree__sum"><dt>Difference</dt><dd>{amount('USD', s.ex.total('ledger', 'USD') - s.ex.total('risk', 'USD'))}</dd></div>
          </dl>
          <p className="small muted">In the real system the ledger is PostgreSQL and the risk store is Redis.</p>
        </section>
        {a.lastTradeId != null ? <PayTwice key={a.lastTradeId} id={a.lastTradeId} /> : null}
        <YourOrders session={s} />
      </aside>
    </div>
  );
}

function title(a: OrderAccount): string {
  const verb = a.order.side === 'BUY' ? 'bought' : 'sold';
  if (a.order.filledQty > 0) return `${n(a.order.filledQty)} VTX ${verb}. Every cent has a row.`;
  if (a.order.status === 'CANCELLED') return 'Cancelled. All of it came back.';
  if (a.order.status === 'PENDING') return 'Safe in the log. Not matched yet.';
  if (a.order.status === 'REJECTED') return 'Rejected. All of it came back.';
  return 'Waiting for someone to trade.';
}
function lead(a: OrderAccount): string {
  if (a.order.status === 'PENDING') return `Order ${a.order.orderId} was accepted while the engine was down. Its money is already held in the risk store; the ledger hears about it when the engine is back.`;
  const t = a.rows.filter((r) => r.kind === 'trade').length;
  return `Order ${a.order.orderId} locked ${amount(a.asset, a.held)} ${a.asset} before it was accepted.`
    + (t ? ` ${t === 1 ? 'One trade' : `${t} trades`} spent ${a.left > 0 ? 'part of it' : 'it'}.` : '')
    + (a.rows.some((r) => r.kind === 'returned') ? ' What was not needed went back.' : '')
    + (a.rows.some((r) => r.kind === 'killed') ? ' It was still waiting when the engine was killed.' : '');
}

function Row({ r, a, before }: { r: AccountRow; a: OrderAccount; before: number }) {
  const other = a.asset === 'USD' ? 'VTX' : 'USD';
  const what = r.kind === 'hold' ? 'Money locked' : r.kind === 'killed' ? 'Matching engine killed' : r.kind === 'back' ? 'Engine back, same place in the queue'
    : r.kind === 'returned' ? 'Not needed, returned' : `Trade ${r.tradeId} at ${price(r.price)}`;
  const out = r.kind === 'trade' ? r.spent : r.kind === 'returned' ? r.amount : 0;
  return (
    <tr data-kind={r.kind}>
      <td>{r.offset ?? ''}</td><td>{what}</td>
      <td className="sheet__bar" aria-hidden="true"><span><u style={{ transform: `scaleX(${a.held ? before / a.held : 0})` }} /><i style={{ transform: `scaleX(${a.held ? r.left / a.held : 0})` }} /></span></td>
      <td className={`r${out ? ' sell' : ''}`}>{r.kind === 'hold' ? amount(a.asset, r.amount) : out ? amount(a.asset, -out) : ''}</td>
      <td className="r">{r.kind === 'trade' ? `+${amount(other, a.asset === 'USD' ? r.qty : r.price * r.qty)}` : ''}</td>
    </tr>
  );
}

function TradeRows({ id }: { id: number }) {
  return (
    <section><h2>Trade {id} in four rows</h2>
      <div className="scroll-x"><table className="t">
        <thead><tr><th>Account</th><th>Asset</th><th>Bucket</th><th className="r">Amount</th></tr></thead>
        <tbody>{tradeRows(marketSession(), id).map((e) => (
          <tr key={e.entryId}><td>{e.accountId}{e.accountId === YOU ? ', you' : ''}</td><td>{e.asset}</td><td>{e.bucket.toLowerCase()}</td><td className={`r${e.delta < 0 ? ' sell' : ''}`}>{amount(e.asset, e.delta)}</td></tr>
        ))}</tbody>
      </table></div>
    </section>
  );
}

function PayTwice({ id }: { id: number }) {
  const [said, setSaid] = useState('');
  return (
    <section><h2>Try to pay it twice</h2>
      <p className="muted">Kafka may deliver a trade more than once. Send the last one again.</p>
      <button type="button" className="btn btn--primary" onClick={() => {
        const written = deliverAgain(marketSession(), id);
        setSaid(`Trade ${id} was already applied. ${written} rows were written.`);
      }}>Deliver trade {id} again</button>
      <p role="status">{said}</p>
    </section>
  );
}

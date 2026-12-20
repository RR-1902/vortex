import { useState } from 'react';
import { BookQueues, Seg, Tag } from '../components/ui';
import { accountName, fundedExchange } from '../lib/accounts';
import { n } from '../lib/format';
import { useSim } from '../lib/hooks';
import type { Exchange } from '../sim/exchange';
import type { Side } from '../sim/types';

function seeded(): Exchange {
  const ex = fundedExchange({ firstOrderId: 1 });
  const rest = (accountId: number, side: Side, price: number, quantity: number) =>
    ex.submit({ accountId, side, orderType: 'LIMIT', timeInForce: 'GTC', stpMode: 'CANCEL_RESTING', price, quantity });
  rest(4, 'SELL', 101, 5);
  rest(2, 'SELL', 100, 4);
  rest(3, 'SELL', 100, 6);
  rest(2, 'SELL', 103, 8);
  rest(3, 'BUY', 98, 5);
  rest(4, 'BUY', 98, 3);
  rest(2, 'BUY', 97, 6);
  ex.drain();
  return ex;
}

interface Outcome { orderId: number; lines: string[]; hit: Set<number>; status: string }

export function PriceTime() {
  const { sim: ex, touch, reset } = useSim(seeded);
  const [side, setSide] = useState<Side>('BUY');
  const [price, setPrice] = useState('102');
  const [qty, setQty] = useState('7');
  const [out, setOut] = useState<Outcome | null>(null);

  function send(s: Side, p: number, q: number) {
    const tradesBefore = ex.trades.length;
    const r = ex.submit({ accountId: 1, side: s, orderType: 'LIMIT', timeInForce: 'GTC', stpMode: 'NONE', price: p, quantity: q });
    if (!r.ok) {
      setOut({ orderId: 0, lines: [`The gateway refused the order: ${r.error}.`], hit: new Set(), status: 'REJECTED' });
      touch();
      return;
    }
    ex.drain();
    const trades = ex.trades.slice(tradesBefore);
    const rec = ex.orders.get(r.orderId)!;
    const lines: string[] = [];
    if (trades.length === 0) {
      lines.push(`Nothing on the other side is priced at ${n(p)} or better, so no trade.`);
    }
    let lastPrice = -1;
    for (const t of trades) {
      if (t.price !== lastPrice) lines.push(`Best price on the other side is ${n(t.price)}. Start at the front of that queue.`);
      lastPrice = t.price;
      const maker = ex.orders.get(t.makerOrderId)!;
      lines.push(`Take ${n(t.quantity)} from order #${t.makerOrderId} (${accountName(maker.accountId)}) at its price, ${n(t.price)}. ` +
        (maker.status === 'FILLED' ? 'That order is now complete and leaves the queue.' : 'It keeps its place in the queue with what is left.'));
    }
    if (rec.remainingQty > 0 && (rec.status === 'ACCEPTED' || rec.status === 'PARTIALLY_FILLED')) {
      lines.push(`${n(rec.remainingQty)} still unfilled: it rests on the book at ${n(p)}, at the back of that price's queue.`);
    } else if (rec.status === 'FILLED') {
      lines.push('The order is completely filled. Nothing rests.');
    }
    setOut({ orderId: r.orderId, lines, hit: new Set(trades.map((t) => t.makerOrderId)), status: rec.status });
    touch();
  }

  const submit = (e: React.FormEvent) => {
    e.preventDefault();
    const p = Math.floor(Number(price));
    const q = Math.floor(Number(qty));
    if (p > 0 && q > 0) send(side, p, q);
  };

  return (
    <>
      <div className="prose">
        <p>
          An order book is two sorted lists: people willing to buy (bids) and people willing to sell (asks). When a new
          order arrives, the engine looks at the other side and asks two questions, in this order.
        </p>
        <ol>
          <li><b>Price.</b> A buyer is matched with the cheapest seller first; a seller with the highest bidder first.</li>
          <li><b>Time.</b> Among orders at the same price, the one that arrived first trades first. Each price has a first-in, first-out queue.</li>
        </ol>
        <p>
          The trade happens at the resting order's price, not the incoming order's. If you bid 102 and someone is
          already offering at 100, you pay 100.
        </p>
      </div>

      <div className="bench bench--2">
        <section className="panel" aria-labelledby="pt-book">
          <div className="panel__head">
            <h2 className="h3" id="pt-book">The book</h2>
            <button type="button" className="btn btn--sm" onClick={() => { reset(); setOut(null); }}>Reset the book</button>
          </div>
          <BookQueues asks={ex.bookLevels('SELL')} bids={ex.bookLevels('BUY')} hit={out?.hit}
            fresh={out ? new Set([out.orderId]) : undefined}
            onOrderClick={(orderId, accountId) => { ex.cancel(accountId, orderId); ex.drain(); setOut(null); touch(); }}
            orderTitle="Cancel this order" />
          <p className="small muted" style={{ marginTop: '0.7rem' }}>
            Each ticket is one resting order: owner, quantity left, order id. Select a ticket to cancel it; the ones
            behind it move up.
          </p>
        </section>

        <div className="stack">
          <form className="panel stack" onSubmit={submit} aria-labelledby="pt-form">
            <h2 className="h3" id="pt-form">Send an order as Ada</h2>
            <Seg label="Side" value={side} onChange={setSide} side options={[{ value: 'BUY', label: 'Buy' }, { value: 'SELL', label: 'Sell' }]} />
            <div className="form-grid">
              <label className="field"><span>Limit price</span><input inputMode="numeric" value={price} onChange={(e) => setPrice(e.target.value)} /></label>
              <label className="field"><span>Quantity</span><input inputMode="numeric" value={qty} onChange={(e) => setQty(e.target.value)} /></label>
            </div>
            <button className={`btn ${side === 'BUY' ? 'btn--buy' : 'btn--sell'}`} type="submit">
              {side === 'BUY' ? 'Buy' : 'Sell'} {qty || '0'} at {price || '0'}
            </button>
            <div className="row">
              <span className="small muted">Or try:</span>
              <button type="button" className="btn btn--sm" onClick={() => { setSide('BUY'); setPrice('102'); setQty('7'); send('BUY', 102, 7); }}>Buy 7 at 102</button>
              <button type="button" className="btn btn--sm" onClick={() => { setSide('SELL'); setPrice('97'); setQty('10'); send('SELL', 97, 10); }}>Sell 10 at 97</button>
              <button type="button" className="btn btn--sm" onClick={() => { setSide('BUY'); setPrice('99'); setQty('3'); send('BUY', 99, 3); }}>Buy 3 at 99</button>
            </div>
          </form>

          <section className="panel" aria-live="polite" aria-labelledby="pt-walk">
            <div className="panel__head">
              <h2 className="h3" id="pt-walk">What the engine did</h2>
              {out ? <Tag tone={out.status === 'FILLED' ? 'ok' : out.status === 'REJECTED' ? 'bad' : 'info'}>{out.status.replace('_', ' ').toLowerCase()}</Tag> : null}
            </div>
            {out ? (
              <ol className="prose" style={{ paddingLeft: '1.2rem', margin: 0, gap: '0.45rem' }}>
                {out.lines.map((l, i) => <li key={i}>{l}</li>)}
              </ol>
            ) : <p className="muted">Send an order to see the match walk, step by step.</p>}
          </section>
        </div>
      </div>

      <p className="takeaway">
        Because the rule is fixed and the engine processes one order at a time, the same sequence of orders always
        produces the same trades. Everything later in this course (replay, recovery, safe retries) depends on that.
      </p>
      <p className="src">
        In the code: <code>OrderBook.processNewOrder</code> walks the best opposite level from its head. Vortex stores
        each queue as a linked list threaded through the orders themselves, so a cancel unlinks one node in constant time.
      </p>
    </>
  );
}

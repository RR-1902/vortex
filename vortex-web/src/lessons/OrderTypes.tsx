import { useMemo, useState } from 'react';
import { BookQueues, Tag } from '../components/ui';
import { accountName, fundedExchange } from '../lib/accounts';
import { n } from '../lib/format';
import type { Exchange, OrderRequest } from '../sim/exchange';
import type { LevelView, Side } from '../sim/types';

type Setup = 'normal' | 'own' | 'bidsOnly';
interface Scenario { id: string; group: string; label: string; setup: Setup; order: OrderRequest; say: string; why: string }

const base = { accountId: 1, stpMode: 'CANCEL_RESTING' as const };
const SCENARIOS: Scenario[] = [
  { id: 'gtc', group: 'Limit orders', label: 'Good till cancelled', setup: 'normal',
    order: { ...base, side: 'BUY', orderType: 'LIMIT', timeInForce: 'GTC', price: 100, quantity: 6 },
    say: 'Buy 6 at 100 or better, and keep waiting for the rest.',
    why: 'GTC (good till cancelled) fills what it can, then rests the remainder on the book until it trades or you cancel it.' },
  { id: 'ioc', group: 'Limit orders', label: 'Immediate or cancel', setup: 'normal',
    order: { ...base, side: 'BUY', orderType: 'LIMIT', timeInForce: 'IOC', price: 100, quantity: 6 },
    say: 'Buy 6 at 100 or better right now; drop whatever cannot fill.',
    why: 'IOC takes what is available at once and cancels the remainder. It never rests, so it never becomes a queue entry.' },
  { id: 'fok-no', group: 'Limit orders', label: 'Fill or kill, too big', setup: 'normal',
    order: { ...base, side: 'BUY', orderType: 'LIMIT', timeInForce: 'FOK', price: 101, quantity: 10 },
    say: 'Buy all 10 at 101 or better, or nothing at all.',
    why: 'Only 9 are for sale at 101 or better. The engine checks this before touching the book, so a failed FOK leaves no trace: no trades, no changed queue.' },
  { id: 'fok-yes', group: 'Limit orders', label: 'Fill or kill, fits', setup: 'normal',
    order: { ...base, side: 'BUY', orderType: 'LIMIT', timeInForce: 'FOK', price: 101, quantity: 9 },
    say: 'Buy all 9 at 101 or better, or nothing at all.',
    why: 'The pre-check finds 9 available across two price levels, so the order runs and fills completely.' },
  { id: 'mkt-sell', group: 'Market orders', label: 'Market sell', setup: 'normal',
    order: { ...base, side: 'SELL', orderType: 'MARKET', timeInForce: 'IOC', price: 0, quantity: 8 },
    say: 'Sell 8 at whatever buyers are bidding.',
    why: 'A market order has no price limit: it walks the book until it is filled or the other side is empty. Here the bids run out after 5, so the last 3 are cancelled with reason NO_LIQUIDITY.' },
  { id: 'mkt-cap', group: 'Market orders', label: 'Market buy with a spending cap', setup: 'normal',
    order: { ...base, side: 'BUY', orderType: 'MARKET', timeInForce: 'IOC', price: 850, quantity: 9 },
    say: 'Buy 9 at any price, but spend at most 850 USD.',
    why: 'A market buy has no price, so nobody knows in advance what it will cost. Vortex makes it carry a cap: the gateway locks exactly that much, and the engine stops before the next unit would exceed it. 4 at 100 costs 400; the remaining 450 buys 4 more at 101; a ninth unit does not fit.' },
  { id: 'mkt-gtc', group: 'Market orders', label: 'Market order that wants to rest', setup: 'normal',
    order: { ...base, side: 'BUY', orderType: 'MARKET', timeInForce: 'GTC', price: 850, quantity: 2 },
    say: 'Buy 2 at any price, good till cancelled.',
    why: 'A market order has no price to rest at, so GTC makes no sense for it. The engine rejects it with INVALID_TIME_IN_FORCE before looking at the book.' },
  { id: 'mkt-empty', group: 'Market orders', label: 'Market buy, nobody selling', setup: 'bidsOnly',
    order: { ...base, side: 'BUY', orderType: 'MARKET', timeInForce: 'IOC', price: 850, quantity: 2 },
    say: 'Buy 2 at any price. There are no sell orders.',
    why: 'With nothing on the other side the order is rejected outright (NO_LIQUIDITY) instead of producing a zero-fill cancel.' },
  { id: 'stp-resting', group: 'Self-trade prevention', label: 'Cancel my resting order', setup: 'own',
    order: { ...base, side: 'BUY', orderType: 'LIMIT', timeInForce: 'GTC', price: 100, quantity: 5, stpMode: 'CANCEL_RESTING' },
    say: 'Ada buys 5 at 100. Her own sell order is first in the queue at 100.',
    why: 'CANCEL_RESTING (the default) removes Ada\'s older order and carries on matching against the next one in the queue, Ben\'s.' },
  { id: 'stp-incoming', group: 'Self-trade prevention', label: 'Cancel my new order', setup: 'own',
    order: { ...base, side: 'BUY', orderType: 'LIMIT', timeInForce: 'GTC', price: 100, quantity: 5, stpMode: 'CANCEL_INCOMING' },
    say: 'Ada buys 5 at 100. Her own sell order is first in the queue at 100.',
    why: 'CANCEL_INCOMING stops the moment the new order would meet her own: the new order is cancelled and the book is left as it was.' },
  { id: 'stp-both', group: 'Self-trade prevention', label: 'Cancel both', setup: 'own',
    order: { ...base, side: 'BUY', orderType: 'LIMIT', timeInForce: 'GTC', price: 100, quantity: 5, stpMode: 'CANCEL_BOTH' },
    say: 'Ada buys 5 at 100. Her own sell order is first in the queue at 100.',
    why: 'CANCEL_BOTH removes her resting order and cancels the new one. Ben\'s order is untouched.' },
  { id: 'stp-none', group: 'Self-trade prevention', label: 'Allow it', setup: 'own',
    order: { ...base, side: 'BUY', orderType: 'LIMIT', timeInForce: 'GTC', price: 100, quantity: 5, stpMode: 'NONE' },
    say: 'Ada buys 5 at 100. Her own sell order is first in the queue at 100.',
    why: 'With mode NONE the engine does not look at who owns what. Ada trades with herself; the ledger moves 500 USD and 5 VTX out of her locked funds and back into her available funds.' },
];

function build(setup: Setup): Exchange {
  const ex = fundedExchange({ firstOrderId: 1 });
  const rest = (accountId: number, side: Side, price: number, quantity: number) =>
    ex.submit({ accountId, side, orderType: 'LIMIT', timeInForce: 'GTC', stpMode: 'NONE', price, quantity });
  if (setup === 'normal') { rest(2, 'SELL', 100, 4); rest(3, 'SELL', 101, 5); rest(4, 'BUY', 98, 5); }
  if (setup === 'own') { rest(1, 'SELL', 100, 5); rest(2, 'SELL', 100, 5); rest(4, 'BUY', 98, 5); }
  if (setup === 'bidsOnly') { rest(4, 'BUY', 98, 5); }
  ex.drain();
  return ex;
}

interface Run {
  before: { asks: LevelView[]; bids: LevelView[] }; after: { asks: LevelView[]; bids: LevelView[] };
  status: string; reason: string; filled: number; remaining: number; orderId: number;
  trades: Array<{ qty: number; price: number; maker: number }>; cancelled: number[]; hit: Set<number>;
}

function run(s: Scenario): Run {
  const ex = build(s.setup);
  const before = { asks: ex.bookLevels('SELL'), bids: ex.bookLevels('BUY') };
  const mark = ex.settlementStream.length;
  const r = ex.submit(s.order);
  ex.drain();
  const orderId = r.ok ? r.orderId : 0;
  const rec = ex.orders.get(orderId);
  const cancelled = ex.settlementStream.slice(mark)
    .flatMap((e) => (e.kind === 'ORDER' && e.event.status === 'CANCELLED' && e.event.orderId !== orderId ? [e.event.orderId] : []));
  return {
    before, after: { asks: ex.bookLevels('SELL'), bids: ex.bookLevels('BUY') },
    status: rec?.status ?? 'REJECTED', reason: rec?.rejectReason ?? (r.ok ? 'NONE' : r.error),
    filled: rec?.filledQty ?? 0, remaining: rec?.remainingQty ?? 0, orderId,
    trades: ex.trades.filter((t) => t.takerOrderId === orderId).map((t) => ({ qty: t.quantity, price: t.price, maker: t.makerOrderId })),
    cancelled, hit: new Set([...ex.trades.filter((t) => t.takerOrderId === orderId).map((t) => t.makerOrderId), ...cancelled]),
  };
}

export function OrderTypes() {
  const [id, setId] = useState(SCENARIOS[0].id);
  const scenario = SCENARIOS.find((s) => s.id === id)!;
  const result = useMemo(() => run(scenario), [scenario]);
  const groups = [...new Set(SCENARIOS.map((s) => s.group))];
  const tone = result.status === 'FILLED' ? 'ok' : result.status === 'REJECTED' ? 'bad' : result.status === 'CANCELLED' ? 'warn' : 'info';

  return (
    <>
      <div className="prose">
        <p>
          Every order answers three questions. <b>Type:</b> is there a price limit (LIMIT) or not (MARKET)?{' '}
          <b>Time in force:</b> what should happen to the part that cannot trade immediately?{' '}
          <b>Self-trade prevention:</b> what if the order on the other side is your own?
        </p>
        <p>Pick a case. Each one starts from the same small book and sends one order from Ada.</p>
      </div>

      <div className="stack">
        {groups.map((g) => (
          <div key={g} className="row" role="group" aria-label={g}>
            <span className="small muted" style={{ minWidth: '9.5rem', fontWeight: 550 }}>{g}</span>
            {SCENARIOS.filter((s) => s.group === g).map((s) => (
              <button key={s.id} type="button" className="btn btn--sm" aria-pressed={s.id === id} onClick={() => setId(s.id)}>{s.label}</button>
            ))}
          </div>
        ))}
      </div>

      <section className="panel stack" aria-live="polite">
        <div className="spread">
          <h2 className="h3">{scenario.say}</h2>
          <span className="row">
            <Tag>{scenario.order.orderType}</Tag><Tag>{scenario.order.timeInForce}</Tag>
            {scenario.group.startsWith('Self') ? <Tag>{scenario.order.stpMode}</Tag> : null}
          </span>
        </div>
        <div className="bench bench--2">
          <div><h3 className="h4" style={{ marginBottom: '0.5rem' }}>Before</h3><BookQueues asks={result.before.asks} bids={result.before.bids} hit={result.hit} maxLevels={3} /></div>
          <div><h3 className="h4" style={{ marginBottom: '0.5rem' }}>After</h3><BookQueues asks={result.after.asks} bids={result.after.bids} fresh={new Set([result.orderId])} maxLevels={3} /></div>
        </div>
        <div className="well stack" style={{ gap: '0.5rem' }}>
          <div className="row">
            <b>Result</b>
            <Tag tone={tone}>{result.status.replace('_', ' ')}</Tag>
            {result.reason !== 'NONE' ? <Tag tone={tone}>{result.reason}</Tag> : null}
            <span className="num">filled {n(result.filled)}, unfilled {n(result.remaining)}</span>
          </div>
          {result.trades.length > 0 ? (
            <p className="num">Trades: {result.trades.map((t, i) => <span key={i}>{i ? ', ' : ''}{n(t.qty)} at {n(t.price)} with #{t.maker}</span>)}</p>
          ) : <p>No trades.</p>}
          {result.cancelled.length > 0 ? <p>Cancelled by the engine: order {result.cancelled.map((c) => `#${c} (${accountName(1)})`).join(', ')}, reason SELF_TRADE_PREVENTED.</p> : null}
          <p>{scenario.why}</p>
        </div>
      </section>

      <p className="takeaway">
        Notice the difference between <b>rejected</b> and <b>cancelled</b>. Rejected means the order never did
        anything. Cancelled means it may have traded first, and the remainder was withdrawn. Either way the order is
        finished, which matters in the next lesson: a finished order must give back the funds it did not use.
      </p>
      <p className="src">
        In the code: the checks run in a fixed order in <code>OrderBook.processNewOrder</code> (id, quantity, price,
        spending cap, time in force, duplicate id, Fill-Or-Kill pre-check, liquidity), then the match loop.
      </p>
    </>
  );
}

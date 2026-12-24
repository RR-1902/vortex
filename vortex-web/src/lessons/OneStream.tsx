import { useState, type ReactNode } from 'react';
import { Seg, Tag } from '../components/ui';
import { n } from '../lib/format';

type Kind = 'HOLD' | 'TRADE' | 'DONE';
interface Ev { id: string; kind: Kind; label: string; amount: number; topic: 'orders' | 'trades' }

const EVENTS: Ev[] = [
  { id: 'h', kind: 'HOLD', label: 'hold 1,020 USD', amount: 1020, topic: 'orders' },
  { id: 't1', kind: 'TRADE', label: 'trade 4 at 100', amount: 400, topic: 'trades' },
  { id: 't2', kind: 'TRADE', label: 'trade 6 at 102', amount: 612, topic: 'trades' },
  { id: 'd', kind: 'DONE', label: 'order filled', amount: 0, topic: 'orders' },
];

interface Ledger { locked: number; available: number; paid: number; steps: Array<{ text: string; ok: boolean }>; broken: boolean }
const START: Ledger = { locked: 0, available: 1500, paid: 0, steps: [], broken: false };

function apply(l: Ledger, e: Ev): Ledger {
  const steps = [...l.steps];
  let { locked, available, paid, broken } = l;
  if (e.kind === 'HOLD') {
    available -= e.amount;
    locked += e.amount;
    steps.push({ text: 'Hold: 1,020 USD moves from available to locked.', ok: true });
  } else if (e.kind === 'TRADE') {
    if (locked >= e.amount) {
      locked -= e.amount;
      paid += e.amount;
      steps.push({ text: `${e.label}: pay ${n(e.amount)} USD out of locked.`, ok: true });
    } else {
      broken = true;
      steps.push({ text: `${e.label}: needs ${n(e.amount)} USD from locked, but only ${n(locked)} is locked. The ledger cannot settle this trade.`, ok: false });
    }
  } else {
    steps.push({ text: locked > 0 ? `Order finished: the ${n(locked)} USD still locked goes back to available.` : 'Order finished: nothing left in the hold.', ok: true });
    available += locked;
    locked = 0;
  }
  return { locked, available, paid, steps, broken };
}

export function OneStream() {
  const [mode, setMode] = useState<'two' | 'one'>('two');
  const [done, setDone] = useState<string[]>([]);
  const [ledger, setLedger] = useState<Ledger>(START);

  const resetAll = (m: 'two' | 'one' = mode) => { setMode(m); setDone([]); setLedger(START); };
  const remaining = EVENTS.filter((e) => !done.includes(e.id));
  const nextOf = (topic: 'orders' | 'trades') => remaining.find((e) => e.topic === topic);
  const read = (e: Ev | undefined) => {
    if (!e) return;
    setDone((d) => [...d, e.id]);
    setLedger((l) => apply(l, e));
  };
  const finished = remaining.length === 0;
  const correct = finished && !ledger.broken && ledger.locked === 0 && ledger.paid === 1012;

  const lane = (title: string, events: Ev[], action: ReactNode) => (
    <div className="lane">
      <div className="stack" style={{ gap: '0.3rem', justifyItems: 'start' }}><code>{title}</code>{action}</div>
      <div className="lane__q" role="list" aria-label={`Unread events in ${title}, next on the left`}>
        {events.length === 0 ? <span className="small muted">all read</span> : events.map((e) => (
          <span className="cell" role="listitem" data-kind={e.kind === 'DONE' ? 'ORDER' : e.kind} key={e.id}><b>{e.label}</b></span>
        ))}
      </div>
    </div>
  );

  return (
    <>
      <div className="prose">
        <p>
          The engine's output feeds the ledger. For each order the ledger must do things in a fixed order: lock the
          funds, settle each trade out of that lock, then release what is left when the order finishes. Do them in any
          other order and the books are wrong, or a trade finds nothing to spend.
        </p>
        <p>
          Kafka keeps records in order <b>within one partition of one topic</b>. It promises nothing about order
          between two topics. An early design put order events on one topic and trades on another, which reads well
          on a diagram. Play the consumer below and see what it allows.
        </p>
      </div>

      <section className="panel stack">
        <div className="spread" style={{ alignItems: 'end' }}>
          <Seg label="The engine writes to" value={mode} onChange={(m) => resetAll(m)}
            options={[{ value: 'two', label: 'Two topics' }, { value: 'one', label: 'One topic (Vortex)' }]} />
          <button type="button" className="btn" onClick={() => resetAll()}>Start again</button>
        </div>
        <p className="small muted">Ada's order: buy 10 at 102. It holds 1,020 USD, trades 4 at 100 and 6 at 102, then is filled.</p>

        {mode === 'two' ? (
          <div className="stack" style={{ gap: '0.6rem' }}>
            {lane('orders.events', remaining.filter((e) => e.topic === 'orders'),
              <button type="button" className="btn btn--sm" disabled={!nextOf('orders')} onClick={() => read(nextOf('orders'))}>Read next from here</button>)}
            {lane('trades.executed', remaining.filter((e) => e.topic === 'trades'),
              <button type="button" className="btn btn--sm" disabled={!nextOf('trades')} onClick={() => read(nextOf('trades'))}>Read next from here</button>)}
            <p className="small muted">
              Each topic is in order on its own. Which topic the consumer reads from next is down to timing. Try reading
              a trade first, or finishing the order before its trades.
            </p>
          </div>
        ) : (
          <div className="stack" style={{ gap: '0.6rem' }}>
            {lane('settlement.events', remaining,
              <button type="button" className="btn btn--sm" disabled={finished} onClick={() => read(remaining[0])}>Read next</button>)}
            <p className="small muted">One topic, keyed by symbol, so one partition and one order. There is nothing to choose.</p>
          </div>
        )}

        <div className="bench bench--2">
          <div className="stack" style={{ gap: '0.5rem' }}>
            <h3 className="h4">What the ledger did</h3>
            {ledger.steps.length === 0 ? <p className="muted">No events read yet.</p> : (
              <ol className="prose" style={{ paddingLeft: '1.2rem', margin: 0, gap: '0.3rem' }} aria-live="polite">
                {ledger.steps.map((s, i) => <li key={i} className={s.ok ? undefined : 'sell'}>{s.text}</li>)}
              </ol>
            )}
          </div>
          <div className="stack" style={{ gap: '0.5rem' }}>
            <h3 className="h4">Ada's USD in the ledger</h3>
            <table className="t">
              <tbody>
                <tr><td>available</td><td className="r">{n(ledger.available)}</td></tr>
                <tr><td>locked</td><td className="r hold">{n(ledger.locked)}</td></tr>
                <tr><td>paid to sellers</td><td className="r">{n(ledger.paid)}</td></tr>
              </tbody>
            </table>
            <p aria-live="polite">
              {ledger.broken ? <Tag tone="bad">a trade could not be settled</Tag>
                : correct ? <Tag tone="ok">correct: paid 1,012, 8 returned, nothing locked</Tag>
                  : finished ? <Tag tone="bad">wrong final state</Tag> : <Tag>in progress</Tag>}
            </p>
          </div>
        </div>
      </section>

      <div className="prose">
        <p>
          With two topics there are six ways to interleave these four events and only one is right. With one topic
          there is one way. So before matching each new order the engine writes that order's hold to{' '}
          <code>settlement.events</code>, then its trades, then its order events, all to the same topic with the same
          key. The ledger and the risk sync both read that one stream.
        </p>
        <p>
          Market data still gets its own topics (<code>orderbook.diffs</code>, <code>trades.executed</code>). A price
          feed has no balances to keep straight, so it does not need the ordering guarantee.
        </p>
      </div>
      <p className="takeaway">
        When two things must happen in order, put them in the same ordered stream. Reasoning about timing between two
        streams only works until the day one consumer falls behind.
      </p>
      <p className="src">In the docs: ADR 0010, decision 1, lists the two rejected designs and why.</p>
    </>
  );
}

import { useEffect, useRef, useState } from 'react';
import { BookQueues, Tag, TraceLog } from '../components/ui';
import { accountName, fundedExchange } from '../lib/accounts';
import { n } from '../lib/format';
import { useSim } from '../lib/hooks';
import { bookFingerprint, type Exchange, type OrderRequest } from '../sim/exchange';
import { mulberry32, pick, randInt } from '../sim/rng';

const SNAP_EVERY = 4;

interface Pair { main: Exchange; reference: Exchange }

function build(): Pair {
  return { main: fundedExchange({ snapshotInterval: SNAP_EVERY, firstOrderId: 1 }), reference: fundedExchange({ snapshotInterval: SNAP_EVERY, firstOrderId: 1 }) };
}

/** Mostly resting orders so the book visibly grows, with the odd crossing order. */
function nextOrder(rng: () => number): OrderRequest {
  const side = rng() < 0.5 ? 'BUY' : 'SELL';
  const cross = rng() < 0.2;
  const d = randInt(rng, 1, 3);
  const price = side === 'BUY' ? (cross ? 100 + d : 100 - d) : (cross ? 100 - d : 100 + d);
  return { accountId: pick(rng, [1, 2, 3, 4]), side, orderType: 'LIMIT', timeInForce: 'GTC', stpMode: 'NONE', price, quantity: randInt(rng, 1, 9) };
}

export function Recovery() {
  const { sim, touch, reset } = useSim(build);
  const rng = useRef(mulberry32(42));
  const [skipped, setSkipped] = useState<[number, number] | null>(null);
  const [refusal, setRefusal] = useState<string | null>(null);
  const { main, reference } = sim;
  const strip = useRef<HTMLDivElement>(null);
  const logLength = main.log.length;
  // Keep the newest records (and the snapshot and commit markers) in view as the log grows.
  useEffect(() => { if (strip.current) strip.current.scrollLeft = strip.current.scrollWidth; }, [logLength]);

  function send(count = 1) {
    for (let i = 0; i < count; i++) {
      const o = nextOrder(rng.current);
      main.submit(o);
      reference.submit(o);
    }
    main.drain();
    reference.drain();
    touch();
  }
  function kill() { main.kill(); setRefusal(null); touch(); }
  function restart(mode: 'snapshot-then-replay' | 'trust-committed-offset') {
    const snap = main.snapshotOffset();
    const r = main.restart(mode);
    if (!r.ok) {
      setRefusal(`The engine must resume at offset ${r.resumeOffset}, but the log now starts at offset ${r.logStart}. It refuses to start rather than build a book with holes in it.`);
    } else {
      setRefusal(null);
      const from = snap == null ? 0 : snap + 1;
      setSkipped(r.resumeOffset > from ? [from, r.resumeOffset - 1] : null);
      main.drain();
    }
    touch();
  }
  function retention() {
    main.truncateLog(main.logStart + 3);
    touch();
  }
  function startOver() {
    rng.current = mulberry32(42);
    reset();
    setSkipped(null);
    setRefusal(null);
  }

  const up = main.engineUp();
  const snap = main.snapshotOffset();
  const same = up && bookFingerprint(main.bookSnapshot()) === bookFingerprint(reference.bookSnapshot());
  const missing = reference.restingOrderCount() - main.restingOrderCount();
  const engineAt = main.engineOffset();

  return (
    <>
      <div className="prose">
        <p>
          The matching engine keeps the whole order book in memory. That is what makes it fast, and it means a crash
          wipes the book. Vortex gets it back using two things that do survive a crash.
        </p>
        <ul>
          <li><b>The input log.</b> Every accepted order and cancel is appended to a Kafka topic before the engine sees it. Each record has a position, its <b>offset</b>.</li>
          <li><b>Snapshots.</b> Every so often the engine writes its whole book to disk, stamped with the offset of the last record it had applied.</li>
        </ul>
        <p>
          To recover: load the latest snapshot, then re-apply every log record after it. Matching is deterministic
          (lesson 1), so the replay arrives at exactly the book the crashed engine had. Here a snapshot is taken every {SNAP_EVERY} records.
        </p>
      </div>

      <section className="panel stack">
        <div className="toolbar" style={{ border: 0, padding: 0 }}>
          <button type="button" className="btn btn--primary" onClick={() => send(1)}>Send an order</button>
          <button type="button" className="btn" onClick={() => send(5)}>Send 5</button>
          <span className="grow" />
          <button type="button" className="btn btn--danger" onClick={kill} disabled={!up}>Kill the engine</button>
          <button type="button" className="btn" onClick={startOver}>Start over</button>
        </div>

        <div>
          <div className="spread">
            <h2 className="h3">The input log</h2>
            <span className="row">
              <span className={`dot ${up ? 'dot--ok' : 'dot--bad'}`} aria-hidden="true" />
              <b>{up ? `Engine running, applied up to offset ${engineAt}` : 'Engine is down. Orders are still being accepted and logged.'}</b>
            </span>
          </div>
          {main.log.length === 0 ? <p className="muted" style={{ padding: '1rem 0' }}>The log is empty. Send some orders.</p> : (
            <div className="strip" ref={strip} tabIndex={0} role="list" aria-label="Records in the input log, oldest first">
              {main.log.map((c, off) => {
                const gone = off < main.logStart;
                const state = gone ? 'gone' : skipped && off >= skipped[0] && off <= skipped[1] ? 'skipped' : up && off <= engineAt ? 'done' : undefined;
                return (
                  <div className="cell" role="listitem" data-state={state} key={off}
                    aria-label={`Offset ${off}: ${accountName(c.accountId)} ${c.side} ${c.quantity} at ${c.price}${gone ? ', deleted by retention' : ''}${state === 'skipped' ? ', skipped on restart' : ''}`}>
                    {snap === off ? <span className="cell__mark cell__mark--top">snapshot</span> : null}
                    <small>offset {off}</small>
                    <b className={c.side === 'BUY' ? 'buy' : 'sell'}>{c.side === 'BUY' ? 'buy' : 'sell'} {c.quantity}</b>
                    <small>at {c.price}</small>
                    {main.committedOffset === off ? <span className="cell__mark cell__mark--bot">committed</span> : null}
                  </div>
                );
              })}
            </div>
          )}
          <div className="legend">
            <span><i style={{ background: 'var(--sunk)', border: '1px solid var(--line)' }} />applied by the running engine</span>
            <span><i style={{ background: 'var(--surface)', border: '1px solid var(--line)' }} />waiting</span>
            <span><i style={{ background: 'var(--ask-wash)', border: '1px solid var(--ask)' }} />skipped on restart</span>
            <span><i style={{ border: '1px dashed var(--line)' }} />deleted by retention</span>
          </div>
        </div>

        {!up ? (
          <div className="notice notice--bad">
            <b>The book is gone. Choose how to restart.</b>
            <div className="row">
              <button type="button" className="btn btn--primary" onClick={() => restart('snapshot-then-replay')}>
                Restore the snapshot, replay from offset {snap == null ? 0 : snap + 1}
              </button>
              <button type="button" className="btn" onClick={() => restart('trust-committed-offset')}>
                The original bug: resume after the committed offset ({main.committedOffset + 1})
              </button>
              <button type="button" className="btn" onClick={retention}>Retention deletes the 3 oldest records</button>
            </div>
            {refusal ? <p role="alert"><b>Refused to start.</b> {refusal}</p> : null}
          </div>
        ) : null}

        <div className="bench bench--2">
          <div className="stack" style={{ gap: '0.5rem' }}>
            <div className="spread">
              <h3 className="h4">This engine's book</h3>
              <span aria-live="polite">
                {!up ? <Tag tone="bad">engine down</Tag>
                  : same ? <Tag tone="ok">identical to the run that never crashed</Tag>
                    : <Tag tone="bad">{missing > 0 ? `${n(missing)} resting orders missing` : 'differs from the reference'}</Tag>}
              </span>
            </div>
            <BookQueues asks={main.bookLevels('SELL')} bids={main.bookLevels('BUY')} maxLevels={4} />
          </div>
          <div className="stack" style={{ gap: '0.5rem' }}>
            <h3 className="h4">Reference: same orders, never crashed</h3>
            <BookQueues asks={reference.bookLevels('SELL')} bids={reference.bookLevels('BUY')} maxLevels={4} />
          </div>
        </div>

        <details>
          <summary className="small">Engine messages</summary>
          <TraceLog entries={main.trace.filter((t) => t.stage === 'engine' && t.orderId == null)} height="10rem" />
        </details>
      </section>

      <div className="prose">
        <h2 className="h3">Why not just trust the committed offset?</h2>
        <p>
          Kafka remembers, per consumer, the last offset it said it had finished: the <b>committed offset</b>. Resuming
          from there looks natural, and it is what Vortex first did. It is wrong, because the engine commits after every
          batch but snapshots only now and then. The records between the snapshot and the commit were applied to a book
          that died with the process. Skip them and their resting orders silently vanish. Try it above: send 6 or 7
          orders, kill the engine, and take the second restart option.
        </p>
        <p>
          So the snapshot, not Kafka, decides where to resume: always snapshot offset + 1. Replaying means the engine
          emits some trades and order events a second time. They carry the same ids as the first time, and the ledger
          ignores ids it has already applied (lesson 4).
        </p>
        <h2 className="h3">The retention guard</h2>
        <p>
          Replay only works if the log still has the records. Kafka deletes old records after a retention period by
          default. If the offset the engine must resume from has been deleted, Kafka would quietly start it at the
          oldest record that is left, in the middle of history. Vortex checks for this and refuses to start, and the{' '}
          <code>orders.inbound</code> topic is created with retention turned off.
        </p>
      </div>
      <p className="takeaway">
        Measured on the real system: the engine process was force-killed halfway through 300,000 orders. On restart it
        replayed 150,000 records in 1.9 to 4.4 seconds and rebuilt a book identical to a run without the crash, with
        the same trade ids.
      </p>
      <p className="src">
        In the code: <code>KafkaMatchingConsumerLoop.run</code> (restore, then an explicit <code>seek</code>),{' '}
        <code>EventSourcedMatchingRunner</code>, and <code>FileSnapshotStore</code>, which writes to a temporary file,
        syncs it to disk and renames it, so a crash mid-write never leaves half a snapshot.
      </p>
    </>
  );
}

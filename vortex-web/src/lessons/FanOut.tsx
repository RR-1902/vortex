import { useState } from 'react';
import { DepthLadder, Seg, Tag } from '../components/ui';
import { n } from '../lib/format';
import { useInterval, useReducedMotion } from '../lib/hooks';

const HIGH = 16; // frames a socket may have queued before it counts as too slow
type Policy = 'drop' | 'wait' | 'grow';
interface Client { id: number; slow: boolean; buffered: number; received: number; dropped: boolean }
interface State { tick: number; sent: number; stalled: number; clients: Client[]; credit: number }

const fresh = (): State => ({
  tick: 0, sent: 0, stalled: 0, credit: 0,
  clients: Array.from({ length: 8 }, (_, i) => ({ id: i + 1, slow: i === 5, buffered: 0, received: 0, dropped: false })),
});

/** One broadcast tick: the gateway sends one frame to everybody, then each client reads what it can. */
function tick(s: State, policy: Policy, slowReads: number): State {
  const blocked = policy === 'wait' && s.clients.some((c) => !c.dropped && c.buffered >= HIGH);
  const credit = s.credit + slowReads / 10; // the slow client reads `slowReads` frames per 10 ticks
  const canRead = Math.floor(credit);
  const clients = s.clients.map((c) => {
    if (c.dropped) return c;
    let buffered = c.buffered + (blocked ? 0 : 1);
    const reads = c.slow ? Math.min(buffered, canRead) : buffered;
    buffered -= reads;
    const dropped = policy === 'drop' && buffered > HIGH;
    return { ...c, buffered: dropped ? 0 : buffered, received: c.received + reads, dropped };
  });
  return { tick: s.tick + 1, sent: s.sent + (blocked ? 0 : 1), stalled: s.stalled + (blocked ? 1 : 0), clients, credit: credit - canRead };
}

const DIFFS: Array<{ side: 'BUY' | 'SELL'; price: number; qty: number }> = [
  { side: 'BUY', price: 99, qty: 12 }, { side: 'SELL', price: 101, qty: 7 }, { side: 'BUY', price: 98, qty: 20 },
  { side: 'SELL', price: 102, qty: 15 }, { side: 'BUY', price: 99, qty: 5 }, { side: 'SELL', price: 101, qty: 0 },
  { side: 'BUY', price: 100, qty: 9 }, { side: 'SELL', price: 103, qty: 11 }, { side: 'BUY', price: 99, qty: 0 },
];

function DiffDemo() {
  const [i, setI] = useState(0);
  const view = { BUY: new Map<number, number>(), SELL: new Map<number, number>() };
  for (const d of DIFFS.slice(0, i)) {
    if (d.qty === 0) view[d.side].delete(d.price);
    else view[d.side].set(d.price, d.qty);
  }
  const rows = (side: 'BUY' | 'SELL') => [...view[side].entries()].sort((a, b) => (side === 'BUY' ? b[0] - a[0] : a[0] - b[0]));
  const next = DIFFS[i];
  return (
    <section className="panel stack">
      <div className="panel__head">
        <h2 className="h3">A client rebuilding the book from diffs</h2>
        <div className="row">
          <button type="button" className="btn btn--primary btn--sm" disabled={!next} onClick={() => setI(i + 1)}>Apply the next frame</button>
          <button type="button" className="btn btn--sm" onClick={() => setI(0)}>Reset</button>
        </div>
      </div>
      <div className="bench bench--2">
        <div className="stack" style={{ gap: '0.5rem' }}>
          <span className="small muted">{next ? 'Next frame on the socket' : 'No more frames in this demo'}</span>
          {next ? <pre><code>{JSON.stringify({ type: 'diff', symbol: 'VTX-USD', side: next.side, price: next.price, qty: next.qty, seq: i + 1 }, null, 1)}</code></pre> : null}
          <p className="small muted">
            <code>qty</code> is the new total at that price, not a change. So applying a frame twice does no harm, and{' '}
            <code>qty: 0</code> means "remove this level".
          </p>
        </div>
        <DepthLadder bids={rows('BUY')} asks={rows('SELL')} />
      </div>
    </section>
  );
}

export function FanOut() {
  const reduced = useReducedMotion();
  const [policy, setPolicy] = useState<Policy>('drop');
  const [slowReads, setSlowReads] = useState(4);
  const [s, setS] = useState<State>(fresh);
  const [playing, setPlaying] = useState(false);
  useInterval(() => setS((x) => tick(x, policy, slowReads)), playing && !reduced ? 220 : null);
  const slow = s.clients.find((c) => c.slow)!;
  const fastBehind = s.sent - s.clients[0].received;

  return (
    <>
      <div className="prose">
        <p>
          Traders want to see the book as it changes. The engine publishes every change to a price level, and the
          market-data gateway pushes those changes to every connected client over a WebSocket. Sending the whole book
          each time would be wasteful, so each frame is a small <b>diff</b>: one side, one price, the new total there.
        </p>
      </div>

      <DiffDemo />

      <div className="prose">
        <h2 className="h3">One slow client</h2>
        <p>
          The gateway writes each frame to every socket. A client on a bad connection reads slower than the gateway
          writes, so frames pile up in that socket's buffer on the server. Something has to give. There are three
          options, and two of them are traps.
        </p>
      </div>

      <section className="panel stack">
        <Seg label="When a client cannot keep up" value={policy} onChange={(p) => { setPolicy(p); setS(fresh()); }}
          options={[{ value: 'drop', label: 'Disconnect it (Vortex)' }, { value: 'wait', label: 'Wait for it' }, { value: 'grow', label: 'Buffer without limit' }]} />
        <div className="row">
          {!reduced ? <button type="button" className="btn btn--primary" onClick={() => setPlaying((p) => !p)}>{playing ? 'Pause' : 'Start broadcasting'}</button> : null}
          <button type="button" className="btn" onClick={() => setS((x) => { let y = x; for (let i = 0; i < 5; i++) y = tick(y, policy, slowReads); return y; })}>Send 5 frames</button>
          <button type="button" className="btn btn--ghost" onClick={() => { setS(fresh()); setPlaying(false); }}>Reset</button>
        </div>
        <label className="field" style={{ maxWidth: '26rem' }}>
          <span>Client 6 reads {slowReads} of every 10 frames</span>
          <input type="range" min={0} max={10} value={slowReads} onChange={(e) => setSlowReads(Number(e.target.value))} style={{ padding: 0 }} />
        </label>

        <div className="clients">
          {s.clients.map((c) => (
            <div className="client" key={c.id} data-state={c.dropped ? 'dropped' : undefined} data-slow={c.slow}>
              <div className="spread"><b>Client {c.id}</b>{c.dropped ? <Tag tone="bad">disconnected</Tag> : c.slow ? <Tag tone="warn">slow</Tag> : null}</div>
              <div className="buf" data-high={c.buffered >= HIGH} role="img" aria-label={`${c.buffered} frames waiting in the server-side buffer`}>
                <i style={{ transform: `scaleX(${Math.min(1, c.buffered / HIGH)})` }} />
              </div>
              <span className="num small muted">{n(c.buffered)} waiting, {n(c.received)} read</span>
            </div>
          ))}
        </div>

        <div className="stagebar">
          <div><b>{n(s.sent)}</b>frames broadcast</div>
          <div data-busy={s.stalled > 0}><b>{n(s.stalled)}</b>ticks the broadcast was stuck</div>
          <div data-busy={fastBehind > 0}><b>{n(fastBehind)}</b>frames healthy clients are behind</div>
          <div data-busy={slow.buffered > HIGH}><b>{n(slow.buffered)}</b>frames held in memory for client 6</div>
        </div>
        <p className="well" aria-live="polite">
          {policy === 'drop' && (slow.dropped
            ? 'Client 6 passed the limit and was disconnected. The other seven never noticed. It can reconnect and fetch a fresh snapshot of the book.'
            : 'While client 6 keeps its buffer under the limit, it stays connected. Slow it down and watch the buffer.')}
          {policy === 'wait' && (s.stalled > 0
            ? 'The broadcast is waiting for client 6, so nobody gets new frames. One bad connection has made the market data late for everyone, and the backlog grows behind it.'
            : 'The gateway refuses to send the next frame until every socket has room. Fine until one client slows down.')}
          {policy === 'grow' && (slow.buffered > HIGH
            ? `Nobody is delayed, but the server is now holding ${n(slow.buffered)} frames for one client, and that number only goes up. With thousands of clients this ends with the gateway out of memory.`
            : 'Every client gets an unlimited queue. Fine until one client slows down.')}
        </p>
      </section>

      <div className="prose">
        <p>
          Vortex gives each socket a bounded outbound buffer (Netty's write-buffer high-water mark, 64 KB). When a
          socket is over the mark at broadcast time, the gateway closes it instead of queueing more. A disconnected
          client loses nothing it cannot get back: it reconnects, fetches the current book over REST, and applies diffs
          from there, using the sequence number to skip any that the snapshot already includes.
        </p>
        <p>
          The frame is also encoded to JSON once and the same bytes are written to every socket, so the cost of a
          broadcast does not include serialising 10,000 times.
        </p>
      </div>
      <p className="takeaway">
        Measured: 10,000 real TCP clients received all 600,000 of 600,000 frames at about 100,000 frames per second,
        with a p99 delay of 87 ms. At twice that rate the same laptop saturates. Every frame still arrives, but
        seconds late, and that is listed as a known limit rather than hidden.
      </p>
      <p className="src">
        In the code: <code>MarketDataWebSocketServer.broadcast</code> (the <code>isWritable</code> check) and{' '}
        <code>L2OrderBookView</code>. An earlier version also gave each socket an in-process queue that nothing
        drained, which disconnected every client after 256 messages; that bug is listed on the Decisions page.
      </p>
    </>
  );
}

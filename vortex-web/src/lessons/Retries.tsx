import { useRef, useState } from 'react';
import { Seg, Tag, TraceLog } from '../components/ui';
import { fundedExchange } from '../lib/accounts';
import { n } from '../lib/format';
import { useSim } from '../lib/hooks';
import { AntiReplayWindow, type ReplayVerdict } from '../sim/antiReplay';
import type { LogFault, OrderRequest } from '../sim/exchange';

const WINDOW = 12;

function seededWindow(): AntiReplayWindow {
  const w = new AntiReplayWindow(WINDOW);
  for (const id of [1001, 1002, 1003, 1004, 1005, 1006, 1008, 1009]) w.check(id);
  return w;
}

function BitmapDemo() {
  const { sim: w, touch, reset } = useSim(seededWindow);
  const [last, setLast] = useState<{ id: number; verdict: ReplayVerdict } | null>(null);
  const s = w.state();
  // How far the window moved on the last delivery, so the strip can slide by that many cells.
  // The strip slides in from where it used to be (compositor-only, and the buttons keep focus).
  const strip = useRef<HTMLDivElement>(null);
  const deliver = (id: number) => {
    const before = w.state().top;
    setLast({ id, verdict: w.check(id) });
    const moved = Math.min(6, Math.max(0, w.state().top - before));
    touch();
    const el = strip.current;
    if (moved > 0 && el && !window.matchMedia('(prefers-reduced-motion: reduce)').matches) {
      const cell = el.firstElementChild?.getBoundingClientRect().width ?? 44;
      el.animate([{ transform: `translateX(${moved * (cell + 3)}px)` }, { transform: 'none' }], { duration: 480, easing: 'cubic-bezier(0.16, 1, 0.3, 1)' });
    }
  };
  // three ids below the window, then the window itself, oldest on the left
  const ids = Array.from({ length: WINDOW + 3 }, (_, i) => s.top - WINDOW - 2 + i);
  const text = !last ? 'Select any id to deliver that order again, or use the buttons.'
    : last.verdict === 'ACCEPT' ? `Order ${last.id} has not been seen: accepted and matched. Its bit is now set.`
      : last.verdict === 'DUPLICATE' ? `Order ${last.id} was already seen: this copy is dropped. Nothing else happens.`
        : `Order ${last.id} is below the window, so the engine can no longer tell whether it has seen it. Rejected as stale.`;
  return (
    <section className="panel stack">
      <div className="panel__head">
        <h2 className="h3">The engine's window of recent order ids</h2>
        <span className="small muted num">remembers ids {w.lowest()} to {s.top}</span>
      </div>
      <div className="bitmap" ref={strip} role="group" aria-label="Order ids, oldest on the left. Filled means already seen.">
        {ids.map((id) => {
          const back = s.top - id;
          const inside = back < WINDOW;
          const seen = inside && s.seen[back];
          return (
            <button type="button" key={id} className="bit" data-seen={seen} data-out={!inside}
              data-flash={last?.id === id ? last.verdict : undefined} onClick={() => deliver(id)}>
              <span className="sr-only">Deliver order {String(id).slice(0, -3)}</span>{String(id).slice(-3)}
              <span className="sr-only">. {!inside ? 'Below the window.' : seen ? 'Already seen.' : 'Not seen yet.'}</span>
            </button>
          );
        })}
      </div>
      <div className="row">
        <button type="button" className="btn btn--primary" onClick={() => deliver(s.top + 1)}>Deliver the next new id ({s.top + 1})</button>
        <button type="button" className="btn" onClick={() => deliver(s.top + 3)}>Skip ahead to {s.top + 3}</button>
        <button type="button" className="btn" onClick={() => deliver(s.top)}>Send {s.top} again</button>
        <button type="button" className="btn btn--ghost" onClick={() => { reset(); setLast(null); }}>Reset</button>
      </div>
      <p className="well" role="status">
        {last ? <Tag tone={last.verdict === 'ACCEPT' ? 'ok' : last.verdict === 'DUPLICATE' ? 'warn' : 'bad'}>{last.verdict === 'ACCEPT' ? 'accepted' : last.verdict === 'DUPLICATE' ? 'duplicate dropped' : 'stale'}</Tag> : null}{' '}
        {text}
      </p>
      <div className="legend">
        <span><i style={{ background: 'var(--accent)' }} />seen</span>
        <span><i style={{ border: '1px solid var(--line)' }} />inside the window, not seen yet (it may still arrive late)</span>
        <span><i style={{ border: '1px dashed var(--line)' }} />slid out of the window</span>
      </div>
    </section>
  );
}

const ORDER: OrderRequest = {
  accountId: 1, side: 'BUY', orderType: 'LIMIT', timeInForce: 'GTC', stpMode: 'NONE', price: 100, quantity: 5,
  idempotencyKey: 'key-7f3a',
};

export function Retries() {
  const { sim: ex, touch, reset } = useSim(() => {
    const e = fundedExchange({ replayWindow: 16 });
    e.submit({ accountId: 2, side: 'SELL', orderType: 'LIMIT', timeInForce: 'GTC', stpMode: 'NONE', price: 100, quantity: 5 });
    e.drain();
    return e;
  });
  const [fault, setFault] = useState<LogFault>('timeout-landed');
  const [responses, setResponses] = useState<string[]>([]);
  const [engineHeld, setEngineHeld] = useState(false);

  function send() {
    const first = responses.length === 0;
    ex.logFault = first ? fault : 'none';
    const r = ex.submit(ORDER);
    setResponses((x) => [...x, r.ok
      ? `202 Accepted, orderId ${r.orderId}${r.replayed ? ' (stored answer, nothing re-sent)' : ''}`
      : `503 ${r.error}: safe to retry with the same key`]);
    if (!engineHeld) ex.drain();
    touch();
  }
  const orderId = [...ex.orders.values()].find((o) => o.accountId === 1)?.orderId;
  const copies = orderId == null ? [] : ex.log.map((c, off) => ({ c, off })).filter((x) => x.c.orderId === orderId);
  const ada = ex.risk.balance(1, 'USD');
  const adaVtx = ex.ledger.balance(1, 'VTX');

  return (
    <>
      <div className="prose">
        <p>
          The gateway only answers "accepted" after the order log has confirmed the write. But sometimes the
          confirmation never comes: the request times out. At that moment the gateway <b>cannot know</b> whether the
          order is in the log. Saying "failed" might be a lie, and the order could trade later. Saying "accepted" might
          also be a lie.
        </p>
        <p>
          Vortex does not try to find out. It makes the question irrelevant by making a second send harmless, at two
          layers.
        </p>
        <ol>
          <li>
            <b>The client sends an Idempotency-Key</b> with each order. The gateway, not the client, assigns the order
            id, and remembers which id belongs to which key. A retry with the same key means the same order, never a
            new one.
          </li>
          <li>
            <b>The engine remembers recent order ids</b> in a sliding window. A second copy of a command is dropped,
            even if the first copy has already filled and left the book.
          </li>
        </ol>
      </div>

      <section className="panel stack">
        <h2 className="h3">Ada buys 5 at 100, and the write to the log times out</h2>
        <Seg label="On the first attempt, the write to the log" value={fault} onChange={setFault}
          options={[{ value: 'timeout-landed', label: 'Times out, but did arrive' }, { value: 'timeout-lost', label: 'Times out, never arrived' }, { value: 'none', label: 'Succeeds' }]} />
        <label className="row small">
          <input type="checkbox" checked={engineHeld}
            onChange={(e) => { setEngineHeld(e.target.checked); if (!e.target.checked) { ex.drain(); touch(); } }} />
          Hold the engine back, so both copies wait in the log before it reads either
        </label>
        <div className="row">
          <button type="button" className="btn btn--primary" onClick={send}>
            {responses.length === 0 ? 'Send the order' : 'Retry with the same Idempotency-Key'}
          </button>
          <button type="button" className="btn btn--ghost" onClick={() => { reset(); setResponses([]); }}>Start again</button>
        </div>

        <div className="bench bench--2">
          <div className="stack" style={{ gap: '0.5rem' }}>
            <h3 className="h4">What the client saw</h3>
            {responses.length === 0 ? <p className="muted">Nothing sent yet.</p> : (
              <ol className="prose" style={{ paddingLeft: '1.2rem', margin: 0, gap: '0.3rem' }}>
                {responses.map((r, i) => <li key={i}><code>POST /api/v1/orders</code>, <code>Idempotency-Key: key-7f3a</code><br />{r}</li>)}
              </ol>
            )}
          </div>
          <div className="stack" style={{ gap: '0.5rem' }}>
            <h3 className="h4">What is true</h3>
            <table className="t">
              <tbody>
                <tr><td>Copies of the order in the log</td><td className="r">{n(copies.length)}{copies.length ? ` (offset ${copies.map((x) => x.off).join(' and ')})` : ''}</td></tr>
                <tr><td>Copies the engine matched</td><td className="r">{n(ex.trades.length)}</td></tr>
                <tr><td>Copies the engine dropped</td><td className="r">{n(ex.duplicatesDropped)}</td></tr>
                <tr><td>Ada's USD: available / locked</td><td className="r">{n(ada.available)} / {n(ada.locked)}</td></tr>
                <tr><td>VTX Ada received</td><td className="r">{n(adaVtx.available - 1000)}</td></tr>
              </tbody>
            </table>
            {responses.length > 0 && ex.pending().total === 0 ? (
              <p className="small" aria-live="polite">
                {ex.trades.length === 1
                  ? <Tag tone="ok">bought exactly once</Tag>
                  : ex.trades.length === 0 ? <Tag tone="warn">not in the log yet: retry</Tag> : <Tag tone="bad">bought twice</Tag>}
              </p>
            ) : null}
          </div>
        </div>
        <TraceLog entries={ex.trace.filter((t) => t.orderId === orderId)} height="14rem" />
      </section>

      <div className="prose">
        <p>
          Two details matter. On a timeout the gateway <b>keeps the funds hold</b>, because the order may be in the log
          and about to trade. And the retry does not take a second hold: the risk store accepts a hold for an id it
          already has only if the account, asset and amount are all the same.
        </p>
        <h2 className="h3">How the engine recognises a second copy</h2>
        <p>
          Order ids come from one increasing counter at the gateway, so "have I seen this id?" does not need a set of
          every id ever used. The engine keeps a fixed-size bitmap covering the most recent ids. This is the same
          anti-replay window that IPsec uses for packet sequence numbers. New ids slide the window forward. Ids may
          arrive slightly out of order, which is why it is a window and not just "the highest id so far".
        </p>
      </div>

      <BitmapDemo />

      <p className="takeaway">
        Checking "is this id on the book?" is not enough. If the first copy filled completely, it is no longer on the
        book, and a second copy would look brand new and trade again. The window remembers ids, not orders.
      </p>
      <p className="src">
        In the code: <code>ApiGatewayPipeline</code> and <code>IdempotencyStore</code> at the gateway, the engine's
        anti-replay window in <code>vortex-matching-engine</code>, and <code>reserve_balance.lua</code> for the
        matching hold. The simulator's window is <code>src/sim/antiReplay.ts</code>.
      </p>
    </>
  );
}

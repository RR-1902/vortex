import { useState } from 'react';
import { Balances, FundBar, Tag, TraceLog } from '../components/ui';
import { n } from '../lib/format';
import { useSim } from '../lib/hooks';
import { Exchange } from '../sim/exchange';

function fresh(): Exchange {
  const ex = new Exchange({ firstOrderId: 1 });
  ex.deposit(1, 'USD', 1500);
  ex.deposit(2, 'VTX', 10);
  return ex;
}

const STEPS = [
  { label: 'Ben offers 4 VTX at 100', note: 'Ben is selling, so the gateway locks what he could deliver: 4 VTX. His order rests on the book.' },
  { label: 'Ada bids for 10 VTX at 102', note: 'Before the order is accepted, the gateway locks the most it could cost: 10 × 102 = 1,020 USD. Then the engine matches it: 4 trade against Ben at his price, 100. That spends 400 from the hold. The other 6 rest on the book.' },
  { label: 'Ada tries to spend the locked money again', note: 'She sends a second order: buy 10 at 100, needing 1,000 USD. Only 480 is available, so the risk store refuses it and it never reaches the order log. Locked funds cannot fund a second order.' },
  { label: 'Ada cancels the rest of her first order', note: 'The order is finished, so everything still held for it goes back to available: 612 for the 6 that never traded, plus the 8 she saved by buying 4 at 100 instead of 102.' },
];

export function Holds() {
  const { sim: ex, touch, reset } = useSim(fresh);
  const [step, setStep] = useState(0);
  const [refused, setRefused] = useState<string | null>(null);

  function advance() {
    if (step === 0) ex.submit({ accountId: 2, side: 'SELL', orderType: 'LIMIT', timeInForce: 'GTC', stpMode: 'CANCEL_RESTING', price: 100, quantity: 4 });
    if (step === 1) ex.submit({ accountId: 1, side: 'BUY', orderType: 'LIMIT', timeInForce: 'GTC', stpMode: 'CANCEL_RESTING', price: 102, quantity: 10 });
    if (step === 2) {
      const r = ex.submit({ accountId: 1, side: 'BUY', orderType: 'LIMIT', timeInForce: 'GTC', stpMode: 'CANCEL_RESTING', price: 100, quantity: 10 });
      setRefused(r.ok ? null : r.error);
    }
    if (step === 3) ex.cancel(1, 2);
    ex.drain();
    setStep(step + 1);
    touch();
  }

  const ada = ex.ledger.balance(1, 'USD');
  const spent = 1500 - ada.available - ada.locked;
  const hold = ex.risk.hold(2);
  const adaOrder = ex.orders.get(2);

  return (
    <>
      <div className="prose">
        <p>
          The matching engine is fast because it does not check balances. That is only safe if nobody can send an order
          they cannot pay for. So the gateway asks the risk store to <b>hold</b> the funds first, and only a successful
          hold lets the order through.
        </p>
        <ul>
          <li>A limit buy holds <b>price × quantity</b> of the quote currency (here USD).</li>
          <li>A market buy holds its <b>spending cap</b>.</li>
          <li>A sell holds the <b>quantity</b> of the asset being sold (here VTX).</li>
        </ul>
        <p>
          Each balance is split in two: <b>available</b> (free to use) and <b>locked</b> (promised to an open order).
          A hold moves money from available to locked. A trade spends from locked. When the order is finished, whatever
          is left in its hold moves back.
        </p>
      </div>

      <section className="panel stack">
        <div className="spread">
          <h2 className="h3">{step < STEPS.length ? `Step ${step + 1} of ${STEPS.length}` : 'Done'}</h2>
          <div className="row">
            {step < STEPS.length
              ? <button type="button" className="btn btn--primary" onClick={advance}>{STEPS[step].label}</button>
              : null}
            <button type="button" className="btn" onClick={() => { reset(); setStep(0); setRefused(null); }}>Start again</button>
          </div>
        </div>
        <p aria-live="polite" className="well">
          {step === 0 ? 'Ada has 1,500 USD. Ben has 10 VTX. Nothing is locked.' : STEPS[step - 1].note}
          {step === 3 && refused ? <> The gateway answered <code>422 {refused}</code>.</> : null}
        </p>

        <div className="stack" style={{ gap: '0.45rem' }}>
          <div className="spread"><h3 className="h4">Ada's 1,500 USD</h3>
            <span className="num small">{n(ada.available)} available, <span className="hold">{n(ada.locked)} locked</span>, {n(spent)} spent</span>
          </div>
          <FundBar available={ada.available} locked={ada.locked} spent={spent} label="Ada's USD" />
          <div className="legend">
            <span><i style={{ background: 'var(--bid)' }} />available</span>
            <span><i style={{ background: 'var(--hold)' }} />locked for an open order</span>
            <span><i style={{ background: 'var(--ink-2)', opacity: 0.45 }} />paid to the seller</span>
          </div>
        </div>

        {adaOrder ? (
          <div className="row">
            <b>Ada's order #2</b>
            <Tag tone={adaOrder.status === 'CANCELLED' ? 'warn' : 'info'}>{adaOrder.status.replace('_', ' ')}</Tag>
            <span className="num">reserved 1,020, spent {n(adaOrder.filledQty * 100)}, still held {n(hold?.amount ?? 0)}</span>
            {hold && adaOrder.filledQty > 0
              ? <span className="small muted num">(= {n(adaOrder.remainingQty)} × 102 for the rest + {n(adaOrder.filledQty * 2)} price improvement)</span> : null}
          </div>
        ) : null}
      </section>

      <div className="bench">
        <section className="panel">
          <h2 className="h3">Two books that must agree</h2>
          <Balances ex={ex} accounts={[1, 2]} />
        </section>
        <section className="panel">
          <h2 className="h3">What each part did</h2>
          <TraceLog entries={ex.trace} height="15rem" />
        </section>
      </div>

      <div className="prose">
        <p>
          There are two copies of every balance on purpose. The <b>risk store</b> (Redis) is the fast one the gateway
          asks on every order. The <b>ledger</b> (PostgreSQL) is the permanent record. The gateway writes the hold to
          the risk store; the ledger learns of it a moment later from the engine's event stream. Both then apply the
          same trades and the same releases, so they end up equal to the unit.
        </p>
      </div>
      <p className="takeaway">
        One of the bugs Vortex's tests found was here: holds never shrank when a trade happened, so cancelling a
        partly filled order gave back the full amount and the money could be spent twice. Now a trade spends the hold
        and a finished order releases only what is left.
      </p>
      <p className="src">
        In the code: <code>PreTradeRiskService.evaluateAndReserve</code> computes the amount, <code>reserve_balance.lua</code>{' '}
        moves it atomically, <code>apply_trade.lua</code> spends it, and <code>HoldReleaseRule</code> is the single
        rule for which order events end a hold.
      </p>
    </>
  );
}

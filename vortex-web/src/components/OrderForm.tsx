import { useState, type FormEvent, type ReactNode } from 'react';
import type { OrderType, Side, StpMode, TimeInForce } from '../sim/types';
import { Seg } from './ui';

export interface OrderDraft {
  side: Side; orderType: OrderType; timeInForce: TimeInForce; stpMode: StpMode;
  /** Raw text. LIMIT: price. MARKET BUY: spending cap. MARKET SELL: unused. */
  price: string; quantity: string;
}

const STP_LABEL: Record<StpMode, string> = {
  CANCEL_RESTING: 'Cancel my resting order', CANCEL_INCOMING: 'Cancel this new order', CANCEL_BOTH: 'Cancel both', NONE: 'Allow it',
};

/** Order entry shared by the playground (whole numbers) and the live page (decimals). */
export function OrderForm(props: {
  quote: string; base: string; initial?: Partial<OrderDraft>; busy?: boolean; disabled?: boolean;
  onSubmit: (d: OrderDraft) => void; children?: ReactNode;
}) {
  const [d, setD] = useState<OrderDraft>({
    side: 'BUY', orderType: 'LIMIT', timeInForce: 'GTC', stpMode: 'CANCEL_RESTING', price: '', quantity: '', ...props.initial,
  });
  const set = <K extends keyof OrderDraft>(k: K, v: OrderDraft[K]) => setD((x) => {
    const next = { ...x, [k]: v };
    // A market order cannot rest, so GTC is not a choice for it.
    if (k === 'orderType' && v === 'MARKET' && next.timeInForce === 'GTC') next.timeInForce = 'IOC';
    return next;
  });
  const market = d.orderType === 'MARKET';
  const needsPrice = !market || d.side === 'BUY';
  const submit = (e: FormEvent) => { e.preventDefault(); props.onSubmit(d); };

  return (
    <form className="stack" onSubmit={submit} style={{ gap: '0.7rem' }}>
      {props.children}
      <Seg label="Side" value={d.side} onChange={(v) => set('side', v)} side options={[{ value: 'BUY', label: 'Buy' }, { value: 'SELL', label: 'Sell' }]} />
      <Seg label="Type" value={d.orderType} onChange={(v) => set('orderType', v)} options={[{ value: 'LIMIT', label: 'Limit' }, { value: 'MARKET', label: 'Market' }]} />
      <div className="form-grid">
        {needsPrice ? (
          <label className="field">
            <span>{market ? `Spend at most (${props.quote})` : `Limit price (${props.quote})`}</span>
            <input inputMode="decimal" autoComplete="off" value={d.price} onChange={(e) => set('price', e.target.value)} required />
          </label>
        ) : null}
        <label className={`field${needsPrice ? '' : ' wide'}`}>
          <span>Quantity ({props.base})</span>
          <input inputMode="decimal" autoComplete="off" value={d.quantity} onChange={(e) => set('quantity', e.target.value)} required />
        </label>
      </div>
      <Seg label="If it cannot all trade now" value={d.timeInForce} onChange={(v) => set('timeInForce', v)}
        options={market
          ? [{ value: 'IOC', label: 'Cancel the rest' }, { value: 'FOK', label: 'All or nothing' }]
          : [{ value: 'GTC', label: 'Rest on the book' }, { value: 'IOC', label: 'Cancel the rest' }, { value: 'FOK', label: 'All or nothing' }]} />
      <label className="field">
        <span>If it meets my own order</span>
        <select value={d.stpMode} onChange={(e) => set('stpMode', e.target.value as StpMode)}>
          {(Object.keys(STP_LABEL) as StpMode[]).map((m) => <option key={m} value={m}>{STP_LABEL[m]}</option>)}
        </select>
      </label>
      <button type="submit" className={`btn ${d.side === 'BUY' ? 'btn--buy' : 'btn--sell'}`} disabled={props.busy || props.disabled}>
        {props.busy ? 'Sending…' : `${d.side === 'BUY' ? 'Buy' : 'Sell'} ${props.base}`}
      </button>
    </form>
  );
}

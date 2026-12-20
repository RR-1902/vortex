import { useEffect, useId, useRef, type ReactNode } from 'react';
import { accountName, ACCOUNTS } from '../lib/accounts';
import { n } from '../lib/format';
import type { Exchange, TraceEntry } from '../sim/exchange';
import type { LevelView, Side } from '../sim/types';

export function Seg<T extends string>(props: {
  label: string; value: T; options: readonly (T | { value: T; label: string })[]; onChange: (v: T) => void;
  side?: boolean; hideLabel?: boolean;
}) {
  const name = useId();
  return (
    <fieldset className="field">
      <legend className={props.hideLabel ? 'sr-only' : 'lbl'}>{props.label}</legend>
      <div className={`seg${props.side ? ' seg--side' : ''}`}>
        {props.options.map((o) => {
          const value = typeof o === 'string' ? o : o.value;
          const label = typeof o === 'string' ? o : o.label;
          return (
            <label key={value}>
              <input type="radio" name={name} checked={props.value === value} onChange={() => props.onChange(value)} />
              <span data-v={value}>{label}</span>
            </label>
          );
        })}
      </div>
    </fieldset>
  );
}

export function Tag({ tone, children }: { tone?: 'ok' | 'bad' | 'warn' | 'info'; children: ReactNode }) {
  return <span className={`tag${tone ? ` tag--${tone}` : ''}`}>{children}</span>;
}

export interface TicketData { orderId: number; accountId: number; qty: number; side?: Side | null; price?: number }

/** An order drawn as a ticket: owner on the stub, id and size on the body. */
export function Ticket(props: { o: TicketData; state?: 'hit' | 'new' | 'gone'; onClick?: () => void; title?: string }) {
  const { o } = props;
  const body = (
    <>
      <span className="ticket__stub">{accountName(o.accountId)}</span>
      <span className="ticket__body">
        <b>{n(o.qty)}{o.price != null ? <> @ {n(o.price)}</> : null}</b>
        <span>#{o.orderId}{o.side ? ` ${o.side === 'BUY' ? 'buy' : 'sell'}` : ''}</span>
      </span>
    </>
  );
  const label = `Order ${o.orderId} from ${accountName(o.accountId)}, quantity ${o.qty}`;
  return props.onClick ? (
    <button type="button" className="ticket" data-acct={o.accountId} data-state={props.state} onClick={props.onClick}
      title={props.title} aria-label={`${label}. ${props.title ?? ''}`}>{body}</button>
  ) : (
    <span className="ticket" data-acct={o.accountId} data-state={props.state} title={props.title} aria-label={label}>{body}</span>
  );
}

/** The book with every resting order visible in its FIFO queue. Oldest order is on the left. */
export function BookQueues(props: {
  asks: LevelView[]; bids: LevelView[]; hit?: ReadonlySet<number>; fresh?: ReadonlySet<number>;
  onOrderClick?: (orderId: number, accountId: number) => void; orderTitle?: string; maxLevels?: number;
}) {
  const max = props.maxLevels ?? 6;
  const asks = props.asks.slice(0, max).reverse();
  const bids = props.bids.slice(0, max);
  const row = (l: LevelView, side: Side) => (
    <div className="book__row" data-side={side} key={`${side}${l.price}`}>
      <span className={`book__price ${side === 'BUY' ? 'buy' : 'sell'}`}>{n(l.price)}</span>
      <span className="book__qty">{n(l.totalQty)}</span>
      <div className="book__queue" role="list" aria-label={`Queue at ${l.price}, oldest first`}>
        {l.orders.map((o) => (
          <span role="listitem" key={o.orderId} style={{ display: 'contents' }}>
            <Ticket
              o={{ orderId: o.orderId, accountId: o.accountId, qty: o.remainingQty }}
              state={props.hit?.has(o.orderId) ? 'hit' : props.fresh?.has(o.orderId) ? 'new' : undefined}
              onClick={props.onOrderClick ? () => props.onOrderClick!(o.orderId, o.accountId) : undefined}
              title={props.orderTitle}
            />
          </span>
        ))}
      </div>
    </div>
  );
  const bestBid = props.bids[0]?.price;
  const bestAsk = props.asks[0]?.price;
  return (
    <div className="book">
      <div className="book__head"><span>Price</span><span>Total</span><span>Queue, oldest first</span></div>
      {asks.length === 0 ? <div className="book__empty">No sell orders resting</div> : asks.map((l) => row(l, 'SELL'))}
      <div className="book__gap num">
        {bestBid != null && bestAsk != null ? `spread ${n(bestAsk - bestBid)}` : 'one side is empty'}
        <span className="sr-only">. Sell orders above, buy orders below.</span>
      </div>
      {bids.length === 0 ? <div className="book__empty">No buy orders resting</div> : bids.map((l) => row(l, 'BUY'))}
    </div>
  );
}

/** Aggregated depth: price and total size per level, with cumulative-free honest bars (size vs the largest level). */
export function DepthLadder(props: {
  bids: ReadonlyArray<readonly [number, number]>; asks: ReadonlyArray<readonly [number, number]>;
  fmtPrice?: (v: number) => string; fmtQty?: (v: number) => string; depth?: number; midLabel?: string;
}) {
  const depth = props.depth ?? 10;
  const fp = props.fmtPrice ?? n;
  const fq = props.fmtQty ?? n;
  const asks = props.asks.slice(0, depth);
  const bids = props.bids.slice(0, depth);
  const max = Math.max(1, ...asks.map((r) => r[1]), ...bids.map((r) => r[1]));
  const row = (r: readonly [number, number], side: Side) => (
    <div className="ladder__row" data-side={side} key={`${side}${r[0]}`}>
      <i className="ladder__bar" style={{ width: `${(r[1] / max) * 100}%` }} aria-hidden="true" />
      <span>{fp(r[0])}</span><span>{fq(r[1])}</span>
    </div>
  );
  const spread = asks[0] && bids[0] ? asks[0][0] - bids[0][0] : null;
  return (
    <div className="ladder" role="table" aria-label="Order book depth">
      <div className="ladder__head"><span>Price</span><span>Size</span></div>
      {asks.length === 0 ? <div className="book__empty">No asks</div> : [...asks].reverse().map((r) => row(r, 'SELL'))}
      <div className="ladder__mid"><span>{props.midLabel ?? 'Spread'}</span><span>{spread != null ? fp(spread) : '–'}</span></div>
      {bids.length === 0 ? <div className="book__empty">No bids</div> : bids.map((r) => row(r, 'BUY'))}
    </div>
  );
}

export function Tape(props: {
  trades: ReadonlyArray<{ id: number | string; price: number; qty: number; aggressor: Side }>;
  fmtPrice?: (v: number) => string; fmtQty?: (v: number) => string; limit?: number;
}) {
  const fp = props.fmtPrice ?? n;
  const fq = props.fmtQty ?? n;
  const rows = props.trades.slice(-(props.limit ?? 40)).reverse();
  if (rows.length === 0) return <div className="book__empty">No trades yet</div>;
  return (
    <div className="tape" aria-label="Recent trades, newest first">
      {rows.map((t) => (
        <div className="tape__row" key={t.id}>
          <span className={t.aggressor === 'BUY' ? 'buy' : 'sell'}>{fp(t.price)}</span>
          <span>{fq(t.qty)}</span>
          <span>{t.aggressor === 'BUY' ? 'buy' : 'sell'}</span>
        </div>
      ))}
    </div>
  );
}

const STAGE_LABEL: Record<TraceEntry['stage'], string> = {
  gateway: 'Gateway', risk: 'Risk hold', log: 'Order log', engine: 'Engine', trade: 'Trade',
  ledger: 'Ledger', risksync: 'Risk sync', marketdata: 'Market data',
};

export function TraceLog(props: { entries: readonly TraceEntry[]; orderId?: number | null; limit?: number; newestFirst?: boolean; height?: string }) {
  const box = useRef<HTMLDivElement>(null);
  let rows = props.orderId != null ? props.entries.filter((e) => e.orderId === props.orderId) : [...props.entries];
  rows = rows.slice(-(props.limit ?? 120));
  if (props.newestFirst) rows.reverse();
  const last = rows.length ? rows[rows.length - 1].n : -1;
  useEffect(() => {
    if (!props.newestFirst && box.current) box.current.scrollTop = box.current.scrollHeight;
  }, [last, props.newestFirst]);
  if (rows.length === 0) return <div className="book__empty">Nothing has happened yet</div>;
  return (
    <div className="trace" ref={box} style={props.height ? { maxHeight: props.height } : undefined} tabIndex={0} role="log" aria-label="Pipeline events">
      {rows.map((e) => (
        <div className="trace__row" data-tone={e.tone} key={e.n}>
          <span className="trace__stage">{STAGE_LABEL[e.stage]}</span>
          <span>{e.text}</span>
        </div>
      ))}
    </div>
  );
}

/** Risk store and ledger side by side for each account; flags any cell where they differ. */
export function Balances(props: { ex: Exchange; accounts?: readonly number[]; assets?: readonly string[] }) {
  const { ex } = props;
  const accounts = props.accounts ?? ACCOUNTS.map((a) => a.id);
  const assets = props.assets ?? [ex.symbol.quoteAsset, ex.symbol.baseAsset];
  let allEqual = true;
  const rows = accounts.flatMap((id) => assets.map((asset) => {
    const r = ex.risk.balance(id, asset);
    const l = ex.ledger.balance(id, asset);
    const eq = r.available === l.available && r.locked === l.locked;
    if (!eq) allEqual = false;
    return { id, asset, r, l, eq };
  }));
  const settling = ex.pending().total > 0;
  return (
    <div className="stack" style={{ gap: '0.5rem' }}>
      <div className="scroll-x">
        <table className="t">
          <thead>
            <tr><th rowSpan={2}>Account</th><th rowSpan={2}>Asset</th><th colSpan={2} className="r">Risk store</th><th colSpan={2} className="r">Ledger</th><th rowSpan={2}><span className="sr-only">Match</span></th></tr>
            <tr><th className="r">available</th><th className="r">locked</th><th className="r">available</th><th className="r">locked</th></tr>
          </thead>
          <tbody>
            {rows.map((x) => (
              <tr key={`${x.id}${x.asset}`}>
                <td><Owner id={x.id} /></td>
                <td>{x.asset}</td>
                <td className="r">{n(x.r.available)}</td>
                <td className={`r${x.r.locked ? ' hold' : ''}`}>{n(x.r.locked)}</td>
                <td className="r">{n(x.l.available)}</td>
                <td className={`r${x.l.locked ? ' hold' : ''}`}>{n(x.l.locked)}</td>
                <td>{x.eq ? <Tag tone="ok">equal</Tag> : <Tag tone="warn">catching up</Tag>}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <p className="small muted" aria-live="polite">
        {allEqual
          ? 'Risk store and ledger agree for every account.'
          : settling
            ? 'They differ only while events are still in flight; step the pipeline or run it to idle and they meet.'
            : 'They differ with nothing in flight. That would be a bug.'}
      </p>
    </div>
  );
}

export function Owner({ id }: { id: number }) {
  return (
    <span style={{ display: 'inline-flex', alignItems: 'center', gap: '0.4rem' }}>
      <i aria-hidden="true" style={{ width: '0.7rem', height: '0.7rem', borderRadius: 2, background: `var(--acct-${id})`, display: 'inline-block' }} />
      {accountName(id)}
    </span>
  );
}

export function FundBar(props: { available: number; locked: number; spent?: number; label: string }) {
  const total = Math.max(1, props.available + props.locked + (props.spent ?? 0));
  const pct = (v: number) => `${(v / total) * 100}%`;
  return (
    <div className="fundbar" role="img" aria-label={`${props.label}: ${n(props.available)} available, ${n(props.locked)} locked${props.spent ? `, ${n(props.spent)} spent` : ''}`}>
      <i className="avail" style={{ flexBasis: pct(props.available) }} />
      <i className="lock" style={{ flexBasis: pct(props.locked) }} />
      {props.spent ? <i className="spent" style={{ flexBasis: pct(props.spent) }} /> : null}
    </div>
  );
}

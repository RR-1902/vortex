import { useEffect, useId, useRef, type KeyboardEvent, type ReactNode } from 'react';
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
  // The accessible name starts with the visible text (owner, size, id) and then says it in words,
  // so voice control ("click Ada 5") and screen readers both work.
  const more = <span className="sr-only">: order {o.orderId} from {accountName(o.accountId)}, quantity {o.qty}. {props.title ?? ''}</span>;
  return props.onClick ? (
    <button type="button" className="ticket" data-acct={o.accountId} data-state={props.state} onClick={props.onClick}
      title={props.title}>{body}{more}</button>
  ) : (
    <span className="ticket" data-acct={o.accountId} data-state={props.state} title={props.title}>{body}{more}</span>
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
  const bestBid = props.bids[0]?.price;
  const bestAsk = props.asks[0]?.price;
  const row = (l: LevelView, side: Side) => (
    <div className="book__row" data-side={side} data-best={l.price === (side === 'BUY' ? bestBid : bestAsk) || undefined} key={`${side}${l.price}`}>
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

/**
 * Aggregated depth: price and total size per level. Bars are sized against the largest level shown (not
 * cumulative) and scale with a transform, so a changing book never triggers layout. A level whose size
 * changed gets a short flash: the flash element is keyed by the size, so React mounts a fresh one and the
 * CSS animation restarts without any per-frame work.
 */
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
  const prev = useRef<Map<string, number> | null>(null);
  const before = prev.current;
  useEffect(() => {
    const m = new Map<string, number>();
    for (const r of asks) m.set(`S${r[0]}`, r[1]);
    for (const r of bids) m.set(`B${r[0]}`, r[1]);
    prev.current = m;
  });
  const changed = (side: Side, r: readonly [number, number]) => before != null && before.get(`${side === 'BUY' ? 'B' : 'S'}${r[0]}`) !== r[1];
  const row = (r: readonly [number, number], side: Side) => (
    <div className="ladder__row" role="row" data-side={side} key={`${side}${r[0]}`}>
      <i className="ladder__bar" style={{ transform: `scaleX(${r[1] / max})` }} aria-hidden="true" />
      {changed(side, r) ? <i className="ladder__flash" key={r[1]} aria-hidden="true" /> : null}
      <span role="cell"><span className="sr-only">{side === 'BUY' ? 'bid ' : 'ask '}</span>{fp(r[0])}</span><span role="cell">{fq(r[1])}</span>
    </div>
  );
  const spread = asks[0] && bids[0] ? asks[0][0] - bids[0][0] : null;
  return (
    <div className="ladder" role="table" aria-label="Order book depth: asks from highest to lowest, then bids from highest to lowest">
      <div role="rowgroup">
        <div className="ladder__head" role="row"><span role="columnheader">Price</span><span role="columnheader">Size</span></div>
      </div>
      <div role="rowgroup">
        {asks.length === 0 ? <div className="book__empty" role="row"><span role="cell">No asks</span></div> : [...asks].reverse().map((r) => row(r, 'SELL'))}
        <div className="ladder__mid" role="row"><span role="cell">{props.midLabel ?? 'Spread'}</span><span role="cell">{spread != null ? fp(spread) : '–'}</span></div>
        {bids.length === 0 ? <div className="book__empty" role="row"><span role="cell">No bids</span></div> : bids.map((r) => row(r, 'BUY'))}
      </div>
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
  // Rows that were not there on the previous render are new trades and get the arrival flash.
  const known = useRef<Set<number | string> | null>(null);
  const before = known.current;
  useEffect(() => { known.current = new Set(rows.map((t) => t.id)); });
  if (rows.length === 0) return <div className="book__empty">No trades yet</div>;
  return (
    <div className="tape" role="table" aria-label="Recent trades, newest first" tabIndex={0}>
      <div role="rowgroup" className="sr-only">
        <div role="row"><span role="columnheader">Price</span><span role="columnheader">Quantity</span><span role="columnheader">Aggressor</span></div>
      </div>
      <div role="rowgroup" style={{ display: 'contents' }}>
        {rows.map((t) => (
          <div className="tape__row" role="row" key={t.id} data-fresh={before != null && !before.has(t.id) ? t.aggressor : undefined}>
            <span role="cell" className={t.aggressor === 'BUY' ? 'buy' : 'sell'}>{fp(t.price)}</span>
            <span role="cell">{fq(t.qty)}</span>
            <span role="cell">{t.aggressor === 'BUY' ? 'buy' : 'sell'}</span>
          </div>
        ))}
      </div>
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
      <div className="scroll-x" tabIndex={0} role="region" aria-label="Balances in the risk store and the ledger">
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
  const spent = props.spent ?? 0;
  const total = Math.max(1, props.available + props.locked + spent);
  // Each segment fills the track and is placed with a transform, so changing funds animate on the compositor.
  const seg = (cls: string, from: number, size: number) => (
    <i className={cls} style={{ transform: `translateX(${(from / total) * 100}%) scaleX(${size / total})` }} />
  );
  return (
    <div className="fundbar" role="img" aria-label={`${props.label}: ${n(props.available)} available, ${n(props.locked)} locked${spent ? `, ${n(spent)} spent` : ''}`}>
      {seg('avail', 0, props.available)}
      {seg('lock', props.available, props.locked)}
      {spent ? seg('spent', props.available + props.locked, spent) : null}
    </div>
  );
}

/**
 * Tabs, following the ARIA tabs pattern: one tab stop, arrow keys move between tabs and select,
 * Home and End jump to the ends. The caller renders the panel with `tabPanelProps`.
 */
export function Tabs<T extends string>(props: {
  label: string; value: T; onChange: (v: T) => void; id: string;
  tabs: ReadonlyArray<{ value: T; label: string }>;
}) {
  const refs = useRef<Array<HTMLButtonElement | null>>([]);
  const onKey = (e: KeyboardEvent<HTMLDivElement>) => {
    const i = props.tabs.findIndex((t) => t.value === props.value);
    const last = props.tabs.length - 1;
    const to = e.key === 'ArrowRight' ? (i === last ? 0 : i + 1) : e.key === 'ArrowLeft' ? (i === 0 ? last : i - 1)
      : e.key === 'Home' ? 0 : e.key === 'End' ? last : -1;
    if (to < 0) return;
    e.preventDefault();
    props.onChange(props.tabs[to].value);
    refs.current[to]?.focus();
  };
  return (
    <div className="tabs" role="tablist" aria-label={props.label} onKeyDown={onKey}>
      {props.tabs.map((t, i) => (
        <button key={t.value} type="button" role="tab" id={`${props.id}-tab-${t.value}`} ref={(el) => { refs.current[i] = el; }}
          aria-selected={t.value === props.value} aria-controls={`${props.id}-panel`} tabIndex={t.value === props.value ? 0 : -1}
          onClick={() => props.onChange(t.value)}>{t.label}</button>
      ))}
    </div>
  );
}
export const tabPanelProps = (id: string, value: string) =>
  ({ role: 'tabpanel', id: `${id}-panel`, 'aria-labelledby': `${id}-tab-${value}`, tabIndex: 0 }) as const;

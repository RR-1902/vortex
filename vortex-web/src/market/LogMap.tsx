import { useEffect, useRef } from 'react';
import { n } from '../lib/format';
import type { MarketSession } from './session';

const LEFT = 54, RIGHT = 10, TOP = 10, BOTTOM = 28, PRICE_ROOM = 14;
export const WINDOW = 480;
export const price = (cents: number): string => (cents / 100).toFixed(2);

interface Props {
  session: MarketSession;
  /** The record the reader is looking at. */
  cursor: number;
  onPick: (record: number) => void;
  /** Redraws when either changes. */
  version: number;
  theme: string;
}

/** Quantity waiting at each price (up) after each record of the order log (across). */
export function LogMap({ session: s, cursor, onPick, version, theme }: Props) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const first = Math.max(0, s.length - WINDOW);
  const pick = (e: React.PointerEvent<HTMLCanvasElement>) => {
    const w = e.currentTarget.clientWidth - LEFT - RIGHT;
    onPick(first + Math.floor(((e.nativeEvent.offsetX - LEFT) / w) * WINDOW));
  };

  useEffect(() => {
    const el = canvas.current;
    if (!el) return;
    const draw = () => paint(el, s, cursor, first);
    draw();
    const ro = new ResizeObserver(draw);
    ro.observe(el);
    void document.fonts?.ready.then(draw);
    return () => ro.disconnect();
  }, [s, cursor, first, version, theme]);

  const c = s.lastCrash;
  return (
    <canvas ref={canvas} className="map__canvas" role="img"
      onPointerDown={pick} onPointerMove={(e) => { if (e.buttons) pick(e); }}
      aria-label={`Quantity waiting at each price over the last ${n(Math.min(WINDOW, s.length))} records of the order log.`
        + (c ? ` The engine was killed at record ${c.killedAt}${c.restartedAt == null ? ' and is still down.' : ` and came back at ${c.restartedAt}.`}` : '')} />
  );
}

function paint(el: HTMLCanvasElement, s: MarketSession, cursor: number, first: number): void {
  const g = el.getContext('2d');
  const W = el.clientWidth, H = el.clientHeight;
  if (!g || W === 0) return;
  const dpr = Math.min(window.devicePixelRatio || 1, 2);
  el.width = W * dpr; el.height = H * dpr;
  g.scale(dpr, dpr);
  const css = getComputedStyle(el);
  const color = (name: string) => css.getPropertyValue(name).trim();
  const ink = color('--ink'), ink2 = color('--ink-2'), line = color('--line'), surface = color('--surface');
  g.font = `12px ${css.fontFamily}`;

  // The price range follows the best prices in view.
  let lo = Infinity, hi = -Infinity;
  for (let i = first; i < s.length; i++) {
    const b = s.books[i];
    if (b?.bids[0]) { lo = Math.min(lo, b.bids[0][0]); hi = Math.max(hi, b.bids[0][0]); }
    if (b?.asks[0]) { lo = Math.min(lo, b.asks[0][0]); hi = Math.max(hi, b.asks[0][0]); }
  }
  if (lo > hi) return;
  lo -= PRICE_ROOM; hi += PRICE_ROOM;
  const x = (record: number) => LEFT + ((record - first) / WINDOW) * (W - LEFT - RIGHT);
  const y = (p: number) => TOP + ((hi - p) / (hi - lo)) * (H - TOP - BOTTOM);
  const rowH = (H - TOP - BOTTOM) / (hi - lo);
  const floor = H - BOTTOM;
  const seen = Math.min(cursor, s.length - 1);

  // rulers
  g.lineWidth = 0.6;
  g.textAlign = 'right';
  for (let p = Math.ceil(lo / 8) * 8; p < hi; p += 8) {
    if (y(p) < TOP + 6 || y(p) > floor - 4) continue;
    g.strokeStyle = line;
    g.beginPath(); g.moveTo(LEFT, y(p)); g.lineTo(W - RIGHT, y(p)); g.stroke();
    g.fillStyle = ink2;
    g.fillText(price(p), LEFT - 8, y(p) + 4);
  }
  g.textAlign = 'center';
  const every = W < 560 ? 120 : 60;
  for (let r = Math.ceil(first / every) * every; r <= first + WINDOW; r += every) {
    if (x(r) < W - RIGHT - 12) g.fillText(String(r), x(r), H - 9);
  }

  // the book after every record
  for (let i = first; i <= seen; i++) {
    const b = s.books[i];
    if (!b) continue;
    const x0 = Math.round(x(i) * dpr) / dpr, x1 = Math.round(x(i + 1) * dpr) / dpr;
    for (const [levels, c] of [[b.bids, color('--bid')], [b.asks, color('--ask')]] as const) {
      g.fillStyle = c;
      for (const [p, q] of levels) {
        if (p <= lo || p >= hi) continue;
        g.globalAlpha = Math.min(0.95, 0.12 + q / 125);
        g.fillRect(x0, y(p) - rowH / 2 + 0.5, x1 - x0, Math.max(1, rowH - 1));
      }
    }
  }
  g.globalAlpha = 1;

  // snapshots of the book
  g.strokeStyle = color('--struct');
  g.lineWidth = 1;
  g.setLineDash([3, 4]);
  for (let r = Math.ceil((first + 1) / s.snapshotEvery) * s.snapshotEvery; r <= seen; r += s.snapshotEvery) {
    if (!s.books[r - 1]) continue;
    g.beginPath(); g.moveTo(x(r), TOP); g.lineTo(x(r), floor); g.stroke();
  }
  g.setLineDash([]);

  // where no engine was running
  for (const c of s.crashes) {
    if (seen < c.killedAt) continue;
    const x0 = Math.max(LEFT, x(c.killedAt)), x1 = x(Math.min(seen + 1, c.restartedAt ?? Infinity));
    if (x1 <= LEFT) continue;
    g.save();
    g.beginPath(); g.rect(x0, TOP, x1 - x0, floor - TOP); g.clip();
    g.fillStyle = surface; g.fillRect(x0, TOP, x1 - x0, floor);
    g.strokeStyle = ink; g.lineWidth = 0.8;
    for (let k = -H; k < x1 - x0 + H; k += 7) { g.beginPath(); g.moveTo(x0 + k, H); g.lineTo(x0 + k + H, 0); g.stroke(); }
    g.restore();
    g.strokeStyle = ink; g.lineWidth = 1.5;
    g.beginPath(); g.moveTo(x0, TOP); g.lineTo(x0, floor); g.stroke();
  }

  // trades. While the engine is down, nobody has matched what arrived since the kill.
  const yours = new Set(s.yourOrders);
  const blind = s.crashes.find((c) => seen >= c.killedAt && seen < (c.restartedAt ?? Infinity));
  for (const t of s.ex.trades) {
    if (t.sequence < first || t.sequence > seen || (blind && t.sequence >= blind.killedAt)) continue;
    g.beginPath();
    g.arc(x(t.sequence + 0.5), y(t.price), 1.4 + Math.sqrt(t.quantity) * 1.15, 0, 7);
    g.fillStyle = yours.has(t.buyOrderId) || yours.has(t.sellOrderId) ? ink : surface;
    g.fill();
    g.strokeStyle = ink; g.lineWidth = 1.1; g.stroke();
  }

  // your orders, for as long as they wait
  g.strokeStyle = ink;
  g.lineWidth = 2.5;
  for (const id of s.yourOrders) {
    const span = waited(s, id);
    if (!span || span[0] > seen || span[1] < first) continue;
    const p = s.ex.orders.get(id)!.price;
    if (p <= lo || p >= hi) continue;
    g.beginPath(); g.moveTo(Math.max(LEFT, x(span[0])), y(p)); g.lineTo(x(Math.min(seen + 1, span[1] + 0.5)), y(p)); g.stroke();
  }

  // the record being read
  g.lineWidth = 1;
  g.beginPath(); g.moveTo(x(seen + 1), 0); g.lineTo(x(seen + 1), floor); g.stroke();
}

/** First and last record between which an order was open. */
export function waited(s: MarketSession, orderId: number): [number, number] | null {
  const o = s.ex.orders.get(orderId);
  if (o?.offset == null) return null;
  if (o.status === 'ACCEPTED' || o.status === 'PARTIALLY_FILLED' || o.status === 'PENDING') return [o.offset, Infinity];
  let end = o.offset;
  for (const t of s.ex.trades) if (t.buyOrderId === orderId || t.sellOrderId === orderId) end = Math.max(end, t.sequence);
  s.ex.log.forEach((c, i) => { if (c.commandType === 'CANCEL_ORDER' && c.orderId === orderId) end = Math.max(end, i); });
  return [o.offset, end];
}

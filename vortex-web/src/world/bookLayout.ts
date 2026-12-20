// Where every resting order sits in the 3D order book. Pure geometry, no three.js.
//
// The spread is the gap along the X axis at z = 0. Asks step away to +z, bids to -z; each price level is
// one lane, one terrace higher than the level before it. Inside a lane the queue runs along +x:
// the oldest order is at the front (smallest x), which is where an incoming order starts to match.

import type { LevelView, Side } from '../sim/types';

export interface BlockSpec {
  orderId: number;
  accountId: number;
  side: Side;
  /** Level index, 0 = best price. */
  level: number;
  /** Position in the FIFO queue, 0 = oldest. */
  place: number;
  price: number;
  qty: number;
  /** Centre of the block. */
  x: number; y: number; z: number;
  /** Length along x; proportional to the remaining quantity. */
  len: number;
}

export interface LaneSpec { side: Side; level: number; price: number; totalQty: number; y: number; z: number }

export interface BookLayoutOptions {
  maxLevels?: number;
  /** x of the front of every queue. */
  front?: number;
  /** Longest a queue may be drawn; orders beyond it are left out and counted in `hidden`. */
  maxRun?: number;
  unitLen?: number;
}

export interface BookLayout { blocks: BlockSpec[]; lanes: LaneSpec[]; hidden: number }

export const LANE_PITCH = 1.2;
export const LANE_RISE = 0.34;
export const SPREAD_HALF = 1.15;
export const BLOCK_HEIGHT = 0.42;
export const BLOCK_DEPTH = 0.86;
const GAP = 0.14;

export const laneZ = (side: Side, level: number): number => (side === 'SELL' ? 1 : -1) * (SPREAD_HALF + level * LANE_PITCH);
export const laneY = (level: number): number => BLOCK_HEIGHT / 2 + 0.1 + level * LANE_RISE;

/** asks: lowest price first. bids: highest price first. */
export function layoutBook(asks: readonly LevelView[], bids: readonly LevelView[], o: BookLayoutOptions = {}): BookLayout {
  const maxLevels = o.maxLevels ?? 6;
  const front = o.front ?? -6;
  const maxRun = o.maxRun ?? 12;
  const unit = o.unitLen ?? 0.17;
  const blocks: BlockSpec[] = [];
  const lanes: LaneSpec[] = [];
  let hidden = 0;
  const side = (levels: readonly LevelView[], s: Side) => {
    levels.slice(0, maxLevels).forEach((l, level) => {
      const y = laneY(level);
      const z = laneZ(s, level);
      lanes.push({ side: s, level, price: l.price, totalQty: l.totalQty, y, z });
      let cursor = front;
      l.orders.forEach((ord, place) => {
        const len = Math.min(4, Math.max(0.36, ord.remainingQty * unit));
        if (cursor + len - front > maxRun) { hidden += 1; return; }
        blocks.push({
          orderId: ord.orderId, accountId: ord.accountId, side: s, level, place, price: l.price, qty: ord.remainingQty,
          x: cursor + len / 2, y, z, len,
        });
        cursor += len + GAP;
      });
    });
  };
  side(asks, 'SELL');
  side(bids, 'BUY');
  return { blocks, lanes, hidden };
}

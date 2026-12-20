import { Link } from 'react-router-dom';

export interface PipelineCounts {
  accepted: number; holds: number; offset: number; resting: number; trades: number;
  settlementEvents: number; ledgerRows: number; diffs: number;
}

interface Node {
  id: string; title: string; sub: string; vsub?: string; store?: boolean; to: string; count?: (c: PipelineCounts) => string;
  h: [number, number, number]; v: [number, number, number];
}

const H = 62;
/** Seconds for one packet to make the whole trip and start again. */
const CYCLE = 4.6;
const NODES: Node[] = [
  { id: 'client', title: 'Client', sub: 'REST or gRPC', to: '/playground', h: [0, 132, 118], v: [70, 0, 200] },
  { id: 'gw', title: 'API gateway', sub: 'auth, order id, retries', to: '/learn/safe-retries', count: (c) => `${c.accepted} accepted`, h: [150, 132, 150], v: [70, 96, 200] },
  { id: 'risk', title: 'Risk hold', sub: 'Redis: lock the funds', to: '/learn/holds', count: (c) => `${c.holds} holds open`, h: [332, 132, 150], v: [70, 192, 200] },
  { id: 'log', title: 'Order log', sub: 'Kafka orders.inbound', store: true, to: '/learn/recovery', count: (c) => `offset ${c.offset}`, h: [514, 132, 150], v: [70, 288, 200] },
  { id: 'me', title: 'Matching engine', sub: 'one thread owns the book', to: '/learn/price-time-priority', count: (c) => `${c.resting} resting, ${c.trades} trades`, h: [696, 132, 170], v: [70, 384, 200] },
  { id: 'se', title: 'Settlement stream', sub: 'holds, trades, order events', vsub: 'holds, trades, events', store: true, to: '/learn/one-stream', count: (c) => `${c.settlementEvents} events`, h: [910, 62, 170], v: [0, 500, 170] },
  { id: 'mdt', title: 'Market-data topics', sub: 'book diffs, trades', store: true, to: '/learn/fan-out', count: (c) => `${c.diffs} messages`, h: [910, 206, 170], v: [180, 500, 164] },
  { id: 'ledger', title: 'Ledger', sub: 'PostgreSQL double entry', vsub: 'PostgreSQL', to: '/learn/double-entry', count: (c) => `${c.ledgerRows} rows`, h: [1124, 14, 156], v: [0, 612, 108] },
  { id: 'rs', title: 'Risk sync', sub: 'spends and frees holds', vsub: 'frees holds', to: '/learn/holds', h: [1124, 110, 156], v: [116, 612, 108] },
  { id: 'md', title: 'Market data', sub: 'WebSocket L2 feed', vsub: 'WebSocket', to: '/learn/fan-out', h: [1124, 206, 156], v: [232, 612, 112] },
];

const EDGES: Array<{ from: string; to: string; cls?: string; dur: number; delay: number }> = [
  { from: 'client', to: 'gw', dur: 1.1, delay: 0 },
  { from: 'gw', to: 'risk', dur: 1.1, delay: 0.5 },
  { from: 'risk', to: 'log', dur: 1.1, delay: 1.0 },
  { from: 'log', to: 'me', dur: 1.1, delay: 1.5 },
  { from: 'me', to: 'se', dur: 1.3, delay: 2.0 },
  { from: 'me', to: 'mdt', cls: 'pkt--md', dur: 1.3, delay: 2.1 },
  { from: 'se', to: 'ledger', dur: 1.2, delay: 2.7 },
  { from: 'se', to: 'rs', cls: 'pkt--hold', dur: 1.2, delay: 2.9 },
  { from: 'mdt', to: 'md', cls: 'pkt--md', dur: 1.2, delay: 2.8 },
];

/** The Vortex pipeline. Every box links to the lesson about it. Packets only move when motion is allowed. */
export function Pipeline(props: { vertical: boolean; animate: boolean; counts?: PipelineCounts | null; active?: readonly string[] }) {
  const { vertical } = props;
  const pos = (nd: Node) => (vertical ? nd.v : nd.h);
  const byId = new Map(NODES.map((x) => [x.id, x]));
  const path = (a: Node, b: Node): string => {
    const [ax, ay, aw] = pos(a);
    const [bx, by, bw] = pos(b);
    if (vertical) {
      const x1 = ax + aw / 2, y1 = ay + H, x2 = bx + bw / 2, y2 = by;
      const mid = (y1 + y2) / 2;
      return x1 === x2 ? `M${x1} ${y1}V${y2}` : `M${x1} ${y1}V${mid}H${x2}V${y2}`;
    }
    const x1 = ax + aw, y1 = ay + H / 2, x2 = bx, y2 = by + H / 2;
    const mid = (x1 + x2) / 2;
    return y1 === y2 ? `M${x1} ${y1}H${x2}` : `M${x1} ${y1}H${mid}V${y2}H${x2}`;
  };
  const view = vertical ? '-2 -2 348 682' : '-2 0 1284 282';
  const active = props.active ?? [];
  return (
    <svg className="pipe" viewBox={view} data-focus={active.length > 0 || undefined} role="group" aria-label="The Vortex pipeline: client, gateway, risk hold, order log, matching engine, then the settlement stream to the ledger and risk sync, and market-data topics to the WebSocket feed">
      <defs>
        <marker id="arr" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto">
          <path d="M0 0L8 4L0 8z" fill="var(--line)" />
        </marker>
      </defs>
      {EDGES.map((e) => {
        const d = path(byId.get(e.from)!, byId.get(e.to)!);
        return (
          <g key={e.from + e.to}>
            <path className="edge" d={d} markerEnd="url(#arr)" />
            {props.animate ? (
              <circle r="4.5" opacity="0" className={`pkt ${e.cls ?? ''}`}>
                <animateMotion dur={`${CYCLE}s`} begin={`${e.delay}s`} repeatCount="indefinite" path={d} keyPoints="0;1;1" keyTimes={`0;${e.dur / CYCLE};1`} calcMode="linear" />
                <animate attributeName="opacity" dur={`${CYCLE}s`} begin={`${e.delay}s`} repeatCount="indefinite" values="1;1;0;0" keyTimes={`0;${e.dur / CYCLE};${e.dur / CYCLE + 0.01};1`} />
              </circle>
            ) : null}
          </g>
        );
      })}
      {!vertical ? (
        <g className="pipe-legend">
          <circle className="pkt" cx="6" cy="20" r="4.5" /><text className="n-sub" x="18" y="24">an order and the events it causes</text>
          <circle className="pkt pkt--hold" cx="6" cy="42" r="4.5" /><text className="n-sub" x="18" y="46">hold updates for the risk store</text>
          <circle className="pkt pkt--md" cx="6" cy="64" r="4.5" /><text className="n-sub" x="18" y="68">book changes and trades for the feed</text>
        </g>
      ) : null}
      {NODES.map((nd) => {
        const [x, y, w] = pos(nd);
        return (
          <Link key={nd.id} to={nd.to} className={active.includes(nd.id) ? 'is-active' : undefined}
            aria-label={`${nd.title}: ${nd.sub}. Open the lesson.`}>
            <rect className={`n-box${nd.store ? ' n-box--store' : ''}`} x={x} y={y} width={w} height={H} rx={nd.store ? 3 : 10} />
            <text className="n-title" x={x + 12} y={y + 22}>{nd.title}</text>
            <text className="n-sub" x={x + 12} y={y + 38}>{vertical && nd.vsub ? nd.vsub : nd.sub}</text>
            {nd.count && props.counts ? <text className="n-count" x={x + 12} y={y + 54}>{nd.count(props.counts)}</text> : null}
          </Link>
        );
      })}
    </svg>
  );
}

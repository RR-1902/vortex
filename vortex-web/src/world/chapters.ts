// The scene ledger: one entry per chapter of the order's journey. The DOM story, the camera, the light and
// the fallback diagram all read from this one list. No three.js in here, so the tour can render the
// story before (or without) the 3D chunk.

export type Vec3 = readonly [number, number, number];

export interface ChapterCamera { position: Vec3; target: Vec3; fov: number }

export interface ChapterWorld {
  /** Background and fog colour. */
  bg: number;
  fog: number;
  exposure: number;
  bloom: number;
  /** Multiplied over the frame in the grade pass. */
  tint: Vec3;
  key: number;
}

export interface Chapter {
  id: string;
  /** Name in the chapter rail. */
  nav: string;
  /** The component, and the technology behind it. */
  label?: string;
  title: string;
  body: string[];
  /** Pipeline diagram nodes this chapter is about (the static fallback highlights them). */
  nodes: string[];
  lessons: Array<{ slug: string; text: string }>;
  /** Relative scroll length. */
  weight: number;
  camera: ChapterCamera;
  world: ChapterWorld;
}

// Stations sit on the X axis, in the order an order meets them.
export const X = { client: 0, gateway: 12, risk: 24, log: 38, engine: 60, stream: 78, sinks: 98 } as const;
export const Z = { settlement: -3, marketData: 5.5, ledger: -8, riskSync: 0, feed: 8 } as const;

export const CHAPTERS: Chapter[] = [
  {
    id: 'start', nav: 'Start', title: 'An exchange backend you can take apart',
    body: [
      'Vortex is an event-sourced order matching engine in Java 25. It matches orders by price and time, locks funds before it accepts an order, and settles every trade into a double-entry ledger exactly once.',
      'Scroll to follow one order through all of it. Everything that moves is driven by a simulator running the same rules in this page.',
    ],
    nodes: ['client'], lessons: [], weight: 1,
    camera: { position: [-8.5, 3.3, 9], target: [1.2, 1.5, 0], fov: 40 },
    world: { bg: 0x0a1514, fog: 0.02, exposure: 1.05, bloom: 0.47, tint: [0.94, 0.96, 1.08], key: 1.4 },
  },
  {
    id: 'gateway', nav: 'Gateway', label: 'API gateway',
    title: 'First, the order gets its id',
    body: [
      'The gateway authenticates the request and assigns the order id itself. It remembers which id belongs to which Idempotency-Key, so a retry with the same key is the same order, never a second one.',
    ],
    nodes: ['gw'], lessons: [{ slug: 'safe-retries', text: 'Safe retries' }], weight: 1,
    camera: { position: [3.5, 3.6, 10.5], target: [11.5, 1.5, 0], fov: 38 },
    world: { bg: 0x0b1718, fog: 0.02, exposure: 1.05, bloom: 0.50, tint: [0.98, 0.95, 1.1], key: 1.19 },
  },
  {
    id: 'hold', nav: 'Funds hold', label: 'Risk store · Redis',
    title: 'Its funds are locked before anything else happens',
    body: [
      'An order is only accepted once the money it could spend has been set aside, so the same funds can never back two orders. Each amber slab is one open hold in the risk store.',
      'The hold stays with the order until it trades or is cancelled.',
    ],
    nodes: ['risk'], lessons: [{ slug: 'holds', text: 'Holding funds before accepting an order' }], weight: 1,
    camera: { position: [17.5, 6.2, 12], target: [24.5, 2.2, -1.2], fov: 38 },
    world: { bg: 0x14130d, fog: 0.022, exposure: 1.0, bloom: 0.47, tint: [1.08, 0.99, 0.9], key: 1.02 },
  },
  {
    id: 'log', nav: 'Order log', label: 'Order log · Kafka',
    title: 'Then it is written down, once, in order',
    body: [
      'The gateway answers “accepted” only after the log has confirmed the write. From here on the log is the source of truth: the engine keeps its book in memory and can rebuild the identical book from a snapshot and the log.',
    ],
    nodes: ['log'], lessons: [{ slug: 'recovery', text: 'Event sourcing and crash recovery' }], weight: 1,
    camera: { position: [29, 3.4, 9.5], target: [39.5, 0.9, 0], fov: 36 },
    world: { bg: 0x08161a, fog: 0.024, exposure: 1.0, bloom: 0.44, tint: [0.93, 0.98, 1.1], key: 1.02 },
  },
  {
    id: 'engine', nav: 'Matching', label: 'Matching engine',
    title: 'One thread matches it: best price, then whoever waited longest',
    body: [
      'Every price is its own first-in, first-out queue. An incoming order takes the best price on the other side and starts at the front of that queue. The trade happens at the resting order’s price.',
      'This is a live book. Sells step away on one side of the spread and buys on the other; each block is one resting order, its length is the quantity left, and the oldest is at the front.',
    ],
    nodes: ['me'], lessons: [
      { slug: 'price-time-priority', text: 'Price-time priority' },
      { slug: 'order-types', text: 'Order types and time in force' },
    ], weight: 2,
    camera: { position: [49, 13.5, 18.5], target: [61, 0.4, -0.2], fov: 40 },
    world: { bg: 0x081110, fog: 0.016, exposure: 1.08, bloom: 0.55, tint: [1.0, 1.0, 1.02], key: 1.44 },
  },
  {
    id: 'stream', nav: 'Settlement stream', label: 'Settlement stream',
    title: 'Everything the engine decides leaves in one ordered stream',
    body: [
      'Holds, trades and order events share a single ordered stream, because the ledger must lock funds before it spends them and only one ordered stream can promise that.',
      'Book changes and trades for the public feed leave on separate market-data topics.',
    ],
    nodes: ['se', 'mdt'], lessons: [{ slug: 'one-stream', text: 'Why one ordered settlement stream' }], weight: 1,
    camera: { position: [69, 4.2, 10.5], target: [79.5, 0.9, -1.2], fov: 38 },
    world: { bg: 0x0c1514, fog: 0.022, exposure: 1.02, bloom: 0.50, tint: [1.0, 0.95, 1.08], key: 1.02 },
  },
  {
    id: 'readers', nav: 'Ledger, risk, feed', label: 'Ledger · Risk sync · Market data',
    title: 'Three readers, each one rebuildable from the stream',
    body: [
      'The ledger turns every trade into four double-entry rows in PostgreSQL, applied exactly once even if the message arrives twice. Risk sync spends and frees the hold in Redis. The market-data gateway fans book changes out to WebSocket subscribers.',
    ],
    nodes: ['ledger', 'rs', 'md'], lessons: [
      { slug: 'double-entry', text: 'Double-entry settlement' },
      { slug: 'fan-out', text: 'Fan-out to many subscribers' },
    ], weight: 1.2,
    camera: { position: [86.5, 8, 15.5], target: [97.5, 1.4, 0], fov: 40 },
    world: { bg: 0x08161a, fog: 0.014, exposure: 1.05, bloom: 0.50, tint: [0.95, 1.04, 1.02], key: 1.27 },
  },
  {
    id: 'whole', nav: 'The whole path', title: 'That is the whole path. Now take it apart.',
    body: [
      'Eight short lessons explain each stage with a working model, and the playground gives you the whole exchange to break: pause the pipeline, kill the engine, replay the log.',
    ],
    nodes: [], lessons: [], weight: 1,
    camera: { position: [120, 17, 27], target: [64, 0, -2], fov: 38 },
    world: { bg: 0x0a1514, fog: 0.006, exposure: 1.0, bloom: 0.44, tint: [0.96, 0.97, 1.06], key: 1.53 },
  },
];

/**
 * Where the followed order is, as [chapter progress, x]. It waits at each station's chapter and travels
 * in between; after the engine the same track carries the trade it produced.
 */
export const ORDER_TRACK: ReadonlyArray<readonly [number, number]> = [
  [0, X.client + 2.2], [1, X.gateway], [2, X.risk], [3, X.log + 4], [3.75, X.engine - 7.5], [4.2, X.engine - 6.2],
];

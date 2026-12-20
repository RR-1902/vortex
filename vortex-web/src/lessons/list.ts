// Lesson metadata only (no components), so pages that just link to lessons stay small.

export interface LessonMeta { slug: string; title: string; blurb: string }

export const LESSONS: LessonMeta[] = [
  { slug: 'price-time-priority', title: 'Price-time priority', blurb: 'Who trades first when several orders want the same thing: the best price, then whoever has waited longest.' },
  { slug: 'order-types', title: 'Order types and time in force', blurb: 'Limit and market orders, what happens to the part that cannot fill, and what stops you trading with yourself.' },
  { slug: 'holds', title: 'Holding funds before accepting an order', blurb: 'An order is only accepted once the money it could spend has been set aside, so it can never be spent twice.' },
  { slug: 'double-entry', title: 'Double-entry settlement', blurb: 'Every trade becomes four ledger rows that cancel out, applied exactly once even if the message arrives twice.' },
  { slug: 'recovery', title: 'Event sourcing and crash recovery', blurb: 'The engine keeps its book in memory. Kill it, and it rebuilds the identical book from a snapshot and the log.' },
  { slug: 'safe-retries', title: 'Safe retries', blurb: 'When a network call times out you cannot know whether it worked. The fix is to make sending it again harmless.' },
  { slug: 'one-stream', title: 'Why one ordered settlement stream', blurb: 'The ledger must lock funds before it spends them. Only one ordered stream can promise that.' },
  { slug: 'fan-out', title: 'Fan-out to many subscribers', blurb: 'Sending every book change to thousands of clients, without letting one slow client hold up the rest.' },
];

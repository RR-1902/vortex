# ADR 0010: Distributed Wiring, Settlement Stream Ordering & Hardening

- **Status**: Accepted (extends 0003, 0004, 0005, 0009)
- **Date**: 2026-12-19
- **Deciders**: Rohith Rajan V
- **Modules**: all

## Context

After ADR 0009 the engine ran on Kafka, but nothing wrote orders to `orders.inbound` and nothing consumed the
engine's output: the gateway, ledger, risk store and market data only met inside one process. Several open
items also remained: the MARKET buy cap, deep-book insert cost, and WebSocket scale. Every number below was
measured on the laptop described in ADR 0009, with client and server on the same machine.

## Decisions

### 1. One ordered settlement stream
The ledger must lock an order's funds before it settles that order's trades, and release the remainder only
after the last trade. Kafka orders records only within one partition of one topic.

- *Ledger consumes `orders.events` and `trades.executed` separately* — **Rejected**: no ordering across topics;
  a trade can arrive before the hold it spends.
- *Ledger consumes `orders.inbound` for holds* — **Rejected**: same cross-topic problem, and the ledger would
  re-implement the engine's validation.
- **Chosen:** the engine emits `ORDER_HOLD` (amount = what risk reserved) immediately before matching each new
  order, and writes holds, trades and lifecycle events to one topic, `settlement.events`, keyed by symbol. The
  ledger and the risk sync both consume it. Event ids are deterministic, so replays and duplicates are no-ops.

### 2. Durable acceptance at the gateway
`202 Accepted` is sent only after Kafka acknowledges the order (`acks=all`, idempotent producer). If the write
fails or times out, the outcome is unknown, so the funds hold is **kept**, the idempotency key is freed and the
gateway answers 503. Retrying the same order id is safe: risk reuses the existing hold and the engine rejects a
second copy as `DUPLICATE_ORDER_ID`.

### 3. Partitioning by symbol
Orders are keyed by symbol with Kafka's default partitioner; each engine computes the same partition
(`murmur2(symbol) % partitions`) instead of assuming partition 0.

### 4. One rule for ending a hold
FILLED, CANCELLED and REJECTED end an order's hold, except events about a different command:
`DUPLICATE_ORDER_ID`, `ORDER_NOT_FOUND` (a failed cancel, including one sent by another account) and
`INVALID_ORDER_ID`. The rule lives in `HoldReleaseRule` and is used by the single-node runtime, the ledger and
the risk sync, so they cannot disagree.

### 5. Exact money in Redis
Lua numbers are doubles and `tostring()` prints values above ~10^14 in scientific notation, dropping digits.
All balance and hold writes use `HINCRBY` (exact 64-bit integers). Comparisons in Lua remain doubles, exact
below 2^53.

### 6. Trade ids unique across symbols
Every engine counted trades from 1, which collides on the ledger's `trades` primary key once a second symbol
trades. Trade ids are now `(symbolId << 40) | n`.

### 7. Price ladder: hybrid walk + binary search
- *Linear walk (previous)* — O(L) per insert: 165–263 µs at 50,000 levels.
- *Binary search over a sorted `long[]` only* — **Rejected after measurement**: 5–10× faster deep, but slower near
  the touch (the common case) than the walk.
- **Chosen:** walk up to 8 levels from the best price (no search, no hash lookups), binary search beyond. Interleaved
  A/B: deep inserts 5–10× faster, near-touch 44–85 ns, no regression in the full engine benchmark. Remaining
  cost: a far-from-touch insert still moves up to L keys with one `arraycopy`.

### 8. WebSocket subscribers are not in-process queue subscribers
Each WebSocket channel had also been given an in-process broadcaster queue that nothing drained; after
`capacity` messages every client was evicted. Sockets now rely only on per-socket backpressure (`isWritable`),
and each broadcast encodes the JSON once into a shared buffer.

## Results (live)

| Test | Result |
| :--- | :--- |
| `DistributedExchangeLiveTest` (3 runs) | 2,548–2,594 orders + cancels, 695–785 trades; ledger = risk store for every account, 0 locked, funds conserved, 0 drift, L2 view = engine book; gateway p50 4.5–5.2 ms, p99 8.2–10.0 ms. Fails with the foreign-cancel bug restored. |
| `NettyWebSocketLoadBenchmark` | 10,000 clients: 600,000/600,000 frames, 100,559 frames/s, p50 30 ms, p99 87 ms at 10 updates/s. At 20/s (200k frames/s) this laptop saturates: all frames arrive, p50 0.46–1.9 s. |
| WebSocket regression | 1,000 clients × 300 ticks: 256,000 frames before the fix (all clients dropped), 300,000/300,000 after. |
| Redis precision | 987,654,321,987,654-unit balance read back as `8.6419753297531e+14` before; exact after. |
| Full suite | 60 tests, all green live; 51 run in CI (9 live tests skip without Docker). |

## Risks & open items

- Rate limiting is per gateway instance (the Redis sliding-window script is not wired in).
- WebSocket connects must arrive in bursts below the OS accept backlog (~200 on Windows).
- The paced Disruptor tail is noisy on this laptop; reported as a range.
- Output-event loss on crash is prevented by ordering (flush before snapshot and commit) but not fault-injected.

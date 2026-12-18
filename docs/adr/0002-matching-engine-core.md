# ADR 0002: Phase 1 — Lock-Free Matching Engine Core

- **Status**: Accepted
- **Date**: 2026-12-19
- **Deciders**: Project owner (user), Antigravity engineering pair
- **Module**: `vortex-matching-engine`

## Context

Phase 1 delivers Vortex's hot-path matching engine core (`vortex-matching-engine`) with zero Spring, network, or database dependencies. It must sustain >= 100,000 orders/sec on a single symbol partition with p99 latency < 2 ms and p99.9 < 5 ms, while enforcing strict price-time priority, deterministic execution, self-trade prevention, and clean crash-recovery snapshot boundaries for Phase 2 (Kafka KRaft replay).

## Decision drivers

1. Eliminate lock contention, mutex wake-ups, and cache-line bouncing on the order-book hot path.
2. Guarantee strict FIFO price-time priority, exact fixed-point arithmetic, and deterministic trade/event sequences.
3. Support `LIMIT` (`GTC`, `IOC`, `FOK`), `MARKET`, and `CANCEL` commands with Self-Trade Prevention (`STP`).
4. Keep heap allocation minimal on the hot path using pre-allocated pools and flyweight events.
5. Prepare clean snapshot/restore primitives for Phase 2 Kafka offset replay without changing core matching logic.

## Considered options

| Decision | Option A | Option B | Choice | Why |
| :--- | :--- | :--- | :--- | :--- |
| Concurrency model | Single-threaded event loop per symbol via LMAX Disruptor `4.0.0` | Multi-threaded book with `ReentrantLock` / `synchronized` | **Single-threaded Disruptor `4.0.0`** | Zero lock contention on book mutation; deterministic execution order per symbol partition. |
| Price & quantity type | Fixed-point signed `long` ticks/lots | `BigDecimal` / `double` | **Fixed-point `long`** | Avoids IEEE-754 floating-point rounding drift and eliminates `BigDecimal` object allocation per comparison/fill. |
| Order lookup index | Agrona `Long2ObjectHashMap<OrderNode>` | JDK `HashMap<Long, OrderNode>` | **Agrona `Long2ObjectHashMap`** | Open-addressed primitive map eliminates `Long` boxing on every insert/cancel/duplicate check. |
| Orders within a price level | Intrusive doubly-linked list (`OrderNode.prev/next/level`) | `ArrayDeque` / `LinkedList` | **Intrusive doubly-linked list** | Strict O(1) FIFO append AND O(1) arbitrary mid-queue cancel without linear scans or wrapper node allocations. |
| Price-level ladder | `TreeMap<Long, PriceLevel>` + cached `bestBidLevel`/`bestAskLevel` | Flat price-indexed `PriceLevel[]` array | **`TreeMap` + cached top-of-book** | Supports arbitrary sparse prices (e.g., crypto ticks across wide ranges) without committing GBs of contiguous array space; cached best bid/ask handles top-of-book crossing in O(1). |
| Object lifecycle | Fixed-capacity `OrderNodePool` and `PriceLevelPool` | `new OrderNode()` / GC | **Pre-allocated pools** | Predictable memory footprint, zero per-order node allocation, explicit `POOL_EXHAUSTED` rejection on saturation. |
| Outbound events | Reusable flyweight events (`TradeEvent`, `OrderEvent`, `BookDiffEvent`) | Allocate immutable event objects per fill/diff | **Flyweight events via `OrderBookEventListener`** | Zero allocation on the core thread; downstream handlers serialize/copy fields inside the callback. |
| Wait strategy | Configurable (`BusySpinWaitStrategy` / `YieldingWaitStrategy`) | `BlockingWaitStrategy` only | **Configurable (default `YieldingWaitStrategy`, benchmarked with `BusySpinWaitStrategy`)** | `YieldingWaitStrategy` avoids pinning 100% CPU in tests/dev; `BusySpinWaitStrategy` delivers minimum tail latency on dedicated cores. |

### Rejected options
- Rejected **locked multi-threaded `OrderBook`** because mutex contention and context switching destroy determinism and inflate tail latency.
- Rejected **`BigDecimal`** on the hot path because every arithmetic/comparison step allocates immutable heap objects.
- Rejected **`double`** because floating-point representation error violates financial correctness invariants.
- Rejected **JDK `LinkedList`/`ArrayDeque`** inside price levels because arbitrary cancel requires O(n) scanning (or extra wrapper node allocations).
- Rejected **flat price array** for Phase 1 because Vortex targets general symbols with sparse prices; flat array / primitive B-tree remains an optional future optimization if profiling shows `TreeMap` boxing dominates p99.9.
- Rejected **Disruptor 3.x APIs** (`WorkerPool`, `Executor`-based constructors) because LMAX Disruptor `4.0.0` removed them in favor of `ThreadFactory` and `System.Logger`.

## What we built & how it works

### Package layout (`vortex-matching-engine/src/main/java/com/vortex/matching/`)
- `model/`
  - Enums: `Side`, `OrderType`, `TimeInForce`, `CommandType`, `StpMode`, `OrderStatus`, `RejectReason`.
  - Pre-allocated ring-buffer slot: `OrderCommand` (with `reset()` after consumption so stale fields never leak across ring wrap-around).
  - Pre-allocated intrusive list structures: `OrderNode`, `PriceLevel`.
  - Reusable outbound flyweight events: `TradeEvent`, `OrderEvent`, `BookDiffEvent`.
  - Immutable recovery snapshot: `OrderBookSnapshot` (with `RestingOrderSnapshot` record).
- `pool/`
  - `OrderNodePool`, `PriceLevelPool`: fixed-capacity array-backed free stacks with double-release overflow detection.
- `book/`
  - `OrderBookEventListener`: zero-allocation callback interface.
  - `OrderBook`: single-symbol price-time priority engine with:
    - Fixed-point `long` matching at the **resting maker's price**.
    - `LIMIT` (`GTC`, `IOC`, `FOK`), `MARKET` (`IOC`/`FOK`; rejects `GTC` with `INVALID_TIME_IN_FORCE`), and `CANCEL`.
    - Overflow-safe `FOK` pre-check (`node.remainingQty >= qty - available`) executed before mutating the book so failed `FOK` orders leave zero side effects.
    - Self-Trade Prevention (`NONE`, `CANCEL_RESTING`, `CANCEL_INCOMING`, `CANCEL_BOTH`), properly integrated into the `FOK` pre-check (skips self-resting orders under `CANCEL_RESTING` and aborts early under `CANCEL_INCOMING`/`CANCEL_BOTH`).
    - Ownership-checked `CANCEL` (when `cmd.accountId > 0`, mismatches return `ORDER_NOT_FOUND` so order existence is not leaked to other accounts).
    - Coalesced L2 `BookDiffEvent` emission per affected price level after sweeps (emits `newTotalQty = 0, orderCount = 0` when a level is exhausted).
    - Deterministic `nextTradeId` (starting at `1`) and `lastProcessedSequence` tracking.
    - `snapshot()` and `restoreFrom(OrderBookSnapshot)` for Phase 2 crash recovery.
- `engine/`
  - `MatchingEngineEventHandler`: Disruptor `4.0.0` `EventHandler<OrderCommand>` with single-symbol fast-path reference or Agrona `Int2ObjectHashMap<OrderBook>` multi-symbol dispatch.
  - `MatchingEngine`: lifecycle wrapper around `Disruptor<OrderCommand>` (`AutoCloseable`), power-of-2 ring-buffer validation, `ThreadFactory` daemon naming (`vortex-matcher-sym-<id>-<n>`), `System.Logger` exception handler, `submitNewOrder`, `submitCancelOrder`, `awaitProcessed`, and graceful `shutdown` with timeout halt fallback.
  - `NoOpEventListener`: primitive-counter listener for pure core benchmarks.
- `bench/`
  - `MatchingEngineBenchmark`: `HdrHistogram 2.2.2` benchmark measuring raw `OrderBook`, peak saturated Disruptor throughput, and paced sustained-rate Disruptor E2E latency.

### Edge cases enforced & tested
- Price-time priority across multiple price levels and FIFO within the same price level.
- Partial fills on both resting maker and incoming taker (resting unfilled `GTC` remainder).
- Multi-level sweeps exhausting intermediate price levels and emitting zero-depth diffs.
- `IOC` matching available depth and cancelling remainder without resting.
- `FOK` failing atomically without mutating book, and succeeding when exact aggregate liquidity exists.
- `MARKET` rejecting on empty book (`NO_LIQUIDITY`), rejecting `GTC` (`INVALID_TIME_IN_FORCE`), and partial-fill + `CANCELLED(NO_LIQUIDITY)` when book drains mid-order.
- `CANCEL` unlinking head, middle, and tail nodes cleanly, removing empty price levels, updating top-of-book cache, rejecting missing/unauthorized orders.
- All STP modes (`CANCEL_RESTING`, `CANCEL_INCOMING`, `CANCEL_BOTH`) including `FOK + STP` pre-check.
- Validation rejections (`INVALID_ORDER_ID`, `INVALID_PRICE`, `INVALID_QUANTITY`, `DUPLICATE_ORDER_ID`).
- Pool exhaustion rejecting cleanly with `POOL_EXHAUSTED` and zero leaked nodes on subsequent cancels.
- Snapshot/restore equality and deterministic replay producing identical trades and book state.
- Multi-producer (`ProducerType.MULTI`, 4 threads × 5,000 orders) stress test preserving sequence continuity, pool conservation, and non-crossed book invariants.

### Post-build defect caught & fixed (JMM publication ordering)
During final verification, `MatchingEngineTest.processesSingleProducerCommandsInOrder` caught a real cross-thread visibility bug:
- `OrderBook.lastProcessedSequence` was previously a plain `long` updated at the **start** of `process(...)`, before `processNewOrder` / `processCancelOrder` and listener callbacks completed.
- A thread polling `MatchingEngine.awaitProcessed(seq)` could observe the sequence number before `onTrade` and order-book mutations finished or became visible under the Java Memory Model.
- **Fix:** Switched `lastProcessedSequence` to `AtomicLong` using `setRelease(sequence)` inside a `finally` block at the **end** of `process(...)`, paired with `getAcquire()` in `lastProcessedSequence()` and `snapshot()`. Release/acquire establishes a strict happens-before edge for downstream readers with zero StoreLoad fence overhead on x86-64.
- **Regression test:** Added `MatchingEngineTest.awaitProcessedPublishesCompletedTradeAndBookStateWithoutRace` (1,000 consecutive sell/buy matching pairs asserting exact trade count and resting order count immediately after `awaitProcessed`).

## Verification & benchmark results

### Unit & concurrency tests
Executed via Maven `3.10.0` (`mvn -o test -B`) on Temurin OpenJDK `25.0.4.1 LTS`:
- `OrderBookTest`: 11 run, 0 failed, 0 errors (0.102 s)
- `MatchingEngineTest`: 4 run, 0 failed, 0 errors (0.095 s)
- Total: **15 run, 0 failed, 0 errors, BUILD SUCCESS**.

### Benchmark results (2026-12-19, post-fix bytecode)
Command: `java -Xms512m -Xmx512m -XX:+AlwaysPreTouch -cp ... com.vortex.matching.bench.MatchingEngineBenchmark`
Workload: 300,000 warmup ops; mixed realistic stream (50% resting limit GTC, 25% crossing limit GTC, 20% cancel, 3% IOC, 2% MARKET), Java `25.0.4.1`, `HdrHistogram 2.2.2`.

| Benchmark | Ops | Throughput | p50 | p95 | p99 | p99.9 | p99.99 | Max | Target |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Raw `OrderBook` (single thread) | 1,000,000 | **3,439,233 ops/sec** | 0.200 µs | 0.500 µs | **0.800 µs** (0.0008 ms) | **1.700 µs** (0.0017 ms) | 12.207 µs | 4.891 ms | >= 100k ops/s, p99 < 2 ms |
| Disruptor `4.0` peak saturated (`SINGLE` + `BusySpin`) | 1,000,000 | **3,804,955 ops/sec** | 8.352 ms | 13.828 ms | 47.972 ms | 49.250 ms | 49.414 ms | 49.414 ms | Full-ring queue delay (unthrottled) |
| Disruptor `4.0` paced E2E (`SINGLE` + `BusySpin`, 250k target) | 500,000 | **249,990 ops/sec** | 0.300 µs | 0.800 µs | **73.535 µs** (0.074 ms) | 8.856 ms | 8.954 ms | 8.970 ms | p99 < 2 ms, p99.9 < 5 ms |

Notes on benchmark interpretation:
- **Peak saturated throughput** (3.80M ops/sec) intentionally floods the 65,536-slot ring buffer in an unthrottled loop, so its latency numbers measure full-ring queueing delay (~48.0 ms p99), NOT service latency.
- **Paced E2E latency** (250k ops/sec — 2.5× the 100k target) measures real steady-state publish-to-processed latency including cross-thread Disruptor handoff: **p50 = 0.3 µs, p95 = 0.8 µs, p99 = 73.5 µs (0.074 ms)**.
- In this run on Windows with default G1 GC and unpinned threads, a single pause raised paced `p99.9` from the earlier `2.89 ms` run to `8.86 ms`. That exceeds the 5 ms `p99.9` target and is tracked explicitly as a GC/OS-jitter tuning item (ZGC + Linux core pinning + eliminating `TreeMap` `Long` boxing) for Phase 4.
- Raw `OrderBook` heap delta (~30.5 MB across 1M ops reaching 93k resting orders) reflects `Long2ObjectHashMap` resizing past 65k entries plus `TreeMap` `Long` key boxing and benchmark bookkeeping.

## Risks & future tuning levers

| Risk | Likelihood | Mitigation |
| :--- | :--- | :--- |
| `TreeMap<Long, PriceLevel>` boxes `long` prices on level insertion/removal | M | Top-of-book cache avoids lookups during crossing. If profiling in Phase 4 shows GC pressure, swap `TreeMap` for Agrona/flat primitive price ladder or Generational ZGC (`-XX:+UseZGC`). |
| Windows OS scheduler jitter raises paced p99.9 (`2.89 ms` vs `3.5 µs` raw) | M | Benchmark under Linux container / pinned CPU cores (`taskset` / Thread Affinity) in Phase 4 if sub-100 µs p99.9 is required. |
| `Long2ObjectHashMap` resizes dynamically if initialized smaller than `orderCapacity` | L | Current cap `min(orderCapacity, 1 << 16)` keeps small-book memory low; expose explicit `initialIndexCapacity` in Phase 2 when sizing production symbol partitions. |
| No persistence yet in Phase 1 | Expected | Phase 2 wraps `MatchingEngine` with Kafka KRaft `orders.inbound` consumer, `trades.executed`/`orders.events`/`orderbook.diffs` producers, and periodic `OrderBookSnapshot` persistence. |
| Single-command `OrderCommand` carries `submitTimeNanos` from producer clock | L | `System.nanoTime()` is monotonic on a single host; use Kafka timestamps / OpenTelemetry spans for cross-host latency in Phase 4. |

## Next phase handoff (Phase 2)
- Add `vortex-contracts` shared event schema module.
- Add Docker Compose with Apache Kafka `4.4.0` (KRaft mode).
- Wire Kafka inbound/outbound adapter and periodic `OrderBookSnapshot` + Kafka offset persistence.
- Run chaos test: kill matching engine mid-load, restart from snapshot + delta replay, assert identical `OrderBookSnapshot`.

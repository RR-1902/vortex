# Vortex

**An event-sourced order matching engine and exchange backend in Java 25, with every headline claim backed by a test or benchmark you can rerun.**

[![CI](https://github.com/RR-1902/vortex/actions/workflows/ci.yml/badge.svg)](https://github.com/RR-1902/vortex/actions/workflows/ci.yml)
![Java 25](https://img.shields.io/badge/Java-25-orange)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Vortex matches limit and market orders with strict price-time priority on a single-threaded LMAX Disruptor pipeline, records every input in Kafka so a crashed engine can rebuild its exact state, holds funds atomically in Redis before an order is accepted, and settles trades into a double-entry PostgreSQL ledger exactly once.

## Highlights

All measured on 2026-12-19 on an Intel Core i5-1345U laptop (client and server on the same machine); method and raw numbers in [ADR 0009](docs/adr/0009-live-infra-verification.md) and [ADR 0010](docs/adr/0010-distributed-wiring-and-hardening.md).

- **The whole exchange runs distributed and stays consistent.** A live test pushes ~2,550 orders and as many cancels through the real gateway into Kafka, the engine, a PostgreSQL ledger, a Redis risk store and a market-data view, all talking only through Kafka. For every account the ledger and the risk store agree to the unit, nothing is left locked, no money is created or destroyed, and the L2 view rebuilt from Kafka matches the engine. Gateway latency including the durable Kafka write: p50 4.5–5.2 ms, p99 8.2–10.0 ms (3 runs).
- **Crash recovery with identical state.** The engine process was force-killed halfway through 300,000 orders (no shutdown hooks, no final snapshot). On restart it loaded its last snapshot, replayed 150,000 orders from Kafka, and rebuilt a book identical to a crash-free run: 75,673 bids, 74,961 asks, 28,983 trades with the same ids (3 runs).
- **Fast matching core.** 5.05M orders/s with p99 0.5 µs in the raw book (median of 5); a new price level deep in a 50,000-level book costs 24–49 µs instead of 165–263 µs.
- **No double-spend.** 16,000 concurrent fund holds raced for money covering exactly 1,428 of them: exactly 1,428 succeeded. Partial fills, cancels, price improvement, capped market buys and cancels sent by the wrong account all keep the risk store and the ledger equal to the unit.
- **Exactly-once, deadlock-free ledger.** 2,000 concurrent settlements on 20 heavily shared accounts: 0 deadlocks, 0 balance drift, every trade's legs sum to zero, at 568–871 settlements/s (up to 2,254/s without row contention) on the current code.
- **10,000 live WebSocket subscribers.** 10,000 real TCP clients connected in 2.0–4.6 s and received all 600,000 of 600,000 frames at 100,559 frames/s, p50 30 ms, p99 87 ms.

## Architecture

```mermaid
flowchart LR
    C[Clients] -->|REST / gRPC| GW[API Gateway<br/>JWT, rate limit,<br/>idempotency keys]
    GW --> RISK[Pre-trade Risk<br/>Redis Lua fund holds]
    RISK -->|durable write, acks=all| K[(Kafka<br/>orders.inbound)]
    K --> ME[Matching Engine<br/>Disruptor + order book<br/>snapshots on disk]
    ME --> SE[(Kafka<br/>settlement.events<br/>holds, trades, order events)]
    ME --> MDT[(Kafka<br/>orderbook.diffs,<br/>trades.executed)]
    SE --> SET[Settlement<br/>PostgreSQL double-entry ledger]
    SE --> RS[Risk sync<br/>Redis hold store]
    MDT --> MD[Market Data Gateway<br/>Netty WebSocket L2 feed]
    MD -->|WebSocket| C
```

Every arrow is built and covered by a live test against real Kafka, PostgreSQL and Redis (`DistributedExchangeLiveTest`). The same components also run in one process (`VortexExchangeNode`, with an HTTP API) for local use.

- **Matching engine:** one thread owns the book, so the hot path has no locks. Orders within a price level are an intrusive FIFO list (O(1) cancel). Price levels sit in a primitive `long` hash map plus a pre-sized sorted `long[]`: inserts near the best price walk a few links, deeper ones binary-search (O(log L)). Order and level objects are pooled to keep garbage collection off the hot path. Trade ids are `(symbolId << 40) | n`, unique across symbols. A MARKET buy carries a spending cap and stops before exceeding it.
- **Event sourcing:** Kafka's `orders.inbound` log is the source of truth; orders are keyed by symbol and each symbol's engine reads the partition Kafka's partitioner picks for that key. The engine snapshots its book every N records (checksummed, written to a temp file, fsynced, then atomically renamed) and on restart seeks to the snapshot's offset + 1. Output events carry deterministic ids, so replays are deduplicated downstream.
- **One ordered settlement stream:** before matching a new order the engine emits its hold, then its trades and lifecycle events, all on `settlement.events`, so the ledger always locks before it settles. Separate topics give no ordering guarantee across each other.
- **Settlement:** READ COMMITTED with `SELECT ... FOR UPDATE` on exactly the rows that change, always locked in `(account_id, asset)` order; a `processed_events` primary key makes every event apply at most once; an `order_holds` table tracks each order's unspent hold. Why not SERIALIZABLE: see ADR 0009.
- **Failure handling at the edge:** if the order log cannot be reached, the gateway keeps the funds hold (the order may already be logged), frees the idempotency key and answers 503; retrying the same order id is safe because risk reuses the hold and the engine drops a duplicate id.

## Modules

| Module | What it does |
| :--- | :--- |
| `vortex-contracts` | Event records, topic names, binary wire codec, the shared hold-release rule, `vortex.proto` |
| `vortex-matching-engine` | Order book, Disruptor pipeline, snapshots, Kafka consumer loop, standalone `MatchingNodeMain`, benchmarks |
| `vortex-risk-engine` | Pre-trade checks; reserve / consume / release / apply-trade on fund holds via Redis Lua; Kafka risk sync |
| `vortex-settlement-service` | Double-entry ledger (in-memory and PostgreSQL), order holds, HikariCP pool, Kafka settlement consumer, reconciliation |
| `vortex-api-gateway` | JWT auth, rate limiter, idempotency (in-memory or Redis), Kafka order log, gRPC server, OpenTelemetry tracing |
| `vortex-market-data-gateway` | L2 book view, Kafka consumer, backpressure-aware Netty WebSocket server, WebSocket load benchmark |
| `vortex-exchange-app` | Single-node runtime with an HTTP API; hold-accounting and distributed end-to-end tests |

## Quick start

Requires Java 25. Docker is only needed for the live tests.

```bash
# Build and run the test suite (51 tests; the 9 live-infrastructure tests skip themselves)
./mvnw test

# Start Kafka, PostgreSQL and Redis (copy .env.example to .env and set real secrets first)
docker compose up -d kafka postgres redis

# Run all 60 tests, including the live ones, against the stack
VORTEX_LIVE=1 VORTEX_DB_USER=... VORTEX_DB_PASSWORD=... ./mvnw test
```

On Windows PowerShell, load `.env` into the session and set `$env:VORTEX_LIVE = "1"` before `./mvnw test`.

Measure settlement from inside the Docker network (on Windows, Docker Desktop's port forwarder makes host-side numbers about 3.6× slower):

```bash
docker run --rm --network vortex_default -v "$PWD":/src -v "$HOME/.m2":/root/.m2 -w /src \
  -e VORTEX_LIVE=1 -e VORTEX_DB_URL=jdbc:postgresql://postgres:5432/vortex \
  -e VORTEX_DB_USER -e VORTEX_DB_PASSWORD \
  eclipse-temurin:25-jdk sh ./mvnw -o test -pl vortex-settlement-service
```

Matching benchmark:

```bash
./mvnw -q compile
java -Xms512m -Xmx512m -XX:+AlwaysPreTouch -XX:+UseZGC \
  -cp "vortex-matching-engine/target/classes:$HOME/.m2/repository/com/lmax/disruptor/4.0.0/disruptor-4.0.0.jar:$HOME/.m2/repository/org/agrona/agrona/2.7.1/agrona-2.7.1.jar:$HOME/.m2/repository/org/hdrhistogram/HdrHistogram/2.2.2/HdrHistogram-2.2.2.jar" \
  com.vortex.matching.bench.MatchingEngineBenchmark
```

(On Windows use `;` instead of `:` between classpath entries.)

## Verified results

Environment: Intel Core i5-1345U (10 cores / 12 threads), 32 GB, Windows 11, Java 25.0.4.1, Docker Desktop 29.8.2 with Kafka 4.4.0 (KRaft), PostgreSQL 18.7, Redis 7.4.8.

| What | Result | Test |
| :--- | :--- | :--- |
| Distributed end to end (3 runs) | 2,548–2,594 orders + as many cancels through gateway → Kafka → engine → ledger, risk sync, L2 view; 695–785 trades; ledger = risk store for every account, 0 locked, funds conserved, 0 drift, L2 = engine book; gateway p50 4.5–5.2 ms, p99 8.2–10.0 ms | `DistributedExchangeLiveTest` |
| Crash recovery (3 runs) | Killed at offset 150,417 / 150,929 / 151,441; replayed 150,000 records in 1.9–4.4 s; book identical to the reference | `KafkaCrashRecoveryLiveTest` |
| Fund holds under contention | 16,000 concurrent reserves → exactly 1,428 succeed, 0 overspend; amounts near 1e15 stay exact to the unit | `RedisBalanceHoldStoreLiveTest` |
| Hold accounting | Risk store and ledger agree after partial fill + cancel, price improvement, reused order id, capped market buy, cancel by the wrong account | `HoldAccountingTest` |
| Ledger correctness | 2,000 concurrent trades: 0 deadlocks, funds conserved, 0 drift; redelivered events ignored | `PostgresSettlementLiveTest` |
| Settlement throughput (in-network, 3 runs, current code) | 568–871/s on 20 hot accounts, 1,245–1,901/s on 200, 1,513–2,254/s with no contention; 2.8–3.2 ms each. An earlier session on older code measured 472–488 / 704–935 / 866–1,069/s and 11.6–12.8 ms: laptop conditions swing these a lot between sessions | `PostgresSettlementLiveTest` |
| WebSocket fan-out | 10,000 real TCP clients: 600,000/600,000 frames at 100,559 frames/s, p50 30 ms, p99 87 ms (10 updates/s); p99 76 ms at 5/s | `NettyWebSocketLoadBenchmark` |
| Matching (median of 5) | Raw book 5.05M/s, p99 0.5 µs, p99.9 1.5 µs; Disruptor peak 5.32M/s; Disruptor at 250k/s: p99 24–141 µs, p99.9 135 µs–1.0 ms across runs | `MatchingEngineBenchmark` |
| Deep book (A/B, median of 3) | New level at 10,000 levels: 3.0 µs (was 31 µs) mid-book, 6.3 µs (was 62 µs) far end; near the touch 44–85 ns | `LadderDepthBenchmark` |

Several tests were mutation-checked: putting the original bug back makes them fail (removing the restart `seek` loses 163 trades; removing the duplicate-order guard or the foreign-cancel rule frees funds that are still committed; the end-to-end test fails with the foreign-cancel bug restored).

## Known limits

- **WebSocket fan-out at 200,000 frames/s** (10,000 clients × 20 updates/s) saturates this laptop when it also runs all 10,000 clients: every frame arrives, but p50 latency rises to 0.46–1.9 s. 10 updates/s is the measured comfortable rate here.
- **The paced Disruptor tail (p99.9) is noisy on this laptop** (135 µs to 1 ms between runs); an interleaved A/B against the previous build showed no clear regression, so it is reported as a range.
- **A new price level far from the touch** still shifts up to L keys with one `System.arraycopy` (48 µs at 50,000 levels); a hierarchical bitmap over price ticks would remove that.
- **Rate limiting is per gateway instance** (in memory); the Redis sliding-window script exists but is not wired into the pipeline.
- **Lua compares amounts as doubles** before its exact `HINCRBY` writes, so comparisons are exact only below 2^53 (~9×10^15 units).
- **Output-event loss on crash** is prevented by flushing before every snapshot and offset commit, but not fault-injected.
- **Prometheus and Grafana** are configured but not verified live.

## Engineering notes: bugs found and fixed

- **Double-spend on cancel** after a partial fill: holds never shrank on trades. Fixed test-first; trades now consume holds and finished orders release the remainder in both books.
- **A cancel sent by the wrong account freed the resting order's funds** in the Kafka path (the rejected cancel looked like the order ending). One shared rule now decides which events end a hold.
- **MARKET buys could spend past their cap:** risk reserved a cap the matcher ignored.
- **Restart lost the order book:** the Kafka consumer never loaded its snapshot and trusted the group's committed offset. Fixed with restore + explicit seek; proven by the kill test.
- **Ledger deadlocks:** rows were locked buyer-first instead of in a global order. Fixed with ordered locking; SERIALIZABLE was then replaced after it failed live under contention.
- **Redis lost digits above ~10^14:** Lua wrote balances via `tostring()`, which switches to scientific notation (`8.6419753297531e+14`). All scripts now use `HINCRBY`.
- **Every WebSocket client was disconnected after 256 messages:** each socket also had an in-process queue nothing drained.
- **Trade ids collided across symbols** on the ledger's primary key; they now embed the symbol id.
- **A Kafka outage left orders stuck:** the idempotency key stayed "in progress" forever. The gateway now answers 503 and allows a safe retry.
- **The compose stack had never started:** `redis:7.8-alpine` does not exist and PostgreSQL 18 needs a different volume path.
- **Two false leads, measured away:** settlement looked 4× slower than it was (Docker Desktop's Windows port forwarder: 5.1 ms per transaction inside the container vs 63.6 ms through it), and "connection refused" at ~360 WebSockets was Windows' ~200-connection accept backlog, not the client library.
- Earlier: a cross-thread visibility race on `lastProcessedSequence` (release/acquire ordering) and `TreeMap` boxing on the hot path (see ADR 0008).

## Design docs

Every design decision, with the options that were rejected and why, is in [docs/adr](docs/adr/README.md).

## License

[MIT](LICENSE) © Rohith Rajan V

# Vortex

**An event-sourced order matching engine and exchange backend in Java 25, with every headline claim backed by a test or benchmark you can rerun.**

[![CI](https://github.com/RR-1902/vortex/actions/workflows/ci.yml/badge.svg)](https://github.com/RR-1902/vortex/actions/workflows/ci.yml)
![Java 25](https://img.shields.io/badge/Java-25-orange)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Vortex matches limit and market orders with strict price-time priority on a single-threaded LMAX Disruptor pipeline, records every input in Kafka so a crashed engine can rebuild its exact state, holds funds atomically in Redis before an order is accepted, and settles trades into a double-entry PostgreSQL ledger exactly once.

## Highlights

All measured on 2026-12-19 on an Intel Core i5-1345U laptop; method and raw numbers in [ADR 0009](docs/adr/0009-live-infra-verification.md).

- **Crash recovery with identical state.** The engine process was force-killed halfway through 300,000 orders (no shutdown hooks, no final snapshot). On restart it loaded its last snapshot, replayed 150,000 orders from Kafka, and rebuilt a book identical to a crash-free run: 75,673 bids, 74,961 asks, 28,983 trades with the same ids.
- **Fast matching core.** 3.73M orders/s with p99 0.7 µs in the raw book; p99 16.8 µs and p99.9 139 µs through the Disruptor at a steady 250k orders/s (median of 5 runs).
- **No double-spend.** 16,000 concurrent fund holds raced for money covering exactly 1,428 of them: exactly 1,428 succeeded. Partial fills, cancels and price improvement keep the risk store and the ledger equal to the unit.
- **Exactly-once, deadlock-free ledger.** 2,000 concurrent settlements on 20 heavily shared accounts: 0 deadlocks, 0 balance drift, every trade's ledger legs sum to zero, at 472–488 settlements/s (up to 1,069/s without row contention).

## Architecture

```mermaid
flowchart LR
    C[Clients] -->|REST / gRPC| GW[API Gateway<br/>JWT, rate limit,<br/>idempotency keys]
    GW --> RISK[Pre-trade Risk<br/>Redis Lua fund holds]
    RISK -.->|producer not built yet| K[(Kafka<br/>orders.inbound)]
    K --> ME[Matching Engine<br/>Disruptor + order book<br/>snapshots on disk]
    ME --> OUT[(Kafka<br/>trades, order events,<br/>book diffs)]
    OUT -.->|consumer not built yet| SET[Settlement<br/>PostgreSQL double-entry ledger]
    OUT -.->|consumer not built yet| MD[Market Data Gateway<br/>Netty WebSocket L2 feed]
    MD -->|WebSocket| C
```

Solid arrows exist and are tested; dashed arrows are the remaining distributed wiring. Today the system runs in two shapes:

- **Single-node mode** (`VortexExchangeNode`): gateway → risk → Disruptor matching → settlement and market data, wired in one process, with an HTTP API and an end-to-end test.
- **Kafka mode** (`MatchingNodeMain`): the engine runs as its own process, consumes `orders.inbound`, snapshots to disk and publishes trades, order events and book diffs to Kafka. This is the path the crash-recovery test kills and restarts.

- **Matching engine:** one thread owns the book, so the hot path has no locks. Price levels are an intrusive sorted list over a primitive `long` hash map; orders within a level are an intrusive FIFO list, giving O(1) cancel. Order and level objects are pooled to keep garbage collection off the hot path (ADR 0008 measured 0.00 bytes allocated per order; not re-measured since).
- **Event sourcing:** Kafka's `orders.inbound` log is the source of truth. The engine snapshots its book every N records (10,000 in the crash test; checksummed, written to a temp file, fsynced, then atomically renamed) and on restart seeks to the snapshot's offset + 1. Output events carry deterministic ids, so replays are deduplicated downstream.
- **Settlement:** READ COMMITTED with `SELECT ... FOR UPDATE` on exactly the rows that change, always locked in `(account_id, asset)` order; a `processed_events` primary key makes every event apply at most once. Why not SERIALIZABLE: see ADR 0009.

## Modules

| Module | What it does |
| :--- | :--- |
| `vortex-contracts` | Event records, Kafka topic names, binary wire codec, `vortex.proto` |
| `vortex-matching-engine` | Order book, Disruptor pipeline, snapshots, Kafka consumer loop, standalone `MatchingNodeMain`, benchmarks |
| `vortex-risk-engine` | Pre-trade checks; reserve / consume / release fund holds via Redis Lua scripts |
| `vortex-settlement-service` | Double-entry ledger (in-memory and PostgreSQL), HikariCP pool, reconciliation |
| `vortex-api-gateway` | JWT auth, sliding-window rate limiter and idempotency in Redis Lua, gRPC server, OpenTelemetry tracing |
| `vortex-market-data-gateway` | L2 book view, backpressure-aware broadcaster, Netty WebSocket server |
| `vortex-exchange-app` | Single-node runtime with an HTTP API, end-to-end and hold-accounting tests |

## Quick start

Requires Java 25. Docker is only needed for the live tests.

```bash
# Build and run the test suite (40 tests; the 7 live-infrastructure tests skip themselves)
./mvnw test

# Start Kafka, PostgreSQL and Redis (copy .env.example to .env and set real secrets first)
docker compose up -d kafka postgres redis

# Run all 47 tests, including the live ones, against the stack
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
| Crash recovery | Killed at offset 150,417 / 150,929 (two runs); replayed 150,000 records in 2.3–4.4 s; book identical to the reference | `KafkaCrashRecoveryLiveTest` |
| Fund holds under contention | 16,000 concurrent reserves → exactly 1,428 succeed, 0 overspend | `RedisBalanceHoldStoreLiveTest` |
| Hold accounting | Risk store and ledger agree after partial fill + cancel, price improvement, reused order id | `HoldAccountingTest` |
| Ledger correctness | 2,000 concurrent trades: 0 deadlocks, funds conserved, 0 drift; redelivered events ignored | `PostgresSettlementLiveTest` |
| Settlement throughput (in-network, 3 runs) | 472–488/s on 20 hot accounts, 704–935/s on 200, 866–1,069/s with no contention; 11.6–12.8 ms each | `PostgresSettlementLiveTest` |
| Matching (median of 5) | Raw book 3.73M/s, p99 0.7 µs, p99.9 2.4 µs; Disruptor at 250k/s p99 16.8 µs, p99.9 139 µs; Disruptor peak 4.27M/s | `MatchingEngineBenchmark` |

Two of these tests were mutation-checked: putting the original bug back makes them fail (removing the restart `seek` loses 163 trades; removing the duplicate-order guard frees funds that are still committed).

## Known limits

- **Distributed wiring is incomplete.** No gateway producer writes to `orders.inbound` yet, and settlement and market data do not yet consume the engine's Kafka topics (single-node mode wires them in process).
- **WebSocket scale is unproven past 1,000 sockets.** Every run that connected delivered all frames, but the JDK `HttpClient` load generator fails to connect in about 1 of 5 runs on Windows. A Netty-based load client is the next step.
- **Deep books are not benchmarked.** Inserting a new price level walks the sorted list, O(levels); benchmarks use ~100 levels.
- **MARKET buy spending cap** is reserved by the risk engine but not enforced by the matcher.
- **Output-event loss on crash** is prevented by flushing before every snapshot and offset commit, but not yet fault-injected.
- **Prometheus and Grafana** are configured but not verified live.

## Engineering notes: bugs found and fixed

- **Double-spend on cancel** after a partial fill: holds never shrank on trades. Fixed test-first; trades now consume holds and finished orders release the remainder in both books.
- **Restart lost the order book:** the Kafka consumer never loaded its snapshot and trusted the group's committed offset. Fixed with restore + explicit seek; proven by the kill test.
- **Ledger deadlocks:** rows were locked buyer-first instead of in a global order. Fixed with ordered locking; SERIALIZABLE was then replaced after it failed live under contention.
- **The compose stack had never started:** `redis:7.8-alpine` does not exist and PostgreSQL 18 needs a different volume path.
- **Settlement looked 4× slower than it was:** traced with `pgbench` to Docker Desktop's Windows port forwarder (5.1 ms per transaction inside the container vs 63.6 ms through it), not the code.
- Earlier: a cross-thread visibility race on `lastProcessedSequence` (fixed with release/acquire ordering) and `TreeMap` boxing on the hot path (replaced by a zero-allocation ladder; see ADR 0008).

## Design docs

Every design decision, with the options that were rejected and why, is in [docs/adr](docs/adr/README.md).

## License

[MIT](LICENSE) © Rohith Rajan V

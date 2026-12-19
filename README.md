# Vortex

Event-sourced, low-latency order matching engine and exchange backend built on Java 25 LTS, LMAX Disruptor `4.0.0`, Agrona `2.7.1`, and Apache Kafka `4.4.0` (KRaft).

## Architecture Decision Records (ADRs)

Every architectural, concurrency, data-structure, and trade-off decision is recorded in [docs/adr/](docs/adr/README.md):
- [ADR 0001: Core Technology Stack & Architecture Baseline](docs/adr/0001-tech-stack.md)
- [ADR 0002: Phase 1 — Lock-Free Matching Engine Core](docs/adr/0002-matching-engine-core.md)
- [ADR 0003: Phase 2 — Event Sourcing, Snapshotting & Crash Recovery](docs/adr/0003-kafka-event-sourcing.md)
- [ADR 0004: Phase 3 — API Gateway, Pre-Trade Risk & ACID Double-Entry Settlement](docs/adr/0004-perimeter-risk-and-settlement.md)
- [ADR 0005: Phase 4 — Market Data Fan-Out & Observability](docs/adr/0005-market-data-and-observability.md)
- [ADR 0006: Phase 5 — Runnable Exchange Runtime, CI & G1GC vs ZGC Tuning](docs/adr/0006-end-to-end-runtime-and-zgc-tuning.md)
- [ADR 0007: Phase 6 — Real JDBC, Redis Lua, Netty WebSocket, gRPC & OpenTelemetry Adapters](docs/adr/0007-production-adapters-grpc-websocket-otel.md)
- [ADR 0008: Phase 7 — Zero-Allocation `PrimitivePriceLadder`, Retry Hardening & Multi-Socket WS Proof](docs/adr/0008-zero-allocation-ladder-and-hardening.md)

## Modules (All 7 Phases Built & Verified)

| Module | Phase | Responsibility | Tests |
| :--- | :--- | :--- | ---: |
| `vortex-contracts` | 2, 6 | Kafka topics, symbol config, event records, binary `VortexWireCodec`, `vortex.proto` | 2 |
| `vortex-matching-engine` | 1–2, 7 | Disruptor `4.0.0` ring buffer, zero-alloc `PrimitivePriceLadder` + fixed-point `OrderBook`, pools, SHA-256 `FileSnapshotStore`, Kafka `4.4.0` adapter, crash-recovery replay | 18 |
| `vortex-risk-engine` | 3, 6 | Redis Lua balance-hold scripts + Lettuce `7.9.0` `RedisBalanceHoldStore` + `PreTradeRiskService` | 3 |
| `vortex-settlement-service` | 3, 6–7 | PostgreSQL `18.7` `schema.sql`, JDBC `42.7.15` `PostgresSettlementRepository`, `SerializableRetry` (`40001`/`40P01`), `DoubleEntryLedgerService`, `ReconciliationWorker` | 6 |
| `vortex-api-gateway` | 3, 6 | HS256 `JwtVerifier`, Redis Lua `RedisPerimeterClient`, `ApiGatewayPipeline`, gRPC `1.86.0` `VortexGrpcServer`, OpenTelemetry `1.69.0` `VortexTracer` | 3 |
| `vortex-market-data-gateway` | 4, 6–7 | `L2OrderBookView`, backpressure `MarketDataBroadcaster`, Netty `4.2.22` `MarketDataWebSocketServer`, `WebSocketLoadBenchmark`, `VortexMetrics` | 4 |
| `vortex-exchange-app` | 5 | Runnable Virtual-Thread HTTP server (`VortexHttpServer`), full end-to-end node (`VortexExchangeNode`), HTTP integration test, G1GC vs ZGC & 10k-subscriber `ScaleBenchmark` | 1 |

Test suite: **47 tests**. `mvn test` runs 40 and skips the 7 live-infrastructure tests; `VORTEX_LIVE=1` runs all 47 against the Docker stack (all pass, 2026-12-19).

## Verified Results (live Docker stack, 2026-12-19)

Measured on an Intel Core i5-1345U laptop (10 cores / 12 threads, 32 GB), Windows 11, Java 25.0.4.1. Details and method: [ADR 0009](docs/adr/0009-live-infra-verification.md).

| Claim | Evidence |
| :--- | :--- |
| **Crash recovery, zero state drift** | 300,000 orders; engine run as a separate OS process and force-killed at offset 150,417 (no shutdown hooks, no final snapshot). Restart loaded the snapshot at 150,000, replayed 150,000 records from Kafka in 2.3–4.4 s (two runs), and rebuilt a book identical to a crash-free reference: 75,673 bids, 74,961 asks, 28,983 trades with the same ids. |
| **No double-spend** | Partial fill + cancel, price improvement and reused order ids keep the risk store and the ledger equal to the unit (`HoldAccountingTest`, mutation-checked). |
| **Atomic pre-trade holds (Redis Lua)** | 16,000 concurrent reserves from 32 threads on funds for exactly 1,428 holds: exactly 1,428 succeed, 0 overspend. |
| **Exactly-once, balanced ledger (PostgreSQL)** | 2,000 trades settled by 16 threads across 20 hot accounts: 0 deadlocks, funds conserved, every trade's legs sum to 0, 0 drift; redelivered events are ignored. |
| **Settlement throughput** (HikariCP pool, client inside the Docker network, 3 runs) | 472–488 trades/s on 20 hot accounts, 704–935 on 200 accounts, 866–1,069 with no row contention; 11.6–12.8 ms per settlement. |
| **Matching speed** (median of 5 runs) | Raw book 3.73M orders/s, p99 0.7 µs, p99.9 2.4 µs. Disruptor at a steady 250k orders/s: p99 16.8 µs, p99.9 139 µs. Disruptor peak 4.27M orders/s. |

**Known limits (not yet resume claims):** settlement measured from Windows through Docker Desktop's port forwarder is ~3.6× slower than from inside the Docker network (the same transaction: 5.1 ms in-container vs 63.6 ms via the forwarder), so only in-network numbers are quoted; WebSocket scale beyond 1,000 real sockets is unproven (the JDK test client fails to connect in about 1 of 5 runs on Windows); the book benchmark uses ~100 price levels, so deep-book insert cost is not measured.

## Earlier Benchmark Notes (Phase 7, superseded by the verified table above)

The original Phase 7 run reported 4.67M raw ops/s and a paced p99.9 of 173.6 µs; the 5-run medians above are the numbers to quote. The 10k-subscriber fan-out figure (11.6M msgs/s, 50 slow consumers evicted) is an **in-process** broadcaster test with no sockets.

## What Broke & How We Fixed It
- **Cross-thread JMM visibility race (`OrderBook.lastProcessedSequence`):** Plain `long` written at the *start* of `process()` let `awaitProcessed()` observe sequence numbers before trades completed. Fixed with `AtomicLong.setRelease(seq)` inside `finally` + `getAcquire()` and a 1,000-pair regression test ([ADR 0002](docs/adr/0002-matching-engine-core.md)).
- **`TreeMap<Long>` hot-path boxing (`23.16 B/op`):** Replaced with `PrimitivePriceLadder` (Agrona `Long2ObjectHashMap` + intrusive sorted `PriceLevel` list) and pre-sized maps, dropping steady-state allocation to **160 bytes across 1M ops (`0.00 B/op`)** and cutting paced `p99.9` **50×** (`8.75 ms` → `173.6 µs`) under ZGC ([ADR 0008](docs/adr/0008-zero-allocation-ladder-and-hardening.md)).
- **OTel test shutdown trap (`InMemorySpanExporter`):** Closing `SdkTracerProvider` cleared buffered spans before assertion. Fixed with `forceFlush()` + read before `close()` ([ADR 0007](docs/adr/0007-production-adapters-grpc-websocket-otel.md)).
- **Netty transitive minor version skew:** Lettuce `7.9` pulls Netty `4.2.17` while `netty-codec-http` uses `4.2.22`; keep separate service JVMs or import `netty-bom` in parent POM ([ADR 0008](docs/adr/0008-zero-allocation-ladder-and-hardening.md)).

See [ADR 0002](docs/adr/0002-matching-engine-core.md), [ADR 0006](docs/adr/0006-end-to-end-runtime-and-zgc-tuning.md), and [ADR 0008](docs/adr/0008-zero-allocation-ladder-and-hardening.md) for exact conditions and methodology.

## Run Locally

Copy `.env.example` to `.env` and fill strong secrets before starting Docker Compose.

```powershell
# Unit + integration suite (no Docker needed; live tests are skipped)
mvn test

# Live suite against Kafka, PostgreSQL and Redis (needs .env and the Docker stack)
docker compose up -d kafka postgres redis
# (for settlement throughput, run the same tests from a container on the compose network:
#  docker run --rm --network vortex_default -v ${PWD}:/src -v $HOME/.m2:/root/.m2 -w /src -e VORTEX_LIVE=1
#    -e VORTEX_DB_URL=jdbc:postgresql://postgres:5432/vortex -e VORTEX_DB_USER -e VORTEX_DB_PASSWORD
#    eclipse-temurin:25-jdk sh ./mvnw -o test -pl vortex-settlement-service)
$env:VORTEX_LIVE = "1"; Get-Content .env | ForEach-Object { $k, $v = $_ -split '=', 2; if ($k -and $k -notmatch '^#') { Set-Item "env:$k" $v } }
mvn test

# Run Phase 1 matching benchmark
mvn compile
java -Xms512m -Xmx512m -XX:+AlwaysPreTouch -cp "vortex-matching-engine/target/classes;$env:USERPROFILE/.m2/repository/com/lmax/disruptor/4.0.0/disruptor-4.0.0.jar;$env:USERPROFILE/.m2/repository/org/agrona/agrona/2.7.1/agrona-2.7.1.jar;$env:USERPROFILE/.m2/repository/org/hdrhistogram/HdrHistogram/2.2.2/HdrHistogram-2.2.2.jar" com.vortex.matching.bench.MatchingEngineBenchmark

# Start infra stack (Kafka 4.4.0 KRaft, PostgreSQL 18.7, Redis 7.4.8, Prometheus, Grafana)
docker compose up -d
```

Prometheus and Grafana scraping have not been verified live yet; Kafka, PostgreSQL and Redis have (see Verified Results).

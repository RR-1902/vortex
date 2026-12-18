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

Total verified reactor suite: **37 tests run, 0 failed, 0 errors, BUILD SUCCESS**.

## Benchmark Summary (Java 25.0.4.1, 2026-12-19)

| Workload | Throughput | p50 | p99 | p99.9 | Max |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Hot-path allocation (`AllocProbe`, 1M ops) | **0.00 B/op** (160 B total) | — | — | — | *(down from 23.16 B/op)* |
| Raw `OrderBook` (`PrimitivePriceLadder`, 1M ops) | **4,670,697 ops/sec** | **0.100 µs** | **0.600 µs** | **1.900 µs** | **0.129 ms** |
| Disruptor `4.0` peak saturated (1M ops) | **4,905,833 ops/sec** | *(full-ring queue)* | *(full-ring queue)* | *(full-ring queue)* | *(full-ring queue)* |
| Disruptor `4.0` paced @ 250k/s (**ZGC**) | **249,989 ops/sec** | **0.300 µs** | **25.311 µs** | **173.567 µs** | **1.188 ms** |
| Real TCP Netty WS (1,000 sockets × 100 ticks) | **145,706 frames/sec** | — | — | — | 100,000/100,000 delivered |
| In-process Fan-Out (10k subs, 50 slow) | **11,624,110 msgs/sec** | — | — | — | 50/50 slow evicted |

## What Broke & How We Fixed It
- **Cross-thread JMM visibility race (`OrderBook.lastProcessedSequence`):** Plain `long` written at the *start* of `process()` let `awaitProcessed()` observe sequence numbers before trades completed. Fixed with `AtomicLong.setRelease(seq)` inside `finally` + `getAcquire()` and a 1,000-pair regression test ([ADR 0002](docs/adr/0002-matching-engine-core.md)).
- **`TreeMap<Long>` hot-path boxing (`23.16 B/op`):** Replaced with `PrimitivePriceLadder` (Agrona `Long2ObjectHashMap` + intrusive sorted `PriceLevel` list) and pre-sized maps, dropping steady-state allocation to **160 bytes across 1M ops (`0.00 B/op`)** and cutting paced `p99.9` **50×** (`8.75 ms` → `173.6 µs`) under ZGC ([ADR 0008](docs/adr/0008-zero-allocation-ladder-and-hardening.md)).
- **OTel test shutdown trap (`InMemorySpanExporter`):** Closing `SdkTracerProvider` cleared buffered spans before assertion. Fixed with `forceFlush()` + read before `close()` ([ADR 0007](docs/adr/0007-production-adapters-grpc-websocket-otel.md)).
- **Netty transitive minor version skew:** Lettuce `7.9` pulls Netty `4.2.17` while `netty-codec-http` uses `4.2.22`; keep separate service JVMs or import `netty-bom` in parent POM ([ADR 0008](docs/adr/0008-zero-allocation-ladder-and-hardening.md)).

See [ADR 0002](docs/adr/0002-matching-engine-core.md), [ADR 0006](docs/adr/0006-end-to-end-runtime-and-zgc-tuning.md), and [ADR 0008](docs/adr/0008-zero-allocation-ladder-and-hardening.md) for exact conditions and methodology.

## Run Locally

Copy `.env.example` to `.env` and fill strong secrets before starting Docker Compose.

```powershell
# Run full 6-module test suite
mvn test

# Run Phase 1 matching benchmark
mvn compile
java -Xms512m -Xmx512m -XX:+AlwaysPreTouch -cp "vortex-matching-engine/target/classes;$env:USERPROFILE/.m2/repository/com/lmax/disruptor/4.0.0/disruptor-4.0.0.jar;$env:USERPROFILE/.m2/repository/org/agrona/agrona/2.7.1/agrona-2.7.1.jar;$env:USERPROFILE/.m2/repository/org/hdrhistogram/HdrHistogram/2.2.2/HdrHistogram-2.2.2.jar" com.vortex.matching.bench.MatchingEngineBenchmark

# Start infra stack (Kafka 4.4.0 KRaft, PostgreSQL 18.7, Redis 7.8, Prometheus, Grafana)
docker compose up -d
```

Note: Live Docker Compose integration tests (Kafka broker kill/restart, Redis Lua scripts, PostgreSQL schema, Prometheus/Grafana scraping) have not yet been executed on this machine because Docker Desktop daemon was not running during the build.

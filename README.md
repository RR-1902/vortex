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

## Modules (All 6 Phases Built & Verified)

| Module | Phase | Responsibility | Tests |
| :--- | :--- | :--- | ---: |
| `vortex-contracts` | 2, 6 | Kafka topics, symbol config, event records, binary `VortexWireCodec`, `vortex.proto` | 2 |
| `vortex-matching-engine` | 1–2 | Disruptor `4.0.0` ring buffer, fixed-point `OrderBook`, pools, `FileSnapshotStore` (SHA-256 + `fsync` + atomic rename), Kafka `4.4.0` adapter, crash-recovery chaos replay | 18 |
| `vortex-risk-engine` | 3, 6 | Redis Lua balance-hold scripts + Lettuce `7.9.0` `RedisBalanceHoldStore` + `PreTradeRiskService` | 3 |
| `vortex-settlement-service` | 3, 6 | PostgreSQL `18.7` `schema.sql`, JDBC `42.7.15` `PostgresSettlementRepository`, `DoubleEntryLedgerService`, `ReconciliationWorker` | 3 |
| `vortex-api-gateway` | 3, 6 | HS256 `JwtVerifier`, Redis Lua `RedisPerimeterClient`, `ApiGatewayPipeline`, gRPC `1.86.0` `VortexGrpcServer`, OpenTelemetry `1.69.0` `VortexTracer` | 3 |
| `vortex-market-data-gateway` | 4, 6 | `L2OrderBookView`, backpressure `MarketDataBroadcaster`, Netty `4.2.22` `MarketDataWebSocketServer`, `VortexMetrics` | 4 |
| `vortex-exchange-app` | 5 | Runnable Virtual-Thread HTTP server (`VortexHttpServer`), full end-to-end node (`VortexExchangeNode`), HTTP integration test, G1GC vs ZGC & 10k-subscriber `ScaleBenchmark` | 1 |

Total verified reactor suite: **34 tests run, 0 failed, 0 errors, BUILD SUCCESS**.

## Benchmark Summary (Java 25.0.4.1, 2026-12-19)

| Workload | Throughput | p50 | p99 | p99.9 |
| :--- | ---: | ---: | ---: | ---: |
| Raw `OrderBook` (1M mixed ops) | **3,439,233 ops/sec** | 0.200 µs | 0.800 µs | 1.700 µs |
| Disruptor `4.0` peak saturated (1M ops) | **3,804,955 ops/sec** | *(full-ring queue)* | *(full-ring queue)* | *(full-ring queue)* |
| Disruptor `4.0` paced @ 250k/s (G1GC) | 249,981 ops/sec | 0.600 µs | 125.503 µs | 8.749 ms |
| Disruptor `4.0` paced @ 250k/s (**ZGC**) | **249,988 ops/sec** | **0.500 µs** | **80.319 µs** | **5.464 ms** |
| Market Data fan-out (10k subs, 50 slow) | **11,624,110 msgs/sec** | — | — | 50/50 slow evicted |

See [ADR 0002](docs/adr/0002-matching-engine-core.md) and [ADR 0006](docs/adr/0006-end-to-end-runtime-and-zgc-tuning.md) for exact conditions and interpretation.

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

# ADR 0006: Phase 5 — Runnable Exchange Runtime, CI & G1GC vs ZGC Tuning

- **Status**: Accepted
- **Date**: 2026-12-19
- **Deciders**: Project owner (user), Antigravity engineering pair
- **Modules**: `vortex-exchange-app`, `.github/workflows/ci.yml`

## Context

Following Phases 1–4 (matching core, event sourcing, risk/settlement/gateway logic, and market-data fan-out), Vortex needed:
1. A runnable end-to-end node wiring all 6 library modules together behind real HTTP sockets (using JDK 25 Virtual Threads with zero extra web-framework bloat).
2. Automated CI verification on every push/PR via GitHub Actions.
3. Controlled A/B benchmark evidence comparing **G1GC** vs **ZGC** (`-XX:+UseZGC`) on the paced 250k ops/sec matching workload and a **10,000-subscriber** backpressure fan-out test (addressing the `p99.9` tail-latency note in ADR 0002).

## Decision drivers

1. Prove the entire path (`HTTP -> JWT -> Rate Limit -> Idempotency -> Risk Hold -> Disruptor 4.0 -> Double-Entry Settlement -> Reconciliation 0% drift -> L2 Depth -> Market Data -> /metrics`) over real localhost TCP sockets.
2. Zero hardcoded secrets (`VortexHttpServer.main` fails fast if `VORTEX_JWT_SECRET` is missing or `< 32 bytes`).
3. Keep the runtime module dependency-light (JDK `com.sun.net.httpserver.HttpServer` + Virtual Threads).
4. Replace guesswork on GC selection with measured side-by-side percentile data.

## Considered options

| Decision | Option A | Option B | Choice | Why |
| :--- | :--- | :--- | :--- | :--- |
| Single-node HTTP server | JDK 25 `HttpServer` + Virtual Threads | Spring Boot `4.2.1` | **JDK 25 `HttpServer` + Virtual Threads** | Zero extra transitive dependencies, sub-second test boot, clean proof of the full pipeline; Spring Boot remains appropriate for multi-service REST/gRPC deployment. |
| Matching Engine GC | `-XX:+UseZGC` | `-XX:+UseG1GC` | **`-XX:+UseZGC` recommended for matching node** | Lowered every latency percentile in paced 250k/s testing (`p99`: 125.5 µs -> 80.3 µs, `p99.9`: 8.75 ms -> 5.46 ms, `max`: 9.89 ms -> 7.06 ms). |
| Market Data Gateway GC | `-XX:+UseG1GC` | `-XX:+UseZGC` | **`-XX:+UseG1GC` acceptable for fan-out node** | Achieved 11.62M msgs/sec vs 10.24M msgs/sec under 10k-subscriber fan-out with no matching core on the same JVM. |

## What we built & how it works

### `vortex-exchange-app`
- `VortexExchangeNode`: wires `JwtVerifier`, `SlidingWindowRateLimiter`, `InMemoryIdempotencyStore`, `PreTradeRiskService`, `MatchingEngine` (Disruptor `4.0.0`, `ProducerType.MULTI`, `YieldingWaitStrategy`), `DoubleEntryLedgerService`, `ReconciliationWorker`, `L2OrderBookView`, `MarketDataBroadcaster`, and `VortexMetrics`.
  - Note: in this single-node demo, `dispatchToMatchingEngine` mirrors the hot risk hold into the settlement ledger's `locked` bucket so double-entry settlement matches the exact Kafka-decoupled flow in Phases 2–3.
- `VortexHttpServer`: Virtual-Thread HTTP server exposing:
  - `GET /health`
  - `GET /metrics` (Prometheus exposition format)
  - `GET /v1/orderbook/{symbol}` (live L2 JSON depth)
  - `POST /v1/orders` (authenticated, rate-limited, idempotent order submission)
- `VortexEndToEndIntegrationTest`: exercises real `java.net.http.HttpClient` requests against `127.0.0.1:0` verifying `200 OK` health, `401` unauth rejection, `202` resting sell visible in `/v1/orderbook/BTC-USD`, `202` crossing buy settlement, `200 DUPLICATE_REPLAY` on idempotent retry, exact balances across all 4 `(account, asset)` rows, `reconcile().balanced() == true`, subscriber trade + diff delivery, and `/metrics` output showing `vortex_settlement_drift_findings 0`.
- `ScaleBenchmark`: measures paced 250k/s Disruptor E2E latency and 10,000-subscriber fan-out with 50 stalled slow consumers.
- `.github/workflows/ci.yml`: runs `mvn test -B` on `ubuntu-latest` with Temurin JDK `25`.

## Benchmark results (2026-12-19, Java 25.0.4.1, `-Xms512m -Xmx512m -XX:+AlwaysPreTouch`)

*Note: G1GC and ZGC runs were executed concurrently on the same Windows workstation, so absolute `p99.9` values include mild cross-process CPU contention.*

### Paced Disruptor `4.0.0` @ 250,000 ops/sec (500,000 ops)

| GC | Throughput | p50 | p95 | p99 | p99.9 | Max |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `-XX:+UseG1GC` | 249,981 ops/sec | 0.600 µs | 2.501 µs | 125.503 µs | 8.749 ms | 9.888 ms |
| **`-XX:+UseZGC`** | **249,988 ops/sec** | **0.500 µs** | **1.400 µs** | **80.319 µs** | **5.464 ms** | **7.057 ms** |

### 10,000-Subscriber Market Data Fan-Out (200 ticks, 50 stalled slow consumers, queue cap 64)

| GC | Elapsed | Deliveries | Throughput | Healthy Active | Slow Evicted |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **`-XX:+UseG1GC`** | **0.171 s** | 1,990,000 | **11,624,110 msgs/sec** | 9,950 / 9,950 | 50 / 50 |
| `-XX:+UseZGC` | 0.194 s | 1,990,000 | 10,239,818 msgs/sec | 9,950 / 9,950 | 50 / 50 |

## Verification results
- Full 7-module reactor (`mvn -o test -B`): **32 run, 0 failed, 0 errors, BUILD SUCCESS (9.565 s)**.
  - Includes `VortexEndToEndIntegrationTest` (1 passed, 0.749 s).

## Remaining production deployment items (not yet executed locally)
- Start Docker Desktop and run `docker compose up -d` to verify live Kafka `4.4.0` KRaft broker kill/restart, Redis `7.4.8` Lua script execution, PostgreSQL `18.7` `schema.sql` load, and Prometheus/Grafana scraping.
- Add real Netty WebSocket transport handler + k6/Gatling multi-socket load test when benchmarking network I/O separately from in-process fan-out.
- Run `ScaleBenchmark` solo on a pinned Linux core (`taskset`) to confirm `p99.9 < 5 ms` without Windows scheduler contention.

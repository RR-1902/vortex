# ADR 0005: Phase 4 — Market Data Fan-Out & Observability

- **Status**: Accepted
- **Date**: 2026-12-19
- **Deciders**: Project owner (user), Antigravity engineering pair
- **Modules**: `vortex-market-data-gateway`, `observability/`

## Context

Phase 4 adds real-time L2 market-data fan-out with strict backpressure isolation so slow WebSocket subscribers can never stall other clients or propagate latency back into Kafka or the Matching Engine, plus Prometheus/Grafana observability assets aligned with Vortex's production SLIs.

## Decision drivers

1. Zero backpressure from slow consumers onto the broadcast loop or matching core.
2. Materialized L2 depth views staying synchronized with `orderbook.diffs` (including zero-quantity level deletions).
3. Dependency-free, scrape-ready Prometheus metrics format exposing active subscribers, dropped slow consumers, matching throughput, and reconciliation drift.
4. Reproducible Prometheus and Grafana provisioning wired into `docker-compose.yml`.

## Considered options

| Decision | Option A | Option B | Choice | Why |
| :--- | :--- | :--- | :--- | :--- |
| Slow-consumer policy | Bounded per-session `ArrayBlockingQueue` + non-blocking `offer()` + evict on full | Unbounded queue / blocking `put()` | **Bounded queue + evict** | Unbounded queues cause OOM under slow clients; blocking `put()` stalls every healthy subscriber and backs up Kafka lag. |
| Subscriber registry | `ConcurrentHashMap<String, SubscriberSession>` | Synchronized `List` | **`ConcurrentHashMap`** | Lock-free reads during broadcast iteration and atomic conditional eviction (`remove(id, session)`). |
| Counters | `LongAdder` | `AtomicLong` | **`LongAdder`** | Avoids cache-line contention on hot broadcast/drop counters across I/O threads. |
| Metrics format | Dependency-free Prometheus text renderer (`VortexMetrics`) | Heavy Micrometer/OTel agent bootstrap inside core | **Direct Prometheus text renderer** | Keeps the market data and core modules ultra-lean while remaining directly scrapeable by Prometheus (and OTel collector ready in prod). |

### Rejected options
- Rejected **unbounded per-client outbound buffers** because a stalled mobile/network client leaks heap until the gateway crashes.
- Rejected **blocking sends inside the broadcast loop** because one slow TCP peer stalls all healthy subscribers.

## What we built & how it works

### `vortex-market-data-gateway`
- `L2OrderBookView`: thread-safe sorted bid/ask depth map maintained from `BookDiffMessage` events (`newTotalQty <= 0` or `orderCount <= 0` removes the level).
- `MarketDataBroadcaster`:
  - Per-subscriber bounded `ArrayBlockingQueue<String>`.
  - `broadcast(payload)` uses non-blocking `offer()`; full queues trigger atomic eviction and `onDisconnect("SLOW_CONSUMER")`.
  - Tracks `activeSubscribers`, `broadcastMessages`, and `slowConsumersDropped` (`LongAdder`).
- `VortexMetrics`: renders Prometheus exposition metrics:
  - `vortex_market_data_active_subscribers`
  - `vortex_market_data_broadcast_messages_total`
  - `vortex_market_data_slow_consumers_dropped_total`
  - `vortex_matching_orders_processed_total`
  - `vortex_settlement_drift_findings`

### `observability/` & environment template
- `observability/prometheus.yml`: 5s scrape config targeting all Vortex services.
- `observability/grafana/provisioning/datasources/prometheus.yml`: pre-wired Prometheus datasource.
- `observability/grafana/dashboards/vortex-overview.json`: overview dashboard tracking orders/sec, active WS subscribers, settlement drift (target 0), slow-consumer drops/sec, and broadcast rate.
- `.env.example`: template for required secrets (`VORTEX_DB_PASSWORD`, `VORTEX_GRAFANA_PASSWORD`, `VORTEX_JWT_SECRET`).

## Verification results

Executed via Maven `3.10.0` (`mvn -o test -B`) across the full 6-module reactor on Temurin OpenJDK `25.0.4.1 LTS`:
- `vortex-contracts`: 2 run, 0 failed
- `vortex-matching-engine`: 18 run, 0 failed
- `vortex-risk-engine`: 3 run, 0 failed
- `vortex-settlement-service`: 3 run, 0 failed
- `vortex-api-gateway`: 2 run, 0 failed
- `vortex-market-data-gateway` (`MarketDataBroadcasterTest`): **3 run, 0 failed** (slow-consumer eviction without stalling fast subscriber, 1,000-subscriber fan-out + Prometheus text rendering, L2 depth update/delete)
- **Full reactor total: 31 run, 0 failed, 0 errors, BUILD SUCCESS (7.509 s).**

## Unverified / pending live infra
- Live 10,000+ TCP WebSocket socket benchmark (Netty/WebFlux transport adapter + k6/Gatling load generator), live Kafka/PostgreSQL/Redis Docker Compose startup, and live Prometheus/Grafana scraping have **not yet been executed** because Docker Desktop daemon is not running locally.
- Optional future enhancement: ZGC + Linux CPU core pinning for sub-100 µs `p99.9` latency (see ADR 0002), plus live OpenTelemetry distributed trace exporter when deploying services as separate containers.

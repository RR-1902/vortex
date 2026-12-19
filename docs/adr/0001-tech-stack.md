# ADR 0001: Core Technology Stack & Architecture Baseline

- **Status**: Accepted
- **Date**: 2026-12-19
- **Deciders**: Project owner (user), Antigravity engineering pair

## Context

Vortex is a single-developer, production-grade financial exchange backend designed to demonstrate lock-free concurrency, deterministic event sourcing, CQRS, strict idempotency, ACID double-entry settlement, and backpressure-aware WebSocket fan-out.

Target benchmarks from the project specification:
- Matching core throughput: >= 100,000 orders/sec (single-symbol partition)
- Matching core latency: p99 < 2 ms, p99.9 < 5 ms (in-memory ring buffer)
- End-to-end API-to-match latency: p99 < 15 ms under 10k TPS sustained load
- Market data fan-out: 10,000+ concurrent WebSocket subscribers with zero backpressure on the matching core
- Crash recovery: 0 lost orders and 0% state drift after killing the matching engine mid-load (verified via Kafka replay)

Local workstation constraints observed on 2026-12-19:
- OS: Windows
- Installed: Eclipse Adoptium Temurin OpenJDK `25.0.4.1 LTS`, Docker `29.8.2`, Git, Node.js, Python 3.12, existing `~/.m2` Maven cache.
- Not installed: Go, global `mvn`, global `gradle`.

## Decision drivers

1. Ultra-low, predictable tail latency on the single-threaded matching core hot path (avoid lock contention, autoboxing, and GC pauses).
2. Deterministic replayability from an append-only event log (Kafka partitioned by `symbol`).
3. Strict financial correctness: fixed-point integer arithmetic inside the core, ACID double-entry ledger with `processed_events` idempotency in PostgreSQL.
4. Zero-friction local reproducibility on the current workstation without installing a new language runtime or global build tool.
5. Current, actively maintained, non-EOL dependency versions verified against live release information as of December 2026.

## Considered options

| Layer | Option A | Option B | Choice | Why |
| :--- | :--- | :--- | :--- | :--- |
| Core language & runtime | Java 25 LTS (Temurin `25.0.4.1`) | Go (custom lock-free ring buffer) | **Java 25 LTS** | Temurin JDK 25 is already installed locally; mature Disruptor 4.0 and Agrona ecosystems eliminate custom lock-free ring-buffer bugs. |
| Matching engine ring buffer | LMAX Disruptor `4.0.0` | Custom `AtomicLongArray` / Java `BlockingQueue` | **LMAX Disruptor `4.0.0`** | Battle-tested cache-line-padded ring buffer with zero-allocation pre-allocated event slots and explicit wait strategies. |
| Primitive collections (core) | Agrona `2.7.1` (`Long2ObjectHashMap`) | JDK `HashMap<Long, OrderNode>` | **Agrona `2.7.1`** | Avoids `Long` boxing allocations on every order insert/cancel lookup on the hot path; open-addressed primitive map with predictable memory layout. |
| Build tool | Maven Wrapper (`mvnw` / `mvnw.cmd`, Maven `3.9.16`, Wrapper `3.3.4`) | Gradle Wrapper (`gradlew`) | **Maven Wrapper** | Matches existing `~/.m2` cache on workstation, requires zero global install, simple deterministic multi-module POM. |
| Microservices & API (Phase 3) | Spring Boot `4.2.1` (Spring Framework 7, Jakarta EE 11, Virtual Threads) + gRPC | Spring Boot `3.5.x` | **Spring Boot `4.2.1`** | First-class Java 25 LTS support; Spring Boot 3.5.x reached OSS EOL. |
| WebSocket gateway (Phase 4) | Netty / Spring WebFlux | Servlet blocking WebSockets | **Netty (via Spring WebFlux / raw Netty)** | Non-blocking event-loop fan-out with explicit bounded outbound write queues per client. |
| Event log (Phase 2+) | Apache Kafka `4.4.0` (KRaft mode) | Kafka `3.9.x` (ZooKeeper) | **Apache Kafka `4.4.0` (KRaft)** | ZooKeeper was removed entirely in Kafka 4.0; KRaft simplifies Docker Compose and matches current production Kafka. |
| Settlement database (Phase 3) | PostgreSQL `18.7` (fallback compatible with `17.12`) | PostgreSQL `19` | **PostgreSQL `18.7`** | Current stable mainstream release under 5-year support with mature JDBC/container tooling; PG 19 (released Nov 2026) is very fresh with less community battle-testing. |
| Risk & rate-limit cache (Phase 3) | Redis `7.4.x` (Lua scripts) | Redis `8.12.x` | **Redis `7.4.x`** (corrected in ADR 0009: `7.8` never existed) | Proven, widely supported for atomic Lua balance holds and sliding-window rate limits; avoids unnecessary licensing/migration surprises while keeping wire compatibility with Redis 8. |
| Unit testing | JUnit Jupiter `6.1.3` | JUnit `5.x` | **JUnit Jupiter `6.1.3`** | Current latest stable release on Maven Central (Java 17+ baseline). |
| Latency benchmarking | HdrHistogram `2.2.2` | Naive `Arrays.sort` or average-only timing | **HdrHistogram `2.2.2`** | Captures accurate p50/p95/p99/p99.9/p99.99/max histograms across millions of samples with negligible overhead and optional coordinated-omission correction. |
| Observability (Phase 4) | OpenTelemetry + Prometheus + Grafana | Custom log-only metrics | **OpenTelemetry + Prometheus + Grafana** | End-to-end distributed trace propagation (REST -> gRPC -> Kafka -> Matching -> Postgres) and latency histograms. |
| Local infra | Docker Compose | Manual host installs | **Docker Compose** | Docker `29.8.2` is installed locally; reproducible single-command infra for Kafka, Postgres, Redis, Prometheus, Grafana. |

### Rejected options
- Rejected **Go** because Go is not installed on this workstation, and Vortex's matching core directly benefits from battle-tested LMAX Disruptor `4.0.0` and Agrona `2.7.1` instead of hand-rolling a lock-free ring buffer and cache-line padding from scratch.
- Rejected **Spring Boot `3.5.x`** because OSS support has reached EOL; Spring Boot `4.2.1` provides native Java 25 LTS support.
- Rejected **Java `BlockingQueue` / synchronized locks** for the matching core because mutex contention, thread wake-up overhead, and GC allocations violate the sub-2ms p99 latency budget and defeat the core design goal.
- Rejected **JDK `HashMap<Long, OrderNode>`** on the matching hot path because autoboxing every `long` orderId allocates short-lived heap objects under high TPS.
- Rejected **Kafka `3.9.x` with ZooKeeper** because ZooKeeper was removed starting in Kafka 4.0 and adds operational moving parts to Docker Compose.
- Rejected **PostgreSQL `19`** for now because it shipped in November 2026; PostgreSQL `18.7` is mature, boring, and proven for ACID financial ledgers.
- Rejected **Gradle** because Maven matches the existing `~/.m2` cache and provides straightforward, strict multi-module dependency pinning.

## Dependency freshness notes (verified 2026-12-19)
- `com.lmax:disruptor:4.0.0` — verified latest major release (requires Java 11+; `WorkerPool`/`WorkProcessor` removed, `ThreadFactory`-based constructors, `System.Logger` exception handlers).
- `org.agrona:agrona:2.7.1` — verified latest Maven Central release (Nov 2026).
- `org.hdrhistogram:HdrHistogram:2.2.2` — verified latest Maven Central release.
- `org.junit.jupiter:junit-jupiter:6.1.3` — verified latest stable Maven Central release (Java 17+ baseline).
- `org.apache.maven.plugins:maven-compiler-plugin:3.16.0` — verified latest.
- `org.apache.maven.plugins:maven-surefire-plugin:3.7.0` — verified latest.
- Apache Maven `3.9.16` + Maven Wrapper `3.3.4` — verified stable 3.9.x / 3.3.x releases.
- `org.apache.kafka:kafka-clients:4.4.0` — verified latest.
- Spring Boot `4.2.1` (Spring Framework 7, Jakarta EE 11) — verified latest stable.

## Project module layout (planned)

Modules are added as their phase starts so the build stays minimal and fast:
- `vortex-matching-engine/` (Phase 1–2): Zero-Spring pure Java 25 matching core, Disruptor ring buffer, order book, event publisher interface, snapshotter, unit tests, and benchmark harness.
- `vortex-contracts/` (Phase 2–3): Shared binary/Protobuf/Kafka event schemas.
- `vortex-api-gateway/` (Phase 3): REST/gRPC perimeter, JWT auth, Redis idempotency & Lua rate limiter.
- `vortex-risk-engine/` (Phase 3): Atomic Redis Lua pre-trade balance holds.
- `vortex-settlement-service/` (Phase 3): PostgreSQL double-entry ledger, `processed_events` idempotency, reconciliation worker.
- `vortex-market-data-gateway/` (Phase 4): Backpressure-aware WebSocket L2 fan-out.

## Capability gaps

Agent skills or tooling that may be useful in later phases (none block Phase 1):
1. `spring-boot` / `java-low-latency` / `kafka` best-practice skill — proposed search: `github-skill-forge` query `"java spring boot kafka"` before Phase 2/3.
2. `prometheus-grafana` / `opentelemetry` skill — proposed search: `github-skill-forge` query `"opentelemetry prometheus grafana"` before Phase 4.

## Risks & mitigations

| Risk | Likelihood | Mitigation |
| :--- | :--- | :--- |
| Windows sandbox blocks Maven Central downloads during verification | M | Run Maven dependency resolution/build once outside sandbox when downloading artifacts; keep offline `-o` builds inside sandbox afterward. |
| GC pauses spike p99.9 tail latency in JVM matching core | M | Use fixed-point `long` math, Agrona primitive maps, pre-allocated object pools, Disruptor pre-allocated event slots, and avoid per-order allocations; verify allocation behavior in benchmark runs. |
| `Spring Boot 4.2.1` / `JUnit 6.1.3` transitive version mismatch or breaking API | L | Phase 1 uses zero Spring dependencies (only Disruptor, Agrona, HdrHistogram, JUnit). Pin explicit versions in parent POM `dependencyManagement`. |
| Coordinated omission skews latency benchmarks | M | Measure both service-time (inside consumer) and scheduled-interval latency (submit time to processed time) using `HdrHistogram`. |
| `TreeMap` price-level lookup adds `Long` boxing if not careful | M | Record exact trade-off in ADR-0002; compare/benchmark and ensure intrusive doubly-linked list handles all FIFO/cancel ops in O(1). |

## Verification plan

1. **Phase 1 (immediate):**
   - `mvnw test` passes all unit tests covering price-time priority, LIMIT (GTC/IOC/FOK), MARKET, CANCEL, partial fills, price-level exhaustion, self-trade prevention, invalid input rejection, and pool exhaustion/reuse.
   - Disruptor end-to-end in-memory benchmark executes >= 1,000,000 commands across a single symbol partition and proves throughput >= 100,000 orders/sec and p99 < 2 ms (recorded verbatim in `docs/adr/0002-matching-engine-core.md`).
2. **Phase 2:** Kafka KRaft crash-recovery chaos test asserting 0 lost orders and identical order-book state after restart + replay.
3. **Phase 3:** Concurrent idempotency, Lua rate-limit, and double-entry settlement tests proving 0% ledger drift.
4. **Phase 4:** WebSocket fan-out load test with slow consumers and full OpenTelemetry + Prometheus/Grafana dashboards.

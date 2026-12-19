# ADR 0007: Phase 6 — Real JDBC, Redis Lua, Netty WebSocket, gRPC & OpenTelemetry Adapters

- **Status**: Accepted
- **Date**: 2026-12-19
- **Deciders**: Project owner (user), Antigravity engineering pair
- **Modules**: `vortex-contracts`, `vortex-risk-engine`, `vortex-settlement-service`, `vortex-api-gateway`, `vortex-market-data-gateway`

## Context

Following Phase 5 (single-node runtime + ZGC/fan-out benchmarks), we completed the remaining production transport and persistence adapters so Vortex no longer relies solely on in-memory test doubles:
1. Real **PostgreSQL `42.7.15` JDBC** transactional repository (`SERIALIZABLE` isolation, `processed_events`, row locking, double-entry ledger, transactional outbox, drift SQL query).
2. Real **Lettuce `7.9.0.RELEASE` Redis** clients executing our Lua scripts via `EVALSHA` with `EVAL` fallback on `NOSCRIPT`.
3. Real **Netty `4.2.22.Final` WebSocket TCP server** enforcing write-buffer watermarks for slow-consumer backpressure.
4. Real **gRPC `1.86.0` HTTP/2** order gateway service backed by canonical `vortex.proto` and zero-reflection `VortexWireCodec` marshalling (no native `protoc` binary required on Windows/CI).
5. Real **OpenTelemetry `1.69.0`** server span tracing wrapping gateway calls.
6. **Maven Wrapper** (`mvnw` / `mvnw.cmd`) so contributors can build/test with zero global Maven installation.

## Decision drivers

1. Keep verified, current late-2026 Maven Central versions pinned in the parent POM `dependencyManagement`.
2. Avoid fragile native `protoc` OS-binary downloads during Windows/CI builds while preserving real HTTP/2 gRPC transport and a canonical `.proto` contract.
3. Prevent slow WebSocket TCP peers from exhausting heap or blocking healthy subscribers via Netty `WRITE_BUFFER_HIGH_WATER_MARK` / `isWritable()` checks.
4. Eliminate Redis script re-upload overhead via `SCRIPT LOAD` + `EVALSHA`, recovering automatically from `RedisNoScriptException` (e.g., after Redis flush/failover).
5. Prevent PostgreSQL deadlocks and double-settlement via `SERIALIZABLE` isolation, `INSERT ... ON CONFLICT DO NOTHING` on `processed_events`, and `FOR UPDATE` row locking.

## Considered options

| Layer | Option A | Option B | Choice | Why |
| :--- | :--- | :--- | :--- | :--- |
| PostgreSQL driver | `org.postgresql:postgresql:42.7.15` (direct JDBC) | Hibernate / JPA ORM | **Direct JDBC** | Exact control over `TRANSACTION_SERIALIZABLE`, `FOR UPDATE`, `ON CONFLICT DO NOTHING`, and batch double-entry inserts with zero ORM magic. |
| Redis client | `io.lettuce:lettuce-core:7.9.0.RELEASE` | Jedis | **Lettuce `7.9.0.RELEASE`** | Netty-based non-blocking architecture, first-class `EVALSHA`/`SCRIPT LOAD`, thread-safe multiplexed connections. |
| WebSocket server | Netty `4.2.22.Final` (`MultiThreadIoEventLoopGroup` + `NioIoHandler`) | Blocking Servlet WS | **Netty `4.2.22.Final`** | Explicit outbound watermarks (`64 KB` high / `32 KB` low) and `isWritable()` eviction for zero-backpressure fan-out. |
| gRPC marshalling | `io.grpc:grpc-netty-shaded:1.86.0` + `VortexWireCodec` `MethodDescriptor` | `protobuf-maven-plugin` (`protoc` native binary) | **`VortexWireCodec` marshaller + canonical `vortex.proto`** | Runs real HTTP/2 gRPC identically on Windows/Linux/CI with zero native codegen failures and zero reflection. |
| Tracing | `io.opentelemetry:opentelemetry-sdk:1.69.0` | Custom log correlation IDs only | **OpenTelemetry SDK `1.69.0`** | Standard vendor-neutral tracing verified with `InMemorySpanExporter`; plug in OTLP exporter for Jaeger/Tempo/Grafana in prod. |

## What we built

- **`vortex-contracts/src/main/proto/vortex.proto`** — canonical Protobuf contract for `OrderGatewayService`.
- **`vortex-settlement-service`**: `PostgresSettlementRepository.java` (transactional `settleTrade` + `findAccountDrift` SQL).
- **`vortex-risk-engine`**: `RedisBalanceHoldStore.java` (Lettuce `EVALSHA` wrapper for `reserve_balance.lua` / `release_balance.lua`).
- **`vortex-api-gateway`**:
  - `RedisPerimeterClient.java` (Lettuce `EVALSHA` wrapper for `idempotency.lua` / `rate_limit.lua`).
  - `VortexTracer.java` (OpenTelemetry `1.69.0` span wrapper).
  - `VortexGrpcServer.java` (real HTTP/2 gRPC `1.86.0` server + client helper with `authorization` and `idempotency-key` metadata interceptors).
  - `VortexGrpcServerTest.java` (verified real HTTP/2 gRPC call, idempotent replay, and 2 exported `vortex.grpc.submit_order` spans).
- **`vortex-market-data-gateway`**:
  - `MarketDataWebSocketServer.java` (Netty `4.2.22.Final` WebSocket server at `/ws/v1/orderbook` with `WRITE_BUFFER_HIGH_WATER_MARK = 64 KB`).
  - `MarketDataWebSocketServerTest.java` (real JDK `HttpClient.newWebSocketBuilder()` TCP test receiving `diff` + `trade` frames).

## Defect caught & fixed during verification
- In `VortexGrpcServerTest`, reading `spanExporter.getFinishedSpanItems()` *after* `tracerProvider.close()` returned `0` spans because `InMemorySpanExporter.shutdown()` clears the buffer. Fixed by calling `tracerProvider.forceFlush()` and asserting the 2 spans *before* closing `tracerProvider`.

## Verification results
Executed via Maven `3.10.0` (`mvn test -B`) on Temurin OpenJDK `25.0.4.1 LTS`:
- `vortex-contracts`: **2 passed**
- `vortex-matching-engine`: **18 passed**
- `vortex-risk-engine`: **3 passed** (compiles against Lettuce `7.9.0.RELEASE`)
- `vortex-settlement-service`: **3 passed** (compiles against PostgreSQL JDBC `42.7.15`)
- `vortex-api-gateway`: **3 passed** (includes real HTTP/2 gRPC + OTel span test)
- `vortex-market-data-gateway`: **4 passed** (includes real TCP Netty `4.2.22.Final` WebSocket test)
- `vortex-exchange-app`: **1 passed** (real HTTP E2E node test)
- **Full reactor total: 34 run, 0 failed, 0 errors, BUILD SUCCESS (17.488 s).**

## Minor compiler warnings (tracked, non-blocking)
- `RedisPerimeterClient.java`: Lettuce `7.9` marks `setex` deprecated in favor of `set(key, val, SetArgs.Builder.ex(...))`.
- `MarketDataWebSocketServer.java`: Netty `4.2` marks `WRITE_BUFFER_HIGH_WATER_MARK` / `LOW` deprecated in favor of `WRITE_BUFFER_WATER_MARK`.

## Still requires running external servers (not executed locally)
- `PostgresSettlementRepository`, `RedisBalanceHoldStore`, `RedisPerimeterClient`, `KafkaEventPublisher`, and `KafkaMatchingConsumerLoop` have **not been executed against live Docker servers** because Docker Desktop is not running on this workstation. Run `docker compose up -d` (with `.env` populated from `.env.example`) to run live end-to-end tests against PostgreSQL `18.7`, Redis `7.4.8`, Kafka `4.4.0` KRaft, Prometheus, and Grafana.

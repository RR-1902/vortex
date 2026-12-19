# ADR 0004: Phase 3 — API Gateway, Pre-Trade Risk & ACID Double-Entry Settlement

- **Status**: Accepted, amended by [ADR 0009](0009-live-infra-verification.md)
- **Date**: 2026-12-19
- **Deciders**: Rohith Rajan V (AI-assisted pair programming)
- **Modules**: `vortex-api-gateway`, `vortex-risk-engine`, `vortex-settlement-service`

## Context

Phase 3 builds the financial safety perimeter around the Matching Engine: preventing unauthorized, abusive, duplicate, or unfunded orders from ever touching `orders.inbound`, and guaranteeing strictly balanced, idempotent, zero-drift settlement in PostgreSQL `18.7`.

Because Docker Desktop is not running locally, the Redis Lua scripts and PostgreSQL schema are committed as production artifacts alongside clean Java domain services and exact semantic mirrors tested under concurrency.

## Decision drivers

1. Mutating API requests must be strictly idempotent (`Idempotency-Key` scoped per authenticated account).
2. Rate limiting and pre-trade balance holds must be **single-round-trip atomic** in Redis via Lua scripts to eliminate TOCTOU race conditions.
3. No hardcoded secrets; HS256 JWT verifier rejects weak keys (`< 32 bytes`), non-HS256 headers, tampered signatures, and expired tokens using constant-time comparison.
4. Settlement must be double-entry (`SUM(delta) == 0` per trade per asset), non-negative (`CHECK (available >= 0)` / `CHECK (locked >= 0)`), and idempotent against Kafka redeliveries via `processed_events` inside the same transaction.
5. Reconciliation must continuously verify `SUM(ledger_entries.delta) == available + locked` (0% drift).

## Considered options

| Component | Option A | Option B | Choice | Why |
| :--- | :--- | :--- | :--- | :--- |
| API auth | Stateless HS256 JWT (`MessageDigest.isEqual`) | Session DB lookup per request | **Stateless HS256 JWT** | Zero DB round-trip on hot submit path; constant-time signature verification prevents timing side-channels. |
| Idempotency guard | Redis Lua `idempotency.lua` (`SET NX EX`) scoped by `(accountId, key)` | Check-then-insert in app code | **Atomic Lua `SET NX EX`** | Eliminates concurrent retry race where two identical requests both pass the check. |
| Rate limiter | Redis Lua sliding-window sorted set (`rate_limit.lua`) | Fixed-window `INCR` counter | **Sliding-window Lua script** | Prevents 2× boundary burst spikes while remaining atomic in a single Redis round-trip. |
| Pre-trade risk hold | Redis Lua `reserve_balance.lua` & `release_balance.lua` | Separate `HGET` + `HINCRBY` calls | **Atomic Lua hold scripts** | Prevents concurrent double-spend across multiple API Gateway instances; idempotent hold keys (`hold:<orderId>`) prevent double-locking. |
| Settlement ledger | Double-entry `ledger_entries` + `accounts` + `processed_events` + `outbox_events` | Mutable `accounts` balance column only | **Double-entry + Outbox** | Immutable audit trail, provable zero drift, atomic Kafka redelivery idempotency, reliable post-commit Redis sync. |
| Arithmetic | `Math.multiplyExact` / `Math.addExact` + `NUMERIC(20, 0)` minor units | Floating point / unchecked `long` | **Checked integer minor units** | Rejects notional overflow (`NOTIONAL_OVERFLOW`) before locking or settling funds. |

### Rejected options
- Rejected **non-atomic Redis `GET`/`SET` or `HGET`/`HSET` pairs** because concurrent order bursts from the same account cause classic TOCTOU overdrafts.
- Rejected **fixed-window rate limiting** because clients can send 2× the limit straddling a window boundary.
- Rejected **direct Redis updates inside the Postgres transaction** because dual writes fail inconsistently; `outbox_events` decouples DB commit from Redis cache sync cleanly.
- Rejected **mutable-only balance columns** because silent drift cannot be audited or reconciled back to immutable trades.

## What we built & how it works

### `vortex-api-gateway`
- `src/main/resources/redis/idempotency.lua` — atomic claim-or-return existing response.
- `src/main/resources/redis/rate_limit.lua` — atomic sorted-set sliding window limiter.
- `JwtVerifier` — HS256 issuer/verifier (`>= 32-byte` secret required, `MessageDigest.isEqual`, expiry check).
- `InMemoryIdempotencyStore` & `SlidingWindowRateLimiter` — exact thread-safe mirrors of the Lua scripts.
- `ApiGatewayPipeline` — ordered perimeter: Auth (401/403) -> Rate Limit (429) -> Idempotency (400/200 replay) -> Pre-Trade Risk Hold (422) -> Publish inbound command (202).

### `vortex-risk-engine`
- `src/main/resources/redis/reserve_balance.lua` — atomic idempotent balance reservation (`available -= amount`, `locked += amount`).
- `src/main/resources/redis/release_balance.lua` — atomic idempotent hold release on cancel/reject/IOC remainder.
- `PreTradeRiskService` — computes quote/base hold amount using `Math.multiplyExact` (BUY LIMIT holds `price * qty` in quote asset; SELL holds `qty` in base asset; BUY MARKET requires explicit `marketBuyMaxNotional` cap).
- `AtomicInMemoryBalanceHoldStore` — exact concurrent mirror used for unit and burst testing.

### `vortex-settlement-service`
- `src/main/resources/schema.sql` — PostgreSQL `18.7` DDL (`accounts`, `trades`, `ledger_entries`, `processed_events`, `outbox_events`) with non-negative `CHECK` constraints and reconciliation indexes.
- `DoubleEntryLedgerService` — atomic deposit, lock, and double-entry trade settlement (4 balanced entries per trade: quote `-notional` locked / `+notional` available, base `-qty` locked / `+qty` available), `processed_events` dedupe, `outbox_events` emission.
- `ReconciliationWorker` — verifies zero account drift AND zero per-trade imbalance; reports exact `DriftFinding` entries on any mismatch.

## Verification results

Executed via Maven `3.10.0` (`mvn -o test -B`) on Temurin OpenJDK `25.0.4.1 LTS`:
- `vortex-contracts`: 2 passed
- `vortex-matching-engine`: 18 passed
- `vortex-risk-engine` (`PreTradeRiskServiceTest`): **3 passed** (quote/base hold & idempotent release, 8-thread 50-order concurrent burst preventing double-spend, notional overflow & missing market-buy cap rejection)
- `vortex-settlement-service` (`DoubleEntryLedgerServiceTest`): **3 passed** (atomic double-entry + Kafka redelivery idempotency + 0% drift, insufficient locked funds rollback safety, synthetic corruption drift detection)
- `vortex-api-gateway` (`ApiGatewayPipelineTest`): **2 passed** (JWT expiry/tamper, weak secret rejection, missing/replayed idempotency key, sliding-window 429, risk 422 before Kafka publish)
- Total: **28 run, 0 failed, 0 errors, BUILD SUCCESS**.

## Unverified / pending live infra
- Live execution of `redis/*.lua` against Redis `7.4.8` and `schema.sql` against PostgreSQL `18.7` has **not yet been executed** because Docker Desktop is not running locally.

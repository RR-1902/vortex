# ADR 0009: Live Infrastructure Verification — Hold Accounting, Crash Recovery & Pessimistic Ledger Locking

- **Status**: Accepted (amends 0003 and 0004; corrects version claims in 0001)
- **Date**: 2026-12-19
- **Deciders**: Project owner (Rohith), Claude engineering pair
- **Modules**: `vortex-exchange-app`, `vortex-risk-engine`, `vortex-settlement-service`, `vortex-matching-engine`, `vortex-market-data-gateway`, `docker-compose.yml`

## Context

ADRs 0001–0008 were written while Docker was not running, so every Kafka, Redis and PostgreSQL adapter had only been tested against in-memory fakes. This ADR records what happened when the stack ran for real, the bugs that surfaced, and the decisions taken to fix them. Every number below was measured on one machine: Intel Core i5-1345U laptop (10 cores / 12 threads, 32 GB RAM), Windows 11, Java 25.0.4.1, Docker Desktop 29.8.2.

## Bugs found and fixed

| # | Bug | How it was found | Fix | Proof |
| :--- | :--- | :--- | :--- | :--- |
| 1 | **Double-spend.** Cancel released the full original hold even after partial fills; trades never shrank holds; the hot risk store never saw trades and drifted from the ledger. | Code review, then a test that failed first (`expected 600, was 0`). | Trades `consume` holds (in-memory store + new `consume_balance.lua`); a terminal order event (FILLED / CANCELLED / REJECTED) releases the remainder in both books. A rejected duplicate order id skips release. | `HoldAccountingTest` (3 tests); duplicate guard mutation-checked (removing it frees 500 that is still committed). |
| 2 | **Price-improvement leftovers locked forever.** | Same review. | Same fix: release on FILLED. | `fullFillAtBetterPriceReturnsTheUnspentDifference`. |
| 3 | **Restart lost the order book.** `KafkaMatchingConsumerLoop` never loaded the snapshot and trusted the group's committed offset, so a restarted engine began with an empty book. | Code review of the live path. | On start: restore snapshot, then `seek(snapshot offset + 1)` (or 0), ignoring the committed offset. | `KafkaCrashRecoveryLiveTest` (below). Mutation: removing the seek loses 163 of 28,983 trades. |
| 4 | **Offsets/snapshots could run ahead of output events.** `producer.send` is async; offsets were committed and snapshots saved without `flush()`. | Code review. | `EventPublisher.flush()` before every snapshot and every offset commit. | Ordering enforced in code; a crash between send and flush is not yet fault-injected (see Risks). |
| 5 | **Postgres deadlocks.** `settleTrade` locked account rows in buyer/seller order, not the sorted order its own comment promised. | Live test: 2,000 concurrent trades deadlocked past 50 retries (184 s run). | Lock all four rows in one global `(account_id, asset)` order. | Same test now: 0 deadlocks. |
| 6 | **Postgres ledger had no hold lifecycle.** Only `settleTrade` existed. | Review. | `deposit`, `lockFunds`, `releaseFunds`, each idempotent on `processed_events`. | `fullOrderLifecycleSettlesExactlyOnceWithZeroDrift`. |
| 7 | **Compose stack never started.** `redis:7.8-alpine` does not exist (Redis 7's last line is 7.4); Postgres 18 images require the volume at `/var/lib/postgresql`. | `docker compose up`. | `redis:7.4.8-alpine`; volume path fixed. | All three services healthy; `schema.sql` loads 5 tables. |

## Decision: READ COMMITTED + ordered `SELECT ... FOR UPDATE` instead of SERIALIZABLE

**Considered options**
- *SERIALIZABLE (SSI) + retry* — **Rejected because**, measured live with 16 threads on 20 hot accounts, settlements kept failing with `40001` even after 20 jittered retries. SSI tracks reads at index-page granularity; concurrent inserts of neighbouring keys into `processed_events` and `ledger_entries` look like conflicts that are not real.
- *READ COMMITTED + pessimistic row locks* — **Chosen.** Every row that changes is locked with `FOR UPDATE` in one sorted order, so no lost updates and no deadlocks between settlements; the `processed_events` primary key makes each event apply at most once. This is the standard pattern for ledgers.

Retrying (`40001` / `40P01`) now lives inside the repository so no caller can forget it; `retryCount()` exposes how often it happens.

## Verification results (live, `VORTEX_LIVE=1`)

| Test | Result |
| :--- | :--- |
| Kafka crash recovery: 300,000 orders, engine run as its own OS process, force-killed (`destroyForcibly`, no hooks, no final snapshot) at offset 150,417 | Restarted from snapshot at offset 150,000, replayed 150,000 records in 2.3–4.4 s (two runs; kills at 150,417 and 150,929); final book **identical** to a crash-free reference: 75,673 bids, 74,961 asks, 28,983 trades with the same ids |
| Postgres: 2,000 trades, 16 threads, 20 hot accounts | All settled, 0 retries, total USD and BTC conserved, every trade's legs sum to 0, 0 account drift; 75–83 trades/s (see Risks) |
| Postgres: duplicate trade and duplicate deposit | `DUPLICATE_IGNORED` / no-op |
| Redis Lua: 16,000 concurrent reserves from 32 threads on funds for exactly 1,428 holds | Exactly 1,428 reserved, 0 overspend, funds conserved; 7.6k–8.8k ops/s |
| Redis Lua: reserve → consume 400 → release remainder | `locked` 1,000 → 600 → 0; second release is a no-op |

Benchmarks, median of 5 runs with the Docker stack stopped:

| Benchmark | Median | Range |
| :--- | ---: | ---: |
| Raw `OrderBook` | 3.73M ops/s, p99 0.7 µs, p99.9 2.4 µs | 3.67–3.94M ops/s |
| Disruptor peak (saturated) | 4.27M ops/s | 4.05–4.62M ops/s |
| Disruptor paced at 250k ops/s (ZGC) | p99 16.8 µs, p99.9 139 µs | p99.9 111–325 µs |

The saturated run's multi-millisecond "latency" is time spent queued in a full ring, not matching time, and is not quoted as latency.

## Risks & open items

- **Settlement throughput on this dev machine is bounded by Docker Desktop's port forwarder, not by Vortex.** Without a pool: 75–83 trades/s (a new connection costs 13.7 ms). With HikariCP 7.1.0 (fixed pool of 16): 115–138 trades/s on 20 hot accounts, 190–225 on 200 accounts, 0 retries, funds conserved. A contention-free run still took 48.6 ms per settlement on one thread, so the remaining cost is transport: the same `BEGIN` + 20 statements + `COMMIT` measured **5.1 ms** inside the container and **63.6 ms** through the Windows port forwarder (`pgbench -M extended`). Commit fsync was ruled out (~1.5 ms).
- **Resolved by measuring off that path.** The same live tests run in an `eclipse-temurin:25-jdk` container on the compose network (`VORTEX_DB_URL=jdbc:postgresql://postgres:5432/vortex`), 3 runs: 20 hot accounts **472–488 trades/s**, 200 accounts **704–935**, contention-free 16 threads **866–1,069**, one settlement 11.6–12.8 ms; all with 0 retries, funds conserved, 0 drift. Remaining lever: ~22 round trips per settlement.
- **WebSocket scale is not proven.** The server accepted 6,000 plain TCP sockets, and every run that connected delivered all frames, but the JDK `HttpClient` load generator fails to connect in roughly 1 of 5 runs even at 1,000 sockets on Windows. A Netty-based load client is needed before any 10k claim.
- **Output-event loss on crash is fixed by ordering but not fault-injected.** The crash test checks book state and trade ids, not the outbound topics.
- **Deep-book ladder cost.** `PrimitivePriceLadder.insert` walks levels linearly; benchmarks use ~100 levels.
- **MARKET buy notional cap** is held by risk but not enforced by the matcher.

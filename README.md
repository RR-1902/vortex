# Vortex

**An event-sourced order matching engine and exchange backend in Java 25, with every claim backed by a test or benchmark you can rerun, and a learning site that explains how it works.**

[![CI](https://github.com/RR-1902/vortex/actions/workflows/ci.yml/badge.svg)](https://github.com/RR-1902/vortex/actions/workflows/ci.yml)
![Java 25](https://img.shields.io/badge/Java-25-orange)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Vortex matches limit and market orders with strict price-time priority on a single thread per symbol, records every input in Kafka so a crashed engine can rebuild its exact state, holds funds atomically in Redis before an order is accepted, and settles trades into a double-entry PostgreSQL ledger exactly once. It runs as five services from one container image.

It is a study project, not a production exchange. [What is not production-grade](#what-is-not-production-grade) is listed plainly below.

> **Status (2026-12-24):** complete as a study project. What was verified, and the known limits, are in [docs/STATUS.md](docs/STATUS.md).

## What you can do with it

| You want to | Do this |
| :--- | :--- |
| Understand how an exchange backend works | Open the learning site: eight interactive lessons and an in-browser simulator. `cd vortex-web && npm ci && npm run dev` |
| Run the whole exchange | `docker compose --profile app up -d --build`, then open `http://localhost:8088` and use the Live page |
| Check that it works | `sh scripts/smoke.sh` (72 end-to-end checks against the running stack) |
| Run every test, no JDK needed | `VORTEX_LIVE=1 sh scripts/mvn-docker.sh test` |
| Read how it works, in one page | [docs/HOW_IT_WORKS.md](docs/HOW_IT_WORKS.md) |
| See every benchmark | [docs/benchmarks/RESULTS.md](docs/benchmarks/RESULTS.md) |
| See why it is built this way | [docs/ENGINEERING_LOG.md](docs/ENGINEERING_LOG.md) and the [decision records](docs/adr/README.md) |
| Operate it | [docs/RUNBOOK.md](docs/RUNBOOK.md) |

## Guarantees, and the test behind each

Every row is a test that failed before its fix existed.

| Guarantee | How it is enforced | Test |
| :--- | :--- | :--- |
| An order command never executes twice, even if the same bytes are logged again after the first copy filled, across restarts | Sliding-bitmap anti-replay window over order ids in the engine, stored in the snapshot ([ADR 0011](docs/adr/0011-order-id-replay-window.md)) | `OrderBookReplayProtectionTest`, `DistributedExchangeLiveTest` (515 commands re-published: 0 new trades) |
| A retry after a timeout cannot create a second order or reserve twice | Gateway-assigned order ids, a write-ahead intent keyed by the Idempotency-Key, one resume path, a recovery sweeper ([ADR 0013](docs/adr/0013-gateway-assigned-order-ids-and-write-ahead-intents.md)) | `ApiGatewayPipelineTest`, `PendingIntentRecoveryTest`, `RedisPerimeterLiveTest` |
| Funds cannot be reserved under someone else's or a finished order's id | Reserve decides once per order id on account, asset and original amount; no magnitude comparison happens in Lua doubles ([ADR 0016](docs/adr/0016-review-fixes.md)) | `RedisBalanceHoldStoreLiveTest` (incl. amounts around 2^53) |
| 16,000 concurrent holds racing for money that covers 1,428 | Atomic Lua scripts | `RedisBalanceHoldStoreLiveTest`: exactly 1,428 succeed |
| A killed engine rebuilds the identical book | Checksummed snapshot + replay from snapshot offset + 1, ignoring the committed offset | `KafkaCrashRecoveryLiveTest` (killed at 150,955 of 300,000; identical book and replay window) |
| The engine never builds a book from a partial log | Refuses to start if the offset it must resume from is gone; input topic has infinite retention ([ADR 0012](docs/adr/0012-engine-fail-stop-and-log-truncation-guard.md)) | `LogTruncationLiveTest` |
| A lost output event stops the engine instead of being skipped | Every send is checked before the next snapshot or offset commit | `KafkaEventPublisherTest`, `FailStopTest` |
| The ledger stays balanced, including self-trades | Each account row locked once, written once, in one global order; four ledger rows per trade summing to zero ([ADR 0014](docs/adr/0014-ledger-self-trades-deposits-and-outbox-removal.md)) | `PostgresSettlementLiveTest` |
| A trade can only spend its own order's hold | Settlement is strict: both hold rows must exist and cover the trade, or it stops | `PostgresSettlementLiveTest` |
| Each settlement event is applied once | `processed_events` key in the same transaction; batched disk flush verified before Kafka offsets move; a batch and one-by-one leave identical tables ([ADR 0021](docs/adr/0021-one-ledger-transaction-per-poll.md)) | `SettlementEventConsumerTest`, `PostgresSettlementLiveTest`, `LedgerBatchLiveTest` |
| The ledger and the risk store agree | One totally ordered settlement stream (single partition) read by both; reconciliation loop in the settlement service | `DistributedExchangeLiveTest`, `LoadGeneratorMain` invariants, `scripts/smoke.sh` |
| Losing Redis is recoverable | `RiskStoreRebuildMain` rebuilds balances, holds, tombstones, trade marks, deposit markers and id floors from the ledger, refusing while anything is live or Redis holds foreign state ([ADR 0018](docs/adr/0018-risk-store-rebuild-fail-fast-and-load-generator.md)) | `RiskStoreRebuildLiveTest`, `scripts/chaos.sh s10_lose_redis` |
| A duplicate event that is not identical stops the system instead of being dropped | The ledger compares a redelivered trade, hold or deposit with what it stored; the risk store fingerprints each symbol's last trade ([ADR 0019](docs/adr/0019-third-review-fixes.md)) | `PostgresSettlementLiveTest`, `RedisBalanceHoldStoreLiveTest` |
| Every component can die under load without losing, creating or double-spending money | Fail-stop processes, idempotent consumers, write-ahead intents, snapshot + replay | `scripts/chaos.sh` (15 scenarios, [docs/CHAOS.md](docs/CHAOS.md)) |
| A token authenticates only its own account | JWT parsed with a real JSON parser, algorithm pinned, signature checked before any claim is read | `JwtVerifierTest` |

Test totals on the current code: **497 JVM tests** (0 failures, 0 skipped with live Kafka, PostgreSQL and Redis) and **165 frontend tests**. On top of the tests, [`scripts/chaos.sh`](scripts/chaos.sh) kills real components under load in 15 scenarios and judges the money invariants independently ([docs/CHAOS.md](docs/CHAOS.md)).

## Architecture

```mermaid
flowchart LR
    C[Clients] -->|HTTP / gRPC| GW[Gateway<br/>JWT, rate limit,<br/>idempotency intent,<br/>order id]
    GW --> RISK[(Redis<br/>fund holds via Lua)]
    GW -->|durable write, acks=all| K[(Kafka<br/>orders.inbound<br/>never expires)]
    K --> ME[Matching service<br/>one thread per symbol<br/>snapshots on disk]
    ME --> SE[(Kafka<br/>settlement.events<br/>one partition)]
    ME --> MDT[(Kafka<br/>orderbook.diffs,<br/>trades.executed)]
    SE --> SET[Settlement service<br/>PostgreSQL double-entry ledger<br/>+ reconciliation]
    SE --> RS[Risk-sync service<br/>spends and releases holds]
    FC[(Kafka<br/>funds.commands)] --> SET
    SET -->|after ledger commit| RISK
    RS --> RISK
    MDT --> MD[Market-data service<br/>REST depth + WebSocket]
    MD -->|WebSocket| C
```

- **Matching:** one thread owns each book, so the hot path has no locks. Orders within a price level are an intrusive FIFO list; price levels sit in a primitive hash map plus a sorted array. Objects are pooled. The Kafka-driven service calls the book directly; the LMAX Disruptor pipeline is used by the single-node runtime and the benchmark.
- **Event sourcing:** `orders.inbound` is the system of record. The engine snapshots every N inputs (flush outputs first, write a temp file, fsync, rename, fsync the directory; SHA-256 over the payload) and on restart seeks to snapshot offset + 1. Outputs carry deterministic ids, so replays are dropped downstream.
- **One ordered settlement stream:** hold, then trades, then lifecycle, for every symbol, in one partition. The risk store only makes funds spendable after it has read the event that produced them from this log, so a hold is always appended after whatever funded it.
- **Fail-stop:** each service exits non-zero when its loop stops on an error and is restarted by its supervisor. A ledger event is never skipped.
- **Deposits** enter through the log: ledger commit first, then the Redis credit.

## Modules

| Module | What it does |
| :--- | :--- |
| `vortex-contracts` | Event records, topic names, binary wire codec, the shared hold-release rule, symbol catalog, env config |
| `vortex-matching-engine` | Order book, anti-replay window, snapshots, Kafka consumer loop, benchmarks |
| `vortex-risk-engine` | Pre-trade checks; reserve / release / apply-trade on fund holds via Redis Lua; Kafka risk sync |
| `vortex-settlement-service` | Double-entry ledger (in-memory and PostgreSQL), order holds, Kafka settlement consumer, reconciliation |
| `vortex-api-gateway` | JWT auth, rate limiter, idempotency intents, order-id sequence, Kafka order log, gRPC server, tracing |
| `vortex-market-data-gateway` | L2 book views, Kafka consumer, Netty WebSocket + REST depth service |
| `vortex-exchange-app` | Service entry points, HTTP API, topic provisioner, load generator, single-node runtime, end-to-end tests |
| `vortex-web` | Learning site: lessons, simulator, live console, benchmarks, decision browser ([design notes](vortex-web/DESIGN.md)) |

## Quick start

Requires Docker. No JDK or Node is needed to run the stack or the JVM tests.

```bash
cp .env.example .env          # then set real values; never commit .env

# The whole exchange: Kafka, PostgreSQL, Redis, five services and the web UI
docker compose --profile app up -d --build
open http://localhost:8088    # Live page: demo account, order entry, book, tape, balances

sh scripts/smoke.sh           # 72 checks through the public surfaces

# All tests, unit and live, inside a Java 25 container on the compose network
docker compose up -d kafka postgres redis
VORTEX_LIVE=1 sh scripts/mvn-docker.sh test

# A load run that ends by asserting the money invariants
docker compose --profile app --profile load run --rm loadgen
```

With a local JDK 25, `./mvnw test` works too (live tests skip themselves unless `VORTEX_LIVE=1`).

The compose file is a **local demo stack**: demo mode is on, ports are published on loopback only, and everything is a single instance.

## Measured results

Every number with its machine and test: [docs/benchmarks/RESULTS.md](docs/benchmarks/RESULTS.md) (data in [results.json](docs/benchmarks/results.json), charted on the site's Benchmarks page). Numbers from different machines are never mixed.

**Quiet run, 2026-12-21.** A 24-thread Windows host ("zangetsu"), everything in containers, this project capped at 8 CPUs and about 6 GB, with the machine's other project paused. These are the headline numbers.

| What | Result | Test |
| :--- | :--- | :--- |
| Matching core alone (median of 5) | **4.64M orders/s** (4.39–4.83M); Disruptor peak 5.24M/s (5.03–6.03M) | `MatchingEngineBenchmark` |
| End to end at a target of 200 requests/s | 200 achieved; HTTP p50 10 ms, p99 48 ms (before [ADR 0020](docs/adr/0020-one-fsync-per-step-batch-risk-sync-and-one-step-admission.md): 54 and 77 ms) | `LoadGeneratorMain` |
| End to end at a target of 2,000 requests/s | **2,060 requests/s, 1,030 new orders/s**, HTTP p50 11 ms, one 45 s run (before: 556 requests/s, p50 58 ms); every money invariant held, 0 errors | `LoadGeneratorMain` |

**Final code, 2026-12-24.** Intel i5-1345U laptop, on battery, client and servers together. Reproduce with `sh scripts/bench.sh <output folder>`; raw output is in [docs/benchmarks/raw](docs/benchmarks/raw/2026-12-24).

| What | Result | Test |
| :--- | :--- | :--- |
| End to end at a target of 1,000 requests/s (2 runs) | 999 and 1,025 achieved; HTTP p50 17–19 ms, p99 38–39 ms | `LoadGeneratorMain` |
| End to end at a target of 2,000 requests/s (2 runs) | **1,476 and 1,362 achieved** with 32 connections; HTTP p50 21–23 ms, p99 37–39 ms; everything caught up within 3 s; every money invariant held, 0 errors | `LoadGeneratorMain` |
| As many requests as 128 connections can send, on the charger (4 runs) | **1,470 requests/s** on average (1,410–1,510), p50 83–89 ms, p99 116–124 ms; 1,313 before [ADR 0022](docs/adr/0022-short-way-for-exact-amounts-in-the-trade-script.md), run in turn | `scripts/ceiling.sh` |
| Matching core alone (median of 5) | 3.02M orders/s (1.89–3.63M) | `MatchingEngineBenchmark` |
| Rebuild a book of 100,000 orders from a snapshot | 9.6–10.4 ms, in memory | `RestoreDepthBenchmark` |
| Ledger, one thread, in the live tests (1 run) | 3,503 events/s with one transaction per poll, 1,070 with one per event | `LedgerBatchLiveTest` |
| Crash recovery (1 run) | Killed at 151,047 of 300,000; replayed 150,000 in 2.0 s; identical book | `KafkaCrashRecoveryLiveTest` |
| WebSocket fan-out, 10,000 TCP clients (3 runs) | 600,000 of 600,000 frames each; p50 26–33 ms, p99 100–156 ms | `NettyWebSocketLoadBenchmark` |

The matching core is not slower than before hardening: run in turn under the same conditions, the two versions gave 3.70–3.88M and 3.69–3.77M orders/s. The power mode matters more than the code: with Windows battery saver on, both dropped to 2.4–2.7M.

**Settlement, 2026-12-24.** Intel i5-1345U laptop shared with another project; both versions run in turn, twice, target 2,000 requests/s for 45 s ([ADR 0021](docs/adr/0021-one-ledger-transaction-per-poll.md)).

| What | One transaction per event | One transaction per poll | Test |
| :--- | :--- | :--- | :--- |
| Settlement events behind when the load ends | 53,852 and 61,127 | **0 and 0** | `LoadGeneratorMain` |
| Everything caught up after | 56.6 and 107.7 s | **4.5 and 3.6 s** | `LoadGeneratorMain` |
| Ledger alone, one thread | 186 events/s | **2,459 events/s** | `LedgerBatchLiveTest` |
| Requests/s achieved (the gateway is the limit here) | 691 and 813 | 764 and 749 | `LoadGeneratorMain` |

ADR 0021 has not been run on the faster machine, so the two gains have not been measured together.

Where the time goes: the matching core is three orders of magnitude faster than the exchange around it. What a request waits for is disk: one fsynced Redis script (`appendfsync always`, chosen in [ADR 0017](docs/adr/0017-second-review-fixes.md) so that no acknowledged hold or credit is lost on a host crash) and the durable Kafka write.

**A. Hardening branch, 2026-12-21.** Intel i5-10210U (4 cores), 16 GB, Windows 10, everything in containers, on a laptop that was also running two unrelated projects. These show the system is correct under load on a small, busy machine; they are a floor, not its capacity.

| What | Result | Test |
| :--- | :--- | :--- |
| End to end through the running services (3 load runs) | 99–143 requests/s, 52–73 new orders/s; HTTP p50 70–118 ms, p99 285–529 ms; engine lag 0; settlement backlog up to 4,912 events, drained in 26–36 s; every money invariant held, 0 errors | `LoadGeneratorMain` |
| Smoke test | 72 of 72 | `scripts/smoke.sh` |
| Re-published commands | 515 put on the log again: 0 new trades | `DistributedExchangeLiveTest` |
| Crash recovery | Killed at 150,955 of 300,000; replayed 150,000 in 8.3 s; identical book | `KafkaCrashRecoveryLiveTest` |
| Fund holds under contention | 16,000 concurrent reserves: exactly 1,428 succeed; 2,983 reserves/s | `RedisBalanceHoldStoreLiveTest` |
| Ledger | 485 settlements/s on 20 hot accounts, 881/s on 200, 0 deadlock retries; 457 ledger events/s on one consumer thread | `PostgresSettlementLiveTest` |
| Matching core alone | 0.40M, 0.69M, 1.03M orders/s in three consecutive runs (the spread is the shared machine) | `MatchingEngineBenchmark` |

**B. Original measurements, 2026-12-19.** Intel i5-1345U (10 cores), 32 GB, Windows 11, on the code before hardening.

| What | Result | Test |
| :--- | :--- | :--- |
| Matching core alone (median of 5) | 5.05M orders/s, p99 0.5 µs | `MatchingEngineBenchmark` |
| Crash recovery (3 runs) | Replayed 150,000 records in 1.9–4.4 s; identical book | `KafkaCrashRecoveryLiveTest` |
| Settlement (in-network, 3 runs) | 568–871/s on 20 hot accounts, up to 2,254/s without contention | `PostgresSettlementLiveTest` |
| WebSocket fan-out | 10,000 TCP clients, 600,000/600,000 frames, p50 30 ms, p99 87 ms | `NettyWebSocketLoadBenchmark` |
| Gateway incl. Kafka ack, in-process | p50 4.5–5.2 ms, p99 8.2–10.0 ms | `DistributedExchangeLiveTest` |

How to read tables A and B: they were measured before ADR 0020 and 0021, on two other setups. The anti-replay window was A/B tested and showed no measurable cost.

## What is not production-grade

- **Single instances everywhere.** One broker with replication factor 1, one Redis, one PostgreSQL. No failover has been built or tested.
- **A lost Redis is rebuilt from the ledger by a tool**, not replicated: the exchange is stopped while it runs ([runbook 6.3](docs/RUNBOOK.md)). What the ledger cannot know is lost with Redis: idempotency keys and pending intents, rate-limit windows, and holds for orders that never reached the log (those funds are simply available again, which is correct).
- **No TLS and no authentication between services.** The gateway speaks plain HTTP and gRPC; secrets come from environment variables.
- **The gRPC endpoint uses a custom binary codec**, not protobuf, so `vortex.proto` is not what is on the wire.
- **Fault injection covers process and container failures, not the host.** `scripts/chaos.sh` kills or pauses every component under load, makes the engine's output topic refuse records, and wipes Redis; it does not lose disk caches (fsync behaviour of the Redis AOF, Kafka log and PostgreSQL WAL is not tested), partition the network, or exercise more than one broker.
- **`orderbook.diffs` grows without bound** (the book view is rebuilt from it); compaction keyed by price level is the fix.
- **Snapshots are taken on the matching thread.**
- **Order-id sequence assumes under 8,000 ids/s on average**, and a command re-published more than about two minutes behind newer orders is rejected as stale (its hold is released; nothing is lost).
- **Not verified:** multi-symbol and gRPC against the running stack; the site in Safari, Firefox or on a real phone.
- **CI is new:** the jobs for the live tests, the frontend and the image builds (`.github/workflows/ci.yml`) and the Pages deploy (`pages.yml`, needs Settings → Pages → Source set to "GitHub Actions") were added with this work; treat their first runs as their test.

## How it got here

The original build (2026-12-19) and its design decisions are in ADRs 0001–0010. The hardening pass (2026-12-20 to 21) reviewed the money path, fixed what it found test-first in parallel isolated worktrees, turned the test-only wiring into real services, and then had the merged result attacked by an independent reviewer whose eleven findings were fixed in turn. [docs/ENGINEERING_LOG.md](docs/ENGINEERING_LOG.md) is that story in order, with the evidence for each step; ADRs 0011–0016 record each decision with the alternatives that were rejected.

## Engineering notes: bugs found and fixed

Found by the hardening review and the independent review that followed (2026-12-20 to 21):

- **A re-sent order executed twice.** The engine only remembered ids of orders still resting; the documented "retry with the same order id" could fill a second time. Fixed with an anti-replay window in the engine and gateway-assigned ids.
- **Cancel, then resubmit larger under the same id, reserved nothing.** The reserve script accepted any existing hold without comparing account, asset or amount.
- **A self-trade inflated an account in the ledger.** Buyer and seller shared one row object and the second write overwrote the first, so `locked` was never reduced.
- **Engine output could be lost silently.** Kafka sends were never checked; a snapshot could be taken past a trade the ledger never saw.
- **A truncated input log was replayed as if complete,** after the broker's default 7-day retention.
- **Above 2^53, Redis accepted a hold one unit larger than the balance.** Lua compared amounts as doubles; the ledger compared exactly, refused, and settlement stopped.
- **With several symbols, a hold could reach the ledger before the trade that funded it,** because the settlement stream was spread over three partitions.
- **Redis dedupe markers expired after 7 days,** but a full replay re-emits every trade ever made.
- **A cancel sent under an order's Idempotency-Key was reported accepted and never published.**
- **The old JWT verifier could be made to authenticate the wrong account** (it searched the payload with a regex) and rejected valid tokens with spaces in the header.
- **A batched ledger flush was not a durability barrier** across a PostgreSQL crash and silent reconnect.
- **Two Netty versions on one classpath** broke the market-data service's first request; **the broker had no data volume**; **Kafka client logs were discarded**; **the crash test blamed the snapshot** when a slow broker stopped it reaching the kill point.

From the original build (2026-12-19):

- **Double-spend on cancel** after a partial fill: holds never shrank on trades.
- **A cancel sent by the wrong account freed the resting order's funds** in the Kafka path.
- **MARKET buys could spend past their cap.**
- **Restart lost the order book:** the consumer never loaded its snapshot and trusted the group's committed offset.
- **Ledger deadlocks:** rows were locked buyer-first instead of in a global order.
- **Redis lost digits above ~10^14:** Lua wrote balances via `tostring()`.
- **Every WebSocket client was disconnected after 256 messages.**
- **Trade ids collided across symbols** on the ledger's primary key.
- **A Kafka outage left orders stuck** with their idempotency key "in progress" forever.
- **The compose stack had never started:** a non-existent Redis image tag and a wrong PostgreSQL 18 volume path.

## License

[MIT](LICENSE) © Rohith Rajan V

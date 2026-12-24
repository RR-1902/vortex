# Vortex Architecture Decision Records (ADRs)

Every architectural, data-structure, protocol, concurrency, and operational decision in Vortex is recorded here before or alongside implementation.

## Format & Conventions
- Files are numbered sequentially: `NNNN-short-kebab-title.md`.
- Every ADR documents **Context** (what problem and constraints), **Decision drivers**, **Considered options** (with explicit `Rejected ... because ...` notes), **What we built / How it works** (concrete invariants and implementation details), **Risks & mitigations**, and **Verification plan / Results**.
- ADRs are immutable once superseded; when a decision changes, create a new ADR and update the previous ADR's status to `Superseded by NNNN`.

## Index

| ADR | Title | Status | Date |
| :--- | :--- | :--- | :--- |
| [0001](0001-tech-stack.md) | Core Technology Stack & Architecture Baseline | Accepted | 2026-12-19 |
| [0002](0002-matching-engine-core.md) | Phase 1: Lock-Free Matching Engine Core Design | Accepted | 2026-12-19 |
| [0003](0003-kafka-event-sourcing.md) | Phase 2: Event Sourcing, Snapshotting & Crash Recovery | Amended by 0009 | 2026-12-19 |
| [0004](0004-perimeter-risk-and-settlement.md) | Phase 3: API Gateway, Pre-Trade Risk & ACID Double-Entry Settlement | Amended by 0009 | 2026-12-19 |
| [0005](0005-market-data-and-observability.md) | Phase 4: Market Data Fan-Out & Observability | Accepted | 2026-12-19 |
| [0006](0006-end-to-end-runtime-and-zgc-tuning.md) | Phase 5: Runnable Exchange Runtime, CI & G1GC vs ZGC Tuning | Accepted | 2026-12-19 |
| [0007](0007-production-adapters-grpc-websocket-otel.md) | Phase 6: Real JDBC, Redis Lua, Netty WebSocket, gRPC & OpenTelemetry Adapters | Accepted | 2026-12-19 |
| [0008](0008-zero-allocation-ladder-and-hardening.md) | Phase 7: Zero-Allocation `PrimitivePriceLadder`, Retry Hardening & Real Multi-Socket WebSocket Proof | Accepted | 2026-12-19 |
| [0009](0009-live-infra-verification.md) | Live Infrastructure Verification: Hold Accounting, Crash Recovery & Pessimistic Ledger Locking | Accepted | 2026-12-19 |
| [0010](0010-distributed-wiring-and-hardening.md) | Distributed Wiring, Settlement Stream Ordering & Hardening | Accepted | 2026-12-19 |
| [0011](0011-order-id-replay-window.md) | Order-Id Anti-Replay Window: A Re-Sent Order Never Executes Twice | Accepted | 2026-12-20 |
| [0012](0012-engine-fail-stop-and-log-truncation-guard.md) | Engine Fail-Stop on Lost Output & Refusing a Truncated Input Log | Accepted | 2026-12-20 |
| [0013](0013-gateway-assigned-order-ids-and-write-ahead-intents.md) | Gateway-Assigned Order Ids, Write-Ahead Intents & a Reserve That Cannot Be Fooled | Amended by 0016, 0020 | 2026-12-20 |
| [0014](0014-ledger-self-trades-deposits-and-outbox-removal.md) | Ledger Self-Trades, Deposits as Events, Outbox Removal & Batched Durability | Amended by 0016, 0021 | 2026-12-21 |
| [0015](0015-running-as-services.md) | Running as Services: One Image, Fail-Stop Processes, Topic Provisioning | Accepted | 2026-12-21 |
| [0016](0016-review-fixes.md) | Fixes From the Independent Review | Amended by 0017, 0019 | 2026-12-21 |
| [0017](0017-second-review-fixes.md) | Fixes From the Second Independent Review | Accepted | 2026-12-21 |
| [0018](0018-risk-store-rebuild-fail-fast-and-load-generator.md) | Rebuilding the Risk Store From the Ledger, Failing Fast in Outages, a Load Generator That Never Loses an Order | Accepted | 2026-12-21 |
| [0019](0019-third-review-fixes.md) | Fixes From the Third Independent Review | Accepted | 2026-12-21 |
| [0020](0020-one-fsync-per-step-batch-risk-sync-and-one-step-admission.md) | One fsync Per Step: Batched Risk Sync and a One-Step Gateway Admission | Accepted | 2026-12-21 |
| [0021](0021-one-ledger-transaction-per-poll.md) | One Ledger Transaction Per Poll | Accepted | 2026-12-24 |
| [0022](0022-short-way-for-exact-amounts-in-the-trade-script.md) | A Short Way for Amounts a Lua Number Holds Exactly | Accepted, system effect not measured | 2026-12-24 |

The narrative that connects these decisions (what was found, in what order, how each change was verified) is in
[docs/ENGINEERING_LOG.md](../ENGINEERING_LOG.md).

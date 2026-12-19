# ADR 0003: Phase 2 — Event Sourcing, Snapshotting & Crash Recovery

- **Status**: Accepted, amended by [ADR 0009](0009-live-infra-verification.md)
- **Date**: 2026-12-19
- **Deciders**: Rohith Rajan V (AI-assisted pair programming)
- **Modules**: `vortex-contracts`, `vortex-matching-engine`

## Context

Phase 2 transforms Vortex's in-memory matching core into a deterministically recoverable, event-sourced system backed by Apache Kafka `4.4.0` (KRaft mode). Killing the matching engine mid-load must lose zero orders, produce zero duplicate trades downstream, and reconstruct 100% identical order-book state after restart.

Docker Desktop daemon was not running on this workstation during build verification (`npipe:////./pipe/docker_engine` unavailable), so Phase 2 separates the pure event-sourcing protocol/recovery logic from the Kafka transport adapter. Live KRaft integration runs via `docker-compose.yml` once Docker Desktop is started.

## Decision drivers

1. Strict FIFO ordering per symbol book (`orders.inbound`, `trades.executed`, `orders.events`, `orderbook.diffs` keyed by `symbol`).
2. Zero reflection and strict frame validation on wire codecs so corrupted/truncated payloads route cleanly to `orders.dlq`.
3. Crash-safe snapshotting so a crash mid-snapshot never corrupts the last good recovery checkpoint.
4. Deterministic downstream `eventId` values so at-least-once Kafka replay never double-settles in PostgreSQL.
5. Fast recovery via periodic snapshots + delta replay (with automatic fallback to full replay on snapshot corruption).

## Considered options

| Decision | Option A | Option B | Choice | Why |
| :--- | :--- | :--- | :--- | :--- |
| Wire format | Custom versioned big-endian binary codec (`VortexWireCodec`) | Reflection-based JSON (`Jackson`) | **`VortexWireCodec`** | Zero external dependencies, deterministic byte layout, explicit magic/version/type/length checks for immediate DLQ routing. |
| Snapshot format & safety | Binary `VXSN` + trailing SHA-256 + `fsync` + atomic rename | Plain JSON overwrite in place | **Checksummed binary + atomic rename** | Prevents torn writes during mid-save crashes and detects bit flips before corrupting the live book. |
| Snapshot corruption policy | Warn + fall back to full log replay from offset `0` | Hard crash on boot | **Automatic fallback to full replay** | Kafka retains the authoritative event log; rebuilding from offset `0` guarantees availability without sacrificing correctness. |
| Poison-pill handling | Route to `orders.dlq` with `dlq-reason` header | Crash consumer / skip silently | **Route to `orders.dlq`** | Preserves forensic payload without stalling other users' orders in the symbol partition. |
| Outbound Kafka producer | `acks=all`, `enable.idempotence=true`, `lz4` compression | `acks=1`, non-idempotent | **Idempotent `acks=all`** | Prevents silent duplicate/lost writes on broker retry. |
| Kafka offset commit | `enable.auto.commit=false` + manual `commitSync()` after processing | Auto-commit every 5s | **Manual commit after processing** | Eliminates the gap where offsets commit before orders match or publish. |
| Infra orchestration | Kafka `4.4.0` KRaft single-node in `docker-compose.yml` | Legacy ZooKeeper cluster | **KRaft single-node** | ZooKeeper was removed in Kafka 4.0; minimal local footprint. |

### Rejected options
- Rejected **in-place JSON snapshot overwrites** because a crash mid-write leaves a truncated file and loses the last good checkpoint.
- Rejected **auto-committing Kafka offsets** because a crash between auto-commit and matching drops orders permanently.
- Rejected **hard-coded Docker passwords** in `docker-compose.yml`; Postgres and Grafana require `${VORTEX_DB_PASSWORD:?...}` and `${VORTEX_GRAFANA_PASSWORD:?...}` from env/`.env`.

## What we built & how it works

### `vortex-contracts`
- `VortexTopics`: canonical topic names (`orders.inbound`, `trades.executed`, `orders.events`, `orderbook.diffs`, `orders.dlq`).
- `SymbolConfig`: fixed-point `priceScale` and `qtyScale` metadata per symbol.
- Immutable record messages: `OrderCommandMessage`, `TradeExecutedMessage`, `OrderLifecycleMessage`, `BookDiffMessage`.
- `VortexWireCodec`: 4-byte header (`VX`, version `1`, message type tag), bounded string length (`<= 1024`), exact consumption check (rejects truncated or trailing bytes).

### `vortex-matching-engine` (Phase 2 additions)
- `FileSnapshotStore`:
  - Format: `VXSN` magic + version `1` + `symbolId` + `lastSequence` + `lastTradeId` + `bidCount` + `askCount` + 49-byte order entries + 32-byte SHA-256 checksum.
  - Writes to `.snap.tmp`, invokes `FileChannel.force(true)` (`fsync`), then atomically moves (`ATOMIC_MOVE` with `REPLACE_EXISTING` fallback).
  - Throws `SnapshotCorruptedException` on truncation, bad magic/version/symbol, negative counts, length mismatch, or SHA-256 mismatch.
- `EventPublisher` port + `KafkaEventPublisher` (`kafka-clients:4.4.0`, `acks=all`, `enable.idempotence=true`, `lz4`).
- `EventSourcedMatchingRunner`:
  - Deterministic `eventId` generation: `sym-<id>-trade-<tradeId>` and `sym-<id>-seq-<seq>-ord-<orderId>-<status>`.
  - `recover(log)`: loads snapshot if valid (suppressing outbound publishing during restore), falls back to offset `0` on `SnapshotCorruptedException`, skips `offset <= checkpoint`, replays delta, routes invalid payloads to DLQ.
- `KafkaMatchingConsumerLoop`: assigns symbol partition, seeks to `checkpoint + 1`, processes records sequentially, writes periodic snapshots, manually commits offsets.
- `docker-compose.yml`: Apache Kafka `4.4.0` KRaft, PostgreSQL `18.7`, Redis `7.4.8`, Prometheus, Grafana.

## Verification results

Executed via Maven `3.10.0` (`mvn test -B`) on Temurin OpenJDK `25.0.4.1 LTS`:
- `vortex-contracts` (`VortexWireCodecTest`): **2 run, 0 failed, 0 errors**.
- `vortex-matching-engine`: **18 run, 0 failed, 0 errors**:
  - `OrderBookTest`: 11 passed.
  - `MatchingEngineTest`: 4 passed.
  - `CrashRecoveryReplayTest`: 3 passed:
    - `crashMidLoadRecoversIdenticalStateViaSnapshotPlusDeltaReplay`: 10,000 mixed orders, snapshot at offset 4,999, hard-discard live instance, fresh recovery skips 5,000 records, replays 5,000 records, asserts 100% identical `OrderBookSnapshot` and identical delta `TradeExecutedMessage` list including deterministic `eventId`.
    - `corruptedSnapshotFallsBackCleanlyToFullReplay`: flips a single byte in the snapshot file, confirms `SnapshotCorruptedException`, confirms automatic fallback replays all 500 records to identical state & trades.
    - `malformedPayloadsRouteToDlqWithoutHaltingOrderBook`: verifies poisoned bytes and wrong-symbol messages route to DLQ while valid orders continue matching cleanly.
- Total: **20 run, 0 failed, 0 errors, BUILD SUCCESS**.

## Unverified / pending live infra
- Live multi-process broker crash test against Dockerized Apache Kafka `4.4.0` has **not yet been executed** because Docker Desktop daemon is not running on this workstation. Run `docker compose up -d kafka` and point `KafkaMatchingConsumerLoop` / `KafkaEventPublisher` at `localhost:9092` when ready.

## Next phase handoff (Phase 3)
- Build `vortex-risk-engine` (atomic Redis Lua balance holds + Java port/tests).
- Build `vortex-settlement-service` (PostgreSQL `18.7` double-entry ledger schema + transactional settlement + `processed_events` idempotency + `outbox_events` + `ReconciliationWorker`).
- Build `vortex-api-gateway` (JWT verification, Redis idempotency & sliding-window Lua rate limiter, REST server).

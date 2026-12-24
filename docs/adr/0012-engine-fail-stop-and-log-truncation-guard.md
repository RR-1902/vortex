# ADR 0012: Engine Fail-Stop on Lost Output and a Guard Against a Truncated Input Log

- **Status**: Accepted (extends 0003, 0009, 0010)
- **Date**: 2026-12-20
- **Deciders**: Rohith Rajan V
- **Modules**: `vortex-matching-engine`

## Context

The matching engine is a deterministic state machine between two Kafka logs: commands in (`orders.inbound`),
events out (`settlement.events`, `trades.executed`, `orders.events`, `orderbook.diffs`). Its recovery contract
(ADR 0003, 0009) is "snapshot + replay of everything after the snapshot". Two paths broke that contract
without any error:

1. **Output could be lost silently.** `KafkaEventPublisher` called `producer.send()` with no callback and never
   looked at the returned futures; `producer.flush()` returns normally when sends have *failed* (it only waits
   for them to complete). `KafkaMatchingConsumerLoop` then saved a snapshot and committed the offset. Result: a
   trade that exists in the book and in the snapshot but never reached the ledger, and no replay will ever
   produce it again because the snapshot says that input is done.
2. **Input could be skipped silently.** The consumer ran with `auto.offset.reset=earliest`. If the offset the
   engine must resume from (snapshot offset + 1, or 0 with no or a corrupt snapshot) had been deleted by
   retention, Kafka moved the position to the earliest remaining record. The engine then built a book from a
   log with a hole in it: missing resting orders, cancels for orders it never saw, different trades.

Both are the same kind of failure: the engine keeps running in a state it cannot justify.

## Decisions

### 1. A failed send is fatal and sticky
- *Retry inside the publisher until it works* — **Rejected**: the producer already retries for
  `delivery.timeout.ms` (120 s, idempotent, `acks=all`). A failure reported to the callback means Kafka gave up;
  retrying the one record later would also reorder it behind newer events on the same partition.
- *Log the failure and carry on* — **Rejected**: this is the bug with a log line.
- *Skip the snapshot/commit for this batch but keep matching* — **Rejected**: the in-memory book has already
  moved past events nobody received, and every later event is built on them.
- **Chosen:** every `send` gets a callback that records the first failure. `flush()` calls `producer.flush()`
  and then throws `PublishFailedException` if any send failed; every later `publish*` and `flush()` throws too
  (the failure is never cleared), and an exception thrown by `send()` itself counts the same. The only way out
  is a new process.

### 2. Nothing is saved after a failure
`EventSourcedMatchingRunner.saveSnapshot()` flushes before it writes, and `KafkaMatchingConsumerLoop.run()`
flushes before it commits. With (1) both now throw before the write. The exception leaves `run()`; the final
`saveSnapshot()` after the loop is reached only after a clean `stop()`. Because the publisher's failure is
sticky, any other code path that tried to snapshot later would fail the same way.

### 3. The node exits with status 1
`MatchingNodeMain` catches whatever `run()` throws, prints one `FATAL` line plus the stack trace to stderr and
calls `System.exit(1)` (0 = clean stop, 2 = bad arguments). A supervisor restarts it; the new process restores
the last snapshot, replays the records after it and publishes their events again under the same deterministic
ids, which the ledger and risk sync already dedupe (ADR 0010 §1). Nothing is lost and nothing is applied twice;
the cost is downtime until Kafka accepts writes again.

### 4. Refuse to start when the log does not match the snapshot
After `assign`, before `seek`, `run()` reads the partition's beginning and end offsets and calls
`validateResume(partition, resume, begin, end)`:

- `resume < begin` → `LogTruncatedException`, naming the missing offsets and the remedy (restore a snapshot
  taken at `begin - 1` or later, or restore the retained log).
- `resume > end` → `SnapshotAheadOfLogException` (wrong topic or cluster, or the log was lost and recreated).

- *Fall back to the earliest record (previous behaviour)* — **Rejected**: a wrong book, silently.
- *Fall back to an empty book at the latest offset* — **Rejected**: every resting order disappears while their
  funds stay locked.
- **Chosen:** do not start. A human has to decide which state is the truth.

### 5. `auto.offset.reset=none`
The start-up check covers the moment of starting. If the position falls out of range later (records deleted
under a slow consumer), `none` makes `poll()` throw `OffsetOutOfRangeException` instead of resetting; it
propagates like any other fatal error.

## Consequences

- **A Kafka outage longer than the producer's delivery timeout stops the engine** instead of letting it run
  ahead of its outputs. It must be run under a supervisor that restarts it (the compose file and the tests do
  not provide one yet).
- **Retention on `orders.inbound` is now an operational contract**: a snapshot older than the log's first
  retained offset cannot be used. Snapshot interval and retention must be chosen together, and a corrupt
  snapshot (which falls back to replay from offset 0) is only recoverable while offset 0 is still retained.
- After a fail-stop the same events are published again with the same ids. Consumers that do not dedupe on the
  event id (market data on `orderbook.diffs`) see repeats.
- The consumer no longer auto-resets, so an engine pointed at a brand-new empty topic with a stale snapshot
  directory refuses to start (`SnapshotAheadOfLogException`) instead of quietly waiting.
- `KafkaEventPublisher` and `KafkaMatchingConsumerLoop` each gained a package-private constructor taking Kafka's
  `Producer` / `Consumer` interface, used by tests with `MockProducer` / `MockConsumer`.

## How it was verified

| Check | Result |
| :--- | :--- |
| `KafkaEventPublisherTest` (Kafka `MockProducer`) | 4 tests: all sends acknowledged → `flush()` returns; one failed send → `flush()` throws, a second `flush()` throws again, every `publish*` throws and sends nothing more; only the first failure is reported; an exception from `send()` itself is a failure. With the failure check disabled, 3 of the 4 fail ("expected `PublishFailedException` … nothing was thrown"). |
| `FailStopTest`, runner level | `saveSnapshot()` with a failing flush throws and writes no file; with a healthy publisher the flush happens before the file exists. With the order swapped (save, then flush) the test fails: the snapshot file exists. |
| `FailStopTest`, loop level (Kafka `MockConsumer`) | Failed flush after a batch, and at a snapshot point mid-batch: `run()` throws, no snapshot file, no committed offset, `close()` works. Clean stop: snapshot + commit as before. Log beginning at offset 5 with no snapshot: `LogTruncatedException` ("offsets 0..4"), nothing applied or published; with a snapshot at offset 4 it starts at 5. Snapshot at 99, log ending at 10: `SnapshotAheadOfLogException`, snapshot untouched. Out-of-range position during the run: propagates, no snapshot. |
| `validateResume` unit tests | Accepts resume = begin, resume = end, empty topic; rejects truncated and ahead-of-log. With the checks disabled both rejection tests and both loop-level start-up tests fail. |
| `LogTruncationLiveTest` (real Kafka 4.4.0, `Admin.deleteRecords`) | 200 commands produced, the first 50 deleted. In-process loop with no snapshot: `LogTruncatedException`, nothing published, no snapshot. Standalone `MatchingNodeMain` process on the same topic: exits with status 1, prints `FATAL … LogTruncatedException`, writes no snapshot. With a snapshot at offset 49: starts at offset 50 and processes through 199. With the old behaviour put back (`earliest`, no check) the test fails: "engine started on a truncated log and replayed up to offset 199 as if nothing were missing". |
| `KafkaCrashRecoveryLiveTest` (unchanged scenario, now with `auto.offset.reset=none` and the window in the snapshot) | 300,000 commands, engine process killed at offset 150,047, restarted from the snapshot at 150,000, replayed 150,000 records in 7.99 s; book identical to a crash-free run (75,673 bids, 74,961 asks, 28,983 trades) and replay window identical. |
| Fail-stop seen on real infrastructure | Not planned, but observed: while other builds overloaded the broker, a node's `partitionsFor` timed out; the node printed `FATAL … TimeoutException: Timeout expired while fetching topic metadata` and exited 1 instead of hanging. |

## Risks & open items

- **Not tested against a real broker failure**: no test stops Kafka mid-run (the compose services are shared).
  The publisher's behaviour on failed sends is tested with `MockProducer` only.
- No supervisor is configured; "exit 1 and get restarted" is a contract, not yet a deployment.
- `MatchingNodeMain`'s exit status is covered by the live truncation test only (it needs a broker to get as far
  as `run()`).
- The remedy for a truncated log (restore a newer snapshot or the log) is manual and has no tooling.
- Both live tests are sensitive to an overloaded broker: under heavy parallel load on this laptop the crash test
  failed twice for reasons unrelated to the change (the node could not fetch metadata within 30 s; the node
  did not get past its first batch within the test's 120 s window) and passed when the load dropped.

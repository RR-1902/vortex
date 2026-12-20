# ADR 0011: Order-Id Replay Window (a command takes effect at most once)

- **Status**: Accepted (extends 0002, 0003, 0010)
- **Date**: 2026-12-20
- **Deciders**: Rohith Rajan V
- **Modules**: `vortex-matching-engine`

## Context

ADR 0010 §2 says a retried order is safe because "the engine rejects a second copy as `DUPLICATE_ORDER_ID`".
That was only true while the first copy was still resting: `OrderBook.processNewOrder` looked the id up in
`orderIndex`, which holds resting orders only. If the original had already filled, been cancelled, or been
rejected after validation (FOK, no liquidity), the second copy was a brand-new order and matched again: one
client order, two executions, one funds hold.

The gateway now allocates order ids from one global monotonic counter, never reuses an id, and after a Kafka
timeout re-publishes the same command with the same id. So the engine has to answer one question exactly,
forever, with bounded state: *has this order id been consumed before?*

Two constraints shape the answer:

- **Determinism.** The book is rebuilt by replaying the input log (ADR 0003). Whatever decides "duplicate" must
  give the same answer on replay as it did live, and must survive a restart from a snapshot.
- **The hold rule.** `HoldReleaseRule` (ADR 0010 §4) ends an order's funds hold on every terminal event except
  `DUPLICATE_ORDER_ID`, `ORDER_NOT_FOUND` and `INVALID_ORDER_ID`. A copy of a live order must therefore never be
  reported as anything else, or the original's hold is freed while it is still on the book.

## Decision

### 1. A sliding bitmap over order ids
`OrderIdReplayWindow` keeps the highest id seen (`maxSeen`) and one bit per id in `(maxSeen - W, maxSeen]`,
`W` a power of two, bit position `id & (W - 1)`. It is the IPsec anti-replay window (RFC 4303) with a larger `W`.

- `check(id)`: above `maxSeen` → `FRESH`; `W` or more below → `STALE`; otherwise the bit decides
  `DUPLICATE` / `FRESH`.
- `record(id)`: a new maximum first clears the slots of the ids in `(maxSeen, id]` (they belonged to ids that
  just left the window; everything if the jump is `>= W`), then sets the bit.

Options considered:

- *Remember every id forever (a hash set)* — **Rejected**: exact, but unbounded. It grows with every order ever
  placed, and it would have to be written into every snapshot.
- *A time-based window ("remember ids for N minutes")* — **Rejected**: wall-clock time is not part of the input
  log, so a replay hours later would expire different ids than the live run did and build a different book. It
  could be made deterministic by driving it from command timestamps, but those are set by the gateway, are not
  monotonic across gateway instances, and the memory needed would depend on the order rate.
- *Engine-assigned order ids* — **Rejected**: duplicates would disappear by construction, but the funds hold is
  placed by risk before the engine sees the order and is keyed by order id; the id has to exist before the
  engine runs. The gateway's retry would also have nothing to carry that identifies "the same order".
- *The resting-order index alone (previous behaviour)* — **Rejected**: this is the bug.
- **Chosen:** the bitmap. Fixed memory, exact inside the window, a pure function of the sequence of commands
  (so replay-deterministic), a few nanoseconds per order, trivially serialisable.

`W` defaults to 2^20 = 1,048,576 ids (128 KiB per book) and is a constructor parameter of `OrderBook`.

### 2. Where the check sits in `processNewOrder`
Order of checks, which must not change:

1. Field validation (`INVALID_ORDER_ID`, `INVALID_QUANTITY`, `INVALID_PRICE`, `INVALID_TIME_IN_FORCE`).
   A command rejected here does **not** consume its id.
2. `orderIndex.containsKey(id)` → `DUPLICATE_ORDER_ID`. Kept first on purpose: a copy of a *resting* order is a
   duplicate even if its id has long left the window, and must never be `STALE`.
3. Window: `DUPLICATE` → `DUPLICATE_ORDER_ID`; `STALE` → new reject reason `STALE_ORDER_ID`; `FRESH` → the id is
   recorded and the order proceeds.

The id is recorded as soon as the command passes step 2, whatever happens next (FOK reject, no liquidity, fill,
rest, STP cancel): it is consumed. Cancels are not windowed; a repeated cancel is already harmless
(`ORDER_NOT_FOUND`).

`STALE_ORDER_ID` is appended to `RejectReason` and, under `HoldReleaseRule`, **ends the hold**. That is correct:
step 2 has already established that no order with this id is resting, so either the original finished (its hold
is already gone and the release is a no-op) or it never reached the engine (the hold would otherwise leak).

### 3. The window is part of the snapshot (format version 2)
A restarted engine that forgot the window would accept a duplicate sent after the restart. `OrderBookSnapshot`
carries `ReplayWindowState` (`maxSeen` + the bitmap words; an immutable value with content equality, because a
record holding an array compares by identity). `FileSnapshotStore` writes format version 2, with the window
inside the SHA-256-checksummed payload, and still reads version 1.

Restoring a version 1 snapshot (no window): the ids of orders that finished before it are unknown and cannot be
recovered; the resting orders' ids are recorded, so each of those is still refused after it later fills.

While in this file: `save()` now fsyncs the directory after the atomic rename. Without it the rename itself can
be lost on power failure, leaving the previous snapshot although `save` returned. Windows cannot open a
directory as a channel; that one failure is ignored there and nowhere else.

### 4. Snapshot restore inserts levels worst → best
Found while adding the window to `restoreFrom`: levels were inserted best → worst, the ladder's worst case
(each insert shifts the whole sorted key array, ADR 0010 §7), so restore time was quadratic in book depth.
Levels are now inserted worst → best (each one is the new best: an append), keeping FIFO order within a level.

## Consequences

- **A second copy of any NEW_ORDER inside the window is rejected exactly**, live, on replay and after a restart.
- **An order that arrives `W` or more ids behind the newest id is rejected as `STALE_ORDER_ID` and its hold is
  released**, even if it is the first copy. Ids come from one global counter shared by all symbols, so "W ids"
  means 1,048,576 orders placed on the whole exchange between the allocation of an id and its arrival at the
  engine. The gateway publishes right after allocating, so this needs a command to be delayed behind a million
  later ones in the same partition; it is the price of bounded state and it fails closed (no execution).
- **Order ids must never be reused.** Reuse was tolerated before (once the first order was gone); it is now a
  `DUPLICATE_ORDER_ID` or `STALE_ORDER_ID` reject. No test or benchmark in this module reused an id, so none
  had to change; any caller that recycles ids (the single-node runtime, external load tools) must stop.
- **Memory**: `W / 8` bytes per book, 131,072 bytes at the default.
- **Snapshot size**: every snapshot grows by 12 bytes (`maxSeen` + word count), plus `W / 8` = 131,072 bytes
  once the book has seen an order (an untouched book writes no words).
- **`W` is part of the state machine.** The same log replayed with a different `W` can reject different
  commands. A snapshot written with one `W` cannot be restored into a book built with another: `restoreFrom`
  throws. Changing `W` means replaying from a log that still starts at offset 0, or a migration that is not
  written yet.
- `OrderBook.snapshot()` copies the bitmap (128 KiB); it is off the matching path and runs once per snapshot
  interval.
- Upgrade: the first restart from a version 1 snapshot cannot detect duplicates of orders that finished before
  that snapshot. After the first version 2 snapshot the gap is closed.

## How it was verified

All numbers measured on the laptop from ADR 0009, inside the build container
(`eclipse-temurin:25-jdk`, Java 25.0.5), **while two other builds and their live tests were running on the same
machine** (one other build during the last benchmark set). Absolute timings are therefore several times worse
than the README's and noisy; see the benchmark row.

| Check | Result |
| :--- | :--- |
| `OrderIdReplayWindowTest` | 6 tests. Property test against a naive model (a `HashSet` of every recorded id + the max): 3 window sizes × 40 seeds × 5,000 steps with in-order ids, late ids, duplicates, stale ids and jumps past whole windows. Also ids up to `Long.MAX_VALUE`, state export/import. |
| `OrderBookReplayProtectionTest` | 12 tests: second copy after a full fill, after a cancel, after an IOC remainder cancel, after FOK / no-liquidity rejects → `DUPLICATE_ORDER_ID`, no trade; validation rejects do not consume the id; duplicate of a resting order whose id left the window is still `DUPLICATE_ORDER_ID`; id `W` below the max is `STALE_ORDER_ID`; out-of-order ids each accepted once; duplicate after `restoreFrom` rejected; restore of a window-less snapshot. |
| `FileSnapshotStoreTest` | 7 tests: v2 round trip, hand-built v1 file loads with an empty window, a flipped bit in the window section fails the checksum, a truncated window section with a valid checksum is rejected. |
| `CrashRecoveryReplayTest` | Snapshot + delta replay of 10,000 commands gives an identical book **and** identical window state; a duplicate of an order filled before the snapshot is rejected after recovery. |
| Tests fail without the fix | One run with the fixes switched off (`check()` forced to `FRESH`, the store writing an empty window): 7 `OrderBookReplayProtectionTest` and 4 `OrderIdReplayWindowTest` tests fail (a re-sent order trades again: "expected 0 trades but was 1"), as do the v2 round trip, the crash-recovery equality and the duplicate-after-recovery test. The tests that still pass in that run are the ones guarding behaviour that already held (duplicate of a resting order, validation rejects, cancels, v1 load, checksum). |
| Window cost in isolation | `check` + `record` on 20,000,000 ascending ids: 7.4–11.5 ns per order on the loaded machine (15–34 ns before the in-order fast path was added). The raw book spent 1,100–3,500 ns per command in the same conditions. |
| `MatchingEngineBenchmark`, before vs after, interleaved (one JVM per run, ABBA order) | Raw book, 4 runs each, with one other build running: before 1.05M / 1.03M / 1.34M / 0.97M ops/s, p99 2.6–3.6 µs; after 1.50M / 1.17M / 1.43M / 1.36M ops/s, p99 2.2–3.1 µs. Disruptor peak: before 0.50M–1.48M, after 0.81M–1.41M ops/s. **No slowdown from the window is visible**; the "after" runs being faster is noise (identical code varied 1.4× here), not an effect of the change. Two earlier sets taken while three or four other builds were running were 2–4× slower and useless for comparison (before 377k–899k, after 289k–775k ops/s; identical code varied 2.4×). None of these runs reproduces the README's 5.05M ops/s, which the README reports for the host (Windows, Java 25.0.4.1) rather than a container next to other builds; that figure should be re-measured the same way before it is quoted for this build. |
| `RestoreDepthBenchmark` (new), two runs each, median of 5 | 50,000 levels per side: 741 / 1,372 ms before → 44 / 33 ms after. 10,000 levels: 30 / 55 ms → 3.9 / 4.3 ms. 1,000 levels: 1.1 / 1.5 ms → 0.6 / 0.7 ms. |

## Risks & open items

- The benchmark comparison was made in a container on a shared, busy machine. It shows no slowdown, but the
  README numbers have not been re-measured for this build.
- The directory fsync is exercised by every snapshot test on Linux, but its effect (surviving power loss) is not
  tested; nothing here cuts power.
- No migration exists for changing `W` on a running system.
- The guarantee depends on the gateway never reusing an id and allocating from one monotonic counter; the engine
  cannot check that.

# ADR 0014: Ledger Hardening — Self-Trades, Deposits as Events, Outbox Removal & Batched Durability

- **Status**: Accepted (amends 0004 and 0009; extends 0010; amended by 0016, see the notes marked *Amended*, and §5 by [0021](0021-one-ledger-transaction-per-poll.md))
- **Date**: 2026-12-20
- **Deciders**: Rohith Rajan V
- **Modules**: `vortex-settlement-service`, `vortex-contracts`

## Context

The PostgreSQL ledger is the source of truth for money. A review of the settlement service found one bug that
corrupts it, one table that only costs, one flow that did not exist outside tests, and a throughput ceiling far
below the matching engine's. Every number below was measured on the laptop described in ADR 0009, against the
PostgreSQL 18.7 container from `docker-compose.yml`, with the JVM in a second container on the same Docker
network (`scripts/mvn-docker.sh`). Other builds and benchmarks were running on the machine at the same time, so
absolute numbers moved by 2–3× between runs; before and after were therefore measured in alternation.

## Bugs found and fixed

| # | Bug | How it was found | Fix | Proof |
| :--- | :--- | :--- | :--- | :--- |
| 1 | **A self-trade inflated the account.** With `stpMode: "NONE"` the engine can match two orders of one account. `settleTradeOnce` kept four balances in a map keyed by (account, asset); with buyer = seller that is two rows, read once and written twice each with absolute values computed from the first read. The second write restored the `locked` amount the first had removed. | Code review, then a live test that failed first: `USD locked ==> expected: <0> but was: <990>`, and reconciliation reported `expected=1000, actual=1990` (USD) and `expected=10, actual=20` (BTC): exactly + notional and + quantity. | One entry per distinct row: locked once, all deltas summed in memory, written once with `available = available + ?, locked = locked + ?`. | `selfTradeMovesLockedToAvailableWithoutChangingTotals` on PostgreSQL and on the in-memory twin (which was already correct, now pinned). |
| 2 | **Dead outbox.** Every trade inserted a row into `outbox_events`; nothing read the table. | Code search: no reader in any module. | Insert, table, index and in-memory twin removed. | Suite green; `DROP TABLE IF EXISTS` in `schema.sql`. |
| 3 | **`deposit` accepted a negative amount** (it would have reduced `available`). | Review while adding the deposit flow. | Rejected in the repository and in `FundsDepositMessage`. | `depositRejectsNonPositiveAmounts`, `fundsDepositRejectsValuesTheLedgerCannotStore`. |

The same class has no second instance of the stale-read pattern: holds, releases and deposits lock one account
row and write it once, and `order_holds` is updated relatively (`remaining - ?`). One ordering difference
remains and is harmless today: a release locks the hold row and then the account row, a settlement locks account
rows and then updates hold rows. The two can only meet for the same order, whose events arrive on one partition
and are applied by one thread; if that ever changes, PostgreSQL reports a deadlock (40P01) and the repository
retries.
*Amended (ADR 0016 §7): two things here were wrong or are no longer true. The hold update was not purely
relative: it was `GREATEST(remaining - ?, 0)`, and it silently updated nothing for an order without a hold row.
And the ordering difference is gone: every transaction now locks account rows first (ascending account, asset)
and hold rows second (ascending order id), a release included.*

## Decisions

### 1. Fix settlement for self-trades; do not forbid them at the gateway
- *Reject `stpMode: NONE` at the gateway* — **Rejected**: it hides the bug instead of removing it. The ledger must
  settle every trade the engine can emit, including replays of events already in Kafka, and a second writer or a
  future STP mode would hit the same code. Whether self-trades are *allowed* is a market rule and stays a
  separate decision.
- *Special-case buyer = seller* — **Rejected**: two code paths for money, one of them rarely run.
- **Chosen:** one path. The trade's rows are a sorted map of distinct (account, asset) keys; a self-trade simply
  has two entries instead of four. Four `ledger_entries` rows are still written; for a self-trade they sum to
  zero per asset and per account (quote and base each move locked → available).

### 2. Remove the outbox (reverses part of ADR 0004)
ADR 0004 chose an outbox to keep Redis in step with the ledger. ADR 0010 then gave the ledger and the risk store
the same ordered Kafka stream (`settlement.events`), which does that job: both are idempotent consumers of one
log. The outbox never got a relay and grew by one row per trade.
- *Build the relay* — **Rejected**: a second delivery path for the information Kafka already delivers, with its
  own ordering and failure modes to reconcile against the first.
- **Chosen:** delete it. An outbox is the right tool when the database is the only durable log; here Kafka is.

### 3. Deposits are events, and the ledger commits before the risk store is credited
Funds entered only through test code calling the repository and Redis separately. The invariant that matters:
**funds become spendable (Redis) only after the ledger has durably recorded them.** Otherwise an order can be
accepted against money the ledger does not have, its `ORDER_HOLD` reaches the ledger first, `placeHold` fails
with `InsufficientFundsException`, and the settlement consumer stops (by design).

- *Redis first, ledger after* — **Rejected**: exactly the failure above, and after a crash between the two the
  risk store holds money that exists nowhere durable.
- *Ledger transaction + outbox row + relay to Redis* — **Rejected**: correct, but it is the mechanism removed in
  decision 2, needing a poller, a published marker and its own crash handling, to move one number.
- *Risk store consumes `funds.commands` itself* — **Rejected**: two independent consumers give no order between
  ledger and Redis.
- **Chosen:** `FundsDepositMessage` on a new topic `funds.commands`, consumed by the settlement consumer. For each
  deposit it (1) commits in PostgreSQL, idempotent on the event id, with a synchronous commit, then (2) calls
  `FundsCreditSink.credit(eventId, …)`, which the application wires to the risk store's idempotent credit. Step
  2 runs on every delivery, also when step 1 reports a duplicate, and the Kafka offset is committed only after
  both. A crash between the steps redelivers the deposit; the ledger ignores it and the credit happens. This is
  a dual write made safe by ordering, idempotency on both sides and at-least-once delivery, which is what ADR
  0004 was missing when it rejected dual writes.

Ordering between the two topics is causal, not a Kafka property: an order's hold cannot exist before the gateway
accepted the order, which needs the Redis credit, which follows the ledger commit. A deposit frame arriving on
`settlement.events`, or any other frame on `funds.commands`, stops the consumer rather than move money on the
word of a misconfigured producer.

Limits: the sink receives the amount in the message. If a producer reuses an event id with a different amount,
the ledger keeps the first and the risk store must do the same, so its idempotency marker has to live at least
as long as the topic's retention. Withdrawals are not part of this ADR.

### 4. Fewer round trips, same isolation and lock order
The old code prepared and executed each statement on its own. Counted from the code: 23 round trips per trade
(1 isolation, 1 dedupe, 1 trade, 4 ensure, 4 lock, 4 update, 4 ledger, 2 hold, 1 outbox, 1 commit) and 9 per
hold or release.

- *One transaction for a whole poll batch* — **Rejected**: one bad event would roll back every good one before it,
  a deadlock retry would replay the batch, and row locks would be held across up to 500 events.
- *Stored procedures (one call per event)* — **Rejected for now**: fewest round trips, but it moves the money
  logic into PL/pgSQL, out of the code the tests and the in-memory twin cover.
- *JDBC batching + `reWriteBatchedInserts`* — **Not needed**: a batch saves round trips only among identical
  statements; the form below sends different statements together, and the four ledger rows are one multi-row
  `INSERT` already.
- *One pooled connection for a poll batch* — **Left out after measuring**: borrowing and returning a pooled
  connection costs 1.2–7.5 µs against 0.23–0.45 ms for one round trip.
- *`COMMIT` appended to the write round trip (2 instead of 3)* — **Measured, rejected**: 321 / 409 / 506 events/s without against 529 / 539 / 583 with in three
  alternating pairs, but the client could no longer check the write results before the commit, and it relies on
  the driver tolerating a `COMMIT` it did not issue.
- **Chosen:** every transaction is three round trips. (1) *Read*: dedupe on `processed_events` (for a trade, in one
  statement with the `trades` insert), create missing account rows with one multi-row `INSERT … ON CONFLICT DO
  NOTHING`, lock and read all rows with one `SELECT … WHERE (account_id, asset) IN (…) ORDER BY account_id,
  asset COLLATE "C" FOR UPDATE`. (2) *Write*: one relative `UPDATE` per distinct account row, the ledger rows,
  the hold rows. (3) `COMMIT`. The statements of one step are sent `;`-separated in one exchange; the server
  still executes them one after another, each seeing the previous one's effects.

Lock order: `EXPLAIN` shows `LockRows` above `Sort`, i.e. rows are locked in sorted order, as the PostgreSQL
documentation describes for `ORDER BY` with a locking clause. `COLLATE "C"` makes that order the same as the
Java key order whatever the database collation. The explicit insufficient-funds check stays in front of the
`CHECK (… >= 0)` constraints so the error names the cause. READ COMMITTED is now set once on the pool instead
of once per transaction; it is also PostgreSQL's default.

### 5. One disk flush per poll batch, not per event
After decision 4 a settlement was still slow, and the reason was not the network: on this machine a synchronous
commit costs about 22 ms (45 transactions/s) (pgbench, one client, one WAL record per transaction) against 0.65 ms (1,535/s) with
`synchronous_commit = off` and 0.23–0.45 ms for a round trip. One flush per event caps one consumer thread near
1 / flush time, whatever else is optimised.

- *`synchronous_commit = off` for the service* — **Rejected**: the consumer would commit Kafka offsets for
  transactions a database crash can still lose; those events would never be applied.
- *Several consumer threads (group commit)* — **Rejected**: events for one account must stay in order.
- **Chosen:** engine events are applied through `PostgresSettlementRepository.deferringDurability()`: the same
  transactions, each with `SET LOCAL synchronous_commit TO off`, so `COMMIT` returns without waiting for the
  disk. After the batch the consumer calls `flush()` (one small synchronous transaction; a synchronous commit
  returns only when the WAL is on disk up to its own record, which lies after all earlier ones) and only then
  commits the Kafka offsets. PostgreSQL guarantees that asynchronous commit cannot make the database
  inconsistent; a crash can only lose the most recent transactions, and here those are exactly events whose
  offsets were not committed, so they are delivered and applied again. Deposits do not use this path: the
  credit to the risk store is an effect outside the database, so the deposit is committed synchronously first.
  Direct callers of the repository keep the old behaviour (durable on return).
  *Amended (ADR 0016 §3): "those are exactly events whose offsets were not committed" assumed a crash ends the
  batch. If PostgreSQL crashes and recovers inside one batch and the pool reconnects, the rest of the batch
  applies, the flush succeeds, and offsets were committed past events whose commits the crash had lost.
  `flush()` now checks the batch (same server run, every event still recorded, no connection error) before it
  vouches for it.*

### 6. Fail-stop that an operator can see
The consumer already stopped on an event it could not apply, but silently: `failure()` was set and the thread
ended. It now logs at ERROR with the event's type, id, topic, partition and offset, and runs an `onFailure` hook
once. *Amended (ADR 0016 §8): this sentence used to end "the service main exits non-zero from it", but when it
was written no service main existed; the consumer only offers the hook. It is a contract on whoever wires the
consumer into a process: **the `onFailure` hook must end the process with a non-zero exit status**, and its
supervisor must restart it. A wiring that ignores the hook leaves a stopped consumer inside a live process,
which is the silent stall this decision exists to prevent.* Given that contract, a poison event makes the
service **crash-loop visibly** at the same offset instead of stalling quietly. That is deliberate:

- *Skip the event / dead-letter it and continue* — **Rejected**: every later event for those accounts would be
  applied to balances that are already wrong, and the ledger would diverge from the engine and the risk store
  with nothing pointing at the cause.
- **Chosen:** stop, never skip. Resolution is manual: read the logged event and cause; either fix the data the
  event depends on (for example a missing deposit) or deploy a fix for the code that rejects it; restart. The
  consumer resumes at the same event, and everything it had applied before stopping is skipped by its event id.

## Results (live, `VORTEX_LIVE=1`)

Three alternating runs of the old code (commit `53c0b17`: old repository, new benchmark) and the new code.

| Measurement | Before | After |
| :--- | :--- | :--- |
| Order lifecycle on one thread, as the consumer applies it (2 holds, 1 trade, 2 releases per order pair) | 31 / 48 / 60 ledger events/s | 130 / 166 / 425 events/s with one flush per 500 events (consumer mode); 35 / 57 / 149 with a flush per event |
| 2,000 trades, 16 threads, 20 hot accounts | 61 / 63 / 162 trades/s | 81 / 201 / 177 trades/s |
| 2,000 trades, 16 threads, 200 accounts | 99 / 397 / 232 trades/s | 158 / 193 / 226 trades/s |
| No contention, 1 thread | 21 / 81 / 49 trades/s | 20 / 57 / 65 trades/s |
| No contention, 16 threads | 126 / 444 / 192 trades/s | 184 / 170 / 475 trades/s |
| Deadlock / serialization retries in all concurrent runs | 0 | 0 |

Values are run 1 / run 2 / run 3, each "before" taken immediately before the "after" in the same column
position. Reading them honestly:

- **Consumer path (first row): 3.5–7.1× in every pair** (4.2×, 3.5×, 7.1×). This is the sustained rate of one
  settlement consumer, which is what bounds the exchange: 52–170 orders/s per consumer on this laptop under
  load, against 12–24 before. With a flush per event the same code gives 1.1–2.5×.
- **Trade rows: no difference that survives the noise.** Each of those settlements pays a synchronous commit,
  and the flush (about 22 ms when measured alone, and varying with whatever else used the disk) hides the
  saving of 20 round trips at 0.23–0.45 ms each. Run 2 is even lower after than before. The round-trip work
  pays off only once the flush is taken out of the per-event path (decision 5); it is kept because that path
  is then bound by round trips: the fold-the-commit experiment moved it by 15–65% for one round trip of three.
- The machine was shared with other builds throughout; the same code varied by up to 4× between runs. These
  numbers rank the options; they are not capacity figures. ADR 0009's 568–2,254 settlements/s were not
  reproduced under these conditions by either version.

| Test | Result |
| :--- | :--- |
| Self-trade on PostgreSQL | Fails before the fix (`locked` 990 instead of 0, drift + notional / + quantity); passes after: `available`/`locked` exact for both assets, 4 ledger legs, holds spent, 0 drift. |
| Trade without enough locked funds | `InsufficientFundsException`, nothing written, event not marked; settles once the funds are locked. |
| Second event reusing a settled trade id | Fails with `23505`; balances and `processed_events` unchanged. |
| Deferred commits | Redeliveries ignored, results visible at once, `pg_current_wal_flush_lsn()` past the last commit after `flush()`, `synchronous_commit` back to `on` on the pooled connection. *Amended: the LSN check alone passes without any `flush()` once the WAL writer has run (about 200 ms); ADR 0016 §3 adds a per-backend WAL fsync count that does not.* |
| Consumer (Kafka `MockConsumer`, in-memory ledger) | Redelivered deposit: ledger once, sink twice with the same id, ledger before sink. Sink failure, ledger failure, flush failure: stop, no offset commit, hook runs once. Flush precedes every offset commit. Deposit frame on the engine stream refused. |
| Codec | `FUNDS_DEPOSIT` round trip; unknown type, every truncated prefix, trailing byte, wrong type and out-of-range values rejected. |
| Suites | `vortex-contracts` 8 tests, `vortex-settlement-service` 24 tests, all green live; 21 of the 32 run without Docker. |

## Risks & open items

- Durability of the deferred path rests on PostgreSQL's documented behaviour; a database crash between deferred
  commits and the flush was not injected. The flush itself is verified through the WAL flush position.
- The consumer was tested on `MockConsumer`, not yet end to end against Kafka with the funds topic; the
  application must create `funds.commands` and wire `FundsCreditSink` to the risk store.
- `flush()` uses `pg_logical_emit_message` to write a WAL record without a table; it is executable by `PUBLIC` by
  default, but a hardened role setup must keep that grant.
- Three round trips per event is now the limit of one consumer thread; a stored procedure per event, or folding
  the commit into the write, are the next steps if more is needed.
- `order_holds` and `processed_events` grow without bound; retention is not designed yet.
- A deposit whose values break the rules cannot be produced through `FundsDepositMessage`, but a foreign producer
  writing such a frame would stop the consumer (decision 6 applies).

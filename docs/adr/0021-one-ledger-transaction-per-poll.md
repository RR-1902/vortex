# ADR 0021: One Ledger Transaction Per Poll

- **Status**: Accepted (amends 0014 §5; closes the open item of 0020 §4)
- **Date**: 2026-12-24
- **Deciders**: Rohith Rajan V
- **Modules**: `vortex-settlement-service` (`LedgerBatch`, `LedgerEvent`, `SettlementLedger.applyInOrder`,
  `PostgresSettlementRepository`, `SettlementEventConsumer`), `vortex-exchange-app` (`SettlementServiceMain` metrics)

## Context

After ADR 0020 the gateway accepts about 1,000 new orders/s and settlement became the stage that falls behind:
114,790 events after 45 s at 2,060 requests/s. The consumer applied one PostgreSQL transaction per event. ADR 0014 had
already removed the disk wait from each of them (deferred commits, one verified flush per poll), so what was left is
the transaction itself: three network round trips (read and lock, write, commit) for every hold, trade and release, one
after another on one thread. A second consumer is not possible: the settlement stream is one ordered partition.

ADR 0014 kept one transaction per event because the ledger decides a lot per event: is it a redelivery, and of the
same event; does the order's own hold cover the trade; does a credit pass the account limit; and which event exactly
must the consumer stop at. A larger transaction must not change any of those answers.

## Decision

### 1. The engine events of a poll are settled in one transaction

`SettlementEventConsumer` queues the engine events of a poll and hands them to `SettlementLedger.applyInOrder`.
`PostgresSettlementRepository` applies up to 500 at a time through `LedgerBatch`, in four round trips however many
events there are:

1. insert all event ids into `processed_events`, and read which account each referenced hold belongs to;
2. create missing account rows, then lock and read every account row in `(account_id, asset)` order, then every hold
   row in `order_id` order: the lock order every ledger transaction already uses (ADR 0014, 0016);
3. apply the events in memory, in order, in exact 64-bit arithmetic, then write trades, balances, ledger entries (one
   row per leg, in event order) and holds, each as one statement over arrays;
4. commit, without waiting for the disk, as before.

Deposits stay separate: each is committed durably before Redis is credited (ADR 0014 §3), and everything queued before
one is applied first, so the order of effects is unchanged.

### 2. The batch refuses nothing; it steps aside

`LedgerBatch` handles only the ordinary case: every event id new, every hold present and sufficient, every balance
within its limits. At the first thing that is not, the transaction is rolled back and **the same events go through the
single-event methods**, unchanged. They compare a redelivery with what was stored, name the refused event, and stop at it
with the events before it applied. A constraint violation (SQLSTATE classes 22 and 23) or an arithmetic overflow is
treated the same way. A failure that says nothing about the events (a lost connection, a timeout, a restarted server) is
thrown as it is.

So the rules for refusing money movements exist once. A mistake in the batch's own checks can cost time (a needless
fallback) or hit a schema constraint; it cannot introduce a second opinion about what is allowed.

### 3. Durability is verified per event, as before

Every event id of a batch joins the durability barrier (ADR 0016 §3). The flush still checks that the server is the
same run and that each event of the poll is still recorded before Kafka's offsets move.

## Rejected alternatives

- *Several consumers, partitioned by account* — a trade touches two accounts, so the stream cannot be split by account
  without splitting trades.
- *Pipelining single-event transactions without waiting* — the next event's checks need the previous one's result.
- *Savepoints per event inside one large transaction* — keeps the per-event round trips, which are the cost.
- *A stored procedure per event or per batch* — moves the money rules into a second language. The rules would exist in
  Java (in-memory ledger, single events) and in PL/pgSQL.
- *Applying the ordinary events of a batch and setting the odd one aside* — reorders events. Later events depend on
  earlier ones.
- *Teaching the batch to compare redeliveries* — a second copy of those rules, for a case that occurs only after a
  restart.

## Also fixed

`vortex_settlement_tx_retries_total` always read 0: the consumer works on the repository returned by
`deferringDurability()`, which counted its own retries, while the metric read the original's. The two now share their
counters.

## Verification

| Test | What it shows |
| :--- | :--- |
| `LedgerBatchLiveTest.aBatchIsIndistinguishableFromTheSameEventsOneByOne` | 16 random streams per run (holds, trades on two symbols, self-trades, price improvement, releases of finished and unknown orders, redeliveries, refusals), each applied both ways on the real PostgreSQL. Same stopping event, same reason, and equal rows in `accounts` (versions included), `order_holds`, `trades`, `ledger_entries` (in order) and `processed_events`. |
| `…aRefusalInsideABatchStopsExactlyThereForTheSameReason` | seven refusals, each third of four events: funds, second hold, no hold, hold too small, someone else's hold, one order on both sides, overflow |
| `…aBatchDeliveredAgainWholeOrInPartChangesNothing` | a poll delivered twice, and a poll that overlaps the previous one by 100 events |
| `…aFlushAfterABatchVerifiesEachOfItsEvents` | one event of a batch missing from the database: the flush refuses, naming the count |
| `SettlementEventConsumerTest` (3 new) | one ledger call and one flush per poll; a refused event inside a poll is the one named in the log, and nothing is committed; events before an unreadable record are applied |
| `PostgresSettlementLiveTest` (25, unchanged) | the single-event behaviour is as it was |

## Results

One laptop (i5-1345U, everything in containers, another project using about one of its twelve CPUs). The load runs were
made in turn, before, after, before, after, each with fresh containers and the same load tool: target 2,000 requests/s, 40
accounts, 32 connections, 10 s warm-up and 45 s measured.

| Run | Requests/s | HTTP p50 / p99 ms | Settlement events behind at load end | Everything caught up after | Money invariants |
| :--- | ---: | ---: | ---: | ---: | :--- |
| before, 1 | 690.6 | 41.2 / 121.8 | 53,852 | 56.6 s | all held |
| **after, 1** | 763.9 | 38.4 / 90.6 | **0** | **4.5 s** | all held |
| before, 2 | 813.3 | 34.6 / 98.6 | 61,127 | 107.7 s | all held |
| **after, 2** | 749.3 | 37.7 / 109.2 | **0** | **3.6 s** | all held |

Against PostgreSQL alone, one thread, one disk flush per 500 events, both in one test run: 186 events/s with a
transaction per event, 2,459 with a transaction per 500 (13 times).

What it does not show:

- **The front door is not faster.** 749 to 764 requests/s after against 691 to 813 before is noise: on this laptop the
  gateway is the limit.
- **The new ceiling of settlement is not measured.** The gateway could not produce more than settlement took. On the
  machine of ADR 0020, which reached 2,060 requests/s, it has not been run.

Suites on the final code: 495 tests, 0 failures, 0 skipped with live Kafka, PostgreSQL and Redis (88 of them skip without).

Fault injection on the final code ([CHAOS.md](../CHAOS.md), last section): PostgreSQL and settlement were each killed at 150
and again at a target of 1,500 requests/s. In the heavier PostgreSQL run settlement stopped at a named event, restarted
and caught up. Redis equalled the ledger for every account each time.

## Risks & open items

- **After a restart the first polls are slower.** Redelivered events go one by one, at the previous speed. A steady rise
  of `vortex_settlement_batches_one_by_one_total` means a replayed stream.
- **Rows stay locked for a whole batch** (tens of milliseconds) instead of one event. Settlement is the only writer of
  these rows in a running system; the rebuild tool requires settlement to be stopped.
- **The single partition remains.** This raises the ceiling of one consumer; it does not make settlement parallel.

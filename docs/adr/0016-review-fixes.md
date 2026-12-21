# ADR 0016: Fixes From the Independent Review

- **Status**: Accepted (amends 0010, 0013 and 0014; section 5 amended by 0017, marked *Amended* in place)
- **Date**: 2026-12-21
- **Deciders**: Rohith Rajan V
- **Modules**: `vortex-risk-engine`, `vortex-api-gateway`, `vortex-settlement-service`, `vortex-exchange-app`
  (sections 9 and 10 record decisions made in `vortex-matching-engine` and `vortex-market-data-gateway`)

## Context

An independent review of the money path (gateway → Redis holds → `orders.inbound` → engine →
`settlement.events` → PostgreSQL ledger and Redis risk sync) found eight defects in the modules above and two
more in the engine's output topic and the market-data consumer. None was caught by the existing suites, which is
why every fix below started from a test that failed on the code as it was, for the reason the review gave.

| # | Severity | Finding |
| :--- | :--- | :--- |
| 1 | High | The Lua scripts compared amounts as doubles. Above 2^53 Redis accepted a hold the ledger refuses, and the settlement consumer then halts on that order's `ORDER_HOLD`. |
| 2 | Medium | The at-most-once markers in Redis expired after 7 days, but replays are not bounded by 7 days. |
| 3 | Medium | `flush()` was not a durability barrier if PostgreSQL crashed and recovered inside one poll batch. |
| 4 | Medium | An Idempotency-Key was not bound to the request it was first used for. |
| 5 | Medium | The order-id sequence re-issued ids if its Redis key was lost or rolled back. |
| 6 | Low–medium | A command the engine dead-letters (client-supplied symbol id that disagrees with the symbol) leaked its hold. |
| 7 | Low | A trade for an order without a hold row was settled out of the account's other orders' locked funds. |
| 8 | — | Dead code, and comments and ADR text that said things that were not true. |

## Decisions

### 1. No numeric comparison of amounts in Lua
A Lua number is a double. `reserve_balance.lua` decided with `if available < amount` on `tonumber()` values:
with `available = B`, `B ≥ 2^53` and suitably aligned (for example 2^53, 2^53 + 4, 2^60, 2^62), a hold of
`B + 1` is the same double as `B`, so the hold was accepted and the exact `HINCRBY` that followed left
`available = -1`. `release_balance.lua`, `consume_balance.lua` and `apply_trade.lua` chose `min(held,
requested)` the same way: a request one unit above a hold of 2^53 took the request, leaving `hold.amount = -1`
and `locked = -1` (the hold is then never deleted), and a partial release of 2^53 from a hold of 2^53 + 1
released the whole hold.

- *Arbitrary-precision comparison of decimal strings in Lua (compare lengths, then digits)* — **Rejected**: it
  works, but it is a second implementation of integer arithmetic next to the one Redis already has, and every
  script would need it in several places.
- *Cap amounts at 2^53 in the gateway* — **Rejected**: a balance is a sum of many amounts and is not capped by
  capping each order; the scripts would still be wrong for a large account.
- **Chosen:** let Redis do the arithmetic and decide on the **sign**. Do the exact `HINCRBY` first; the sign of
  a 64-bit integer survives conversion to a double and zero converts exactly, so `result < 0` is always right.
  If it went negative, undo it with the exact inverse `HINCRBY`. For "the smaller of hold and request": take
  the request from the hold; if the result is negative, the request was larger, so take exactly the held
  string instead. Equality stays string equality. Nothing is written from a Lua number and nothing is
  returned as one: replies carry amounts as the stored strings, and `RedisBalanceHoldStore` parses them with
  `Long.parseLong`, so `ReserveResult` and `ReleaseResult` are exact over the whole `long` range.

Also in the scripts: inputs that are not canonical positive integers (`007`, `1.0`, `1e3`, `-5`, a sign, spaces,
20 digits) are refused before anything is written, although Java only ever sends `String.valueOf(long)`; an
account that has never been credited is refused without creating a key for it; the one step that can still
fail after a write (a credit that would leave the 64-bit range) is made with `pcall` and what was written
before it is undone, because a Redis script that raises an error is not rolled back.

This removes the known limit "amounts returned by the scripts are exact only below 2^53" that ADR 0013 found
and the README lists.

### 2. Replay protection that does not expire
`apply_trade.lua` wrote `applied:<eventId>` with a 7-day TTL. The engine's recovery path for a corrupt snapshot
replays the input log from offset 0 and emits every trade again with the same deterministic id. For a trade
older than 7 days the marker is gone and so are the holds, so the script spent nothing and credited both sides
a second time: funds from nothing in the risk store.

- *A longer TTL, or no TTL on `applied:<eventId>`* — **Rejected**: one permanent key per trade, for ever.
- *Rely on the missing holds ("nothing to spend, so skip")* — **Rejected**: an order that is still resting has
  a hold, and a trade whose hold is gone is exactly the case that was credited twice.
- **Chosen:** a permanent **high-water mark per symbol**. Trade ids are `(symbolId << 40) | n`: strictly
  increasing per symbol, identical on replay, and each symbol's trades arrive in id order. The hash
  `risk:last-trade` keeps, per symbol id, the highest trade id applied; the script applies a trade only if its
  id is above the mark and moves the mark in the same atomic step. One small field per symbol, no expiry.
  An older id arriving late is skipped, which is correct only because of the ordering (see section 9).

  The ids are compared as **19-digit zero-padded strings, byte by byte**, not as numbers. As Lua numbers they
  would be exact only below 2^53, that is for symbol ids below 8192, and the bound would have had to be
  enforced wherever symbols are configured; the string comparison is exact for every positive `long`, so no
  bound is imposed. (One bound exists upstream and is not new: `symbolId << 40` is positive only for symbol
  ids below 2^23.)

  `BalanceHoldStore.applyTrade` takes `(symbolId, tradeId, …)` instead of an event id; `RiskHoldSyncConsumer`
  and `VortexExchangeNode` pass them, and the in-memory store keeps the same marks in a map.

`credit_once.lua` (deposits mirrored from the ledger): the `credited:<eventId>` marker is now permanent.
Deposits are few and a second credit is free money, so a key per deposit for ever is the cheaper side. A marker
written before this change still carries its TTL; the script makes it permanent when it meets it again, and an
operator can `PERSIST` the rest. The `applied:*` keys already in a deployment's Redis are simply left to expire.

### 3. `flush()` verifies the batch before it vouches for it
The settlement consumer applies each event in its own transaction with `synchronous_commit` off, calls
`flush()` once per poll batch and then commits the Kafka offsets (ADR 0014 §5). If PostgreSQL crashes and
recovers in the middle of a batch, the deferred commits that had not reached the disk are lost; the pool
reconnects silently, the remaining events apply, the flush transaction commits, and the offsets move past
events whose effects are gone. They are never delivered again.

- *One transaction per poll batch* — **Rejected** in ADR 0014 for reasons that still hold.
- *Remember only the server's start time* — **Insufficient on its own**: when a single backend dies, the
  postmaster resets all sessions and replays the WAL *without restarting*, so `pg_postmaster_start_time()`
  does not change while unflushed commits are still lost. (Stated from PostgreSQL's documented crash-restart
  behaviour; it was not injected, see "not verified".)
- **Chosen:** `DurabilityBarrier`, fed by the repository, three checks:
  1. **Server incarnation.** Every deferred transaction reads `pg_postmaster_start_time()` in its first round
     trip (same exchange as `SET LOCAL`, no extra round trip). The batch's first value is kept. A later
     deferred transaction that sees a different one fails before it applies anything, and the flush
     transaction reads it again.
  2. **The effects themselves.** Every applied event leaves a row in `processed_events`. The flush transaction
     counts the batch's event ids there, in the same round trip, before its synchronous commit. This is the
     check that covers a crash recovery without a restart, and it does not depend on any signal other than the
     data: if the count is short, events were lost.
  3. **Connection errors.** A connection-level failure (SQLSTATE class 08 or 57P, or a JDBC connection
     exception) seen on the repository since the batch began fails the next flush.

  A failed check is final for that repository instance: every later call throws. The consumer fail-stops
  (ADR 0014 §6), the offsets are not committed, and after the restart Kafka redelivers the whole batch; every
  event is idempotent on its id, so what did survive is skipped. A failure of the flush transaction itself
  (I/O) leaves the batch pending and can be retried. A restart *between* two batches is not an error.

The existing live test's assertion (`pg_current_wal_flush_lsn()` past the last deferred commit after `flush()`)
was timing-dependent: the WAL writer makes it true by itself about 200 ms later, flush or no flush. PostgreSQL
18 counts WAL fsyncs per backend (`pg_stat_get_backend_io`), so the test now runs on a one-connection pool and
asserts that the deferred commits made that backend fsync the WAL zero times and that `flush()` made it fsync
at least once. Neither depends on timing or on what other sessions do.

### 4. An Idempotency-Key belongs to one request
The key stored the command to execute but nothing about the request that created it, and a later request with
the same key was told to "resume the stored command; the new body is ignored" (ADR 0013). So a `DELETE`
(cancel) sent with a key an order had used got the order's `202 ACCEPTED:<id>` back, and no cancel was
published; a cancel arriving while a `NEW_ORDER` intent was still pending *published the order* and answered
the cancel as accepted; a different order body got the first order's id.

- *Scope the key by command type or endpoint* — **Rejected**: it fixes cancel-versus-order and leaves "a
  different order under the same key".
- *Compare the stored command with the new one field by field* — **Rejected**: the stored command is the
  gateway's (assigned order id, server symbol id, the first attempt's timestamps), not the client's request.
- **Chosen:** a **fingerprint of the request as the client sent it**: SHA-256 (hex) over a length-prefixed
  encoding of command type, symbol, side, order type, time in force, STP mode, price, quantity, the market-buy
  cap and, for a cancel, the target order id. Left out: the account (part of the stored key), the event id,
  timestamps and client sequence (a client rebuilding a retry changes them), and the two fields the gateway
  assigns. It is stored in the intent (`I2|<orderId>|<cap>|<fingerprint>|<command>`) and in the response
  (`D2|<fingerprint>|<status>|<body>`). A request whose fingerprint differs from the stored one gets
  **`422 IDEMPOTENCY_KEY_REUSED`**: nothing is resumed, published or reserved, and the key keeps what it had.
  The recovery sweeper resumes from the stored intent and involves no request, so no fingerprint.

  Payloads in the previous formats (`I|…`, `D|…`) are still read and are resumed or replayed without the
  check: an intent written by the previous version may hold funds that only resuming it can attach to an order.

### 5. An order-id sequence that heals itself
`RedisOrderIdAllocator` was `INCR vortex:order-seq`. ADR 0013 required that the key "never go backwards". With
AOF `everysec` a power cut can lose the last second of increments, and a restore from backup loses much more.
Ids are then issued a second time. Within the tombstone TTL the hold store refuses or swallows them; after it,
a re-issued id is reserved and published, the engine's replay window drops it as `DUPLICATE_ORDER_ID`, which by
rule does not release the hold: funds stuck, and a client told 202 for an order that never existed.

- *Make the key more durable (AOF `always`, replicas)* — **Rejected as the fix**: it narrows the window and
  does nothing for a restore from backup or an operator's mistake.
- *Recover the sequence from the highest id in the ledger or the order log at start-up* — **Rejected**: every
  gateway would need to read another system before serving, and the ledger lags the gateway.
- *Random or UUID-style ids* — **Rejected**: the engine's replay window needs ids that increase.
- **Chosen:** `order_id.lua` allocates `next = max(current + 1, floor)`, `floor = Redis TIME in ms × 8`,
  atomically. While the key exists this is a counter that also follows the clock. If the key is lost, rolled
  back or reset, the next id is at least `now × 8`.

**The bound.** That is above every id issued before the loss provided ids have been issued at a long-run
average below **8,000 per second** (a burst above it only makes the sequence run ahead of the floor; the
exposure is losing the key while it is still ahead), and the Redis server's clock (the floor uses Redis `TIME`)
did not go back across the loss by more than the margin.

*Amended (ADR 0017):* one more condition was missing, and its absence made the test for this section fail on a
fast machine. The floor had a granularity (one millisecond then, 125 microseconds now), and inside one step it
does not move: lose the key while the sequence sits exactly on the floor and allocate again within the same
step, and the same id is issued twice. "Never re-issues an id" is therefore false at clock granularity. The
precise statement is in ADR 0017 and in `RedisOrderIdAllocator`. Ids stay far below 2^53 (the floor reaches it around
the year 37,600), so the Lua arithmetic on them is exact; the id is still returned as the stored string.

**Interaction with the engine's replay window (ADR 0011).** Ids now advance with the clock even when nobody
trades, so the window of 2^20 ids below the newest spans **at most** 2^20 / 8 ms ≈ **131 s of wall time**.

*Amended (ADR 0017, M2):* this said "at least", which is the wrong way round. A *minimum* rate at which ids
advance gives a *maximum* time that a fixed number of ids can cover. 131 s is what the window spans when ids
are allocated no faster than the floor's 8,000 per second; when they are allocated faster, the sequence runs
ahead of the clock and the window is used up sooner (at 40,000 ids per second, in 26 s). The check described
below was built on the wrong bound and also left out the ack timeout; ADR 0017 replaces it.

A command that reaches the log more than that long after its id was allocated, behind a newer order, is rejected
as `STALE_ORDER_ID`. That rejection releases its hold, so no funds are lost, but the order does not execute
even though the client may have been answered 202 by the resume that published it. Everything that publishes
late must therefore stay well inside the span: the order-log ack timeout, and the recovery sweeper's stale
threshold plus its period. The gateway module cannot see the engine's constant, so
`RedisOrderIdAllocator.requireRecoveryWithinReplayWindow(staleAfter, period, windowIds)` states the relation
and is to be called where both are known; `DistributedExchangeLiveTest` calls it with the real constants (30 s
+ 1 s against 131 s). An order log unreachable for longer than the span has the same effect on the intents
that were waiting for it; before this change that took 2^20 newer orders, now it takes two minutes.

Gaps in the sequence are normal and now large. `InMemoryOrderIdAllocator` is unchanged: it cannot lose state
without the stores that depend on it losing theirs.

### 6. The symbol id is the server's
The wire format of the gRPC path carries both `symbol` and `symbolId`. Risk and the Kafka key go by `symbol`;
the engine dead-letters a command whose `symbolId` is not its own, with no lifecycle event. So a client sending
`BTC-USD` with a wrong id got 202, a hold, and nothing that would ever release it.

- *Reject a mismatch with 400* — **Rejected**: the field then only exists to be validated.
- **Chosen:** before the claim, the pipeline looks the symbol name up in the server's configuration
  (`PreTradeRiskService.symbolConfig`) and **overwrites `symbolId`**; an unknown symbol is `400
  UNKNOWN_SYMBOL` before an order id is allocated, a key is claimed or anything is reserved (it used to be a
  stored `422 RISK_REJECTED:UNKNOWN_SYMBOL`).

### 7. A trade is paid from its own orders' holds, or not at all
`settleTrade` shrank the two orders' holds with `GREATEST(remaining - ?, 0)` and did not look at the update
count; its only guard was that the *account* had enough locked. A trade for an order with no hold row, or with
less left than the trade spends, was therefore settled out of whatever the account's other orders had locked.
Every order now has an `ORDER_HOLD` before its trades, and a hold covers everything its order can spend (limit
buy: price × quantity ≥ any fill; market buy: the cap the engine enforces; sell: the quantity), so a missing or
short hold means the event stream is wrong.

- **Chosen:** strict. The trade's first round trip also locks both orders' hold rows; if either is missing,
  belongs to another account or asset, or has less remaining than the trade spends, the repository throws
  `OrderHoldException`, nothing is written, and the consumer fail-stops at that event. The update is
  `remaining - ?` with the update count checked. `placeHold` also fails if the order already has a hold row
  under a different event id (funds would be locked with no hold to release them).

**Lock order**, now the same for every transaction: `accounts` rows in ascending (account id, asset), then
`order_holds` rows in ascending order id. `releaseRemaining` used to lock the hold row first and the account
second; it now finds the account through the hold row *without* locking it (a hold's account and asset never
change), locks the account, then locks the hold. The remark in ADR 0014 that the two orders "can only meet on
one ordered stream" is no longer needed.

The in-memory `DoubleEntryLedgerService` has no per-order holds and no clamp (it moves amounts the caller
names, with an account-level check); there was nothing to mirror.

### 8. Dead code and statements that were not true
Removed after checking for callers in main code: `PreTradeRiskService.releaseHold`;
`BalanceHoldStore.consume`, `ConsumeResult`, `consume_balance.lua` and its in-memory twin (a trade spends holds
through `applyTrade`); the non-idempotent `BalanceHoldStore.creditAvailable` (funds enter only through
`creditAvailableOnce`, tests included); `PostgresSettlementRepository.lockFunds` / `releaseFunds` (holds go
through `placeHold` / `releaseRemaining`).

Corrected: the Javadoc that an intent "stays until it is finished" (it expires at its TTL, 24 h by default; if
it was unfinished its hold stays behind, and what bounds this is the sweeper retrying for those 24 h); the
script headers and ADR 0013's "compared as strings"; ADR 0014's "the service main exits non-zero" (there was no
service main; it is the contract the `onFailure` hook's owner must honour) and its lock-order remark. The
amended passages in ADRs 0013 and 0014 are marked *Amended* in place.

### 9. `settlement.events` is one partition (decided; implemented in `vortex-matching-engine`)
With several partitions and events keyed by symbol, two symbols' events are ordered only within their own
partition. A sell on symbol A funds a buy on symbol B: the risk store is credited by a consumer that has read
A's trade, the gateway accepts B's order against it, and B's `ORDER_HOLD` can reach the ledger before A's trade
does. The ledger then refuses the hold for insufficient funds and the consumer halts. The topic is now created
with a single partition and the engine publishes to partition 0: Redis is credited only by a consumer that has
already read the funding trade from the log, so in one partition a hold is always appended after its cause.
Section 2's per-symbol high-water mark and section 7's "hold before trade" both rely on this order. The cost
is one consumer thread's throughput for the whole ledger (ADR 0014 measured it).

### 10. Market data (decided; implemented in `vortex-market-data-gateway`)
A record that cannot be decoded is skipped and counted instead of stopping the consumer in a crash loop at the
same offset (market data is derived and re-derivable, unlike the ledger, where ADR 0014 §6 chooses the
opposite); a truncated `orderbook.diffs` topic is detected rather than silently presenting a book with a hole
in it; and a WebSocket upgrade request whose path carries a query string is handled.

## Consequences

- **API**: `422 IDEMPOTENCY_KEY_REUSED` is new; an unknown symbol is `400 UNKNOWN_SYMBOL`; `symbolId` in a
  request is ignored. Order ids are 14-digit numbers that jump with the clock.
- **Signatures** other modules compile against: `BalanceHoldStore.applyTrade(int symbolId, long tradeId, …)`
  replaces `applyTrade(String eventId, …)`; `creditAvailable`, `consume`, `ConsumeResult`,
  `PreTradeRiskService.releaseHold`, `PostgresSettlementRepository.lockFunds` / `releaseFunds` are gone.
- **Redis**: `risk:last-trade` and `credited:*` are permanent. One more script per order (`order_id.lua`
  replaces `INCR`; same number of round trips).
- **PostgreSQL**: one more `SELECT … FOR UPDATE` per trade (same round trip) and, per flush, a count over the
  batch's event ids (same round trip). Not re-measured; ADR 0014's figures predate both.
- **A stricter ledger stops more readily.** An event stream that settles a trade without a hold now halts the
  consumer instead of quietly using other funds. That is the intent of ADR 0014 §6, applied to one more case.
- **Staleness is now a matter of time**, about two minutes (section 5).

## Verification

Environment as in ADRs 0013 and 0014: `eclipse-temurin:25-jdk` on the compose network against the Redis 7.4.8,
PostgreSQL 18.7 and Kafka containers, on a machine running other builds and services at the same time. No
timing from these runs is a measurement and none is quoted.

"Before" is what the new test reported on the code as it was.

| # | Test(s) | Before | After |
| :--- | :--- | :--- | :--- |
| 1 | `RedisExactArithmeticLiveTest` (live): a hold of B + 1 against B for B = 1,000, 2^53 − 1, 2^53, 2^53 + 4, 2^60, ⌊MAX/2⌋, 2^62; release and trade larger than the hold; a partial release equal as a double to the hold; every returned amount above 2^53; non-canonical and out-of-range inputs. The amount checks also run on the in-memory store. | `hold of 9007199254740993 against 9007199254740992: expected INSUFFICIENT_FUNDS but was RESERVED`; balance `(0, -1)` instead of `(0, 0)` after a consume and after a trade one unit above a hold of 2^53; a partial release of 2^53 released 2^53 + 1; a returned amount of 2^53 for 2^53 + 1. | Pass. |
| 2 | `aTradeIsAppliedOncePerSymbolInTradeIdOrder` (in memory and live): redelivery, an older id, two symbols; `theTradeMarkAndTheDepositMarkerNeverExpire` (live). | On the old API, with the trade's marker deleted to stand in for its TTL passing, the redelivered trade was applied again (`expected false but was true`); the deposit marker's TTL was `604800` instead of `-1`. | Pass; no `applied:*` key is written, `risk:last-trade` has no TTL. |
| 3 | `DurabilityBarrierTest`; `SettlementEventConsumerTest` on Kafka's `MockConsumer` with the real barrier over a simulated server (restart between apply and flush, restart in mid-batch, commits lost without a restart, the undisturbed path); live: `flushRefusesABatchWhoseEffectsAreNoLongerInTheDatabase`, `flushRefusesABatchThatSpansTwoServerIncarnations`, `deferredCommitsAreIdempotentVisibleAndOnDiskAfterFlush`. | Live, with one applied event's `processed_events` row removed before the flush: `flush()` returned normally (`Expected java.sql.SQLException to be thrown, but nothing was thrown`). | Pass. With the incarnation comparison removed from `DurabilityBarrier.observe`, four tests fail: a restart in mid-batch is no longer noticed and the rest of the batch is applied on the restarted server (`expected [hold 21] but was [hold 21, hold 22, hold 23, flush]`). The flush is then still refused, by the event count: the two checks cover each other. |
| 4 | `ApiGatewayPipelineTest`: a cancel under an order's key; a cancel against a pending order intent; six different order bodies and a different cap under one key; the same request rebuilt by the client; payloads of the previous format. | The cancel got `202` (`expected 422 but was 202`) in both cancel cases; a different body got `202` with the first order's id. | Pass. |
| 5 | `RedisPerimeterLiveTest` (live, private keys): `losingOrRollingBackTheSequenceNeverReissuesAnId` (key deleted, set back to the first id, set to 0); 16 threads over two clients on one key; `RedisOrderIdAllocatorTest` for the window arithmetic. | `after losing the key: 1 must be above 400`. | Pass: 8,000 ids, none twice, increasing for every caller. |
| 6 | `theSymbolIdIsTakenFromTheServersConfigurationNeverFromTheClient`, `anUnknownSymbolIsRefusedBeforeAnythingIsClaimedOrReserved`; the same over gRPC in `VortexGrpcServerTest`. | Published `symbolId` 999 (pipeline) and 4242 (gRPC) instead of 1; unknown symbol `422` instead of `400`. | Pass. |
| 7 | `PostgresSettlementLiveTest` (live): a trade for an order without a hold while another order of the account holds 1,000; a trade of 500 on a hold of 400 while the account has 1,000 locked. The existing live tests now place holds before settling. | Both trades settled (`Expected java.lang.RuntimeException to be thrown, but nothing was thrown`). | Pass: `OrderHoldException`, balances, holds, ledger rows and `processed_events` unchanged; the first trade settles once its own hold exists. |

Suites (surefire totals: run / failures / errors / skipped):

| Run | contracts | matching | risk | settlement | gateway | market data | app | Result |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `scripts/mvn-docker.sh test` (live tests skip themselves) | 8/0/0/0 | 65/0/0/2 | 32/0/0/20 | 40/0/0/16 | 46/0/0/7 | 10/0/0/0 | 18/**1**/0/1 | One failure: `VortexHttpServerTest` replayed a rejection with a *different* body under the same key, which decision 4 now refuses. The test was corrected; the module was not run again without `VORTEX_LIVE`, its tests are in the next row. |
| `VORTEX_LIVE=1 scripts/mvn-docker.sh test`, whole reactor, once, including `DistributedExchangeLiveTest` | 8/0/0/0 | 65/0/0/0 | 32/0/0/0 | 40/0/0/0 | 46/0/0/0 | 10/0/0/0 | 18/0/0/0 | 219 tests, 0 failures, 0 skipped. |

Each of the three changed modules was also run live on its own while it was being fixed (risk 32, gateway 46,
settlement 40, all passing). In the end-to-end run 2,581 orders went through the real gateway, 741 trades
settled through the strict hold check, every hold was released, the ledger and the risk store agreed for all
40 accounts and nothing was created or destroyed.

## Risks & open items

- **Not verified: a real PostgreSQL crash.** The shared server could not be crashed. The barrier is tested
  against a simulated server, and live by removing an event row and by an incarnation expression that changes
  between transactions. That unflushed commits are lost with an unchanged postmaster start time after a
  backend crash is taken from PostgreSQL's documentation, not observed.
- **The barrier relies on every applied event leaving a `processed_events` row.** True of every operation
  today; a new operation that does not would make the count check fail (loudly, not silently).
- **`processed_events`, `order_holds` and `credited:*` grow without bound** (the first two already did).
- **The 8,000 ids/s bound is not enforced**, only documented. A deployment that sustains more must raise
  `IDS_PER_MILLISECOND` (which shortens the replay window's span in time) or widen the engine's window.
  *Amended (ADR 0017):* it is now configured (`VORTEX_MAX_ORDER_RATE`), checked against the timeouts at
  start-up, measured at run time and warned about. Changing `IDS_PER_MILLISECOND` on a deployment that has
  issued ids is not an option: it would move the floor.
- **Old `credited:*` markers keep their TTL** until they are met again or an operator runs `PERSIST` on them.
- **Sections 9 and 10 are recorded here as decided.** They were implemented and tested in a parallel change;
  nothing in this ADR's verification covers them.
- The fingerprint ties a key to a request, not to a connection or a client: two different clients of one
  account using the same key for the same request are still one request, as before.

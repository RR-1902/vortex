# ADR 0020: One fsync Per Step: Batched Risk Sync and a One-Step Gateway Admission

- **Status**: Accepted (amends 0013 §2 and §6, 0017 §5(a) and §2's cost note, 0018 §2's round-trip count)
- **Date**: 2026-12-21
- **Deciders**: Rohith Rajan V
- **Modules**: `vortex-risk-engine` (`apply_batch.lua`, `LuaScripts`, `BalanceHoldStore.applyInOrder`,
  `RiskHoldSyncConsumer`), `vortex-api-gateway` (`admit_order.lua`, `OrderAdmission`, `SteppedAdmission`,
  `RedisOrderAdmission`, `ApiGatewayPipeline`, `IdempotencyStore.completeWithoutWaiting`), `vortex-exchange-app`
  (`GatewayServiceMain`), `docs/RUNBOOK.md`

## Context

ADR 0017 §2 made Redis fsync every write (`appendfsync always`) so that no acknowledged hold or credit can be lost
on a host crash, and recorded the cost as "one fsync per script; not measured". The quiet-machine measurement of the
final hardening code (README, "Measured results"; `docs/benchmarks/results.json`, environment `zangetsu-quiet`)
measured it:

| What | Measured |
| :--- | :--- |
| Ceiling, closed loop, 32 connections | 516–553 requests/s (258–277 new orders/s) |
| HTTP p50 | 54 ms at 200 requests/s, 59–60 ms at the ceiling: the latency is there even without load |
| Risk sync | up to 51,468 events behind at the end of a 45 s run; 88–90 s to drain |
| Matching engine, settlement | no lag that mattered (engine 0; settlement 0–30 events) |

A closed loop of 32 connections can do at most 32 / latency requests per second, so 55–60 ms per request is a
ceiling of about 550 requests/s, which is what was measured. Where the time went:

- **Gateway.** A new order was, in turn and each waited for: the rate limit (a write), the Idempotency-Key lookup (a
  read), the order id (a write), the claim with the intent (a write), the reserve (a write), the order-log write to
  Kafka, and the response store (a write). Five fsynced writes and a read in series. A cancel: three writes and a
  read.
- **Risk sync** ran one script per settlement event, each an fsync, on one thread.

Redis fsyncs once per event-loop iteration that has writes, after executing every command it read in that
iteration, and only then sends the replies. So the cost is per *write command waited for*, not per key written:
one script that changes ten keys is one fsync, ten scripts in series are ten. Measured on zangetsu against the
shared `vortex-redis` (`RedisBatchApplyLiveTest.timeOfThreeHundredTradesAsSeparateCallsMultiExecAndOneBatch`,
a functional run on a machine that was not quiet, so an illustration rather than a benchmark): 300 trades as 300
script calls took 1,369 and 1,401 ms (about 4.6 ms each, which is the fsync), as one `MULTI`/`EXEC` of the 300
calls 35 and 30 ms, as one batch script 14 and 16 ms.

The goal was the throughput without weakening any guarantee: the write-ahead intent and its single resume path
(ADR 0013), the reserve that decides once per order id, the fingerprint that binds a key to one request and ids
allocated only for requests that can become orders (ADR 0016, 0017), honest 503s (ADR 0018), and in risk sync the
exact arithmetic, the per-symbol mark and fingerprint, gap and mismatch refusal and the fail-stop (ADR 0016, 0017,
0019).

## Decisions

### 1. Risk sync applies a poll with one script call

`RiskHoldSyncConsumer` turns the records of a poll into events (a trade, a release, or nothing) and hands them to
`BalanceHoldStore.applyInOrder` in one call. `RedisBalanceHoldStore` runs `apply_batch.lua` once per 500 events
(`MAX_EVENTS_PER_CALL`; `max.poll.records` is 500, so one call per poll).

**The batch does not re-implement anything.** `apply_batch.lua` is composed at start-up with the unchanged
`apply_trade.lua` and `release_balance.lua`, each wrapped as `local function name(KEYS, ARGV) <script> end`
(`LuaScripts`). Inside such a function `KEYS` and `ARGV` are the function's own parameters, so the wrapped text reads
the event's keys and arguments exactly as it reads Redis' when run alone, and its `return` returns to the batch.
Every event is therefore decided by the same code as before, in the same order: exact `HINCRBY` arithmetic judged by
sign, the per-symbol high-water mark and last-trade fingerprint, gap and mismatch refusal, the balance-limit and
inconsistency statuses decided before any write of that event. A release reads its hold's account and asset in the
script (as `release()` did with `HGETALL` before calling its script); that key is not declared in `KEYS`, which
needs a single Redis node, as `idempotency_stale.lua` already did.

**Stop at the first refusal.** The batch returns, per event looked at, the status and the mark; it stops after the
first event that is not "applied" or "already applied" (a gap, a mismatch, a balance limit, an inconsistent hold, a
corrupt hold, an inconsistent release). The events before it were applied, it and the ones after it were not
touched. The consumer then commits exactly the records before the refused one (best effort: if that commit fails,
they are delivered again and found applied) and fail-stops at the refused record, as before. A record that cannot
be turned into an event (undecodable, unknown symbol) is handled the same way. A Redis error that a script does not
catch (`redis.call` failing) aborts the call as it always aborted the per-event script; nothing is committed and
every event of the poll is delivered again. Each event is idempotent on its own (trades on the mark, releases on
the hold), which is what makes redelivering a partly applied poll safe.

`applyInOrder` defaults to calling the single-event methods one by one (`BalanceHoldStore.applyOneByOne`); the
in-memory twin uses that, and it is the definition the batch is tested against. The single-event scripts stay for
everything else that uses them (the single-node runtime, the rebuild's checks, tests).

- *`MULTI`/`EXEC` of the per-event script calls* — **Rejected**: one fsync too (measured above), but a transaction
  runs every queued command; it cannot stop at the first refusal. The events after a gap would be applied (and
  raise the mark over the missing trade), which is exactly what the gap check exists to prevent. Making each script
  check a "stopped" flag first would be a second protocol for what one script does by construction.
- *Pipelining the per-event calls without a transaction* — **Rejected**: one fsync only if Redis happens to read
  all of them in one iteration, and not atomic as a whole; same stop problem.
- *A new batch script with the trade and release logic written into it* — **Rejected**: a second copy of the money
  logic to keep equal with the first. Wrapping the existing scripts keeps one.

### 2. The gateway's admission is one script

`OrderAdmission` is the first state change of a request that passed every stateless check. `SteppedAdmission` is
the previous sequence of calls (the single-node runtime and the existing constructors use it, unchanged).
`RedisOrderAdmission` runs `admit_order.lua`, composed like the batch from the unchanged `rate_limit.lua`,
`order_id.lua`, `idempotency.lua` and the risk module's `reserve_balance.lua`, in this order:

1. the rate limit (refused: nothing else is read or written);
2. the key lookup (the key exists: its payload is returned, no id is taken, nothing is reserved);
3. for a new order, the next order id from the time-floored sequence;
4. the claim: the key is created holding the complete intent and indexed as pending;
5. for a new order, the reserve for that id, with the hold store's tombstone TTL.

One write command, so one fsync, where there were four writes and a read waited for in turn. The pipeline makes
the stateless checks first and then either calls the rate limit alone (for a request refused for its shape, so it
still counts against the limit and a rate-limited request is still answered 429 whatever its shape) or the
admission.

What each guarantee needed, and why it holds:

- **A claimed key always has a recoverable command.** The id is allocated inside the script, so the script cannot
  put it into the wire-encoded command (ADR 0017 §5(a) rejected allocating in the claim for this reason). It writes
  the intent as `I3|<orderId>|<cap>|<fingerprint>|<command with order id 0>`: the id in front, in the same atomic
  step. `Intent.decode` requires the command's id to be 0 and puts the front id into it; every resume therefore
  rebuilds exactly the same command and the same bytes. `I2` and `I` intents are still read. A gateway of the
  previous version cannot read `I3`; mixing versions on one Redis needs this version everywhere first.
- **Ids are allocated after validation and lookup and before (now: at) the claim.** The lookup is inside the same
  atomic step, so a retry, a replay and now also the loser of two first requests on one key take no id. Only a new
  key gets one, and the key holds it from the moment it exists.
- **The reserve decides once per order id.** It is `reserve_balance.lua` itself, for the id just allocated, after
  the intent is written. The pipeline uses its answer (`PreTradeRiskService.decisionFor`, sized by the same rule as
  `evaluateAndReserve`) instead of reserving again; a later resume of the same intent (a retry, the sweeper)
  reserves again through the store and is told what was decided (`DUPLICATE_IDEMPOTENT`, `ALREADY_PROCESSED`, or
  `INSUFFICIENT_FUNDS` from the `X` tombstone).
- **Claim and reserve together, and the resume path.** The states the combined script can leave are a subset of
  the states the separate calls could leave: before it, nothing; after it, "claimed and reserved (or refused), not
  published". The separate calls could also stop between claim and reserve ("claimed, nothing reserved"); the
  combined call cannot, unless a command fails inside the script after the claim (Redis does not roll scripts
  back), and then it is exactly that state. The resume path was built and tested for all of these (ADR 0013 §2,
  `anIntentWhoseGatewayDiedBeforeReservingIsCompletedByTheSweeper`, ADR 0018 §2's timeouts after a script ran), so
  it finishes each once. The intent is written before the reserve, so a hold without its intent can never exist.
  A reserve that refuses with an error before writing (a balance that would overflow) is reported back, the intent
  stands, and the resume reserves again.
- **The fingerprint binds the key.** Unchanged: the script stores the fingerprint in the intent, and a request that
  finds the key compares it before anything is resumed.
- **503 paths stay honest.** A script whose reply is lost or times out may have run completely: the client is told
  `GATEWAY_STATE_UNAVAILABLE` ("may still be executed; retry with the same key"), which is true. The retry or the
  sweeper finds the intent and the hold (`RedisTimeoutLiveTest.aOneStepAdmissionWhoseReplyCameAfterTheTimeout…`).
  The order-log and risk-store 503s are produced by the resume as before.

**The rate limit is not money, and costs nothing extra now.** It is lost with Redis (runbook 6.3 already says so)
and an entry taken for a request that then failed costs nothing. The question was whether to keep fsyncing it.
`appendfsync` is a server setting: a separate logical database (`SELECT 1`) shares the AOF and its fsync, so moving
the key would change nothing; making it non-durable would need a second Redis server (with its own failure mode
and configuration) or a per-gateway in-memory limiter (which ADR 0013 §6 replaced, because the limit must hold
across gateways). Inside the admission script it is one more key written in a write that is fsynced anyway, so its
fsync cost is zero; only the requests refused for their shape still pay one write for it alone.

- *Rate limit computed without writing* — **Rejected**: a sliding window that is never written cannot count.
- *A second, non-persistent Redis for rate limits* — **Rejected for now**: it removes nothing once the rate limit
  rides in the admission's fsync.
- *Keep claim and reserve separate (combine only rate limit, lookup, id and claim)* — **Rejected**: one more fsync
  per new order for a state ("claimed, not reserved") the resume path does not need.
- *Move the reserve decision into Java to batch it differently* — **Not considered**: money logic stays in Lua.

### 3. The response is stored without waiting

After the order log acknowledged (or the reserve refused), the pipeline stored the response (`D2|…`) and waited for
it before answering. It already ignored a failure of that write, correctly: until the response is stored the key
holds the intent, and a retry or the sweeper resuming it arrives at the same response (the reserve decides once,
the engine drops a second copy of the command). Nothing depends on the response being stored before the client
hears it, so `IdempotencyStore.completeWithoutWaiting` sends it and returns. In `RedisPerimeterClient` it goes on the
client's one connection, so the same gateway's next command (a retry of the same key included) runs after it; a
`NOSCRIPT` falls back to `EVAL`, as the waited-for call does; a failure is counted
(`vortex_gateway_response_store_failures_total`) and leaves the intent pending for the sweeper, as a failed
waited-for completion did. The in-memory store keeps the default (it waits; there is nothing to wait for).

- *Keep waiting* — **Rejected**: one fsync of latency per request for a write whose failure was already ignored.

### 4. Settlement: not changed, and now the stage that falls behind

Settlement kept up in the baseline (0–32 events behind). At the new rates it does not: 1,308–2,784 events behind at
the end of a 45 s run at 1,000 requests/s, 38,619 at 1,377 requests/s and 114,790 at 2,060 requests/s, drained
within 19–52 s of the load ending, with every invariant held (measurement below). The ledger lagging does not
weaken anything: funds are decided in Redis, settlement is idempotent per event and verifies each batch's
durability before it moves its offsets (ADR 0014, 0016 §3), and a lag is the documented, monitored state
(`vortex_settlement_consumer_lag`). It is the next bound on *sustained* throughput.

- *Change it here* — **Not done.** The consumer applies one PostgreSQL transaction per event with deferred
  durability and one verified flush per poll (ADR 0014 §5, ADR 0016 §3). Going faster means larger transactions per
  poll or per account, which ADR 0014 rejected for reasons that need re-examining together with the durability
  barrier, its tests and the chaos scenarios that kill PostgreSQL. That is its own decision, with its own
  measurements; it is recorded as the next open item rather than folded into this one.

## Measurement

Zangetsu, quiet window (the other project had nothing running; `docker ps` listed no non-Vortex container at the
start of each set), 2026-12-21 06:40–07:00 UTC, the infrastructure and caps of the baseline (Kafka 2 CPUs, PostgreSQL
1.5, Redis 0.5, each service 0.5–1; `D:/vortex-compose.remote.yml`), Redis `appendfsync always`. Three images,
measured back to back with the same script (`.work/remote/measure.sh` of this work, not in the repository):

| Image | Code |
| :--- | :--- |
| `adr20-before` | the image the stack ran: `origin/production-hardening` (57f447b; code as 6f1ea5c) |
| `adr20-mid` | decisions 1 and 2 (3746d7f) |
| `adr20-after` | decisions 1, 2 and 3 (4b20889) |

For each: `docker tag vortex/app:<image> vortex/app:local`, `sh scripts/chaos.sh reset` (fresh topic suffix and
symbol id, every app service recreated; the script then checks every app container runs the image), 60 s idle, then
for each target rate

```sh
VORTEX_LOAD_RATE=<200|1000|2000> VORTEX_LOAD_ACCOUNTS=40 VORTEX_LOAD_CONNECTIONS=32 \
VORTEX_LOAD_WARMUP_SECONDS=10 VORTEX_LOAD_DURATION_SECONDS=45 \
  docker compose -p vortex -f docker-compose.yml -f D:/vortex-compose.remote.yml --profile app --profile load \
  run --rm -T loadgen
```

the settings of the baseline. One run per cell; every run ended `PASS` (every account's Redis balance equal to the
ledger after the drain, nothing locked after the final cancels, funds conserved in both stores, no reconciliation
finding) with 0 errors.

| Target | Image | Requests/s | New orders/s | p50 / p95 / p99 ms | Risk-sync lag at end | Settlement lag at end | Drained in |
| ---: | :--- | ---: | ---: | :--- | ---: | ---: | ---: |
| 200 | before | 199.8 | 102.4 | 54.1 / 68.0 / 76.7 | 54 | 32 | 38.1 s |
| 200 | mid | 199.8 | 102.2 | 21.1 / 28.2 / 42.8 | 20 | 0 | 20.1 s |
| 200 | **after** | 199.8 | 102.0 | **10.1** / 15.3 / 48.4 | 57 | 57 | 16.6 s |
| 1000 | before | 542.7 | 271.7 | 59.1 / 78.8 / 100.4 | 49,945 | 25 | 91.4 s |
| 1000 | mid | 999.8 | 499.9 | 19.4 / 28.7 / 77.5 | 0 | 1,308 | 19.2 s |
| 1000 | **after** | 999.8 | 499.9 | **11.0** / 53.9 / 80.4 | 37 | 2,784 | 17.3 s |
| 2000 | before | 556.3 | 278.5 | 57.7 / 77.5 / 88.2 | 51,409 | 0 | 110.0 s |
| 2000 | mid | 1,377.1 | 688.9 | 21.5 / 29.5 / 74.1 | 0 | 38,619 | 19.0 s |
| 2000 | **after** | **2,059.9** | **1,030.3** | **11.3** / 17.7 / 70.8 | 105 | 114,790 | 51.7 s |

"Drained in" is from the end of the load until every lag was 0 (the generator's `millisFromLoadEndToZeroLag`).

What it shows:

- **The baseline reproduces**: 543–556 requests/s with p50 58–59 ms and risk sync about 50,000 events behind,
  against 516–553 requests/s, 59–60 ms and 51,468 in the earlier quiet run.
- **Per-request latency** fell from 54–59 ms to 19–21 ms with the one-step admission and the batched risk sync, and
  to 10–11 ms with the response stored without waiting, at every rate. That is the fsyncs in series that were
  removed: five waited-for writes became one.
- **Throughput.** The closed loop of 32 connections is no longer the limit at these targets: the final image met
  the 2,000 requests/s target (2,060 measured, 1,030 new orders/s, 3.7 times the baseline's 556) at p50 11 ms. At
  p50 11 ms 32 connections could do about 2,800 requests/s; **the new ceiling was not measured** (no target above
  2,000 was run), so no ceiling is claimed. The intermediate image saturated at 1,377 requests/s (p50 21 ms).
- **Risk sync keeps up**: at most 105 events behind at the end of any run (it was 49,945–51,409).
- **Settlement now falls behind** at 2,000 requests/s (decision 4) and is the next limit on sustained load.
- **Tails.** The final image's p99 is 48–81 ms, not lower than the intermediate's; at 1,000 requests/s its p95 was
  54 ms in this one run. Not investigated; in the CPU samples taken 35 s into the 1,000 and 2,000 runs PostgreSQL
  used 72–78 % of one CPU and Redis 9–49 %, and settlement's batches and risk sync's 500-event scripts share the
  machine with the request path. One run per cell; treat single tail values with care.

Docker's CPU sample 35 s into each run, 2,000 requests/s target (percent of one CPU): before: gateway 29, PostgreSQL
44, Kafka 37, Redis 10, risk sync 5; after: gateway 35, PostgreSQL 78, Kafka 25, Redis 49, risk sync 3.

## Consequences

- **Redis**: two new scripts, composed at start-up from the existing ones (`apply_batch.lua`, `admit_order.lua`);
  new intents are `I3|…`. The single-node runtime is unchanged.
- **Risk sync**: on a refusal the records before it in the same poll are now committed (they were applied before
  too, and were delivered again after the restart). Runbook 6.7 says so.
- **Gateway**: one write command per request before the order log, one after it that is not waited for. With
  the stepped admission the previous calls are made, unchanged.
- **A batch call runs up to 500 events inside Redis** without interruption (about 40 commands per trade), during
  which other clients wait; measured below as part of the request latency.
- **Signatures**: `BalanceHoldStore.applyInOrder`, `SyncEvent`, `SyncOutcome`, `applyOneByOne`;
  `PreTradeRiskService.holdFor`, `decisionFor`, `HoldRequest`; `RedisBalanceHoldStore.reserveResult`,
  `orderSeenTtl()`; `OrderAdmission`, `SteppedAdmission`, `RedisOrderAdmission`, a new `ApiGatewayPipeline`
  constructor; `IdempotencyStore.completeWithoutWaiting`; `RedisPerimeterClient.admit`, `completionFailures()`.

## Verification

Functional runs on zangetsu (`scripts/mvn-docker.sh` with `--cpus 4 --memory 3g`, against the compose Kafka,
PostgreSQL 18.7 and Redis 7.4.8 of project `vortex`), not in the quiet window.

| Decision | Test | What it shows |
| :--- | :--- | :--- |
| 1 | `RedisBatchApplyLiveTest.aBatchIsIndistinguishableFromTheSameEventsOneByOne` (live) | 40 random settlement streams per run (up to 700 events, trades on two symbols, releases, redeliveries of the mark's own trade and of older ones, trade ids reused with other content, gaps, credits beyond the balance limit), each applied in three worlds: the batch, the per-event scripts on the same Redis, and the in-memory twin. Event by event the same answers; every balance, hold, mark and fingerprint key the same. Two runs: 1,868 and 2,002 events compared, 22 and 23 streams stopped at a refusal, every refusal kind seen. |
| 1 | `…aRefusalInTheMiddleOfABatchStopsItThere` (live) | a gap, a mismatch, a balance limit, an inconsistent trade, an inconsistent release and a corrupt hold, each as the fourth of six events: three applied, the fourth refused with nothing of it written, the last two not looked at; the same as one by one |
| 1 | `…aPartlyAppliedBatchDeliveredAgainIsAppliedOnce` (live) | a batch stopped by a gap delivered again: everything before the gap found applied, the gap refused at the same event, no key changed; delivered with the missing trade: batch and one by one identical |
| 1 | `…timeOfThreeHundredTradesAsSeparateCallsMultiExecAndOneBatch` (live) | the timings in the Context section; the three results identical |
| 1 | `RiskHoldSyncConsumerTest` (MockConsumer): `aPollIsAppliedWithOneStoreCall`, `aRefusalInTheMiddleOfAPollCommitsExactlyTheRecordsBeforeIt`, `aPartlyAppliedPollDeliveredAgainIsAppliedOnce`, `anUnreadableRecordStopsTheLoopAfterTheRecordsBeforeIt` | one store call per poll; on a refusal exactly the records before it committed; a redelivered poll applied once; an unreadable record handled like a refusal. `aTradeGapStops…` and `aDifferentTradeUnderTheLastTradesId…` now expect the records before the refusal committed (they asserted nothing committed). |
| 2 | `ApiGatewayPipelineOneStepAdmissionTest` | all 27 tests of `ApiGatewayPipelineTest` again through an in-memory twin of `admit_order.lua`: the same answers, ids, published commands and holds |
| 2 | `RedisOrderAdmissionLiveTest` (6, live) | the key holds the complete `I3` command and the hold is the one `reserve_balance.lua` makes for that id, with the store's tombstone TTL; an existing key takes no id and reserves nothing; a rate-limited request writes nothing else; insufficient funds decided once, the intent standing; 16 first requests over two connections: one claim, one id; an order admitted in one step and abandoned is finished by another gateway's sweeper (stepped admission) with that id and one hold |
| 2 | `RedisTimeoutLiveTest.aOneStepAdmissionWhoseReplyCameAfterTheTimeout…` (live, through the stalling proxy) | 503 `GATEWAY_STATE_UNAVAILABLE` after 400 ms with the script run; the sweeper publishes that order once, the retry replays it, one hold |
| 3 | `RedisPerimeterLiveTest.aResponseStoredWithoutWaitingIsSeenByTheNextCommandOfTheSameClient` (live) | the same client's next command sees the stored response; with the script digest forgotten (as after `SCRIPT FLUSH`), it is stored through `EVAL`; nothing left pending |
| all | `DistributedExchangeLiveTest` (live) | now built with `RedisOrderAdmission`: random flow through the real gateway, engine, settlement and risk sync (batched), re-published commands, ledger = risk store |

"Before the fix" is not the frame for this ADR: it changes how often Redis is called, not what any call decides, so
the tests were written to compare the new path with the old one (batch against one by one; one-step admission
against the stepped one) rather than to fail on the old code.

Suite totals (surefire: run / failures / errors / skipped) on the final code:

| Run | contracts | matching | risk | settlement | gateway | market data | app | Total |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `sh scripts/mvn-docker.sh test` | 22/0/0/0 | 69/0/0/2 | 83/0/0/31 | 56/0/0/25 | 102/0/0/23 | 23/0/0/0 | 130/0/0/2 | **485 run, 0 failures, 83 skipped** |
| `VORTEX_LIVE=1 sh scripts/mvn-docker.sh test` | 22/0/0/0 | 69/0/0/0 | 83/0/0/0 | 56/0/0/0 | 102/0/0/0 | 23/0/0/0 | 130/0/0/0 | **485 run, 0 failures, 0 skipped** |

Fault injection ran on 2026-12-24, on this code together with ADR 0021: every scenario kept every money invariant, and the
smoke test passed 72 of 72 ([CHAOS.md](../CHAOS.md), last section).

## Risks & open items

- **Settlement is the next limit** on sustained throughput (decision 4): 114,790 events behind after 45 s at
  2,060 requests/s, drained in 52 s. *Addressed by [ADR 0021](0021-one-ledger-transaction-per-poll.md).*
- **The new ceiling is not measured.** The final image met every target that was run; a closed-loop run, or a
  target above 2,000, is the next measurement.
- **Tail latency** (p95/p99 at 1,000 requests/s) was not investigated; one run per cell.
- **A batch call holds Redis for up to 500 events.** Measured as part of the request latency above, not on its
  own. Lower `MAX_EVENTS_PER_CALL` if it shows in the gateway's tail.
- **Undeclared keys.** `apply_batch.lua` (the release's balance key) and `admit_order.lua` (the hold and tombstone
  of the id it allocates) touch keys not passed in `KEYS`. Correct on the single Redis this project runs, like
  `idempotency_stale.lua`; Redis Cluster would need hash tags and a different split.
- **Mixed versions.** A gateway of the previous version cannot read an `I3` intent. Upgrade every gateway before any
  of them admits orders with the new script; this one reads `I`, `I2` and `I3`.
- **The rate limit is still written** for every request (now inside the admission's write, so without an fsync of
  its own; requests refused for their shape still pay one). It is still lost with Redis (runbook 6.3).
- **What the fsync timings do not show.** They are measured against the shared Redis volume on Docker Desktop
  (WSL2). A disk whose fsync is slower or faster changes the absolute numbers, not the count of fsyncs per request.

# ADR 0018: Rebuilding the Risk Store From the Ledger, Bounded Waits on Every Request, and a Load Generator That Keeps Count

- **Status**: Accepted (amends 0013, 0015, 0017 and the runbook; closes chaos findings F1 and F2)
- **Date**: 2026-12-21
- **Deciders**: Rohith Rajan V
- **Modules**: `vortex-risk-engine` (new package `com.vortex.risk.rebuild`, `RedisConnectionSettings`),
  `vortex-api-gateway`, `vortex-exchange-app`, `docker-compose.yml`, `scripts/chaos.sh`, `docs/RUNBOOK.md`,
  `docs/CHAOS.md`

## Context

Three gaps were left open by ADR 0017 and by the first fault-injection run ([CHAOS.md](../CHAOS.md)):

| # | Gap | Where it was recorded |
| :--- | :--- | :--- |
| 1 | A lost Redis was unrecoverable. Balances, holds, trade marks and deposit markers were gone; the runbook described a manual procedure "to script and rehearse" and said no tool existed. | ADR 0017 §2 and open items, runbook 6.3, README |
| 2 | With Kafka or Redis down, clients waited many seconds without an answer instead of getting a quick 503. | CHAOS.md F2 |
| 3 | The Java load generator forgot orders when the gateway failed under it, and ended a run with exit 2 and no JSON when the gateway was down at the end. | CHAOS.md F1 |

## Decisions

### 1. Rebuild the Redis risk store from the PostgreSQL ledger

`RiskStoreRebuildMain` (compose service `risk-rebuild`, profile `tools`) and a library in `vortex-risk-engine`:
`LedgerReader` (six queries in one read-only repeatable-read transaction), `RebuildPlan` (a pure function from
the ledger rows to key writes, plus everything in the ledger that makes them untrustworthy), `RiskStoreRebuild`
(plan, check, write in batches) and `RedisRebuildTarget` (one pipelined flush per batch). The library lives in the
risk module because what it must get exactly right is the Redis layout the Lua scripts read; the SQL it reads is
four plain `SELECT`s over `java.sql`.

**What is written.** Exactly what `reserve_balance.lua`, `release_balance.lua`, `apply_trade.lua` and
`credit_once.lua` read:

| Key | From |
| :--- | :--- |
| `bal:<account>:<asset>` = `available`, `locked` | the `accounts` row |
| `hold:<orderId>` = `accountId`, `asset`, `amount`, `original` | each `order_holds` row with `remaining > 0`. `amount` is `remaining`. `original` is not stored in the ledger; it is `remaining` plus what the order's trades spent (`SUM(price x quantity)` where it bought, `SUM(quantity)` where it sold), because settlement takes exactly that from the hold per trade and nothing else changes `remaining` while the order is open |
| `ordseen:<orderId>` = `R\|account\|asset\|original` | open holds only, with the TTL the lost tombstone had left (7 days from `order_holds.created_at`); one that would have expired is not written |
| `risk:last-trade` field `<symbolId>` = 19-digit trade id | `MAX(trade_id)` per configured symbol, ids of the engine's form `(symbolId << 40) \| n` only |
| `credited:<eventId>` = `1`, permanent | `processed_events` of type `DEPOSIT` |
| `vortex:order-seq`, `vortex:demo-account-seq` | raised (never lowered) to the highest order id in `order_holds`, `trades` and the hold and release event ids of `processed_events` (a release is recorded even for an order that never got a hold row), and to the highest account id below 2^53. An order id at or above 2^53 is an inconsistency: `order_id.lua` continues the sequence in Lua numbers |

Tombstones of *finished* orders are not rebuilt, and that is not a loss: a tombstone only answers a reserve for an
id that was used before, and after a loss nothing reserves such an id (no intent survives to be resumed; every
new id is above the floor). Writing them would need the original amount of every order ever placed, which the
ledger does not keep (the `ORDER_HOLD` ledger entries carry no order id).

**What is authoritative.** The `accounts` row for an account's balances (it is what the ledger entries sum to,
checked by the drift query, and what reconciliation compares Redis with); the `order_holds` row for one order's
hold (what trades spend and the release returns). The ledger keeps `locked` equal to the sum of an account's open
holds in every transaction. If they disagree, the rebuild **refuses**, exit 2, and writes nothing:

- *Write the balance* — **Rejected**: Redis would hold holds that its `locked` cannot cover; the first release of
  one stops risk sync with `RISK STORE INCONSISTENT`, or a trade spends funds that were never locked.
- *Write the sum of the holds* — **Rejected**: Redis would disagree with the ledger it was rebuilt from, and
  reconciliation would report every such account three passes later.
- **Chosen:** either way the ledger itself is wrong, and a person has to find out why. The same refusal covers
  holds without an account row, drift, and amounts Redis cannot hold (beyond 64 bits, or `available + locked`
  above `AmountLimits.MAX_ACCOUNT_BALANCE`).

**Checked against the scripts that will read the rebuilt keys** (a review of the money path, recorded because
each is a way the rebuild could be wrong without any test noticing):

- *`original` is what an idempotent re-reserve compares.* `reserve_balance.lua` answers `DUPLICATE_IDEMPOTENT`
  only when the hold's `original` equals the amount the resumed request reserves, as a string. That amount is the
  gateway's: `price x quantity` for a limit buy, `quantity` for a sell, the cap for a market buy. The engine's
  `ORDER_HOLD` carries the same amount (a market buy's price field is its cap), the ledger locks it and subtracts
  exactly `price x quantity` or `quantity` per trade, so `remaining + spent` is that amount, and `toPlainString()`
  of a scale-0 `NUMERIC` is the canonical string the script compares.
- *The rebuilt tombstones cannot mislead a resume.* They are written only for open holds, and while a hold exists
  `reserve_balance.lua` decides on the hold and never reads the tombstone. Once that order finishes, the tombstone
  answers `ALREADY_PROCESSED` for its own reservation, which is the truth: the order reached the engine (the
  ledger has its hold). `ORDER_ID_CONFLICT` would need a second reservation under the same id with a different
  account, asset or amount, which only a second intent for that id could ask for, and ids are issued once. An
  intent whose order never reached the log has no tombstone written for it, so a surviving one (a partial loss
  rebuilt with `--force`) would reserve and publish, which creates the order it was always going to create.
- *The order-id floor is above every id the engine can have seen*, see the table above.
- *A gateway reserve that timed out after it ran (decision 2) is never reserved again.* The resumed request carries
  the same command, hence the same order id and amount, and the script decides once per order id: the hold it
  finds answers `DUPLICATE_IDEMPOTENT`, a hold already spent or released answers through its tombstone. Two
  gateways resuming one intent at once run the script one after the other in Redis; whichever comes second finds
  the first one's hold. With commands refused while disconnected, the timed-out command cannot be sent later
  from a queue either.

Not refused, but reported: a symbol whose trade count is below the number of its highest trade (trade ids missing
from the ledger, which does not check for gaps: ADR 0017 open item), and trades under a symbol id whose id does not
encode it (written by a test, never by the engine; ignored for the mark).

**When it may run.** Only on a quiet system, checked through the Kafka admin API (`QuietSystemCheck`): the
settlement and risk-sync groups have no members and have committed the end of every partition they read, and each
symbol's matching group has committed the end of its `orders.inbound` partition (the engine commits only after its
outputs are flushed). The first two make the ledger reflect every event and make risk sync resume exactly after
them, which is where a store rebuilt from that ledger stands. The third matters because an order that is logged
but not yet matched would reach the ledger, after the rebuild, with an `ORDER_HOLD` that Redis never reserved: its
trades would credit the counterparty in Redis without debiting the buyer. A running gateway cannot be seen from
Kafka; the end offsets of the order, settlement and funds topics are read again after the writes, and a rebuild
during which they grew is reported as untrustworthy (exit 3).

**What it requires of Redis.** None of the keys it would write may exist (exit 4, listing them), unless `--force`;
then it reports every key it overwrote and how many held a different value. The runbook procedure empties Redis
first (FLUSHALL on the compose stack's own Redis), because whatever survives a partial loss contradicts the rebuilt
balances: a surviving hold claims funds the rebuilt `locked` does not have, a surviving intent would be resumed.
`--force` exists to run the rebuild again over its own result (the batches are not one transaction); doing so
changes nothing.

**What the ledger cannot give back** (runbook 6.3 lists the consequence of each): idempotency keys, their responses
and intents; rate-limit windows; holds reserved for requests that never reached the log (their funds are available
again, which is correct: the order never existed); the `deposit-id:*` bindings of admin deposit event ids to what
they were first used for.

#### Alternatives rejected for the rebuild

- *Replicate Redis instead (a replica, Sentinel or Cluster)* — **Rejected as the answer to this gap**; recommended
  alongside it. A replica protects against losing a node, not against losing the data: `FLUSHALL`, a restore of an
  old backup, an operator's mistake and a corrupted dataset are replicated faithfully. Replication is also
  asynchronous, so a promoted replica can be behind the Kafka offsets its consumers committed: exactly the failure
  ADR 0017 §2 had to detect (a trade gap). A replica shortens an outage; only a rebuild from the system of record
  repairs a store that is wrong.
- *Rebuild from Kafka: replay `settlement.events` and `funds.commands` from offset 0 into an empty Redis* —
  **Rejected as the source**:
  - The holds are not in that stream in the form Redis keeps them. Redis holds are created by the gateway's reserve
    before an order is logged; risk sync ignores `ORDER_HOLD`. A replay would need a second implementation of the
    ledger's hold logic in Lua, and then two implementations of money to keep equal.
  - Its cost is the whole history, at one consumer's speed (the settlement stream is never truncated and was
    measured at a few hundred events a second on one thread, ADR 0014); the ledger is the current state.
  - The ledger is what reconciliation compares Redis with and what money means here. A store rebuilt from the
    ledger agrees with it by construction; a store replayed from Kafka agrees only if two implementations agree.
  - **What Kafka would add**, and why it is still worth having later: it is an *independent* derivation, so a replay
    into a scratch Redis, compared with the ledger, would check both; `ORDER_HOLD` carries the original amount, so
    it would confirm `original` instead of inferring it; and `funds.commands` is the only place where an admin
    deposit's event id is recorded together with its account, asset and amount, so it could restore the
    `deposit-id:*` bindings the ledger cannot. Recorded as open items.

### 2. Every wait on the request path is bounded (chaos finding F2)

The causes suspected in CHAOS.md were the causes:

- **Kafka.** `KafkaOrderPublisher` set `delivery.timeout.ms` and `request.timeout.ms` to the ack timeout but not
  `max.block.ms`, so `send()` could block for Kafka's default of 60 s waiting for metadata (right after a broker
  disappears) before the 5 s wait for the acknowledgement even started. Now `max.block.ms` is the ack timeout too
  (at least one second, like the other two), and the wait for the acknowledgement gets only what is left of one
  deadline that starts before `send()`. `FundsCommandPublisher` (deposits, demo funding) uses the same settings.
- **Redis.** Every Lettuce client used the defaults: a 60 s command timeout and commands queued while the
  connection is down. `RedisConnectionSettings` now makes them explicit for every client the services create. The
  gateway: 2 s per command, 2 s to connect, and **commands refused at once while disconnected**
  (`VORTEX_REDIS_COMMAND_TIMEOUT_MS`, `VORTEX_REDIS_CONNECT_TIMEOUT_MS`). The consumers (risk sync, settlement's
  deposit credit and reconciliation) keep Lettuce's 60 s / 10 s, now stated, and keep queueing while reconnecting:
  nobody waits on them, and a Redis restart shorter than a minute is ridden out without a fail-stop restart.
- **The rest of the path.** An order makes at most six Redis round trips (rate limit, key lookup, order id, claim,
  reserve, completion), each now bounded (*amended, ADR 0020: two, the one-step admission and the completion,
  which is no longer waited for*); the gateway's `/ready` ping uses a client with the same settings; the
  readiness probe and lag reads were bounded already (two seconds, ADR 0017 L14); the demo session's wait for its
  funding is `VORTEX_DEMO_FUNDING_TIMEOUT_MS`. So a request costs at most one command timeout when Redis answers
  nothing (the first step fails), nothing when Redis is gone (refused), at most the ack timeout when the broker is
  gone, and in the pathological case of a Redis that is slow but answering, six command timeouts plus the ack.

**A shorter timeout must not break correctness**, and it does not, because the design already assumed that a
failed call may have succeeded: a claim that timed out after its script ran left the intent, which the client's
retry or the sweeper resumes with the order id stored in it (ADR 0013 §2); a reserve that timed out after it ran
left a hold that the resumed reserve reports as `DUPLICATE_IDEMPOTENT` (decided once per order id, ADR 0013 §3), so
it is published once and reserved once; an order id or a rate-limit entry taken and never used costs nothing. A
reply that arrives after its command timed out is read and discarded by Lettuce; the connection stays in step (a
TCP connection does not drop a reply without closing). With commands refused while disconnected, a command the
gateway gave up on can never be sent later, after a reconnect. The consumers can see that (they queue), and every
script they run is idempotent on its trade id, order id or event id.

- *One deadline per request across all steps* — **Rejected for now**: it bounds the slow-Redis case more tightly,
  but it touches every store interface; the per-step bounds already turn the observed minutes into seconds.
- *A circuit breaker* — **Rejected**: refusing while disconnected already answers at once when Redis is gone,
  without a cool-down that keeps refusing after it is back.
- *Short timeouts for the consumers too* — **Rejected**: nobody waits on them, and a fail-stop restart on every slow
  moment of a loaded Redis (with `appendfsync always`) would be noise, not safety.

### 3. A load generator that does not lose orders (chaos finding F1)

`LoadGeneratorMain`:
- A new order whose outcome is unknown (no answer; a 5xx, which is every "retry with the same key" the gateway
  gives; or a 429 *on a retry*) is kept with its Idempotency-Key and body and sent again, byte for byte, by the next
  free worker and once more before the final cancels, until it is answered 202 (its id joins the open list) or
  refused. *Deviation from "until 202 or a 4xx":* a 429 is final only for a first attempt. The rate limiter refuses
  before it looks at the key, so for a retry it says nothing about whether the key already holds an order.
- A cancel puts its order id back on the open list when the call fails, not only when the answer is something
  other than 202. A cancel that is repeated after it did reach the gateway is harmless, so it uses a new key.
- The final retries, the final cancels and the balance reads retry transient failures with a growing pause until
  `VORTEX_LOAD_DRAIN_TIMEOUT_SECONDS` each; whatever is still unknown or not cancelled is a violation in the JSON.
- The JSON is printed however the run ends, with `accountIds`; exit 1 for a failed or unfinished run, 2 only when
  no account could be created.

## Consequences

- **Operations**: runbook 6.3 is a procedure with a tool, exit codes and a dry run. New: `risk-rebuild` service
  (profile `tools`), `VORTEX_REDIS_COMMAND_TIMEOUT_MS`, `VORTEX_REDIS_CONNECT_TIMEOUT_MS`, `VORTEX_REBUILD_*`.
- **Behaviour**: a gateway answers 503 within the bounds above; with Redis gone, at once. A gateway whose Redis
  restarts briefly answers 503 for that moment instead of waiting for it. The consumers behave as before.
- **Signatures** other modules compile against: new `RedisConnectionSettings`; new constructors
  `RedisBalanceHoldStore(String, RedisConnectionSettings)`, `RedisBalanceHoldStore(String, Duration,
  RedisConnectionSettings)`, `RedisPerimeterClient(String, RedisConnectionSettings)`,
  `RedisPerimeterClient(String, String, String, RedisConnectionSettings)`; new `KafkaOrderPublisher.producerConfig`;
  `LoadGeneratorMain`'s constructor and `run(PrintStream)` are package-private seams for its test. The existing
  constructors are unchanged in signature and behaviour (they use the stated Lettuce defaults).
- **A failed Redis connect no longer leaks a Lettuce client** per attempt of `Startup.connect`.
- **Memory**: the rebuild holds the ledger's balances, open holds and deposit ids in memory at once.

## Verification

Environment: the `zangetsu` machine (see CHAOS.md), `eclipse-temurin:25-jdk` on the compose network against its
Kafka, PostgreSQL 18.7 and Redis 7.4.8 containers, `scripts/mvn-docker.sh` with `--cpus 4 --memory 3g`, on a
machine shared with other work. No timing below is a benchmark.

| Decision | Test | Before the fix | After |
| :--- | :--- | :--- | :--- |
| 1 | `RebuildPlanTest` (11), `RiskStoreRebuildTest` (6): the mapping key by key, every refusal, batching, idempotency, raise-only floors | no tool existed | see the suite totals |
| 1 | `QuietSystemCheckTest` (7): running, behind, never-committed and unreadable partitions; options and exit 64 | — | see the suite totals |
| 1 | `RiskStoreRebuildLiveTest` (live): state built through gateway, engine, settlement and risk sync; own keys captured and deleted; scope rebuilt; every key compared; second run refused, forced run changes nothing; then a trade against a rebuilt hold and every order cancelled, stores equal, nothing locked, funds conserved; the quiet check refuses while the consumers run | — | see the suite totals |
| 1 | `scripts/chaos.sh s10_lose_redis` | — | **written, not run** (left to the owner) |
| 2 | `KafkaOrderPublisherTest`: a write to a broker nobody listens for fails within the ack timeout (1.5 s), twice | blocks in `send()` for `max.block.ms` = 60 s | see below |
| 2 | `RedisConnectionSettingsTest`: a Redis that accepts and never answers is given up on within the timeout | Lettuce's default timeout, 60 s | see below |
| 2 | `ApiGatewayPipelineTest.aReserveWhoseReplyIsLostIsResumedWithoutReservingTwice` | (a property, not a bug: the resume path existed) | |
| 2 | `RedisTimeoutLiveTest` (live, through a proxy that holds Redis's replies): a claim and a reserve time out *after* their scripts ran and are finished once, with the intent's order id and one hold; the late reply is discarded and the connection stays in step; a silent Redis costs one command timeout, a gone Redis nothing, an unreachable broker at most the ack timeout | the bound tests would wait 60 s | see below |
| 3 | `LoadGeneratorMainTest` (4) against a fake gateway that loses answers before and after executing, answers 503 after executing, and goes down when the load ends | F1's evidence: 107 orders forgotten, `nothingLeftLocked:false`; exit 2 without JSON when the gateway was down at the end. The tests need seams the old class did not have, so they were not run against it | |

Suite totals (surefire: run / failures / errors / skipped) at commit `043b959`, on zangetsu against the compose
Kafka, PostgreSQL 18.7 and Redis 7.4.8 of project `vortex`:

| Run | contracts | matching | risk | settlement | gateway | market data | app | Total |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `sh scripts/mvn-docker.sh test` | 22/0/0/0 | 69/0/0/2 | 75/0/0/27 | 56/0/0/25 | 67/0/0/15 | 23/0/0/0 | 130/0/0/2 | **442 run, 0 failures, 71 skipped** |
| `VORTEX_LIVE=1 sh scripts/mvn-docker.sh test` | 22/0/0/0 | 69/0/0/0 | 75/0/0/0 | 56/0/0/0 | 67/0/0/0 | 23/0/0/0 | 130/0/0/0 | **442 run, 0 failures, 0 skipped** |

Measured in those runs (a shared machine; these are bounds, not benchmarks):

| What | Result |
| :--- | :--- |
| Order log unreachable (ack timeout 1.5 s) | `KafkaOrderPublisherTest`: first write 1,815 / 1,973 ms (the producer's first metadata attempt), second 1,501 ms; through the pipeline (`RedisTimeoutLiveTest`) 503 after 1,523 ms |
| Redis answering nothing (command timeout 400 ms) | 503 after 401 ms |
| Redis gone (command timeout 5 s, commands refused while disconnected) | 503 after 1 ms |
| A claim / a reserve whose reply came after the timeout | 503 after 411 / 417 ms; each finished exactly once with the intent's order id and one hold |
| A Redis that accepts and never answers (timeouts 1 s) | given up on after 1,049 and 2,840 ms (two runs) |
| Load generator through a flaky gateway | 104 and 105 faults injected, 114 and 115 orders placed, every one cancelled, JSON printed, PASS |
| Rebuild (`RiskStoreRebuildLiveTest`) | 24 balances, 129 holds, 129 tombstones, 1 mark, 24 deposit markers in 45 batches of 7, from 246 trades and 456 accepted orders; every key equal to what was lost; then a trade against a rebuilt hold and every order cancelled, stores equal |

The same code before the fix, with the bound tests rewritten against its API (`assertTimeoutPreemptively`):
the unreachable broker held the write for the whole 15 s limit (it would have waited `max.block.ms` = 60 s), and
the silent Redis for the whole 20 s limit (Lettuce's default 60 s).

## Risks & open items

- **`s10_lose_redis` has not been run.** The rebuild is verified by the live test on a scoped part of a shared Redis,
  not on a whole stack after a real `FLUSHALL`.
- **The deposit event-id bindings are not rebuilt.** `funds.commands` holds them; a bounded replay of that topic
  (deposits are few) could restore them. Until then a reused admin event id is answered 202 and dropped by the
  ledger after a rebuild.
- **An independent cross-check from Kafka** (replay into a scratch store, compare with the ledger) is not built.
- **The rebuild reads the ledger into memory**; a ledger with tens of millions of balances needs a streaming form.
- **A gateway that is still running cannot be detected before the rebuild**, only afterwards by its writes to the
  logs; a gateway that only read balances during the rebuild would go unnoticed (harmlessly).
- **A slow-but-answering Redis can cost six command timeouts** on one request (decision 2).
- **The Redis bound was measured through a proxy on the test machine**, not against a paused or killed Redis
  container (this work was not allowed to pause containers).

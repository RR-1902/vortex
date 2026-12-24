# Fault injection: `scripts/chaos.sh`

Until this script the failure handling was tested with mocks and simulated failures (README, "Not
fault-injected against real infrastructure failures"). `scripts/chaos.sh` kills, pauses and restarts the real
containers of a running stack while orders flow, then checks through public surfaces that no money was
created, lost or left locked.

**It kills containers. Run it only against a stack whose data does not matter.**

## 1. How to run it

```sh
docker compose --profile app up -d          # the stack must be up, with VORTEX_DEMO_MODE=true
sh scripts/chaos.sh                         # every default scenario, in order (about 36 minutes)
sh scripts/chaos.sh s5_kill_postgres        # one scenario, or several names
sh scripts/chaos.sh s10_lose_redis          # Redis emptied and rebuilt from the ledger (by name only; section 2)
sh scripts/chaos.sh list                    # the names
sh scripts/chaos.sh reset                   # move the app services to fresh topics + a fresh symbol id
sh scripts/chaos.sh snapshot_interval 500   # recreate matching with that VORTEX_SNAPSHOT_INTERVAL
```

One `PASS`/`FAIL` line per check, `INFO` lines for observations, a summary per scenario, exit status non-zero
if any check failed. Same conventions as `scripts/smoke.sh`: POSIX sh, `curl`, `awk` and `docker` only.

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `CHAOS_COMPOSE` | `docker compose --profile app` | the compose command (project name, extra `-f` files) |
| `CHAOS_GATEWAY`, `CHAOS_MARKET_DATA`, `CHAOS_MATCHING_OPS`, `CHAOS_SETTLEMENT_OPS`, `CHAOS_RISK_OPS` | the ports of `docker-compose.yml` | base URLs |
| `CHAOS_MID` | `10000` | price the load trades around |
| `CHAOS_OUT` | a new directory under `$TMPDIR` | evidence: request logs and every container's log since the scenario began. Kept for failed scenarios; `CHAOS_KEEP=1` keeps all |
| `CHAOS_EXPECT_SNAPSHOT` | `0` | `1`: scenario 1 fails unless the engine resumed from a snapshot |
| `CHAOS_LG_ACCOUNTS` / `CHAOS_LG_RATE` / `CHAOS_LG_CONNECTIONS` | `10` / `150` / `4` | size of a load generator run |
| `CHAOS_WORKERS` / `CHAOS_ACCOUNTS` | `6` / `8` | size of a curl driver run (about 30 requests/s) |

**Preconditions.** One symbol; nobody else trading it or creating demo sessions; every service ready; and an
empty book before each scenario. A scenario whose precondition fails is reported as failed and skipped.
`reset` gives a clean book without deleting anything: it recreates the application services with a fresh
`VORTEX_TOPIC_SUFFIX` and a symbol id one above any used so far. The old topics, ledger rows and balances stay.

**Snapshots.** At the default `VORTEX_SNAPSHOT_INTERVAL` (10000 commands) a modest run never reaches a
snapshot, so a killed engine replays the whole log. Run `snapshot_interval 500` first to make scenario 1 test
the snapshot path; the script then requires a start offset above 0.

**If it is interrupted** it starts or unpauses whatever it stopped (also at the start of the next run).

## 2. What a scenario does

1. Checks the preconditions and records the restart counts.
2. Places six **sentinel** orders from two accounts of its own, 5000 ticks away from the load's prices.
3. Starts the load, waits, injects the fault, restores the component (step by step in the table below).
4. Waits until every `/ready` answers 200 and engine lag, settlement lag, risk-sync lag and
   `vortex_gateway_pending_intents` are all 0.
5. Judges (section 3), cancels everything that is still open, waits for the drain, judges the final state.

### Two kinds of load

- **`loadgen`**: the Java `LoadGeneratorMain` (`docker compose --profile load run --rm loadgen`), used when the
  gateway keeps answering. Its accounts are the demo ids allocated while it started (the
  `vortex:demo-account-seq` counter before and after), so the script can check them without their tokens. Its
  own verdict is one check among the others.
- **`driver`**: a curl loop inside the script, used when the gateway itself fails or answers 503. The Java
  generator cannot be used there (finding F1). Each worker sends rounds of two passive orders, one crossing
  order and two cancels in one `curl -K` process and records every request with its Idempotency-Key, HTTP
  status, order id and duration. Afterwards the script retries every order whose outcome it never learned with
  the **same key**, so each request ends as "accepted, order id N" or a definite refusal.

### Scenarios

| Name | Load | Fault |
| :--- | :--- | :--- |
| `s0_baseline` | driver, 40 s | none: proves the checks pass on a healthy stack |
| `s1_kill_matching` | loadgen, 50 s | `docker kill` (SIGKILL) of matching, 10 s down, `docker start`. The engine must be past its old offset and, if a snapshot existed, must have resumed from it |
| `s1b_crash_matching_supervised` | loadgen, 50 s | `kill -SEGV 1` inside the matching container: the JVM dies by itself and only `restart: unless-stopped` may start it. (`docker kill` is a manual stop and the policy does not fire; SIGKILL sent from inside a container to its own PID 1 is ignored by the kernel, so a fatal signal the JVM handles is used) |
| `s2_kill_settlement` | loadgen, 50 s | SIGKILL of settlement, 10 s down |
| `s3_kill_risk_sync` | loadgen, 50 s | SIGKILL of risk-sync, 10 s down |
| `s4_kill_gateway` | driver, 80 s | SIGKILL of the gateway, 10 s down |
| `s5_kill_postgres` | loadgen, 70 s | SIGKILL of PostgreSQL, 20 s down |
| `s6_kill_redis` | driver, 100 s | SIGKILL of Redis, 20 s down |
| `s7_kill_kafka` | driver, 120 s | SIGKILL of the broker, 30 s down |
| `s8a_pause_settlement` | loadgen, 70 s | `docker pause` of settlement for 30 s |
| `s8b_pause_kafka` | driver, 90 s | `docker pause` of the broker for 15 s |
| `s9_kill_everything` | driver, 150 s | SIGKILL of all nine containers at once; 10 s later start Kafka, PostgreSQL and Redis, wait until healthy, start the services |
| `s7b_kill_kafka_long` (by name only) | driver, 260 s | broker down 150 s, longer than the engine producer's delivery timeout, so its sends fail (results at the end) |
| `probe_loadgen` (by name only) | loadgen, 40 s | SIGKILL of the gateway under the Java generator, to see how the generator copes. Leaves orders in the book: run `reset` after it |
| `s10_lose_redis` (by name only) | driver, 40 s before and 40 s after | Redis loses everything and is rebuilt from the ledger (below; results at the end) |

### `s10_lose_redis`: Redis is lost and rebuilt

The procedure of [runbook 6.3](RUNBOOK.md), scripted, between two loads:

1. Driver load (40 s) on fresh accounts; every request with an unknown outcome is settled by retrying its key
   *before* the loss, because idempotency keys do not survive it. Wait until drained. Record what Redis says for
   every account (balances, live holds by count and amount) and check it equals the ledger.
2. `docker stop` (graceful) of gateway, settlement and risk-sync. Matching and market data keep running.
3. A dry run of the rebuild tool (`docker compose ... run --rm risk-rebuild ... --dry-run`) must refuse because
   Redis is still full: exit 5 (idempotency keys are there, which the ledger cannot account for) or 4 (only keys
   it would write). That shows the tool is in the image, the system is quiet and the ledger is consistent. On any
   other answer the scenario starts the services again and stops **without** flushing anything.
4. Only if the Redis container is this project's own (`/vortex-redis`, the compose project's label, service
   `redis`): `redis-cli FLUSHALL` inside it, then `DBSIZE` must be 0.
5. The rebuild (exit 0), retried while it only reports "not quiet yet"; then once more without `--force`, which must
   be refused (exit 4).
6. Rebuilt balances and live holds must equal what was recorded in step 1, exactly.
7. `docker start` of settlement, risk-sync, gateway; wait for ready and drained.
8. Driver load again (40 s) on new accounts, trading against the orders that rested across the loss; its unknown
   outcomes are settled with their (new) keys; no order id issued after the rebuild may repeat one from before.
9. The usual verdict (section 3) over every account of both loads: sentinels, book = ledger, final cancels, Redis =
   ledger, nothing locked, funds conserved, no drift, no reconciliation finding, no crash loop, every accepted
   order reached the ledger once, none executed twice.

The scenario does not restart Redis (it empties it in place), but it stops and starts the three services that
hold Redis connections, and the rebuild runs in a container of its own. With the fixed addresses of
`docker-compose.yml` (Kafka .11, PostgreSQL .12, Redis .13) every one of them finds the infrastructure at the
same address whatever was restarted; the `risk-rebuild` container takes a dynamic address from the
`ip_range` (172.30.250.128/25), like the load generator, so it can never collide with a fixed one.

The image must contain the rebuild tool: build it from this code first (`docker compose --profile app build`). The
`risk-rebuild` service is in the `tools` profile of `docker-compose.yml`. **If the scenario is interrupted between
the FLUSHALL and the rebuild**, the clean-up does not start gateway, settlement or risk-sync (they would trade on
empty balances); run the rebuild by hand (runbook 6.3, step 6) and then start them.

## 3. The checks

All independent of the load generator's own verdict. "These accounts" are the load's accounts plus the two
sentinel accounts.

| Check | Read from |
| :--- | :--- |
| Redis balance = PostgreSQL balance, every account, both assets | `redis-cli` (`bal:<account>:<asset>`) against `psql` (`accounts`) |
| Nothing locked after the final cancels | both stores |
| Funds conserved: the accounts together hold `accounts x VORTEX_DEMO_FUNDS` | both stores, separately |
| No open hold | `order_holds.remaining > 0` in PostgreSQL; `hold:*` keys in Redis |
| Engine book = market data | (a) the six sentinel levels are still served, price and quantity; (b) total ask quantity served = the ledger's open base-asset holds, and bid notional <= its open quote holds (a partly filled buy keeps its price improvement on hold); (c) after the final cancels the served book is empty. The ledger is fed by `settlement.events`, market data by `orderbook.diffs`: two different outputs of the engine |
| No ledger drift, no reconciliation finding | `vortex_ledger_drift_accounts`, `GET /reconciliation` after one more pass; again after three more passes at the end of the run, with `vortex_risk_ledger_mismatch_accounts` |
| Lags and pending intents back to 0 | `/metrics` of matching, settlement, risk-sync, gateway |
| Nothing crash-loops | restart counts equal 20 s apart, every container running |
| *driver only:* every unknown outcome becomes definite on retry with the same key | the gateway |
| *driver only:* an accepted order retried with its key answers 202 with the same order id (up to 400 per run) | the gateway |
| *driver only:* no order id handed out for two requests | the request log |
| *driver only:* every accepted order reached the ledger exactly once | count of `ORDER_HOLD` ledger entries = distinct accepted order ids |
| *driver only:* no order executed twice | per order, quantity in `trades` <= its quantity; no traded order we were never told about |
| *driver only:* the gateway's order view lists only our orders, all finished | `GET /v1/orders?limit=200` |

A hold left behind for an order that never reached the log would show as Redis locked funds the ledger does
not have (first two checks) and as an accepted order without an `ORDER_HOLD` entry.

## 4. Results

Run of 2026-12-21, 01:01 to 01:37 UTC, commit `6868b8c` (`production-hardening`), on **zangetsu**: 24 threads,
Docker capped at 8 CPUs / about 6 GB for this project, shared with another project's CPU jobs (one of them at
about 400 % CPU during the run). Stack state: `VORTEX_TOPIC_SUFFIX=chaos1797814440`,
`VORTEX_SYMBOLS=BTC-USD:2:BTC:USD:100:1`, `VORTEX_SNAPSHOT_INTERVAL=500`.

**308 checks, 0 failed. No scenario violated an invariant.** Each scenario ran once: one kill point each.

| Scenario | Load during the run | What happened | Result |
| :--- | :--- | :--- | :--- |
| s0_baseline | 747 orders, 486 cancels accepted | nothing | PASS |
| s1_kill_matching | 4121 requests, 2135 orders, no client error | engine killed at offset 2662; resumed at **2500 (snapshot)**, reached 6209 | PASS |
| s1b_crash_matching_supervised | 4000 requests, 2090 orders | JVM crashed at offset 7610; the restart policy started it (restart count 0 -> 1); resumed at 7500, reached 10975 | PASS |
| s2_kill_settlement | 4388 requests, 2275 orders | 10 s without a ledger consumer; caught up | PASS |
| s3_kill_risk_sync | 4124 requests, 2128 orders | 10 s without risk sync; caught up | PASS |
| s4_kill_gateway | 1094 orders accepted, **196 orders and 132 cancels without an answer** | all 196 retried with their keys: 202; 720 orders traded, none twice | PASS |
| s5_kill_postgres | 5564 requests, 2875 orders, no client error | settlement stopped at `ORDER_HOLD sym-2-hold-14382526362920` (`settlement.events` offset 50609, "Connection is closed"), exited 1, was restarted by the policy (0 -> 1), failed six connection attempts, then applied everything | PASS |
| s6_kill_redis | 1374 orders accepted, 60 answered 503, 12 without an answer | gateway, settlement and risk-sync reconnected without restarting; 72 retried: 202; balances and holds intact and equal to the ledger | PASS |
| s7_kill_kafka | 1326 orders accepted, 1 answered 503, 17 without an answer | no service restarted: every client retried until the broker was back; 18 retried: 202 | PASS |
| s8a_pause_settlement | 5845 requests, 2997 orders | lag only, no restart | PASS |
| s8b_pause_kafka | 1368 orders accepted, 6 answered 503, 6 without an answer | no restart; 12 retried: 202 | PASS |
| s9_kill_everything | 1984 orders accepted, 233 orders and 141 cancels without an answer | killed 01:32:05, infrastructure healthy and every service started again by 01:32:36, all ready and drained afterwards; the recovery sweeper resumed and finished 1 intent; 233 retried: 202; 1284 orders traded, none twice | PASS |

Before these, at 00:51 UTC on the default topics, `probe_loadgen`: see F1.

## 5. Findings

None is an invariant violation. F1 is a defect of the test tool, F2 and F3 are liveness observations, F4 and
F5 say what a passing scenario did **not** prove.

### F1. The load generator loses orders when the gateway fails (test tool). *Fixed, ADR 0018*
**Evidence** (`probe_loadgen`: gateway killed 17 s into a 40 s run, down 11 s): the generator survived and
printed its JSON, with `"errors":{"NETWORK":3707}`, exit 1, `nothingLeftLocked:false`, twenty "still locked"
violations, while `riskStoreEqualsLedger:true` and `funds.conserved:true`. The ledger still held funds for
**107 open orders** of its ten accounts: orders it had forgotten and so never cancelled. The system was right
and the tool's verdict was wrong. Ran once; the cause is deterministic.

**Cause**, in `LoadGeneratorMain.java`:
- `cancelOldest` (lines 450-465) removes the order id from `account.open` (`pollFirst`, line 451) before the
  HTTP call. When the call throws, the id is never put back (only a non-202 *answer* re-adds it, line 462),
  so every network error on a cancel forgets one open order.
- `placeOrder` (lines 429-447) does not remember an order whose answer never arrived, and `nextKey()` makes a
  new key for every attempt, so it can never learn what happened to it.
- `cancelEverythingOpen` (467-481) and `balances` (631-647) let a network exception end the run with exit 2
  and no JSON if the gateway is down at the end.

*Fixed (ADR 0018) along these lines; `LoadGeneratorMainTest` drives it through a fake gateway that loses answers
before and after executing them and goes down when the load ends. The scenarios still use the curl driver where
they did; switching them to the generator is left for a run that compares the two.*

**Change that would fix it** (as proposed at the time):
1. In `cancelOldest`, wrap the call in `try { ... } catch (Exception e) { account.open.addFirst(orderId);
   account.openCount.incrementAndGet(); throw e; }`.
2. In `placeOrder`, on an exception or a 5xx, keep `(key, body)` and send the **same key and body** again
   (bounded retries with a pause; again before the final cancels) until the answer is 202 or 4xx; add the
   order id of a 202 to `account.open`.
3. In `cancelEverythingOpen` and `balances`, treat an exception like the retryable statuses they already
   handle.
4. Print the account ids in the JSON, so an outside check does not need the Redis counter.

With 1 to 3 the generator could drive every scenario and the curl driver would only be a second opinion.

### F2. During an outage the gateway makes clients wait instead of refusing quickly (observation). *Fixed, ADR 0018*
**Evidence.** The driver gives each request 9 s. With the broker down (s7) 17 orders and 7 cancels got no
answer in 9 s and only 1 order got the documented 503; with the broker paused (s8b) 6 of 12 failing orders
got none. With Redis down (s6) 12 orders got no answer in 9 s (60 were answered 503). The runbook says an
order waits `VORTEX_ORDER_ACK_TIMEOUT_MS` (5 s) for Kafka. Nothing was lost: every such request was
retried with its key and ended as one order.

**Suspected cause, not confirmed by a timing measurement** (the per-request duration column was added to the
driver after this run):
- Kafka: `KafkaOrderPublisher.java:37-44` sets `delivery.timeout.ms` and `request.timeout.ms` to the ack
  timeout but not `max.block.ms` (default 60 s). `producer.send()` (line 53) blocks while the producer has no
  usable metadata for the partition, which is the case right after the broker disappears, and the 5 s
  `get()` on line 54 only starts counting when `send()` returns.
- Redis: `RedisPerimeterClient.java:62` and `RedisBalanceHoldStore.java:70` create Lettuce clients with
  default options: 60 s command timeout, and commands queued while disconnected.

The next run prints the slowest request per error code, which will confirm or refute this.

*Fixed (ADR 0018), on exactly the suspected causes: `max.block.ms` is now the ack timeout and the wait for the ack
gets only what is left of one deadline; the gateway's Redis clients time out after 2 s (configurable) and refuse
commands at once while disconnected. Measured by `KafkaOrderPublisherTest` and `RedisTimeoutLiveTest` against an
unreachable broker and a Redis that holds its replies back; not yet re-measured in a chaos run (the driver's
duration column will show it).*

### F3. A 30 s broker outage does not reach the engine's fail-stop (gap in what was tested)
In s7 no service restarted. `KafkaEventPublisher.java:70-77` leaves `delivery.timeout.ms` at Kafka's default
(120 s), so the engine's producer retried through the outage, as did every consumer. That is correct
behaviour, but the brief's "fail-stop on lost output is exercised for real" did **not** happen. The same
holds for s8b. `s7b_kill_kafka_long` (broker down 150 s) is written for it and requires the engine's restart
count to rise; it has not been run.

### F4. PostgreSQL was killed at one point only (gap)
In s5 the settlement consumer died inside `apply` ("Connection is closed", `SettlementEventConsumer.java:222`),
did not commit the batch's offsets, and reapplied it after the restart: ledger = Redis for all 12 accounts,
funds conserved, no drift. The other branches of the durability barrier (PostgreSQL restarting *between* an
apply and the flush, on a connection the pool has already replaced) were not hit by this one kill. They need
the scenario repeated many times, or a kill timed on the `flush`.

### F5. What SIGKILL does not test
`docker kill` ends a process; the kernel of the Docker VM keeps running and its page cache survives. So data
that was written but not fsynced is **not** lost in any scenario here: Redis's `appendfsync always`, Kafka's
log flush and PostgreSQL's WAL fsync were not put to the test. What is lost is process memory: PostgreSQL
commits made with deferred durability that had not left its WAL buffer (the case the barrier exists for), and
unsent producer batches. A host or VM crash is a different test.

## 6. Not tested, and why

- **`s7b_kill_kafka_long`**, and a **second run of every scenario**: the run was stopped after the first full
  pass. Two containers of the other project on the machine were gone and a new one had started (01:26:07
  UTC, in the middle of this run); they are auto-remove job containers and Docker stayed responsive, but
  whether they finished or died could not be established from Docker's event buffer, so no further load or
  fault was put on the machine.
- **The final version of the script on a real stack.** After the run the driver gained the duration column,
  the scenario prints the sweeper's counters, the load generator clean-up became project-scoped, and s7b was
  added. Those parts were only exercised against a local fake gateway (request path) and `sh -n`.
- **More than one kill point per scenario.** The driver sends about 30 requests/s, so few requests are in
  flight at the instant of a kill; s9 caught exactly one intent for the sweeper. Repeating s4, s5 and s9 is
  the cheapest way to widen this.
- **The gRPC path, market orders, IOC/FOK, more than one symbol, more than one gateway.**
- **Loss of a volume, a host crash, a network partition between services** (F5).


## Follow-up runs (2026-12-21, same machine)

| Scenario | Load | What happened | Result |
| :--- | :--- | :--- | :--- |
| s7b_kill_kafka_long (broker down 150 s) | driver: 108 requests unanswered during the outage, all 72 unknown outcomes answered 202 on retry with the same key | no service restarted | 32 of 33 checks; the one failure is the check, not the system (below) |
| s7c_output_rejected (settlement topic refuses every record for 45 s) | driver: 3,399 orders and 2,254 cancels accepted | engine fail-stopped 8 times while the topic refused (`FATAL matching loop ... stopped without saving a snapshot or committing offsets`), restarted by policy each time, replayed from its snapshot once the topic accepted again; 1,944 orders traded, none twice; Redis = ledger, nothing locked, funds conserved | PASS, 32 of 32 |

**Why a broker outage cannot test the engine's fail-stop on a single-broker stack.** With one broker, killing it
also stops the gateway from logging orders, so the engine receives no input and has nothing to write; whatever is
in flight when the broker dies is retried by the producer for its delivery timeout (120 s). The check in
`s7b_kill_kafka_long` that expected a restart was therefore wrong. `s7c_output_rejected` tests the path properly:
input keeps flowing while the output topic refuses records with a non-retriable error
(`max.message.bytes=16`), which is what the fail-stop exists for. It is the first time that path has run against a
real broker rather than Kafka's `MockProducer`.

Rerun: `... /d/vortex-chaos-run.sh s7c_output_rejected`.


## Full rerun on the second-review code (2026-12-21)

Every scenario plus `s7c_output_rejected`, on commit `04d6344`, after the whole reactor had passed with live
infrastructure on the same machine: **336 checks, 2 failed.** Smoke test 72 of 72. No money invariant was
violated in any scenario. The two failures are real findings about the deployment:

| Scenario | What failed | Cause | Fix |
| :--- | :--- | :--- | :--- |
| s6_kill_redis | "a reconciliation pass ran after the scenario": the pass counter stayed at 19 | After Redis was killed and started again, settlement's Redis client kept connecting to the address Redis had before (`Connection refused ... redis/172.30.250.2:6379`) for over 7 minutes. Lettuce resolves through Netty's DNS resolver, which caches Docker's 600 s TTL, and the restarted container had a new address. Settlement only touches Redis for deposits and reconciliation; reconciliation swallowed the errors by design, so nothing fail-stopped until a deposit arrived 7 minutes later (then it stopped and was restarted, as designed). The gateway and risk sync recovered because they hit Redis constantly and fail-stopped quickly. | Kafka, PostgreSQL and Redis have fixed addresses on the project network, so a restarted dependency keeps its address. |
| s9_kill_everything | `docker start` of the web container | The web container's fixed address had been handed to another container while everything was down: dynamic addresses were drawn from the whole subnet, including the fixed one. | Dynamic addresses now come only from the upper half of the subnet (`ip_range`); fixed addresses live in the lower half. |

An existing local network keeps its old configuration: after pulling this change, run
`docker compose --profile app down` (no `-v`; volumes are kept) once before `up`.


## Final run on the merged code (2026-12-21)

Commit `2acff24` and later, on zangetsu, after the whole reactor passed with live infrastructure (442 tests,
0 failures, 0 skipped): smoke test **72 of 72**; scenarios s0–s9 and s7c **all PASS**.

`s10_lose_redis` first stopped itself before wiping anything: the rebuild's dry run found a ledger account above
the balance limit and refused (exit 2, `LEDGER_INCONSISTENT`). The account belonged to a limit test written before
the limit existed, in the database the JVM live tests share. That is the guard working. Rerun on a stack with its
own ledger database (`VORTEX_DB_NAME`, as a real deployment would have): **PASS, 49 of 49**. Redis was emptied
under a running exchange, rebuilt from the ledger, and then:

- every balance and every live hold equalled its value just before the loss;
- a second rebuild without `--force` was refused because Redis was no longer empty;
- under fresh load (1,453 requests, 1,012 traded orders) no order id repeated one issued before the loss, no
  order executed twice, and after the final cancels Redis = ledger for every account, nothing locked, funds
  conserved in both stores.


## Run on the finished code (2026-12-24)

ADR 0020 and 0021 included. Intel i5-1345U laptop shared with another project, `VORTEX_SNAPSHOT_INTERVAL=500`, its own
ledger database. s0 ran alone first (28 checks, 0 failed), then the other fourteen in one run: **385 checks, 1 failed**.
The failed one is the wrong check described above, not the system.

| Scenario | Load during the run | What happened | Result |
| :--- | :--- | :--- | :--- |
| s1_kill_matching | 7,496 requests, 3,752 orders, no client error | engine killed and started again | PASS |
| s1b_crash_matching_supervised | 7,561 requests, 3,783 orders, no client error | restarted once by the policy | PASS |
| s2_kill_settlement | 5,264 requests, 2,730 orders, no client error | caught up | PASS |
| s3_kill_risk_sync | 7,497 requests, 3,747 orders, no client error | caught up | PASS |
| s4_kill_gateway | 555 orders accepted, 177 orders and 92 cancels without an answer | every one retried with its key: 202, none twice | PASS |
| s5_kill_postgres | 10,610 requests, 5,309 orders, no client error | settlement did **not** restart: the kill fell between two transactions and the pool waited 20 s for the database | PASS |
| s6_kill_redis | 738 orders accepted, 521 requests answered 503 at once | no restart | PASS |
| s7_kill_kafka | 543 orders accepted, 67 requests answered 503 within 5.1 s | risk sync could not commit its offset for 60 s, stopped, was restarted and applied the events again | PASS |
| s7b_kill_kafka_long | 1,019 orders accepted, 192 requests answered 503 within 5.1 s | settlement and risk sync restarted until the broker was back | 1 wrong check |
| s7c_output_rejected | 1,545 orders accepted, no client error | engine stopped itself 6 times rather than lose output, then replayed | PASS |
| s8a_pause_settlement | 10,697 requests, 5,359 orders, no client error | lag only | PASS |
| s8b_pause_kafka | 731 orders accepted, 17 requests answered 503 within 5.1 s | no restart | PASS |
| s9_kill_everything | 774 orders accepted, 361 requests without an answer | every service back, all retries 202 | PASS |
| s10_lose_redis | 435 orders before, 438 after | Redis emptied and rebuilt from the ledger | PASS |

In an outage the gateway now answers 503 in at most 5.1 s, which confirms the fix of finding F2 under real faults.

`s7b_kill_kafka_long` required the engine to stop itself. Whether it does depends on what was in flight when the broker died:
in this run it never stopped, in the rerun below it stopped and was restarted 6 times. Both are correct, so the requirement
was removed from the script. `s7c_output_rejected` is the scenario that forces the engine to stop.

**The same kills under ten times the load.** At the default 150 requests/s a kill easily falls between two ledger batches,
as it did in s5 above. So s5 and s2 ran again with a target of 1,500 requests/s, 40 accounts and 32 connections: **45 checks, 0
failed**.

| Scenario | Load | What happened |
| :--- | :--- | :--- |
| s5_kill_postgres | 71,194 requests, 35,619 orders, no client error | settlement stopped, naming the event and its offset, committed no offset, and was restarted by the policy. Every balance equal in both stores |
| s2_kill_settlement | 56,811 requests, 28,426 orders, no client error | caught up; every balance equal in both stores |

Smoke test on the same stack afterwards: **72 of 72**. `s7b_kill_kafka_long` without the wrong check: **31 of 31**.

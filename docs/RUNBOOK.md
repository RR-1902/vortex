# Vortex Runbook

How to start, watch and repair the service deployment described in
[ADR 0015](adr/0015-running-as-services.md). The compose file is a **local / demo stack**: one broker, one Redis,
no TLS, demo mode on. The procedures below are the same for a real deployment; the commands are compose's.

## 1. Start and stop

```sh
cp .env.example .env            # once; fill in the passwords and VORTEX_JWT_SECRET (>= 32 bytes)
docker compose --profile app up -d --build     # infrastructure, topics job, five services, web
sh scripts/smoke.sh                            # end-to-end check; exits non-zero on any failure
docker compose --profile app down              # stop everything; volumes are kept
```

Start order is handled for you: `topics` runs first and must exit 0; every other service retries its first
connections for two minutes, so they can start before Kafka, Redis or PostgreSQL accept connections.

To restart one service: `docker compose --profile app restart settlement`. To stop only the application
services and keep the infrastructure: `docker compose --profile app rm -sf topics matching settlement risk-sync
gateway market-data web`.

Without Docker, every service is `java -cp '<all jars>' <main class>` with the environment below.

## 2. Ports and endpoints

Compose publishes the application ports on `127.0.0.1` only.

| Service | Container port | Host | Endpoints |
| :--- | :--- | :--- | :--- |
| web (nginx) | 80 | 8088 | the site; `/api/*` to the gateway; `/api/v1/orderbook/*` and `/ws/market-data` to market data |
| gateway | 8080 | 8080 | the HTTP API; `/health`, `/ready`, `/metrics` |
| gateway (gRPC) | 9000 | 9000 | `vortex.v1.OrderGatewayService/SubmitOrder` |
| market-data | 8081 | 8081 | `/v1/orderbook/{symbol}?depth=N`, WebSocket `/ws/v1/orderbook`, `/health`, `/ready`, `/metrics` |
| matching | 8082 | 8082 | `/health`, `/ready`, `/metrics` |
| settlement | 8082 | 8083 | `/health`, `/ready`, `/metrics`, `/reconciliation` |
| risk-sync | 8082 | 8084 | `/health`, `/ready`, `/metrics` |

`/health` is 200 while the service's loop is alive and 503 once it has failed (the process is then about to
exit). `/ready` is 200 when the service can do its job: the engine has restored its snapshot, market data has
replayed the book, the gateway's order view follows Kafka and Redis answers.

## 3. Environment reference

Every service fails at start-up, naming the variable, if a value is missing or malformed.

**All services**

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `VORTEX_KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka bootstrap servers (`kafka:29092` inside compose) |
| `VORTEX_SYMBOLS` | `BTC-USD:1:BTC:USD:100:100000000` (compose: `BTC-USD:1:BTC:USD:100:1`) | `symbol:symbolId:base:quote:priceScale:qtyScale`, comma-separated. **Must be identical in every service.** See "Units" in ADR 0015 before choosing a `qtyScale` other than 1 |
| `VORTEX_TOPIC_SUFFIX` | empty | appended to every topic name (an isolated topic set). Identical in every service |
| `VORTEX_OPS_HOST` / `VORTEX_OPS_PORT` | `0.0.0.0` / `8082` | where matching, settlement and risk-sync serve `/health`, `/ready`, `/metrics` |

**topics** (`TopicProvisionerMain`)

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `VORTEX_TOPIC_PARTITIONS` | `3` | partitions of the symbol-partitioned topics. Never change it on a live deployment. `settlement.events` and `funds.commands` always get 1 |
| `VORTEX_TOPIC_REPLICATION` | `1` | replication factor; use 3 on a real cluster. `min.insync.replicas` becomes `min(2, this)` |

**matching** (`MatchingServiceMain`)

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `VORTEX_SNAPSHOT_DIR` | `/var/lib/vortex/snapshots` | one snapshot file per symbol; put it on a persistent volume |
| `VORTEX_SNAPSHOT_INTERVAL` | `10000` | commands between snapshots (also saved on a clean stop) |
| `VORTEX_ENGINE_ORDER_CAPACITY` | `1048576` (compose: `262144`) | resting orders per book (preallocated) |
| `VORTEX_ENGINE_PRICE_LEVELS` | `16384` | price levels per book (preallocated) |
| `VORTEX_ALLOW_FINITE_RETENTION` | `false` | start even though `orders.inbound` can delete records. Not for production |

**settlement** (`SettlementServiceMain`)

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `VORTEX_DB_URL` | `jdbc:postgresql://127.0.0.1:5432/vortex` | ledger database |
| `VORTEX_DB_USER` / `VORTEX_DB_PASSWORD` | `vortex` / required | credentials |
| `VORTEX_DB_POOL_SIZE` | `4` | connections |
| `VORTEX_REDIS_URL` | `redis://127.0.0.1:6379` | risk store (credited after each deposit commits; read by reconciliation) |
| `VORTEX_RECONCILE_SECONDS` | `30` | reconciliation period |
| `VORTEX_RECONCILE_LOOKBACK_SECONDS` | `900` | accounts changed within this window are compared with Redis |
| `VORTEX_RECONCILE_MAX_ACCOUNTS` | `5000` | upper bound on accounts compared per pass |

**risk-sync** (`RiskSyncServiceMain`): `VORTEX_REDIS_URL`.

**gateway** (`GatewayServiceMain`)

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `VORTEX_JWT_SECRET` | required, >= 32 bytes | HS256 secret for bearer tokens |
| `VORTEX_REDIS_URL` | `redis://127.0.0.1:6379` | rate limits, idempotency keys and intents, order-id sequence, balances and holds |
| `VORTEX_GATEWAY_HOST` / `VORTEX_GATEWAY_PORT` | `0.0.0.0` / `8080` | HTTP listener |
| `VORTEX_GRPC_PORT` | `9000` | gRPC listener; `0` = off |
| `VORTEX_DEMO_MODE` | `false` (compose: `true`) | enables `POST /v1/demo/session`. Never where balances mean anything |
| `VORTEX_DEMO_FUNDS` | none (compose: `USD:100000000,BTC:1000`) | `ASSET:amount,...` credited to each demo account; required with demo mode |
| `VORTEX_DEMO_TOKEN_TTL_SECONDS` | `3600` | life of a demo token |
| `VORTEX_DEMO_FUNDING_TIMEOUT_MS` | `5000` | how long a demo session waits for its deposit to reach Redis before answering 503 |
| `VORTEX_DEMO_SESSIONS_PER_MINUTE` | `30` (compose: `60`) | per client address; also limits admin-token attempts |
| `VORTEX_ADMIN_TOKEN` | unset | enables `POST /v1/admin/deposits` (header `X-Admin-Token`); >= 16 characters |
| `VORTEX_TRUST_FORWARDED_FOR` | `false` (compose: `true`) | take the client address from `X-Real-IP`. Only when every request comes through your proxy |
| `VORTEX_RATE_LIMIT_PER_SECOND` | `200` | order requests per account per second |
| `VORTEX_READ_RATE_LIMIT_PER_SECOND` | `50` | balance / order-list reads per account per second |
| `VORTEX_ORDER_ACK_TIMEOUT_MS` | `5000` | how long an order waits for Kafka's acknowledgement before 503 |
| `VORTEX_IDEMPOTENCY_TTL_SECONDS` | `86400` | how long a finished request's response is replayed for its key |
| `VORTEX_INTENT_STALE_SECONDS` | `30` | age at which the sweeper resumes an unfinished request |
| `VORTEX_ORDER_VIEW_PER_ACCOUNT` / `VORTEX_ORDER_VIEW_MAX_ACCOUNTS` | `200` / `10000` | bounds of the in-memory "recent orders" view |
| `VORTEX_ORDER_ID_FLOOR` | `0` | at start, raise the order-id sequence to at least this (never lowers it). See 6.5 |

**market-data** (`MarketDataServiceMain`): `VORTEX_MD_HOST` (`0.0.0.0`), `VORTEX_MD_PORT` (`8081`),
`VORTEX_MD_WORKERS`.

**loadgen** (`LoadGeneratorMain`): see section 5.

## 4. Reading the metrics

| Metric | Service | How to read it |
| :--- | :--- | :--- |
| `vortex_matching_last_processed_offset{symbol}` | matching | last `orders.inbound` offset applied. Must keep rising while orders arrive |
| `vortex_matching_start_offset{symbol}` | matching | where this run resumed (snapshot offset + 1). 0 after a start with no snapshot: the whole log was replayed |
| `vortex_matching_input_lag{symbol}` | matching | commands logged but not applied. Near 0; a rising value means the engine is slower than the gateway |
| `vortex_matching_commands_processed_total{symbol}` | matching | commands applied since start, replay included |
| `vortex_matching_failures_total` | matching | 1 just before the process exits on a failed loop |
| `vortex_settlement_events_applied_total` | settlement | events applied to the ledger |
| `vortex_settlement_consumer_lag` | settlement | records not yet committed by the ledger consumer. Rises under load, must return to 0. Growing while `events_applied` is flat: see 6.1 |
| `vortex_settlement_tx_retries_total` | settlement | ledger transactions retried after a serialization failure |
| `vortex_settlement_failures_total` | settlement | 1 just before the process exits |
| `vortex_ledger_drift_accounts` | settlement | balances that are not the sum of their ledger entries. **Must be 0.** Any other value is a ledger bug or a manual edit |
| `vortex_risk_ledger_mismatch_accounts` | settlement | balances that differ between PostgreSQL and Redis and have not moved for 3 passes. **Must be 0.** Details at `/reconciliation` and in the log at ERROR |
| `vortex_reconcile_passes_total`, `vortex_reconcile_errors_total`, `vortex_reconcile_last_pass_timestamp_seconds` | settlement | reconciliation is running. A stale timestamp means the two gauges above are stale too |
| `vortex_risk_sync_events_applied_total`, `vortex_risk_sync_consumer_lag`, `vortex_risk_sync_failures_total` | risk-sync | as for settlement. While this lags, Redis shows holds that are already spent, so accounts can place less than they own, never more |
| `vortex_gateway_http_requests_total{route,status}` | gateway | traffic and errors by route. 503 on `POST /v1/orders` means Kafka or Redis is unreachable |
| `vortex_gateway_pending_intents` | gateway | requests accepted but not finished. Returns to 0 within `VORTEX_INTENT_STALE_SECONDS`; if it stays up see 6.4 |
| `vortex_gateway_intents_resumed_total`, `..._recovered_total`, `..._resume_failures_total`, `vortex_gateway_intent_sweep_errors_total` | gateway | the recovery sweeper at work. Non-zero `resumed` after a gateway crash or a Kafka outage is expected |
| `vortex_gateway_demo_sessions_total`, `vortex_gateway_deposits_published_total` | gateway | funds entering through this gateway |
| `vortex_gateway_order_view_accounts`, `vortex_gateway_order_view_events_total` | gateway | the in-memory order view; resets to 0 on restart by design |
| `vortex_market_data_caught_up`, `..._diffs_applied_total`, `..._connected_clients`, `..._broadcast_messages_total` | market-data | 1 when the books are current; WebSocket fan-out |

Prometheus (`observability/prometheus.yml`) scrapes all five services by compose service name; the Grafana
dashboard `Vortex Exchange Overview` uses exactly these names.

## 5. Load generator

Runs from the same image, drives the gateway over HTTP, then checks the invariants.

```sh
docker compose --profile app --profile load run --rm loadgen            # defaults: 20 accounts, 8 connections, 200 orders/s, 5 s + 30 s
VORTEX_LOAD_RATE=0 VORTEX_LOAD_CONNECTIONS=16 VORTEX_LOAD_DURATION_SECONDS=60 \
  docker compose --profile app --profile load run --rm loadgen           # closed loop: as fast as 16 connections go
```

It prints one JSON object on stdout (logs on stderr) and exits 0 only if every invariant held: every account's
Redis balance equals its PostgreSQL balance after the drain, nothing is left locked once it has cancelled its
resting orders, the accounts together hold exactly what was deposited, and reconciliation lists none of them.

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `VORTEX_LOAD_GATEWAY_URL` | `http://localhost:8080` | gateway base URL |
| `VORTEX_LOAD_MATCHING_METRICS_URL`, `VORTEX_LOAD_SETTLEMENT_URL`, `VORTEX_LOAD_RISK_SYNC_METRICS_URL` | unset | where to read lag (settlement: base URL; the others: `/metrics` URL). Unset = that lag is not observed |
| `VORTEX_LOAD_ACCOUNTS` / `VORTEX_LOAD_CONNECTIONS` | `20` / `8` | accounts and worker connections |
| `VORTEX_LOAD_RATE` | `200` | total requests per second; `0` = closed loop |
| `VORTEX_LOAD_WARMUP_SECONDS` / `VORTEX_LOAD_DURATION_SECONDS` | `5` / `30` | unmeasured warm-up, then the measured window |
| `VORTEX_LOAD_SYMBOL` | first symbol | symbol to trade |
| `VORTEX_LOAD_MID_PRICE`, `VORTEX_LOAD_SPREAD_TICKS`, `VORTEX_LOAD_MAX_QTY` | `10000`, `50`, `5` | order prices are mid +/- 1..spread; quantities 1..max |
| `VORTEX_LOAD_CANCEL_PERCENT` / `VORTEX_LOAD_CROSS_PERCENT` | `15` / `30` | share of cancels and of crossing orders; the rest rest in the book |
| `VORTEX_LOAD_MAX_OPEN_ORDERS` | `40` | per account; the oldest is cancelled first once reached |
| `VORTEX_LOAD_DRAIN_TIMEOUT_SECONDS` | `120` | how long to wait for zero lag |
| `VORTEX_LOAD_ASSERT_CONSERVATION` | `true` | set `false` if anyone else trades the symbol during the run |
| `VORTEX_ADMIN_TOKEN` + `VORTEX_JWT_SECRET` + `VORTEX_LOAD_FUNDS` | unset | use admin deposits and self-signed tokens instead of demo sessions |
| `VORTEX_DB_URL`, `VORTEX_DB_USER`, `VORTEX_DB_PASSWORD` | unset | compare every account with the ledger directly; without them that check is reported as skipped |

Demo sessions are limited per client address (`VORTEX_DEMO_SESSIONS_PER_MINUTE`); with more accounts than that
the generator waits for the window. Use a quiet machine for numbers you intend to publish, and keep the JSON.

## 6. Failure playbook

### 6.1 Settlement is crash-looping on one event
**Looks like:** the settlement container restarts every few seconds; `vortex_settlement_consumer_lag` grows;
`vortex_settlement_events_applied_total` restarts from 0 each time.

**Why it loops:** an event that cannot be applied is never skipped. The consumer stops without committing, the
process exits 1, the supervisor restarts it, and the same event is delivered again.

**Find the event.** One ERROR line names it:

```
Settlement consumer stopped at ORDER_HOLD sym-1-hold-48213 (settlement.events-0 offset 91244).
The offset was not committed and the event will be delivered again on restart; it is never skipped.
```

`docker compose logs settlement | grep 'stopped at'` gives the event type, its id, the topic-partition and the
offset. The stack trace under it gives the cause. Read the record itself with
`kafka-console-consumer.sh --topic settlement.events --partition 0 --offset 91244 --max-messages 1`.

**Then:**
- *The cause is the environment* (database down, disk full, a constraint from a half-applied migration): fix
  it. The next restart applies the event. Nothing else to do.
- *The cause is the event* (a hold the account cannot cover, an unknown symbol id): something upstream is
  wrong. Check that every service has the same `VORTEX_SYMBOLS`, that `settlement.events` has one partition,
  and that the deposit which should have funded the account is in `funds.commands`.

**Never skip it** by moving the consumer group's offset past the event. Every later event for that account
builds on it: the hold's trades would spend funds the ledger never locked, the release would release nothing,
and the ledger would disagree with the engine and with Redis from then on, with nothing left to show where it
started. If the event is truly wrong, the repair is a compensating entry decided by a person, recorded in the
ledger, and only then a deliberate offset change, written down. There is no tool for this and there should not
be a casual one.

### 6.2 The engine refuses to start: the log is truncated
**Looks like:** matching exits 1 at start with
`Cannot rebuild the order book for orders.inbound-N: replay must start at offset A but the log now begins at
offset B; offsets A..B-1 (K records) were deleted` (`LogTruncatedException`, ADR 0012), or
`Refusing to start: ... the broker may delete its records` (the retention check).

**Why:** the book is the snapshot plus every command after it. If those commands are gone, any book the engine
built would be missing orders that the ledger still holds funds for.

**Do:**
1. Stop the retention that deleted them: run the `topics` job again (it sets `retention.ms=-1`,
   `retention.bytes=-1`, `cleanup.policy=delete`) and find out who changed the topic.
2. If a snapshot at offset `B-1` or later exists (a backup of the snapshot volume), restore it and start.
3. If the log can be restored from a replica or a backup, restore it and start.
4. If neither exists, the resting orders in the gap are unrecoverable. Decide it as an incident: every hold in
   `order_holds` whose order is not in the newest snapshot has to be released by a compensating ledger entry
   and its Redis hold removed, then the engine started from an empty snapshot at the log's current beginning.
   There is no tool for this.

`VORTEX_ALLOW_FINITE_RETENTION=true` only silences the start-up check; it does not bring records back.

A related refusal, `Snapshot ... is ahead of the log` (`SnapshotAheadOfLogException`), means the topic was lost
and recreated, or the service points at the wrong cluster. Do not delete the snapshot to "fix" it: see 6.6.

### 6.3 Redis is lost
**What was in it:** available and locked balances (`bal:*`), one hold per open order (`hold:*`), order-id
tombstones, applied-trade and credited-deposit markers, idempotency keys with their intents, rate-limit
windows, and two counters: the order-id sequence (`vortex:order-seq`) and the demo account sequence.

**What that means:** the gateway accepts nothing useful (every account reads as empty), and when it does, the
order-id sequence starts again at 1 (see 6.5). Open orders are still in the book and still locked in the
ledger, but Redis has no hold for them.

**How to think about rebuilding.** The ledger is the authority for money:
- `accounts(available, locked)` is exactly what `bal:<account>:<asset>` must be once the two consumers have
  caught up.
- `order_holds(order_id, account_id, asset, remaining)` is what each `hold:<orderId>` must be.

So a rebuild is: stop the gateway; let settlement drain (`vortex_settlement_consumer_lag` = 0); write `bal:*`
from `accounts` and `hold:*` from `order_holds`; set `vortex:order-seq` above every order id ever issued
(`VORTEX_ORDER_ID_FLOOR`, 6.5); reset the risk-sync group's offset to the end of `settlement.events` (its
events are already reflected in the ledger you copied from); start the gateway.

**Be clear about what this does not restore:** idempotency keys (a client retrying an old request with its old
key will create a second order), the applied-trade markers (do not replay `settlement.events` into Redis after
copying balances, or trades apply twice), and requests that were mid-flight.

**There is no tool for this yet.** The steps above are a procedure to script and rehearse, not something that
has been run. Until it exists, protect Redis like a database: AOF with `appendfsync everysec` or stronger, a
replica, backups.

### 6.4 Intents stuck pending
**Looks like:** `vortex_gateway_pending_intents` stays above 0; `vortex_gateway_intent_resume_failures_total`
or `vortex_gateway_intent_sweep_errors_total` rises.

An intent is a request that was accepted into the idempotency store but not finished: funds may be reserved,
the order may or may not be in the log. The sweeper resumes every intent older than
`VORTEX_INTENT_STALE_SECONDS` through the same path a client retry takes, so it normally clears them by
itself. It cannot while the thing it needs is down:

- `resume_failures` rising: Kafka (`ORDER_LOG_UNAVAILABLE`) or Redis (`RISK_STORE_UNAVAILABLE`) is unreachable
  from the gateway. `vortex_gateway_http_requests_total{status="503"}` rises with it. Fix the dependency; the
  intents finish on the next sweep.
- `sweep_errors` rising: the gateway cannot read Redis at all.
- Neither rising and the gauge still up: a gateway was stopped and no other is running the sweeper. Start one.

Do not delete intents from Redis (`idem:pending`) by hand: an intent that reserved funds and is deleted leaves
a hold that nothing will ever release. They expire by themselves after 24 hours, which is also the longest
funds can stay reserved for a request that can never finish.

### 6.5 The order-id sequence must never go backwards
Order ids come from `INCR vortex:order-seq` in Redis. Holds, hold tombstones, ledger event ids
(`sym-<id>-hold-<orderId>`, `...-release-<orderId>`) and the engine's replay window are all keyed by order id.
If the counter is reset (Redis lost, flushed, restored from an old backup) new orders get ids that were used
before, and:

- the ledger treats their hold and release events as already processed and skips them;
- the engine rejects them as `DUPLICATE_ORDER_ID` or `STALE_ORDER_ID`, so the orders die, or worse are matched
  with no hold recorded in the ledger.

**Before starting a gateway on a Redis that might be behind,** find the highest id ever issued and set the
floor above it:

```sql
SELECT GREATEST((SELECT COALESCE(MAX(order_id), 0) FROM order_holds),
                (SELECT COALESCE(MAX(GREATEST(buy_order_id, sell_order_id)), 0) FROM trades));
```

`order_holds` only keeps open orders, so also check the end of `orders.inbound` if in doubt, and add a generous
margin; ids only need to be unique and increasing, not dense. Then start the gateway with
`VORTEX_ORDER_ID_FLOOR=<that number>`. It raises the sequence if it is lower and never lowers it, so it is safe
to leave set.

### 6.6 The Kafka log is lost but PostgreSQL survives
The compose broker keeps its log inside the container: recreating the container deletes it. PostgreSQL and
Redis have volumes and keep everything.

- If the engine's snapshot volume survived, the engine refuses to start (`SnapshotAheadOfLogException`). Good.
- If the snapshot is gone too, the engine starts from an empty log and numbers its trades from 1 again
  (`(symbolId << 40) | n`). The ledger and Redis have already processed `sym-<id>-trade-<n>` and **skip the
  new trades as duplicates**: orders show FILLED, balances do not move, holds are never released. Nothing
  fails loudly. Reconciliation will not see it either, because both stores skip the same events.

So after losing a symbol's log: do not restart that symbol on the same `symbolId` against the same ledger.
Either restore the log, or retire the symbol id and configure a new one in `VORTEX_SYMBOLS` (every service),
after releasing the old symbol's open holds as in 6.2 step 4. For a throwaway local stack, `docker compose
--profile app down -v` removes all three stores together, which is consistent.

### 6.7 Quick checks

| Symptom | Look at |
| :--- | :--- |
| `POST /v1/demo/session` answers 503 `DEMO_FUNDING_TIMEOUT` | settlement is down or lagging: its `/health`, `vortex_settlement_consumer_lag` |
| Orders are `ACCEPTED` and never fill | matching `/ready`, `vortex_matching_input_lag`; every service on the same `VORTEX_SYMBOLS` and `VORTEX_TOPIC_SUFFIX` |
| Balances in the UI lag behind fills | `vortex_risk_sync_consumer_lag` |
| `GET /v1/orders` is empty after a gateway restart | expected: the view is in memory and starts at "now" |
| A service exits at once with `must have exactly 1` | `settlement.events` or `funds.commands` was created with several partitions; it has to be recreated |
| A service exits at once naming a variable | fix that variable |

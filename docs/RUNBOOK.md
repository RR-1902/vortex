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

Compose publishes every port, application and infrastructure (Kafka 9092, PostgreSQL 5432, Redis 6379,
Prometheus 9090, Grafana 3000), on `127.0.0.1` only. Kafka and Redis have no authentication: do not change
that to `0.0.0.0` on a machine that is on a network (ADR 0017, H1).

| Service | Container port | Host | Endpoints |
| :--- | :--- | :--- | :--- |
| web (nginx) | 80 | 8088 | the site; `/api/*` to the gateway; `/api/v1/orderbook/*` and `/ws/market-data` to market data. `/api/metrics`, `/api/ready` and everything under `/api/v1/admin` answer 404: they are never forwarded |
| gateway | 8080 | 8080 | the HTTP API; `/health`, `/ready`, `/metrics` |
| gateway (gRPC) | 9000 | 9000 | `vortex.v1.OrderGatewayService/SubmitOrder` |
| market-data | 8081 | 8081 | `/v1/orderbook/{symbol}?depth=N`, WebSocket `/ws/v1/orderbook`, `/health`, `/ready`, `/metrics` |
| matching | 8082 | 8082 | `/health`, `/ready`, `/metrics` |
| settlement | 8082 | 8083 | `/health`, `/ready`, `/metrics`, `/reconciliation` |
| risk-sync | 8082 | 8084 | `/health`, `/ready`, `/metrics` |

`/health` is 200 while the service's loop is alive and 503 once it has failed (the process is then about to
exit). `/ready` is 200 when the service can do its job. Exactly:

| Service | `/ready` is 200 when |
| :--- | :--- |
| matching | every symbol's engine has restored its snapshot and positioned itself in the log (it is then replaying or live; `vortex_matching_input_lag` says which) |
| settlement | the consumer holds its two partitions, their start offsets passed the truncation check (6.8), a poll has returned since, **and the broker answered within the last 15 s** (records, or an end-offsets request sent every 5 s while polls come back empty); Redis answers `PING` within 2 s; and reconciliation is running (a pass within three periods, or the service started less than three periods ago). 503 while it is joining the group, after a rebalance took the partitions away, while Kafka or Redis cannot be reached, and once it has failed |
| risk-sync | the same for its one partition, and Redis answers `PING` within 2 s |
| gateway | the order view follows `orders.events`, Redis answers `PING`, **and the order log is writable for every configured symbol**: per symbol, the last order written in the last 10 s succeeded, or, if none was written in that time, a metadata request for that symbol's own partition of `orders.inbound` (cached 5 s) was answered. A gateway that answers a symbol's orders with 503 is therefore not ready |
| market-data | the books hold everything that was in the log at start and the diff log is complete. Until then `GET /v1/orderbook/{symbol}` answers `503 BOOK_NOT_READY` (or `BOOK_INCOMPLETE`) with `Retry-After: 1`, and a WebSocket upgrade is refused with 503 |

The compose health checks use `/health`: a container is restarted when its loop has died, not while it is
catching up. Use `/ready` for anything that routes traffic (a load balancer in front of several gateways or
market-data instances).

## 3. Environment reference

Every service fails at start-up, naming the variable, if a value is missing or malformed.

**All services**

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `VORTEX_KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka bootstrap servers (`kafka:29092` inside compose) |
| `VORTEX_SYMBOLS` | `BTC-USD:1:BTC:USD:100:100000000` (compose: `BTC-USD:1:BTC:USD:100:1`) | `symbol:symbolId:base:quote:priceScale:qtyScale`, comma-separated. **Must be identical in every service** (the `topics` job included). See "Units" in ADR 0015 before choosing a `qtyScale` other than 1. Refused at start: an asset that would have two different units across symbols (a base asset's unit is `1/qtyScale`, a quote asset's is `1/(priceScale x qtyScale)`; all symbols share one balance per asset), and two symbols that hash to the same partition of `orders.inbound` (the message names a partition count that separates them) |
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
| `VORTEX_DB_SOCKET_TIMEOUT_SECONDS` | `60` | a read from PostgreSQL that blocks longer fails (hung connection). `0` = no limit |
| `VORTEX_DB_STATEMENT_TIMEOUT_MS` | `30000` | the server cancels a statement that runs longer. Must be below the socket timeout |
| `VORTEX_DB_LOCK_TIMEOUT_MS` | `10000` | the server gives up waiting for a row lock (someone's open transaction). Must not exceed the statement timeout. See 6.9 |
| `VORTEX_REDIS_URL` | `redis://127.0.0.1:6379` | risk store (credited after each deposit commits; read by reconciliation) |
| `VORTEX_REDIS_COMMAND_TIMEOUT_MS` / `VORTEX_REDIS_CONNECT_TIMEOUT_MS` | `60000` / `10000` | Lettuce's own defaults, stated: nobody waits on these commands, so a Redis restart shorter than a minute is ridden out; a longer one fails the command, the consumer stops uncommitted and the service is restarted |
| `VORTEX_RECONCILE_SECONDS` | `30` | reconciliation period |
| `VORTEX_RECONCILE_LOOKBACK_SECONDS` | `900` | accounts changed within this window are compared with Redis |
| `VORTEX_RECONCILE_MAX_ACCOUNTS` | `5000` | upper bound on accounts compared per pass (also for the per-pass drift check) |
| `VORTEX_RECONCILE_FULL_SCAN_SECONDS` | `3600` | period of the full ledger drift scan (every account against all its ledger entries), on its own thread. Each pass checks only the accounts changed within the lookback |
| `VORTEX_RECONCILE_FULL_SCAN_TIMEOUT_SECONDS` | `1800` | statement timeout of the full scan (its own; the 30 s of the consumer's statements does not apply to it) |

**risk-sync** (`RiskSyncServiceMain`): `VORTEX_REDIS_URL`, `VORTEX_REDIS_COMMAND_TIMEOUT_MS` /
`VORTEX_REDIS_CONNECT_TIMEOUT_MS` (`60000` / `10000`, as for settlement).

**gateway** (`GatewayServiceMain`)

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `VORTEX_JWT_SECRET` | required, >= 32 bytes | HS256 secret for bearer tokens. Refused: the `.env.example` placeholder or anything containing `change-me`, and a value with fewer than 8 distinct characters. Generate it: `openssl rand -base64 48` |
| `VORTEX_REDIS_URL` | `redis://127.0.0.1:6379` | rate limits, idempotency keys and intents, order-id sequence, balances and holds |
| `VORTEX_REDIS_COMMAND_TIMEOUT_MS` | `2000` | the longest one Redis command may take. While the connection is down a command is refused at once instead of waiting (ADR 0018). A command that times out may still have run in Redis; the request is answered 503 and the resume path finishes it exactly once |
| `VORTEX_REDIS_CONNECT_TIMEOUT_MS` | `2000` | TCP connect plus handshake, also for each reconnect |
| `VORTEX_GATEWAY_HOST` / `VORTEX_GATEWAY_PORT` | `0.0.0.0` / `8080` | HTTP listener |
| `VORTEX_GRPC_PORT` | `9000` | gRPC listener; `0` = off |
| `VORTEX_DEMO_MODE` | `false` (compose: `true`) | enables `POST /v1/demo/session`. Never where balances mean anything |
| `VORTEX_DEMO_FUNDS` | none (compose: `USD:100000000,BTC:1000`) | `ASSET:amount,...` credited to each demo account; required with demo mode |
| `VORTEX_DEMO_TOKEN_TTL_SECONDS` | `3600` | life of a demo token |
| `VORTEX_DEMO_FUNDING_TIMEOUT_MS` | `5000` | how long a demo session waits for its deposit to reach Redis before answering 503 |
| `VORTEX_DEMO_SESSIONS_PER_MINUTE` | `30` (compose: `60`) | per client address; also limits admin-token attempts |
| `VORTEX_ADMIN_TOKEN` | unset | enables `POST /v1/admin/deposits` (header `X-Admin-Token`); >= 16 characters, not a placeholder. Not reachable through the web container (nginx answers 404 for `/api/v1/admin`): call the gateway directly |
| `VORTEX_ALLOW_DEMO_WITH_ADMIN` | `false` | the gateway refuses to start with demo mode **and** an admin token unless this is `true` |
| `VORTEX_MAX_DEPOSIT_AMOUNT` | `1000000000000000` (10^15) | the largest amount one deposit may carry; larger is `400 AMOUNT_TOO_LARGE` |
| `VORTEX_TRUSTED_PROXIES` | empty | CIDR blocks (or single addresses) of the reverse proxies whose `X-Real-IP` header names the client, e.g. `172.28.0.10/32`. From any other peer the header is ignored. Per-address limits count an IPv6 client by its /64. Replaces `VORTEX_TRUST_FORWARDED_FOR`, which the gateway now refuses when `true` |
| `VORTEX_RATE_LIMIT_PER_SECOND` | `200` | order requests per account per second |
| `VORTEX_READ_RATE_LIMIT_PER_SECOND` | `50` | balance / order-list reads per account per second |
| `VORTEX_ORDER_ACK_TIMEOUT_MS` | `5000` | the longest an order (or a deposit) waits for Kafka, from the moment it is sent, before 503: the wait for metadata inside `send()` (`max.block.ms`) is part of it (at least 1 s). Checked at start together with the next one and `VORTEX_INTENT_STALE_SECONDS` (6.10) |
| `VORTEX_MAX_ORDER_RATE` | `8000` | order ids per second the deployment is sized for. The engine's replay window (2^20 ids) spans `2^20 / max(this, 8000)` seconds; the gateway refuses to start unless `VORTEX_INTENT_STALE_SECONDS` + 1 s + the ack timeout is shorter |
| `VORTEX_IDEMPOTENCY_TTL_SECONDS` | `86400` | how long a finished request's response is replayed for its key |
| `VORTEX_INTENT_STALE_SECONDS` | `30` | age at which the sweeper resumes an unfinished request |
| `VORTEX_ORDER_VIEW_PER_ACCOUNT` / `VORTEX_ORDER_VIEW_MAX_ACCOUNTS` | `100` / `2000` | bounds of the in-memory "recent orders" view. Worst case their product times about 200 bytes: 40 MB at the defaults |
| `VORTEX_ORDER_ID_FLOOR` | `0` | at start, raise the order-id sequence to at least this (never lowers it). Rarely needed now: see 6.5 |

**market-data** (`MarketDataServiceMain`): `VORTEX_MD_HOST` (`0.0.0.0`), `VORTEX_MD_PORT` (`8081`),
`VORTEX_MD_WORKERS`, `VORTEX_MD_MAX_CONNECTIONS` (`10000`; more are closed on accept),
`VORTEX_MD_HANDSHAKE_TIMEOUT_SECONDS` (`10`; a connection that sends no complete request in that time is
closed), `VORTEX_MD_IDLE_TIMEOUT_SECONDS` (`60`; a silent subscriber is pinged after this and closed after
twice this without an answer).

**HTTP servers of the other services** (JDK `HttpServer`): a request must arrive within 30 s, a response must
finish within 120 s, an idle kept-alive connection is closed after 30 s and at most 4,096 connections are
open per server. These are JVM system properties set at start-up; override them in `JAVA_OPTS`
(`-Dsun.net.httpserver.maxReqTime=...`, `-Dsun.net.httpserver.maxRspTime=...`,
`-Djdk.httpserver.maxConnections=...`). There is no per-address connection limit.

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
| `vortex_settlement_batches_total` | settlement | database transactions that settled several events together (ADR 0021) |
| `vortex_settlement_batches_one_by_one_total` | settlement | batches rolled back and applied one event at a time: redelivered events, or one the ledger refuses. A few after a restart are normal. A steady rise means a replayed stream, and settlement at its slower speed |
| `vortex_settlement_failures_total` | settlement | 1 just before the process exits |
| `vortex_ledger_drift_accounts` | settlement | balances that are not the sum of their ledger entries (recently changed accounts every pass; all accounts by the full scan). **Must be 0.** Any other value is a ledger bug or a manual edit |
| `vortex_ledger_full_scan_last_success_timestamp_seconds`, `vortex_ledger_full_scan_errors_total` | settlement | the full drift scan. **Alert when the timestamp is older than two scan periods**: drift in accounts nobody touches is then not being looked at |
| `vortex_risk_ledger_mismatch_accounts` | settlement | balances that differ between PostgreSQL and Redis and have not moved for 3 passes. **Must be 0.** Details at `/reconciliation` and in the log at ERROR |
| `vortex_reconcile_passes_total`, `vortex_reconcile_errors_total`, `vortex_reconcile_last_pass_timestamp_seconds` | settlement | reconciliation is running. A stale timestamp means the two gauges above are stale too |
| `vortex_risk_sync_events_applied_total`, `vortex_risk_sync_consumer_lag`, `vortex_risk_sync_failures_total` | risk-sync | as for settlement. While this lags, Redis shows holds that are already spent, so accounts can place less than they own, never more. A failure here is often a trade gap: see 6.7 |
| `vortex_risk_sync_trades_already_applied_total` | risk-sync | trades skipped because Redis had them already. Rises after a risk-sync or engine restart (redelivery, replay); a steady rise otherwise means something republishes old trades |
| `vortex_risk_sync_trades_below_mark_total` | risk-sync | of those, trades whose id is below the symbol's last applied trade. Expected right after an engine restart (its replay); rising while the engine did not restart means trade ids are being issued again: 6.12 |
| `vortex_gateway_http_requests_total{route,status}` | gateway | traffic and errors by route. 503 on `POST /v1/orders` means Kafka or Redis is unreachable |
| `vortex_gateway_pending_intents` | gateway | requests accepted but not finished. Returns to 0 within `VORTEX_INTENT_STALE_SECONDS`; if it stays up see 6.4 |
| `vortex_gateway_order_id_rate_per_second`, `vortex_gateway_order_id_max_rate_per_second` | gateway | order ids consumed per second of Redis time over the last ~10 s, all gateways together, and `VORTEX_MAX_ORDER_RATE`. 8000 is the clock's own rate. **Alert when the first exceeds the second**: see 6.10 |
| `vortex_gateway_order_id_lead`, `vortex_gateway_replay_window_remaining_seconds`, `vortex_gateway_latest_publish_seconds` | gateway | how far the id sequence is ahead of the clock, how long an id allocated now stays inside the engine's replay window, and how late this gateway may publish. **Alert when `remaining` is not comfortably above `latest_publish`** |
| `vortex_gateway_order_id_warnings_total` | gateway | the gateway logged a WARN about either of the two |
| `vortex_gateway_order_log_ready` | gateway | 1 if the order log took the last recent write (or answers the probe); 0 makes `/ready` 503 |
| `vortex_gateway_intents_resumed_total`, `..._recovered_total`, `..._resume_failures_total`, `vortex_gateway_intent_sweep_errors_total` | gateway | the recovery sweeper at work. Non-zero `resumed` after a gateway crash or a Kafka outage is expected |
| `vortex_gateway_response_store_failures_total` | gateway | final responses the gateway sent to Redis without waiting (ADR 0020) that Redis did not confirm. Each leaves its intent pending; the sweeper finishes it with the same outcome. Rises with Redis outages; rising otherwise, look at the gateway log and Redis |
| `vortex_gateway_demo_sessions_total`, `vortex_gateway_deposits_published_total` | gateway | funds entering through this gateway |
| `vortex_gateway_order_view_accounts`, `vortex_gateway_order_view_events_total` | gateway | the in-memory order view; resets to 0 on restart by design |
| `vortex_market_data_caught_up`, `..._diffs_applied_total`, `..._connected_clients`, `..._broadcast_messages_total` | market-data | 1 when the books are current; WebSocket fan-out |
| `vortex_market_data_open_connections`, `..._connections_rejected_total`, `..._connections_timed_out_total`, `..._subscribers_refused_total` | market-data | open TCP connections; connections closed for exceeding `VORTEX_MD_MAX_CONNECTIONS`; closed for sending no request or not answering a ping; upgrades refused with 503 because the book was not ready |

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

The JSON is printed however the run ends, and always names the accounts it created (`accountIds`). A run that
could not finish says where it stopped (`aborted`) and exits 1; exit 2 means it never got as far as creating an
account. While the gateway fails it does not lose track of orders: a request whose outcome is unknown (no
answer, a 5xx, a 429 on a retry) is sent again with the same Idempotency-Key and body until it is answered 202
or refused; a cancel whose call fails keeps its order on the open list. What is still unknown or uncancelled at
the end (each final step retries until `VORTEX_LOAD_DRAIN_TIMEOUT_SECONDS`) is a violation in the JSON
(`ordersWithUnknownOutcome`, `ordersNotCancelled`).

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
| `VORTEX_LOAD_DRAIN_TIMEOUT_SECONDS` | `120` | how long to wait for zero lag; also how long the final retries of unknown outcomes, the final cancels and the balance reads may each take |
| `VORTEX_LOAD_ASSERT_CONSERVATION` | `true` | set `false` if anyone else trades the symbol during the run |
| `VORTEX_ADMIN_TOKEN` + `VORTEX_JWT_SECRET` + `VORTEX_LOAD_FUNDS` | unset | use admin deposits and self-signed tokens instead of demo sessions |
| `VORTEX_DB_URL`, `VORTEX_DB_USER`, `VORTEX_DB_PASSWORD` | unset | compare every account with the ledger directly; without them that check is reported as skipped |

Demo sessions are limited per client address (`VORTEX_DEMO_SESSIONS_PER_MINUTE`); with more accounts than that
the generator waits for the window. Use a quiet machine for numbers you intend to publish, and keep the JSON.

To run every benchmark, not only this one, and keep the raw output (about 10 minutes, on a machine that is doing nothing
else, with the power mode noted):

```sh
sh scripts/bench.sh docs/benchmarks/raw/<date>          # or name the suites: core ladder restore websocket load
```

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
offset. The stack trace under it gives the cause. Read the record itself (it is binary; this shows that it
exists and how large it is) with

```sh
docker exec vortex-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 \
  --topic settlement.events --partition 0 --offset 91244 --max-messages 1
```

**Then:**
- *The cause is the environment* (database down, disk full, a constraint from a half-applied migration): fix
  it. The next restart applies the event. Nothing else to do.
- *The cause is the event* (a hold the account cannot cover, an unknown symbol id): something upstream is
  wrong. Check that every service has the same `VORTEX_SYMBOLS`, that `settlement.events` has one partition,
  and that the deposit which should have funded the account is in `funds.commands`.
- *The cause is `AccountLimitExceededException`* on a `FUNDS_DEPOSIT`: the deposit would take the account's
  available + locked above 2,305,843,009,213,693,951 (`Long.MAX_VALUE / 4`, the most any store holds for one
  account). The gateway refuses deposits above `VORTEX_MAX_DEPOSIT_AMOUNT`, so this record was written to
  `funds.commands` by something else, or the account really has received that much. It is an event that can
  never be applied: decide it as below.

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
**Looks like:** every account reads as empty; orders are refused `INSUFFICIENT_FUNDS`; `GET /v1/balances` shows
zeros; `vortex_risk_ledger_mismatch_accounts` rises; or Redis came back from an old backup and risk-sync stops on a
`TRADE GAP` (6.7, cause 2) with deposits or reservations lost as well. The ledger still has the truth.

**What Redis held, and where each key comes from in a rebuild:**

| Key | Rebuilt from the ledger as | Not rebuilt |
| :--- | :--- | :--- |
| `bal:<account>:<asset>` (`available`, `locked`) | the `accounts` row, exactly | |
| `hold:<orderId>` (`accountId`, `asset`, `amount`, `original`) | each `order_holds` row with `remaining > 0`: `amount` = `remaining`, `original` = `remaining` + what the order's trades spent (`price x quantity` bought, `quantity` sold) | holds the gateway reserved for orders that never reached the log |
| `ordseen:<orderId>` (`R\|account\|asset\|original`) | for every open hold, expiring when the lost one would have (7 days after the hold was placed) | tombstones of finished orders and of refusals (`X\|...`): see below why nothing needs them |
| `risk:last-trade` field `<symbolId>` | the highest trade id of that symbol in `trades` (ids of the engine's form only) | |
| `credited:<eventId>` | every deposit the ledger applied (`processed_events` of type `DEPOSIT`), permanent | |
| `vortex:order-seq` | raised to at least the highest order id in the ledger: hold rows, both order columns of trades, and the order ids in hold and release event ids (never lowered; an id at or above 2^53 is refused as an inconsistency, `order_id.lua` could not continue it exactly) | |
| `vortex:demo-account-seq` | raised to at least the highest account id below 2^53 | |
| `idem:<account>:<key>`, `idem:pending` | | idempotency keys, their responses and their intents |
| `rl:*` | | rate-limit windows |
| `deposit-id:<eventId>` | | what an admin deposit's event id was first used for |

**What that means, precisely:**
- *A hold reserved for an order that never reached the log* is gone and its funds are available again. That is
  correct: the order does not exist (the engine never saw it, the ledger never locked for it). The request that
  reserved it was answered 503 or not at all, and its intent is gone too, so nothing will publish it later.
- *An idempotency key from before the loss means nothing any more.* A client retrying an old request with its old
  key creates a new order with a new id. If the old request's order reached the log it exists, in the book and in
  the ledger, under the id the first answer carried; a client that never saw that answer must look for it
  (`GET /v1/orders` shows orders as their events arrive) before it places the order again.
- *Finished orders' tombstones are not needed.* A tombstone only answers a reserve for an id that was used before.
  After the loss nothing reserves such an id: no intent survived to be resumed, and every new id is above the
  floor written to `vortex:order-seq`.
- *Rate limits restart empty:* a client can use one full window at once.
- *An admin deposit's event id is no longer bound to its deposit.* Reusing one with a different account, asset or
  amount is accepted by the gateway (`202`) and dropped by the ledger as already processed: no money moves, but
  the caller is not told `409 EVENT_ID_REUSED`. Repeating the same deposit is, as always, a no-op.
- *Trades and deposits are not applied twice.* The trade marks and deposit markers come back with the balances, and
  both consumers resume after every event the ledger reflects.

**Do, in this order.** Commands are compose's; with several gateways, stop all of them.

1. **Stop the gateway at once:** `docker compose --profile app stop gateway`. Until it is stopped it can accept orders
   against balances that are wrong (empty, or rebuilt by risk-sync from trades alone). If one of them was accepted
   and the ledger cannot cover its hold, settlement stops on its `ORDER_HOLD` (6.1); decide that event first.
2. **Let everything that is in flight land.** `vortex_matching_input_lag` 0 for every symbol, then
   `vortex_settlement_consumer_lag` and `vortex_risk_sync_consumer_lag` 0. Risk-sync writes into the broken Redis
   meanwhile; that is harmless, step 4 removes it.
3. **Stop the consumers:** `docker compose --profile app stop settlement risk-sync`. A clean stop leaves their consumer
   groups at once (a killed one stays a member for up to 45 s, and the rebuild waits for that).
4. **Empty Redis of everything Vortex keeps there.** In compose that Redis is Vortex's alone:
   `docker exec vortex-redis redis-cli FLUSHALL` (check first that `vortex-redis` is the container you mean). On a
   Redis shared with something else, delete the keys `bal:*`, `hold:*`, `ordseen:*`, `credited:*`, `deposit-id:*`,
   `idem:*`, `rl:*`, `risk:last-trade`, `vortex:*` instead. Whatever survives a partial loss contradicts the
   balances the rebuild writes: a surviving hold claims locked funds the rebuilt balance does not have, a surviving
   intent would be resumed and reserve again.
5. **Dry run:**
   ```sh
   docker compose --profile app --profile tools run --rm risk-rebuild com.vortex.app.service.RiskStoreRebuildMain --dry-run
   ```
   It checks everything and writes nothing. Exit 0: ready (the JSON report says what will be written). Otherwise:

   | Exit | Meaning | Do |
   | :--- | :--- | :--- |
   | 3 | not quiet: a consumer group has members or is behind, or an engine has not processed its whole partition (`notQuiet` lists each) | steps 1 to 3 |
   | 2 | the ledger contradicts itself (`inconsistencies` lists each): an account whose `locked` is not the sum of its open holds, holds without an account row, drift between balances and ledger entries, an amount Redis cannot hold | nothing has been written. The ledger is wrong and a person has to find out why; the rebuild does not pick a side (ADR 0018) |
   | 4 | Redis already holds keys the rebuild would write (`alreadyInRedis`) | step 4 |
   | 5 | Redis holds state the ledger cannot account for (`foreignState`): a `hold:*` with no open order in the ledger, an idempotency key, a pending intent. Refused with or without `--force` | step 4. This is what a Redis restored from an old backup looks like: rebuilt over, its stale holds would later be released and show money the ledger lacks, and its intents would reserve again |
   | 1 | an error (a store unreachable, ...) | the log on stderr |
6. **Rebuild:** the same command without `--dry-run` (or `docker compose --profile app --profile tools run --rm
   risk-rebuild`). Exit 0: done; the report lists what was written and any warnings (for example trade ids the
   ledger does not have: it does not check for gaps). Exit 3 with `"status" : "NOT_QUIET_DURING_REBUILD"`: the
   logs grew or a consumer started while it wrote, so something was still running; stop it and repeat from step 4.
7. **Start the consumers, then the gateway:** `docker compose --profile app start settlement risk-sync`, wait for their
   `/ready`, then `docker compose --profile app start gateway`. Check after three reconciliation passes that
   `vortex_risk_ledger_mismatch_accounts` is 0.
8. **Tell the clients** that idempotency keys from before the loss are void (above).

`--force` makes the rebuild overwrite keys **it writes itself** that exist already (and report each, with whether
its value changed). Use it only to run the rebuild again over its own result, for example after a run that was cut
off in the middle (the writes are batched, not one transaction; running it again is safe and changes nothing that
was already right). It is not a way to skip step 4: state the ledger cannot explain (exit 5) is refused with
`--force` too. The rebuild also writes, beside each symbol's trade mark, the fingerprint of that trade
(`risk:last-trade-hash`), which risk sync uses to tell a redelivery from a trade id issued twice (6.12).

Options (arguments, or the environment of the `risk-rebuild` service): `--dry-run` (`VORTEX_REBUILD_DRY_RUN=true`),
`--force` (`VORTEX_REBUILD_FORCE=true`), `--batch-size N` (`VORTEX_REBUILD_BATCH_SIZE`, default 1000 keys per
pipelined batch), `--order-id-margin N` (`VORTEX_REBUILD_ORDER_ID_MARGIN`, default 0: the sequence continues above
the highest id in the ledger; see 6.5 for when a margin helps). It needs the same `VORTEX_SYMBOLS` and
`VORTEX_TOPIC_SUFFIX` as the services. It reads the whole ledger into memory (balances, open holds, deposit ids).

**Protect Redis anyway.** The rebuild is a recovery, not a replacement for durability: AOF with
`appendfsync always` (the compose default), a replica, backups of the volume. What it cannot bring back is the list
under "Not rebuilt" above.

### 6.4 Intents stuck pending
**Looks like:** `vortex_gateway_pending_intents` stays above 0; `vortex_gateway_intent_resume_failures_total`
or `vortex_gateway_intent_sweep_errors_total` rises.

An intent is a request that was accepted into the idempotency store but not finished: funds may be reserved,
the order may or may not be in the log. (Since ADR 0020 the gateway claims the key, allocates the order id and
reserves the funds in one script, and new intents are `I3|<orderId>|...`; the earlier `I2|` form is still read.
An intent also stays pending when its final response could not be stored, which the gateway no longer waits
for: `vortex_gateway_response_store_failures_total`. The sweeper finishes those with the same outcome.) The sweeper resumes every intent older than
`VORTEX_INTENT_STALE_SECONDS` through the same path a client retry takes, so it normally clears them by
itself. It cannot while the thing it needs is down:

- `resume_failures` rising: Kafka (`ORDER_LOG_UNAVAILABLE`) or Redis (`RISK_STORE_UNAVAILABLE`) is unreachable
  from the gateway. `vortex_gateway_http_requests_total{status="503"}` rises with it. Fix the dependency; the
  intents finish on the next sweep.
- `sweep_errors` rising: the gateway cannot read Redis at all.
- Neither rising and the gauge still up: a gateway was stopped and no other is running the sweeper. Start one.

Do not delete intents from Redis (`idem:pending`) by hand: an intent that reserved funds and is deleted leaves
a hold that nothing will ever release.

**What 24 hours does and does not bound.** An intent expires 24 hours after it was claimed, finished or not.
That is how long the *intent* lives, not how long funds stay reserved:

- An intent that is resumed successfully within those 24 hours ends in an order (its hold then follows the
  order) or in a rejection (no hold). This is every intent on a system whose Kafka and Redis come back.
- An intent that reaches its 24 hours **unfinished** can no longer be resumed by anyone, and if funds were
  reserved for it, **their hold has no expiry**: `hold:<orderId>` stays, the account's `locked` stays, and no
  order exists that could ever release it. Nothing bounds that but a person. It takes every resume attempt
  failing for 24 hours (the sweeper tries each pending intent roughly every `VORTEX_INTENT_STALE_SECONDS`), so
  in practice it means the order log or Redis was unreachable from every gateway for a day.

So alert long before: `vortex_gateway_pending_intents > 0` for more than a few minutes, or
`increase(vortex_gateway_intent_resume_failures_total[10m]) > 0` together with it, is an incident with a
23-hour deadline. There is no metric yet for "a hold older than a day whose order was never logged"; it would
have to compare `hold:*` with `orders.inbound`, and is the right next gauge to add. Until then a missed
deadline shows up afterwards as an account whose Redis `locked` exceeds what the ledger has locked for it
(the ledger never saw an `ORDER_HOLD` for an order that was never logged): a confirmed entry in
`vortex_risk_ledger_mismatch_accounts`, but only once the ledger touches that account again, because
reconciliation compares accounts the ledger changed recently. The repair is to release that hold by hand (`release_balance.lua` on
`hold:<orderId>`), after checking in `orders.inbound` that the order was never logged.

### 6.5 The order-id sequence, and when it can still repeat an id
Order ids come from `order_id.lua` on the key `vortex:order-seq`: `next = max(current + 1, floor)`, where the
floor follows Redis' own clock at 8,000 ids per second (one id every 125 microseconds). While the key exists
this is a counter; if the key is lost, flushed or restored from an old backup, the next id is "now", which is
above everything issued earlier. Ids are 14-digit numbers that jump with the clock; gaps are normal. (Before
ADR 0016 this was `INCR`, which restarted at 1. That is no longer true.)

Holds, hold tombstones, ledger event ids (`sym-<id>-hold-<orderId>`, `...-release-<orderId>`) and the engine's
replay window are all keyed by order id, so an id issued twice is still serious: the ledger treats the second
order's hold and release events as already processed, and the engine rejects it as `DUPLICATE_ORDER_ID` or
`STALE_ORDER_ID`. The floor prevents that **provided**:

- between the last id issued before the loss and the first allocation after it, at least as much time passes
  as the sequence was ahead of the clock (`vortex_gateway_order_id_lead` ids, at 125 microseconds each; 0 when
  ids were issued more slowly than 8,000 a second) plus one step of 125 microseconds. Any real loss (a
  restart, a restore, a failover) takes far longer; and
- the Redis server's clock did not go backwards across the loss (a failover to a replica with a slower clock
  counts).

The cases that are **not** covered, and for which `VORTEX_ORDER_ID_FLOOR` still exists:

- the sequence was far ahead of the clock when the key was lost (a sustained rate above 8,000 ids per second:
  `vortex_gateway_order_id_lead` was large), and the gateway comes back within that lead;
- the new Redis' clock is behind the old one's.

**In those cases, before starting a gateway,** find the highest id ever issued and set the floor above it:

```sql
SELECT GREATEST((SELECT COALESCE(MAX(order_id), 0) FROM order_holds),
                (SELECT COALESCE(MAX(GREATEST(buy_order_id, sell_order_id)), 0) FROM trades));
```

`order_holds` only keeps open orders, so also check the end of `orders.inbound` if in doubt, and add a
margin; ids only need to be unique and increasing, not dense. Then start the gateway with
`VORTEX_ORDER_ID_FLOOR=<that number>`. It raises the sequence if it is lower and never lowers it, so it is safe
to leave set. Raising it far above the clock shortens the replay window in time until the clock has caught up
(6.10): add a margin of thousands, not of billions.

The demo account sequence (`vortex:demo-account-seq`) works the same way at one id per millisecond: demo
account ids are milliseconds since 1970, or one more than the last.

### 6.6 The Kafka log is lost but PostgreSQL survives
The compose broker keeps its log in the `kafka_data` volume; PostgreSQL and Redis have volumes too. Recreating
a container loses nothing. The log is lost only with its volume (`docker compose down -v`,
`docker volume rm`, a dead disk).

- The settlement and risk-sync services refuse to start on a recreated topic: each records the ids of the topics
  it read and compares them at start (`TopicRecreatedException`, 6.13). (The older check, a committed offset
  beyond the end of the log, cannot fire here: Kafka deletes a group's offsets with the topic.)
- If the engine's snapshot volume survived, the engine refuses to start (`SnapshotAheadOfLogException`). Good.
- If the snapshot is gone too, the engine starts from an empty log and would number its trades from 1 again
  (`(symbolId << 40) | n`), ids the ledger and Redis already have. Settlement refuses to start in that situation
  (the ledger has trades of the symbol id, its input partition never held an order: 6.12), and if trades are
  produced anyway, the ledger stops at the first one because its content differs from the trade it applied under
  that id, and risk sync stops when one reaches its mark. (Before ADR 0019 both stores skipped them as
  duplicates, silently, and the orders showed FILLED while no money moved.)

So after losing a symbol's log: do not restart that symbol on the same `symbolId` against the same ledger.
Either restore the log, or retire the symbol id and configure a new one in `VORTEX_SYMBOLS` (every service),
after releasing the old symbol's open holds as in 6.2 step 4. For a throwaway local stack, `docker compose
--profile app down -v` removes all three stores together, which is consistent.

### 6.7 Risk sync stopped on a trade gap
**Looks like:** risk-sync restarts every few seconds; `vortex_risk_sync_failures_total` is 1 before each exit;
one ERROR line:

```
Risk sync consumer stopped at settlement.events-0 offset 88213: TRADE GAP in the risk store for symbol id 1:
the last trade applied is 1099511631875 and the next one delivered is 1099511631877; trades
1099511631876..1099511631876 (1) never arrived. Trade 1099511631877 was NOT applied. ...
```

**Why it stops:** a symbol's trades are numbered consecutively and Redis keeps the last id it applied. A trade
further ahead than "last + 1" means trades in between never reached Redis. If it were applied, the mark would
move past them and they would be skipped as "already applied" when they do arrive: wrong balances, silently,
for ever. So it is refused and the consumer stops at it, without committing it. (Risk sync applies each poll
with one script call, ADR 0020: the records of the poll before the refused one were applied, and their offsets
are committed before it stops; the refused record and everything after it are not.)

**Which of the three causes:**

1. *The trades are not in `settlement.events`.* The engine lost output between two records. A failed send
   cannot cause this any more (the engine aborts its producer at the first failure, ADR 0017 M3), which
   leaves broker-side loss: an unclean leader election, a truncated or recreated topic. Check whether the
   missing trade ids are in the ledger (`SELECT trade_id FROM trades WHERE trade_id BETWEEN ... AND ...`). If
   the ledger has them, it is cause 2 or 3. If it does not, the ledger is missing them too (it does not check
   for gaps) and this is an incident for both stores: restart the matching service, which replays from its
   last snapshot and publishes the trades after it again. They land *after* the gap record in the log, so
   rewind risk-sync as in cause 2 once they are there; if the missing trades are older than the engine's last
   snapshot they are gone from every source but the input log, and the engine has to be restarted without its
   snapshot (it then replays `orders.inbound` from offset 0 and publishes everything again).
2. *Redis is behind the consumer's offset* (it lost acknowledged writes in a crash without `appendfsync
   always`, or was restored from a backup). The trades are in the log, before the committed offset. Stop
   risk-sync and move its group back to an offset before the first missing trade (to the beginning is always
   safe: trades at or below each symbol's mark are skipped, hold releases are idempotent):
   ```sh
   docker exec vortex-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 \
     --group vortex-risk-sync-settlement.events --topic settlement.events --reset-offsets --to-earliest --execute
   ```
   Then start it. A rollback that also lost deposits or reservations is 6.3, not this.
3. *Somebody moved the group's offset forward.* Move it back, as in 2.

**Never** make it pass by editing `risk:last-trade`. If the balances should come from the ledger instead (Redis
lost more than trades), rebuild the whole store as in 6.3: the rebuild writes each symbol's mark from the ledger
together with the balances, so the next trade risk-sync reads is exactly the one after it.

The same ERROR line with `RISK STORE INCONSISTENT` means a hold claims more than its account has locked:
something wrote to Redis outside the scripts, or it was partly restored. With `above the account limit`, a
credit would take one account above `Long.MAX_VALUE / 4`. Both are for a person to look at; neither is retried
into success.

### 6.8 Settlement or risk-sync refuses to start: the topic is truncated
**Looks like:** the service exits at start with `Refusing to start the settlement consumer on
settlement.events-0: it has no committed offset, so it must apply the log from offset 0, but the log now begins
at offset B` (or `it must resume at offset A but the log now begins at offset B`, or `its committed offset A is
beyond the end of the log`).

**Why:** both consumers run with `auto.offset.reset=none`. The alternatives hide data loss: `earliest` starts
at whatever record is left, `latest` at the end; every skipped event is a wrong balance. The rules are the
engine's (6.2): start at the committed offset; with none, start at offset 0, which must still exist.

**Do:** stop the retention that deleted the records (run the `topics` job; find out who changed the topic).
Restore the topic from a replica or a backup if you can. If you cannot, the stores this consumer feeds are
missing the deleted events and have to be rebuilt from a source that includes them, and only then may the
group's offset be set, deliberately and in writing. "Beyond the end of the log" means the topic was lost and
recreated, or the service points at the wrong cluster: see 6.6.

### 6.9 Settlement crash-loops on "lock timeout" or "statement timeout"
**Looks like:** `Settlement consumer stopped at ...` with `ERROR: canceling statement due to lock timeout`
(SQLSTATE 55P03), `... due to statement timeout` (57014) or a socket read timeout; the service restarts and
stops again at the same event.

**Why:** every ledger connection has a lock timeout (10 s), a statement timeout (30 s) and a socket timeout
(60 s). Something holds a row lock on `accounts` or `order_holds` (almost always a person's `psql` session with
an open transaction), or the database is too slow, or the connection is dead. Without the timeouts the consumer
would wait for ever with `/health` still green; with them it fails where you can see it, and recovers by
itself once the cause is gone.

**Do:** find the blocker and end it.

```sql
SELECT pid, usename, state, xact_start, left(query, 80) FROM pg_stat_activity
 WHERE state LIKE 'idle in transaction%' OR wait_event_type = 'Lock' ORDER BY xact_start;
SELECT pg_terminate_backend(<pid>);
```

### 6.10 Orders rejected `STALE_ORDER_ID` after the client was told 202
**Looks like:** an order in `GET /v1/orders` with `"status":"REJECTED","rejectReason":"STALE_ORDER_ID"` for an
id the gateway accepted; the gateway log has `ORDER IDS ARE n AHEAD OF THE CLOCK` or `allocated at n per
second, above the configured maximum`; `vortex_gateway_order_id_warnings_total` rises.

**What happened:** the engine remembers the last 2^20 order ids. Ids advance with the clock at 8,000 a second
even when nobody trades, so those 2^20 ids are **at most** 131 seconds, and fewer when ids are allocated
faster than the clock (at 40,000 a second, 26 seconds). The order's command reached the log later than that
after its id was allocated, behind newer orders: its first publish failed and the retry or the recovery
sweeper published it too late. The engine refused it and that refusal released its hold, so no funds are
stuck. The client, however, was answered 202 by the resume that published it. The order view is where it
learns the truth; that is why the rejection is shown there (unless the view already holds a finished state
for that id: a late second copy of an order that did run is not news about it).

**It is prevented, not just reported:** the gateway does not start unless stale threshold + 1 s + ack timeout
fits the window at `VORTEX_MAX_ORDER_RATE`. It can still happen when

- the real rate is above `VORTEX_MAX_ORDER_RATE` (the first WARN): raise the variable to the real rate; the
  gateway then tells you whether your timeouts still fit, and you shorten them or reduce the load;
- the order log was unreachable for longer than the window: every order that was waiting is published too
  late when it returns. Nothing to configure; this is what a two-minute Kafka outage costs.

A client that sees this rejection places the order again, with a new Idempotency-Key.

### 6.11 Quick checks

| Symptom | Look at |
| :--- | :--- |
| `POST /v1/demo/session` answers 503 `DEMO_FUNDING_TIMEOUT` | settlement is down or lagging: its `/health`, `vortex_settlement_consumer_lag` |
| Orders are `ACCEPTED` and never fill | matching `/ready`, `vortex_matching_input_lag`; every service on the same `VORTEX_SYMBOLS` and `VORTEX_TOPIC_SUFFIX` |
| Balances in the UI lag behind fills | `vortex_risk_sync_consumer_lag` |
| `GET /v1/orders` is empty after a gateway restart | expected: the view is in memory and starts at "now" |
| A service exits at once with `must have exactly 1` | `settlement.events` or `funds.commands` was created with several partitions; it has to be recreated |
| A service exits at once naming a variable | fix that variable |
| A service exits at once with `would be counted in units of 1/...` and `at most 10^12` | the symbol's scales make the amount limits meaningless (an account could hold only a few whole units); use smaller scales |
| `VORTEX_DB_PASSWORD is still a placeholder` | the `.env.example` password is in use; set a real one (and in PostgreSQL) |
| `POST /v1/admin/deposits` answers 400 for an event id | ids are 1..96 of `A-Z a-z 0-9 . _ : -`, not beginning with `sym-`, `deposit:` or `demo-` |
| The gateway exits at once with `VORTEX_TRUST_FORWARDED_FOR=true is no longer supported` | set `VORTEX_TRUSTED_PROXIES` to your proxy's address instead |
| The gateway exits at once with `VORTEX_DEMO_MODE=true and VORTEX_ADMIN_TOKEN are both set` | unset one, or set `VORTEX_ALLOW_DEMO_WITH_ADMIN=true` on a test stack |
| Matching or `topics` exits at once with `these symbols share a partition` | two symbols hash to one partition of `orders.inbound`; the message names a partition count that separates them (new deployments only) |
| A service exits at once with `would be counted in two different units` | `VORTEX_SYMBOLS` gives one asset two units; make the scales agree |
| `GET /v1/orderbook/...` answers 503 `BOOK_NOT_READY` | market data is still replaying the diff log; `vortex_market_data_caught_up` turns 1 when it is done |
| Every demo visitor is rate-limited together | they all arrive from the proxy's address: `VORTEX_TRUSTED_PROXIES` does not include it |
| `POST /v1/admin/deposits` answers 409 `EVENT_ID_REUSED` | that event id was already used for a different account, asset or amount; the first deposit stands |
| A 503 `GATEWAY_STATE_UNAVAILABLE` on an order | Redis did not answer while the request was being registered. It may still be executed (the sweeper finishes registered requests); retrying with the same Idempotency-Key returns the outcome and cannot execute it twice |

### 6.12 A trade id is used twice (`TRADE ID REUSED`)
**Looks like:** settlement stops with `LedgerEventMismatchException: TRADE ID REUSED: event sym-1-trade-... was
applied before as [...] and is now delivered as [...]`, or risk sync with `TradeMismatchException: TRADE ID
REUSED in the risk store`; or settlement refuses to start with `... the ledger has N trades of this symbol id, but
its input log has never held an order`. `vortex_risk_sync_trades_below_mark_total` may be rising.

**Why:** trade ids are `(symbolId << 40) | n`, counted from the engine's input log. An engine that starts over on a
symbol id that has traded before numbers from 1 again: its `orders.inbound` partition and its snapshot were lost
(6.6), or a retired symbol id was configured again in `VORTEX_SYMBOLS`. Every new trade then carries an id the
stores already have. Skipping them as duplicates (what both stores did before ADR 0019) marks orders filled while
no money moves, in both stores alike, so nothing else notices. A redelivery or a replay carries the same trade,
so a different trade under a used id is never one of those.

**Do:** stop the matching service for that symbol; nothing of it may be applied. Then either restore the input log
(and its snapshot), or retire the symbol id for good and give the symbol a new one in `VORTEX_SYMBOLS` (every
service), after releasing the old symbol's open holds as in 6.2 step 4. The orders the engine accepted on the
reused id were never settled: they are an incident to decide with the ledger as the record of what did happen.
Never "fix" it by deleting `risk:last-trade`, its fingerprint, or ledger rows.

The same exception for an `ORDER_HOLD` (an order id used twice) or a deposit (`DEPOSIT EVENT ID REUSED`: the same
deposit event id for another account, asset or amount) is decided the same way: the first event stands; find the
producer that reused the id.

### 6.13 A topic was recreated (`TopicRecreatedException`)
**Looks like:** settlement or risk sync refuses to start with `topic ... has id X but this consumer's store was
built from the topic with id Y`.

**Why:** when a topic is deleted, Kafka deletes the consumer groups' committed offsets with it. A recreated topic
therefore looks like a first start, and the consumer would apply offset 0 of a log its store has never seen (and
miss everything the old log held after the store's last event). Each consumer records the id of the topics it
reads (settlement in the `consumer_topics` table, risk sync in Redis under `risk:topic-id:<group>:<topic>`) and
refuses when it changes.

**Do:** find out why the topic was recreated. If the old log can be restored, restore it. If not, the stores this
consumer feeds were built from a log that no longer exists, and 6.6 applies. Only once that is decided, delete the
recorded id (the row, or the Redis key) so that the consumer records the new one. A risk sync whose Redis was
rebuilt (6.3) records the current id by itself on its next start.

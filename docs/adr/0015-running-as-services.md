# ADR 0015: Running as Services — One Image, Fail-Stop Mains, Provisioned Topics

- **Status**: Accepted (extends 0010, 0012, 0013, 0014; amended by 0017, marked *Amended* in place)
- **Date**: 2026-12-21
- **Deciders**: Rohith Rajan V
- **Modules**: `vortex-exchange-app` (new package `com.vortex.app.service`), `docker-compose.yml`, `Dockerfile`,
  `vortex-web/nginx.conf`, `observability/`

## Context

Until now the distributed exchange existed only as threads inside `DistributedExchangeLiveTest`. Every component
was correct against real Kafka, Redis and PostgreSQL, but there was no process to start, no health endpoint, no
topic configuration, no way for funds to enter except a test calling the ledger, and no HTTP API in front of
the Redis-backed pipeline. The observability files scraped ports nothing listened on.

Two things found while making it run, both fixed here:

- **Topics were created by broker auto-creation**, so `orders.inbound` got the broker's default
  `retention.ms` of 7 days. The engine rebuilds its book by replaying that log from the last snapshot; a week
  later Kafka would have deleted the records and the engine would refuse to start (ADR 0012).
- **The image's classpath held two Netty versions** (4.2.17 through Lettuce, 4.2.22 direct). The image built,
  and the market-data service answered its first HTTP request with `NoSuchMethodError`.

## Decisions

### 1. One image, one main class per service
The root `Dockerfile` builds one image; the command is the main class.

| Service | Main class | Ports |
| :--- | :--- | :--- |
| topics (run once) | `c.v.app.service.TopicProvisionerMain` | none |
| matching | `c.v.app.service.MatchingServiceMain` | ops 8082 |
| settlement | `c.v.app.service.SettlementServiceMain` | ops 8082 |
| risk-sync | `c.v.app.service.RiskSyncServiceMain` | ops 8082 |
| gateway | `c.v.app.service.GatewayServiceMain` | HTTP 8080, gRPC 9000 |
| market-data | `c.v.marketdata.MarketDataServiceMain` | HTTP + WebSocket 8081 |

- *One image per service* — **Rejected**: six builds of the same code, six tags that can drift apart, and the
  services must agree byte for byte on the wire codec and the symbol catalog.
- *One process running everything* — **Rejected**: that is the single-node runtime; it cannot restart the
  ledger consumer without stopping the engine.
- **Chosen:** one image. The classpath is the runtime closure of `vortex-exchange-app` only (it depends on every
  module), a Netty BOM pins one Netty version, and the build fails if two versions of any artifact are present.

All configuration comes from environment variables through `Env` / `ServiceConfig`; a bad value stops the
process before it connects to anything, with a message naming the variable. Secrets never appear in a message.

### 2. Fail-stop, and a supervisor that restarts
Every service has one loop. If it stops on an error the process exits non-zero; compose's
`restart: unless-stopped` (or any orchestrator) starts it again and it resumes from what is durable: the
engine from its snapshot, consumers from their committed offsets.

- *Keep the healthy part running* (for example the other symbols' engines) — **Rejected**: a half-alive process
  reports "up" while part of the exchange is dead, and its failed part cannot be restarted alone.
- *Skip the event that failed* — **Rejected** for settlement and risk sync: a skipped ledger event is a wrong
  balance for ever (ADR 0014).
- **Chosen:** exit. The matching service stops every symbol when one fails. A watchdog halts the process if a
  client's `close()` hangs, so "failed" always becomes "exited".

Start-up is the other half. Services start in any order, so each first connection retries with backoff (0.5 s
doubling to 10 s) for two minutes, then gives up and exits. `SIGTERM` stops consuming, flushes, commits and
saves a snapshot (engine) before the process ends.

*Amended (ADR 0017):* this said the process "exits 0". It does not: the work above runs inside the JVM's
shutdown hook, and a JVM that ends because of a signal reports 128 + the signal number, so the exit status
after `SIGTERM` is **143**. That is a clean stop (compose and Kubernetes treat a container they stopped
themselves as stopped, whatever the status); a supervisor that restarts on "non-zero" must exclude 143. The
one job that really exits 0 is `topics`.

Each service serves `GET /health` (the loop is alive), `GET /ready` (connected and caught up) and
`GET /metrics` (Prometheus text) from a small JDK `HttpServer` (`OpsServer`); the gateway and market data serve
them on their main port.

*Amended (ADR 0017):* "connected and caught up" was not what `/ready` checked for settlement, risk sync and
the gateway. What each one means now is listed in the runbook, section 2.

### 3. Topics are provisioned, and the engine checks the one it depends on
`TopicProvisionerMain` runs once before the other services (compose: `service_completed_successfully`). It
creates what is missing and corrects configs that differ; rerunning it changes nothing.

| Topic | Partitions | Retention | Why |
| :--- | :--- | :--- | :--- |
| `orders.inbound` | `VORTEX_TOPIC_PARTITIONS` (3) | for ever | the engine's book is rebuilt from it |
| `settlement.events` | **1** | for ever | the ledger and the risk store are rebuilt from it |
| `funds.commands` | **1** | for ever | deposits: the only record of money entering |
| `orders.dlq` | 3 | for ever | evidence |
| `orderbook.diffs` | 3 | for ever | market data rebuilds every book from offset 0 |
| `trades.executed`, `orders.events` | 3 | 7 days | notifications; nothing is rebuilt from them |

"For ever" is `retention.ms=-1`, `retention.bytes=-1`, `cleanup.policy=delete`. All topics get
`min.insync.replicas = min(2, replication factor)`.

**`settlement.events` and `funds.commands` have exactly one partition**, whatever `VORTEX_TOPIC_PARTITIONS`
says. The ledger applies them as one ordered stream. With several partitions an `ORDER_HOLD` for one symbol can
be consumed before the trade on another symbol (or the deposit) that put those funds into the account, and
settlement fail-stops on a hold it cannot cover. The engine writes every settlement event to partition 0; the
settlement and risk-sync services refuse to start if the topic has more than one.

The provisioner never changes a partition count: orders reach an engine by `hash(symbol) % partitions`, so a
different count would send a symbol to a partition that does not hold its history.

**The matching service refuses to start** if `orders.inbound` can lose records (finite `retention.ms` or
`retention.bytes`, or compaction). `VORTEX_ALLOW_FINITE_RETENTION=true` overrides it and logs at ERROR.

- *Trust the provisioner* — **Rejected**: topics get changed by hand; the check costs one admin call at start.

### 4. Deposits enter through the log
The gateway never credits a balance. `POST /v1/admin/deposits` (and demo funding) publishes a
`FundsDepositMessage` to `funds.commands`; the settlement service commits it to the PostgreSQL ledger and only
then credits Redis (`creditAvailableOnce`, ADR 0014). The admin endpoint exists only when `VORTEX_ADMIN_TOKEN`
is set, compares the token in constant time over fixed-length digests, and is rate-limited per client address.

### 5. The HTTP API and its error codes
`GatewayHttpApi` puts the contract the web client uses in front of the Redis-backed pipeline. Parsing,
validation and error mapping moved out of `VortexHttpServer` into `OrderHttp`, which both servers use.
Two visible changes to the single-node server follow from sharing it: a risk refusal now answers
`{"error":"INSUFFICIENT_FUNDS",...}` (the reason is the code; it was `RISK_REJECTED` with the reason as the
message), and errors that had an empty message now have one. The gateway also checks the bearer token before
it reads an order's body, so an anonymous caller gets 401, not validation feedback.

### 6. "My recent orders" is a view, not a record
`GET /v1/orders` is answered from `OrderProjection`: a bounded in-memory map (200 orders per account, 10,000
accounts, least recently active dropped first) fed by a Kafka consumer on `orders.events` that assigns every
partition itself and starts at the end.

- *Query the ledger* — **Rejected**: the ledger records holds and trades, not order state.
- *A durable order store* — **Deferred**: the right answer for a product, and a new component.
- **Chosen:** a view that says what it is. After a gateway restart it is empty; an order placed earlier appears
  again only when its next event arrives. Each gateway instance builds its own copy.

Two rules keep it honest. Events about a command that was refused without touching an order
(`ORDER_NOT_FOUND`, `DUPLICATE_ORDER_ID`, `INVALID_ORDER_ID`) are ignored: such an event carries the sender's
account next to somebody else's order id. And an event is applied only if it moves the order forward (higher
input sequence, or the same sequence with at least as much filled), so the events an engine publishes again
after a restart cannot turn FILLED back into ACCEPTED.

### 7. Demo mode
With `VORTEX_DEMO_MODE=true`, `POST /v1/demo/session` allocates an account id from a Redis counter starting at
5,000,000,000, publishes one deposit per asset in `VORTEX_DEMO_FUNDS` (event ids `demo-<account>-<asset>`),
waits up to 5 s for the settlement service to credit Redis, and returns a signed token. It is rate-limited per
client address. Off by default; the compose file turns it on and says so. Without it the endpoint is 404.

### 8. Reconciliation runs inside the settlement service
Every `VORTEX_RECONCILE_SECONDS` (30): (a) the existing in-database query, `available + locked` against the sum
of ledger entries; (b) PostgreSQL against Redis for accounts changed in the last 15 minutes. The two stores are
written by different consumers, so they differ for moments under load. An account is reported only when the
**same four numbers** are seen on **three consecutive passes**; an account under watch is followed even after
it leaves the 15-minute window. Findings are exported as `vortex_ledger_drift_accounts` and
`vortex_risk_ledger_mismatch_accounts`, logged at ERROR with their numbers, listed at `GET /reconciliation` on
the ops port, and never corrected automatically.

### 9. Units (a constraint that was found, not chosen)
The engine holds and settles `price x quantity` without rescaling. Quote balances are therefore in units of
`1 / (priceScale x qtyScale)`. With `qtyScale = 1` that is the price unit (cents), which is what the web client
formats. With `qtyScale = 100000000` a USD balance is in 10^-10 dollars, the client's display is off by 10^8,
and JavaScript loses integer precision above about 900,000 dollars. The compose file therefore defaults to
`BTC-USD:1:BTC:USD:100:1` (whole-unit quantities) and the gateway logs a warning for any other `qtyScale`.

## Results

Run on the development laptop against the compose Kafka, PostgreSQL and Redis (timings on this loaded machine
are not benchmarks and are not recorded here).

| Check | Result |
| :--- | :--- |
| `scripts/smoke.sh` against the running stack | health of every service; demo sessions; a resting sell and a crossing buy both FILLED; balances moved exactly; a `diff` and a `trade` frame over the nginx WebSocket route; cancel releases the hold; same Idempotency-Key returns the same order id; engine killed, restarted from its snapshot, resting order still cancellable; ledger equals Redis for both accounts |
| `LoadGeneratorMain` (short run) | every account's Redis balance equals its ledger balance after the drain, nothing locked, funds conserved, no reconciliation finding |
| Web client, Live page | demo account, orders, depth, tape, balances, order list and cancel against the real stack |
| Unit tests | config errors name the variable; HTTP validation and error mapping; order view including the no-leak rule; reconciliation debounce; topic plan |

## Risks & open items

This is a demo deployment. It is not production-grade in these ways:

- **No TLS** in any service; the gateway and the ops ports speak plain HTTP. Terminate TLS in front of them.
- **No authentication between services** or on Kafka, Redis and the ops ports. Anything on the network can
  publish a deposit to `funds.commands`.
  *Amended (ADR 0017, H1):* when this was written the compose file published the application ports on
  loopback and the infrastructure ports (Kafka 9092, PostgreSQL 5432, Redis 6379, Prometheus 9090, Grafana
  3000) on **all** interfaces, so "anything on the network" included the machine's whole LAN. Every published
  port is now bound to `127.0.0.1`; inside the compose network nothing changed, and the sentence above still
  describes it: any container on that network can reach Kafka and Redis without credentials.
- *Amended (ADR 0017, M1):* Redis runs with `appendonly yes` and `appendfsync always` in compose (it was the
  image default, `everysec`). ADR 0017 records why and what that does and does not protect against.
- **One broker, replication factor 1, one Redis, one PostgreSQL** in compose. Losing the broker's disk loses the
  system of record. `min.insync.replicas` only means something from replication factor 3.
- **Secrets come from environment variables** (`.env`), visible to anyone who can inspect the container.
- **Losing the Kafka log while PostgreSQL survives is silent.** Trade ids are `(symbolId << 40) | n` and restart
  at 1 on an empty log; the ledger and the risk store treat a trade id they have seen as a duplicate and skip
  it. A surviving engine snapshot catches this (`SnapshotAheadOfLogException`); if the snapshot is lost too,
  nothing does. See the runbook.
- **`orderbook.diffs` grows without bound.** Market data replays it from offset 0 on every start. The fix is a
  compacted topic keyed by `(symbol, side, price)`, so only the last state of each level is kept.
- **The order view is not durable** (decision 6), and there is no order-history API.
- **Redis is not rebuildable by a tool.** Balances can be recomputed from the ledger, but holds, idempotency
  keys and the order-id sequence cannot; see the runbook.
- **The reconciliation query scans `accounts` and `ledger_entries`** every pass; it needs an incremental form
  before the ledger is large.
- *Amended (ADR 0017):* this item said "Kafka client logs are discarded: no SLF4J binding is on the
  classpath". That stopped being true when `slf4j-jdk14` was added to `vortex-exchange-app`: the Kafka,
  Lettuce and Hikari clients now log through `java.util.logging`, to stderr, next to the services' own
  `System.Logger` lines, at JUL's default level (INFO and above). What remains open is that nothing
  configures those levels or formats per service.
- **`docker kill` is not a crash test of the restart policy**: Docker treats it as a manual stop. The smoke
  test starts the container again itself.
- **Fractional quantities** need the engine to rescale `price x quantity`, or clients to format quote balances
  with `priceScale x qtyScale` (decision 9).

# ADR 0017: Fixes From the Second Independent Review

- **Status**: Accepted (amends 0015 and 0016; the amended passages there are marked *Amended* in place)
- **Date**: 2026-12-21
- **Deciders**: Rohith Rajan V
- **Modules**: every Java module, the Lua scripts, `scripts/smoke.sh`, `vortex-web/nginx.conf`,
  `vortex-web/src/live/{api,amounts,book}.ts`, `docker-compose.yml`, `docs/RUNBOOK.md`

## Context

A second independent review, after ADR 0016, read the system as a deployment rather than as a set of
components. It found one high-severity exposure in the compose file, nine medium findings and a list of low
ones. Two of the medium findings were in text ADR 0016 itself had written: a bound stated the wrong way round,
and a guarantee ("never re-issues an id") that is false at clock granularity, which CI then demonstrated on a
faster machine. As in ADR 0016, every code fix started from a test that failed for the reason given.

| # | Severity | Finding |
| :--- | :--- | :--- |
| H1 | High | Kafka, PostgreSQL, Redis, Prometheus and Grafana were published on all interfaces. Kafka and Redis have no authentication: anyone on the LAN could write a deposit or a balance. |
| M1 | Medium | Redis (`appendfsync everysec`) can lose up to a second of acknowledged writes in a host crash, while the Kafka offsets of the consumers that made those writes are already committed. |
| M2 | Medium | The replay-window bound was stated and checked the wrong way round ("at least 131 s"); order ids were burned by requests that could never be published; a resumed order rejected `STALE_ORDER_ID` was invisible. |
| M3 | Medium | After one failed send the engine's producer could still deliver later batches, leaving trade `t99, t101` in the log; the risk store's high-water mark then skipped the replayed `t100` for ever. |
| M4 | Medium | Multi-symbol configurations: one asset could get two different units; two symbols on one partition flood the DLQ with each other's orders. |
| M5 | Medium | Market data served a book that was still being replayed as if it were live. |
| M6 | Medium | A REST snapshot taken between two diffs of one command carried that command's sequence with half of it applied; the client then skipped the other half. No connection cap or timeout on the WebSocket port. |
| M7 | Medium | `/ready` did not mean ready; a hung connection or a held row lock stalled the ledger consumer for ever with `/health` green. |
| M8 | Medium | Nothing bounded amounts: a deposit or a balance could reach the edge of a signed 64-bit integer, where Redis fails with an opaque error and Java reads overflow. |
| M9 | Medium | Rate limits keyed IPv6 clients by address and believed `X-Real-IP` from anyone; the order view's worst case was 400 MB of a 540 MB heap. |
| L1–L17 | Low | Listed with their fixes in section 9. |

## Decisions

### 1. H1: infrastructure ports on loopback only (compose; no code)
Every `ports:` entry is now `127.0.0.1:...`. Inside the compose network nothing changed: any container there
still reaches Kafka and Redis without credentials (ADR 0015's open item stands).

- *Add Redis `requirepass` and Kafka SASL* — **Deferred**, not rejected: it is the right fix for a deployment,
  and it touches every client and every test. Loopback binding removes the exposure that needed no attacker
  skill at all.

### 2. M1: Redis fsyncs every write, and a rollback is now detected instead of absorbed
The risk-sync consumer applies a trade to Redis and commits its Kafka offset. With `everysec`, a host crash
can lose the write while the offset survives: Redis is then missing a trade it will never be given again.

- **Chosen (compose):** `--appendonly yes --appendfsync always`. A script's effects are on disk before its
  reply is sent, so "applied, then offset committed" holds across a crash of the process or the host.
- **And in code (section 4):** the per-symbol trade mark is now checked for gaps. A Redis that comes back
  *behind* its consumer's offset (weaker fsync, a restore from backup) is found by the next trade: its id is
  more than one above the mark, and risk-sync stops instead of carrying on with wrong balances.

What `appendfsync always` protects against: a crash of the Redis process or of the host. What it does not: the
volume being lost, an older copy being restored, `FLUSHALL`, or a disk that lies about fsync. **A lost Redis is
still not rebuildable by a tool** (runbook 6.3): balances can be copied from the ledger, holds from
`order_holds`, but idempotency keys and the deposit event-id bindings cannot. The cost is one fsync per script;
not measured on this machine (it is shared and loaded, and no timing from it is a benchmark). *Amended (ADR 0020): measured on a
quiet machine: about 4.6 ms per script, waited for five times in series per order (p50 54–59 ms); the request
path and risk sync now make one waited-for script per request and per poll.*

### 3. M3: the engine aborts its producer at the first failed send
ADR 0012 made a failed send fatal and sticky for the *engine*. It did not stop the *producer*: records sent
after the failed one were already in its buffer, a request for them could be in flight
(`max.in.flight.requests.per.connection` defaults to 5), and `MatchingServiceMain` then closed the publisher
with a 5-second flush. Any of the three could deliver trade 101 after trade 100 was lost.

- *Transactions (`transactional.id`, one transaction per poll batch)* — **Rejected for now**: it is the
  complete answer (a batch is in the log or it is not), and it changes the engine's hot path, its throughput
  and its fencing story. Worth its own ADR.
- **Chosen:** two changes in `KafkaEventPublisher`.
  1. `max.in.flight.requests.per.connection=1`: a partition never has a second batch on the wire while an
     earlier one is unacknowledged.
  2. On the **first** failure, from the callback, `producer.close(Duration.ZERO)`: every batch still buffered
     is failed, not sent (the one form of `close` Kafka allows on its I/O thread). `close()` on a failed
     publisher is the same abort; a healthy one is still closed gracefully. `flush()` on a failed publisher
     throws without waiting.

  Each output partition therefore holds a *prefix* of what the engine sent, and the replay after the restart
  continues it without a hole. The mains needed no change beyond not being able to flush any more:
  `KafkaEventPublisher.close()` decides.

### 4. M3, continued: the risk store refuses a gap, and nothing it says is discarded
Trade ids are `(symbolId << 40) | n` with `n = 1, 2, 3, ...`: consecutive per symbol (checked in
`OrderBook`: the counter is taken once per trade, every trade is published, the snapshot stores it). So the
next trade to apply is exactly `mark + 1`.

- **Chosen:** `apply_trade.lua` returns a distinct status, **2 = gap**, and writes nothing, when a mark exists
  and the trade id is above `mark + 1`. "`mark + 1 == id`" is evaluated as "`mark == id - 1`", a string
  equality on the 19-digit form (Java passes `id - 1`), so the script still does no arithmetic on ids.
  `BalanceHoldStore.applyTrade` returns `TradeResult(status, lastAppliedTradeId)` instead of a boolean;
  `RiskHoldSyncConsumer` turns `GAP` into `TradeGapException` and stops at that record, uncommitted, with one
  ERROR line naming the missing ids. `release_balance.lua`'s "the hold says more is locked than the account
  has" is now status −2 (it shared −1 with "invalid amount" and was dropped by the Java side) and becomes
  `RiskStoreInconsistentException`.

Cases thought through, each a test (`aTradeAheadOfTheNextIdIsAGapAndIsNotApplied`, in memory and against
Redis):

| Case | Outcome |
| :--- | :--- |
| First trade ever for a symbol (no mark) | applied, whatever its `n`. A store that starts mid-stream (upgraded to this version, or rebuilt from the ledger) has nothing to compare with. This is the one place a real gap could pass: the very first trade a store sees. |
| Redelivery after a consumer restart | at or below the mark: `ALREADY_APPLIED`, counted in `vortex_risk_sync_trades_already_applied_total` |
| Engine restart: replay of 98, 99, then new 100, 101 | 98, 99 skipped; 100 is `mark + 1`; 101 follows |
| Log holds 99, 101 | 101 is refused as a gap, repeatedly and without changing anything; after the replay delivers 100, 101 is the next one |
| Two symbols interleaved | separate marks, separate gaps |

**Can a legitimate restart produce a false gap?** No, given section 3. The engine saves a snapshot only after
a successful flush, so the snapshot's last trade id is in the log; after a restart it emits from that id + 1.
The log is then `..., L, [replayed L' + 1 .. L], L + 1, ...` with `L' <= L`: every replayed id is at or below
the consumer's mark or exactly one above it. A corrupt snapshot replays from offset 0 with the same ids from 1.
What *does* produce a gap is real: records missing from the log, Redis behind its consumer's offset, or an
offset moved forward by hand. Runbook 6.7 tells the three apart.

- *Have the ledger check for gaps too* — **Not done**: `trades` is keyed by trade id and deduplicated per
  event, which is correct for any order of arrival; a gap check there would be a new invariant with its own
  failure mode. Recorded as open.

### 5. M2: the replay window as a span of time, stated and enforced the right way round
A minimum rate at which ids advance gives a **maximum** time a fixed number of ids can cover. 2^20 ids are *at
most* 131 s, at the floor's 8,000 ids per second; when ids are allocated faster, the sequence runs ahead of the
clock and the window is consumed sooner: `2^20 / max(rate, 8000)` seconds. ADR 0016 section 5, the Javadoc and
the start-up check all said "at least". Four changes:

**(a) Ids are not burned.** The pipeline now allocates an id only for a request that can become an order:
after authentication, the rate limit and every stateless check (`PreTradeRiskService.staticRejection`: zero or
missing amounts, overflow, the new bounds of section 8), and after looking the Idempotency-Key up
(`IdempotencyStore.lookup`): a retry or replay of an existing key reuses the stored command. It is still
*before* the claim, because the key must be created already holding the complete command, id included, in one
atomic step; an id assigned after the claim would leave, after a crash between the two, a claimed key that no
sweeper could resume. What still takes an id without an order: the loser of two first requests racing on one
key, a claim whose store is unreachable, and `INSUFFICIENT_FUNDS` (decided once per order id by the reserve,
so it needs one). Cost: one more Redis read per new order.

- *Allocate inside the claim script* — **Rejected**: the intent embeds the wire-encoded command with its id;
  the script would have to build it.
  *Amended (ADR 0020): now done, without the script building the command: the intent is
  `I3|<orderId>|<cap>|<fingerprint>|<command with id 0>`, written atomically with the id, and decoding puts the id
  into the command.*

**(b) The timeouts are checked against the window at a configured maximum rate.** `VORTEX_MAX_ORDER_RATE`
(default 8,000). The gateway refuses to start unless `VORTEX_INTENT_STALE_SECONDS` + sweep period (1 s) +
`VORTEX_ORDER_ACK_TIMEOUT_MS` is below `2^20 / max(rate, 8000)` s; the previous check left the ack timeout out.
At run time `order_id.lua` returns the floor with the id, so `RedisOrderIdAllocator` knows exactly how far the
shared sequence is ahead of Redis' clock (`lead`) and at what rate ids are being consumed across all gateways,
measured against Redis time rather than a local clock. Exported as `vortex_gateway_order_id_rate_per_second`,
`..._lead`, `vortex_gateway_replay_window_remaining_seconds` (`(2^20 − lead) / 8000`) and
`vortex_gateway_latest_publish_seconds`; a WARN (at most one a minute) when the rate exceeds the configured
maximum or when the remaining window no longer covers the latest publish.

**(c) A resumed order that the engine rejects as stale is visible.** The client was told 202. The order view
shows the id `REJECTED` with reason `STALE_ORDER_ID` when it holds no finished state for it. It never
overwrites a finished one (section 9, L1).

**(d) The self-healing guarantee, stated precisely** (found by CI: `losingOrRollingBackTheSequenceNeverReissuesAnId`
failed in 2 of 3 runs on a GitHub runner). Inside one floor step the floor does not move. Lose the key while
the sequence sits exactly on the floor and allocate again within the same step, and `max(0 + 1, floor)` is the
id that was just issued. So: **after the key is lost, rolled back or reset, no id is issued a second time
provided that between the last id issued before the loss and the first allocation after it at least as much
time passes as the sequence was ahead of the clock (zero below the floor rate) plus one floor step, and the
Redis clock did not go backwards.** Any real loss (a restart, a restore, a failover) satisfies that by orders
of magnitude; a test that deletes the key and allocates at once does not.

- **Made stronger where it was free:** the floor is now `Redis TIME in microseconds × 8 / 1000`, one id every
  125 µs, instead of eight ids once a millisecond. The same 8,000 ids per second in id space (the window
  arithmetic is unchanged, and an existing sequence simply continues), values still far below 2^53, but the
  hole is one eighth as wide. No persistent state was added.
- *A persistent epoch or a second key* — **Rejected**: state that can itself be lost or rolled back, to guard
  against state being lost or rolled back.
- The test now waits, by Redis' own clock, until the floor has passed the last id before each loss; a unit
  test states the same-step limit as a fact (`aLossAndAReallocationInsideOneFloorStepRepeatTheIdAndOneStepLaterTheyDoNot`).

### 6. M4: two checks for multi-symbol catalogs
**(a) One unit per asset.** All symbols share `bal:<account>:<asset>` and `accounts(account_id, asset)`. A base
asset is counted in `1/qtyScale`, a quote asset in `1/(priceScale × qtyScale)`, because the engine holds and
settles raw products. `SymbolCatalog` (both `parse` and `of`) refuses a catalog in which any asset would get
two different units (base in one symbol and quote in another, or quote in two with different products), naming
the asset, both symbols and both units, and a symbol that trades an asset against itself. The products are
compared as `BigInteger`.

**(b) One partition per symbol.** Each engine reads partition `murmur2(symbol) % partitions` of `orders.inbound`
and dead-letters commands for other symbols. `TopicProvisioner.requireOnePartitionPerSymbol` (called by the
`topics` job before it creates anything, and by `MatchingServiceMain` with the topic's real partition count)
refuses a colliding configuration and names the smallest larger partition count without collisions. That count
only helps a new deployment: a topic with orders in it cannot be repartitioned, and the message says so.

- *Let one engine process serve all symbols of its partition* — **Rejected here**: the right design eventually,
  and a different engine.

### 7. M5, M6: market data never presents a wrong book as the live one
- **Not caught up means 503.** Until the consumer has replayed everything that was in the log at start (and
  whenever the diff log is known to have lost its beginning, or the feed has failed), `GET /v1/orderbook/{symbol}`
  answers `503` with a code (`BOOK_NOT_READY`, `BOOK_INCOMPLETE`, `FEED_FAILED`) and `Retry-After: 1`, and a
  WebSocket upgrade is refused with `503` before it is upgraded.
  - *Accept the socket and hold frames until caught up* — **Rejected**: the client would believe it is
    subscribed and fetch a snapshot that does not exist yet; a refused upgrade is something every WebSocket
    client already retries.
- **Snapshots are whole commands.** `L2OrderBookView` holds the diffs of the newest sequence back and folds them
  in only when the command is known to be complete: a diff with another sequence arrives, or the feeder calls
  `settle()`. The Kafka consumer settles a view that received no diff in a whole poll; the single-node runtime
  settles when it takes a snapshot after its engine has processed the command. A snapshot's `sequence` is the
  last *completed* one.
  - *An end-of-command marker in the diff stream* — **Rejected**: a wire-format change to a topic that is
    replayed from offset 0 for ever.
  - "No diff in one poll" is a judgement, not a proof. So the client rule changed too: `book.ts` applies diffs
    with `seq >= snapshot.sequence` (it was `>`). Diffs are absolute level quantities; re-applying one the
    snapshot already contains changes nothing, and the rest of a command the snapshot lacked is no longer
    skipped. Either change alone fixes the browser; together they also fix a REST-only reader.
- **Limits on the public port** (`MarketDataWebSocketServer.Limits`, `VORTEX_MD_MAX_CONNECTIONS` 10,000,
  `VORTEX_MD_HANDSHAKE_TIMEOUT_SECONDS` 10, `VORTEX_MD_IDLE_TIMEOUT_SECONDS` 60): a connection beyond the cap is
  closed on accept; one that has not sent a complete request within the handshake timeout is closed; a silent
  subscriber is pinged after the idle timeout and closed after a second one without an answer. Counted in
  `vortex_market_data_connections_rejected_total`, `..._timed_out_total`, `..._open_connections`.

### 8. M7, M8: readiness, stalls and amount bounds
- **`/ready`** for settlement and risk sync is "partitions assigned, their start offsets accepted, and a poll
  has returned since" (`ready()` on both consumers). For the gateway it also requires the order log: the last
  write of the last 10 s succeeded, or, without one, a cached metadata probe (`OrderLogReadiness`). The runbook
  lists what each `/ready` means.
- **Ledger connections have three timeouts** (`PostgresDataSources.Timeouts`; `VORTEX_DB_SOCKET_TIMEOUT_SECONDS`
  60, `VORTEX_DB_STATEMENT_TIMEOUT_MS` 30000, `VORTEX_DB_LOCK_TIMEOUT_MS` 10000), set as driver properties so
  they cost no round trip. A row lock held by someone's open `psql` transaction now fails the event with
  `55P03` after ten seconds; the consumer fail-stops, restarts and retries until the lock is gone, visibly.
  - *Retry inside the repository* — **Rejected**: the restart loop already is the retry, and it is the one
    place an operator looks.
- **Amount bounds** (`AmountLimits`): one account holds at most `Long.MAX_VALUE / 4` of one asset, available and
  locked together, so the sum of an account's buckets, and of two accounts, still fits a `long`. Enforced
  where funds enter and where they are credited:
  - gateway: a deposit above `VORTEX_MAX_DEPOSIT_AMOUNT` (default 10^15) is `400 AMOUNT_TOO_LARGE`; an order
    whose price, quantity, notional or market-buy cap exceeds 10^18 is `422 AMOUNT_TOO_LARGE` (a sell's limit
    price × quantity counts: it is what its trades credit);
  - ledger: `deposit` throws `AccountLimitExceededException` and rolls back (the event stays deliverable);
  - Redis: `credit_once.lua` and `apply_trade.lua` decide **before** writing whether a credit would exceed the
    limit, with the technique ADR 0016 chose: Redis adds `available + locked + amount − limit` exactly in a
    scratch field and the script reads only the sign. Status −2 and status 3 become
    `BalanceLimitExceededException`; the opaque `ERR increment or decrement would overflow` is gone.
  - reconciliation reads `NUMERIC` balances as `BigDecimal` (`DriftFinding`, `CrossStoreReconciler.Balances`):
    a damaged balance beyond 64 bits is reported, not a failed pass.
  - *Cap trades in the ledger as well* — **Not done**: a trade moves funds between accounts that passed the
    order bounds; the Redis side refuses first and stops risk sync. Recorded as open.

### 9. M9 and the low findings
| # | Fix |
| :--- | :--- |
| M9 | `VORTEX_TRUSTED_PROXIES` (CIDR list, IP literals only) replaces the boolean: `X-Real-IP` is believed only when the TCP peer is a listed proxy; otherwise the peer's address is used. IPv6 clients are keyed by /64. `VORTEX_TRUST_FORWARDED_FOR=true` is refused with the replacement named. Order view defaults 100 × 2,000 (≈ 40 MB; arithmetic in `OrderProjection`). |
| L1 | A `STALE_ORDER_ID` rejection for an id whose order is already FILLED, CANCELLED or REJECTED in the view is ignored (`DUPLICATE_ORDER_ID` always was). |
| L3 | nginx answers 404 for `/api/v1/admin` and everything under it. |
| L4 | `VORTEX_JWT_SECRET` and `VORTEX_ADMIN_TOKEN` are refused when they are a `.env.example` placeholder or contain `change-me`; a JWT secret needs at least 8 distinct characters. (The review asked for about 16. A hex-encoded random secret has only 16 possible characters, and `openssl rand -hex 32`, which CI uses, would be refused about one time in four; 8 rejects repeated patterns and passes every plausible random secret.) |
| L5 | Demo mode with an admin token is refused unless `VORTEX_ALLOW_DEMO_WITH_ADMIN=true`. The demo warning is one multi-line ERROR banner. |
| L6 | Demo account ids come from the same time-floored script (one id per millisecond). |
| L7 | An admin deposit's `eventId` is bound, in the gateway's Redis, to (account, asset, amount) before it is published; a different deposit under the same id is `409 EVENT_ID_REUSED`. Chosen over asking the ledger: the gateway has no database connection, the ledger lags the log, and `processed_events` records that an id was used, not what for. Its limit: it is as durable as that Redis. |
| L8 | `503 GATEWAY_STATE_UNAVAILABLE` now says the request may still be executed and that the same key makes the retry safe. |
| L10 | JDK `HttpServer`: request 30 s, response 120 s, idle 30 s, 4,096 connections, as system properties set before the first server is created. No per-address limit; accuracy of about a second. |
| L12 | `parseScaled` accepts commas only as thousands separators in `1,234,567[.89]`; `0,5` is refused, not read as 5. |
| L13 | `parseJson` quotes integer literals of 16+ digits with a tokenizer that knows strings; the regex and its fallback to a rounding parse are gone. |
| L14 | `KafkaLag`: one two-second deadline for all broker calls of a read; a scrape never waits for another scrape's read. |
| L15 | The smoke test's WebSocket probe runs in a throwaway container of the application image, not as a second JVM inside the market-data container. |
| L17 | Settlement and risk sync use `auto.offset.reset=none` and `StrictOffsets`: committed offset, or offset 0 on a first start, and a refusal if the log no longer covers it. The provisioner fails at once on a partition mismatch instead of retrying it for two minutes. |

(The review's L2, L9, L11 and L16 were not part of this change.)

## Consequences

- **API**: `409 EVENT_ID_REUSED`, `400`/`422 AMOUNT_TOO_LARGE`, `503 BOOK_NOT_READY` / `BOOK_INCOMPLETE` /
  `FEED_FAILED` with `Retry-After`, a 503 on a WebSocket upgrade while the book is being rebuilt. A request
  refused for its own shape is told so before its key is looked at, and such a refusal is no longer stored
  under the key. A snapshot's `sequence` is the last completed command.
- **Configuration**: new `VORTEX_TRUSTED_PROXIES`, `VORTEX_MAX_ORDER_RATE`, `VORTEX_MAX_DEPOSIT_AMOUNT`,
  `VORTEX_ALLOW_DEMO_WITH_ADMIN`, `VORTEX_DB_*_TIMEOUT_*`, `VORTEX_MD_MAX_CONNECTIONS`,
  `VORTEX_MD_*_TIMEOUT_SECONDS`; `VORTEX_TRUST_FORWARDED_FOR=true` stops the gateway. The `topics` job reads
  `VORTEX_SYMBOLS`.
- **Signatures** other modules compile against: `BalanceHoldStore.applyTrade` returns `TradeResult`;
  `IdempotencyStore.lookup` is new; `GatewayHttpApi.Settings` and its constructor changed;
  `ReconciliationWorker.DriftFinding` and `CrossStoreReconciler.Balances` hold `BigDecimal`;
  `MarketDataWebSocketServer.HttpReply` has headers; `vortex-contracts` depends on `kafka-clients`
  (`StrictOffsets`) and holds `CommonConfig`, which the market-data service now uses like every other service.
- **More ways to stop, all loud.** Risk sync stops on a trade gap, a balance limit and an inconsistent hold;
  settlement stops on a lock or statement timeout and on a truncated topic; the gateway does not start with
  timeouts that cannot work. Each has a runbook section.
- **One more Redis read per new order**; one fsync per Redis write.

## Verification

Environment as in ADR 0016: `eclipse-temurin:25-jdk` on the compose network against the Kafka, PostgreSQL and
Redis containers, on a shared, loaded machine. No timing from these runs is a measurement. New tests avoid
wall-clock assumptions: they wait on conditions (Redis' own clock, a counter, a closed socket) under generous
limits, because the previous round's one flaky test was one that assumed time had passed.

"Before" is what the test reported on the code as it was, or, where the test needs an API that did not exist,
with the fix's deciding lines taken out again.

| Section | Fix | Tests that cover it |
| :--- | :--- | :--- |
| 3 | Engine producer aborts at the first failed send; `max.in.flight=1`; a failed publisher's close is an abort | `KafkaEventPublisherTest`; against a real broker: `scripts/chaos.sh s7c_output_rejected` ([CHAOS.md](../CHAOS.md)) |
| 4 | Risk store refuses a trade-id gap, bounds credits before writing, never discards a script's status | `RedisBalanceHoldStoreLiveTest`, `RedisExactArithmeticLiveTest`, `RiskHoldSyncConsumerTest`, `InMemoryReserveSemanticsTest` |
| 5 | No order id for a refused or replayed request; window bound stated as a maximum; startup check at a configured max rate; floor at microsecond resolution | `RedisOrderIdAllocatorTest`, `RedisPerimeterLiveTest`, `ApiGatewayPipelineTest`, `VortexGrpcServerTest` |
| 6 | One unit per asset across symbols; two symbols on one input partition refused | `SymbolCatalogTest`, `TopicProvisionerTest` |
| 7 | Market data refuses snapshots and subscribers until caught up; snapshots at command granularity; client applies `seq >=` snapshot; connection cap and timeouts | `L2OrderBookViewTest`, `MarketDataHttpRoutesTest`, `MarketDataWebSocketServerTest`, `MarketDataBroadcasterTest`, `vortex-web/src/live/book.test.ts` |
| 8 | `/ready` means assigned-and-polled (settlement, risk sync) and a writable order log (gateway); socket, statement and lock timeouts; deposit and balance limits; exact reconciliation totals; strict offsets | `OrderLogReadinessTest`, `PostgresDataSourcesTest`, `PostgresSettlementLiveTest`, `SettlementEventConsumerTest`, `StrictOffsetsTest`, `DoubleEntryLedgerServiceTest`, `PreTradeRiskServiceTest` |
| 9 | Trusted proxies and IPv6 /64 rate keys; placeholder secrets refused; demo + admin guard; deposit id reuse is 409; projection bounds; late stale reject cannot overwrite a finished order; HTTP server timeouts; bounded lag scrapes; nginx blocks `/api/v1/admin`; exact JSON big integers; no comma guessing | `TrustedProxiesTest`, `ServiceConfigTest`, `GatewayHttpApiTest`, `OrderProjectionTest`, `ServicePlumbingTest`, `KafkaLagTest`, `vortex-web/src/live/api.test.ts`, `amounts.test.ts` |

Totals on the finished code: whole reactor `sh scripts/mvn-docker.sh test` **376 run, 0 failures, 58 skipped**;
with `VORTEX_LIVE=1` **376 run, 0 failures, 0 skipped**; frontend **148 passed**.

What this record does not contain: the per-item "failed before the fix" output. The work was done failing-test
first, and the commit messages describe each defect, but the engineer stopped (a usage limit ended the session)
before writing the failing runs into this table, and they were not re-created afterwards. Treat the "seen
failing" step as claimed, not evidenced, for this round; ADR 0016's table is the evidenced one for the round
before.

## Risks & open items

- **A real failed send against a real broker** has since been exercised by `scripts/chaos.sh
  s7c_output_rejected` (the engine fail-stopped 8 times and recovered exactly), but on the code before this
  ADR's abort change; the abort itself is still tested only on Kafka's `MockProducer`. That `close(Duration.ZERO)`
  fails buffered batches and that `max.in.flight=1` keeps a partition's batches in order is Kafka's documented
  behaviour.
- **Not verified: the stack as deployed.** `scripts/smoke.sh` was changed (the probe container) and not run:
  the application profile was not started for this work, and the compose changes this ADR needs are made
  separately.
- **The first trade a store sees for a symbol is not gap-checked** (section 4).
- **The ledger does not check trade ids for gaps**, and does not cap balances on trades (sections 4 and 8).
- **`settle()` after a quiet poll can expose a command that is still arriving** (section 7); the client rule
  covers it, a REST-only reader can see it for one poll.
- **An intent that expires unfinished leaves its hold behind with no expiry** (ADR 0013; runbook 6.4 now says
  so plainly). There is no metric for such a hold yet.
- **The deposit event-id bindings (`deposit-id:*`) and `credited:*` grow without bound**, and are lost with
  Redis.
- **Redis and Kafka still have no authentication** inside the compose network (section 1).
- **No per-address connection limit** on any HTTP port.
- **A lost Redis is not rebuildable by a tool** (section 2).

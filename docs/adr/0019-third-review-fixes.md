# ADR 0019: Fixes From the Third Independent Review

- **Status**: Accepted (amends 0014, 0016, 0017, 0018 and the runbook)
- **Date**: 2026-12-21
- **Deciders**: Rohith Rajan V
- **Modules**: every Java module, `apply_trade.lua`, `schema.sql`, `Dockerfile`, `scripts/chaos.sh`,
  `docs/RUNBOOK.md`, `docs/CHAOS.md`

## Context

A third independent review, read-only, covered the committed fixes of ADRs 0016 and 0017 and the then unmerged
work of ADR 0018. It found two high findings, four medium and four low, plus small items. As before, each fix
comes with a test written to fail without it; where a test could not be run against the code before the fix
(it needs an API the fix adds), this is said in the verification table.

| # | Severity | Finding |
| :--- | :--- | :--- |
| H1 | High | A trade-id regression was accepted silently by both stores. An engine that numbers a symbol's trades from 1 again (input log and snapshot lost, or a retired symbol id configured again) emits ids the ledger and Redis already have: `apply_trade.lua` skipped them as at or below the mark, `settleTrade` returned `DUPLICATE_IGNORED` without comparing content, and FILLED then released the holds in both. Orders filled, prints shown, no money moved, stores agreeing, reconciliation blind. |
| H2 | High | The rebuild (ADR 0018) exited 0 over surviving `hold:*` keys outside its plan and over `idem:*` keys, and its exit-4 message recommended `--force`. A Redis restored from an old backup plus `--force` kept stale holds that a replayed terminal event or a resumed intent would later release (money in Redis the ledger lacks; settlement then crash-loops), and a backup intent would reserve again. Also `apply_trade.lua` spent a hold without the "locked covers it" check `release_balance.lua` has, so `locked` could go negative silently. |
| M1 | Medium | Deposit event ids shared `processed_events` with engine events: an admin deposit with event id `sym-1-trade-5` was a ledger duplicate (not credited there) while Redis credited it under `credited:`; a future engine id made the ledger skip the real event later. |
| M2 | Medium | `StrictOffsets`' "topic lost and recreated" refusal never fires: Kafka deletes a group's committed offsets with the topic, so after a recreate the consumers start at offset 0 of the new log. |
| M3 | Medium | Lettuce resolves names with Netty's DNS resolver, which keeps Docker's 600 s TTL: a Redis that comes back at another address stays unreachable for minutes (the compose file's fixed addresses hide it). Settlement's `/ready` said nothing about Redis or reconciliation, risk sync's nothing about Redis. |
| M4 | Medium | The drift query scans all of `ledger_entries` every pass and will one day exceed the 30 s statement timeout on every pass, silently. |
| L1 | Low | Gateway readiness: one failed write on any partition made the gateway unready for 10 s, and the probe read partition 0 only. |
| L2 | Low | Consumer `/ready` stayed green while Kafka was unreachable: empty polls counted. |
| L3 | Low | The single-node server's depth snapshot could show half a command. |
| L4 | Low | The risk store's balance cap on trade credits was not mirrored in the ledger, and the raw-unit limits meant ~230 quote units per account at `priceScale = qtyScale = 10^8`. |
| — | Minor | `chaos.sh post_matching` passed on an unreadable offset; s10 judged only its own accounts; the `.env.example` database password was accepted. |

## Decisions

### H1. A redelivered event must be the same event, in both stores; and the cause is refused at start

**Ledger.** On a duplicate event id the repository now reads what was applied and compares, then throws
`LedgerEventMismatchException` (the consumer fail-stops at the event, nothing written) on any difference:
- `TRADE_EXECUTED`: the stored `trades` row by event id: trade id, symbol, both orders, both accounts, price,
  quantity. The engine's outputs are deterministic, so a redelivery or a replay always matches.
- `ORDER_HOLD`: the `order_holds` row of the order: account and asset, and the amount it locked, from a new column
  `order_holds.amount` (rows from before the column have none and are compared on account and asset only).
- deposits: a new `deposits` table (event id, account, asset, amount), see M1.

**Risk store.** `apply_trade.lua` keeps, beside each symbol's mark, the fingerprint of the trade it applied last
(`risk:last-trade-hash`, SHA-256 over orders, accounts, notional and quantity, computed in Java and passed in). A
different trade delivered under exactly the mark's id is status 4, `MISMATCH`: not applied, and risk sync
fail-stops with `TradeMismatchException`. Below the mark one fingerprint cannot tell a replay (which an engine
restart produces every time) from a regression, so those are counted
(`vortex_risk_sync_trades_below_mark_total`) and logged at WARN once a minute with their distance from the mark.

- *A fingerprint per trade* — **Rejected**: one permanent key per trade, the cost ADR 0016 §2 avoided. The ledger
  compares every trade already (its rows exist anyway) and stops at the first one of a regression; the risk store
  catches the regression when it reaches the mark.

The rebuild writes the fingerprint of each symbol's highest trade from the ledger's row, so the check survives a
rebuild.

**At start.** The settlement service refuses to start when a configured symbol id has trades of the engine's form
in the ledger while that symbol's partition of `orders.inbound` has never held a record (begins and ends at offset
0): the engine would number from 1 again (`TradeNumberingCheck`). The engine's snapshot is not consulted: with a
snapshot and an empty log the engine refuses itself (`SnapshotAheadOfLogException`, ADR 0012). The check lives in
settlement because only it reads both the ledger and the topic offsets.

### H2. The rebuild refuses what it cannot explain, and a hold must be covered to be spent

`RiskStoreRebuild` now looks, before anything else is checked, for state the ledger cannot account for, for the
accounts in scope: a `hold:*` key that is not in the plan, an idempotency key (`idem:<account>:*`), a request in a
pending-intent index. Any of it is `FOREIGN_STATE`, exit 5, nothing written, **with or without `--force`**.
`--force` only permits overwriting keys the plan writes itself (running the rebuild again over its own result).
The exit-4 message points at emptying Redis (runbook 6.3, step 4), not at `--force`. s10's pre-loss dry run now
expects 5 or 4.

`apply_trade.lua` checks, before writing anything, that each hold's account has at least what the hold will spend
locked (the same sign test as everywhere, undone at once); otherwise status 5, `INCONSISTENT`,
`RiskStoreInconsistentException`, fail-stop. The in-memory store mirrors it.

### M1. Deposit ids live in their own namespace, and a redelivered deposit is compared

- The ledger records a deposit in `processed_events` as `deposit:<eventId>`; a deposit applied before under its
  bare id (type `DEPOSIT`) is still recognised as applied (one statement: `INSERT ... SELECT ... WHERE NOT
  EXISTS`). `FundsDepositMessage` ids are at most 120 characters so the key fits the column.
- `deposits` records each deposit; a redelivered id is compared with it before Redis is credited again, and a
  difference stops the consumer (the first deposit stands, the second is neither recorded nor credited).
- The gateway accepts an admin deposit id only of `[A-Za-z0-9._:-]{1,96}` not beginning with `sym-`, `deposit:` or
  `demo-` (engine events, ledger keys, demo deposits).
- The rebuild writes `credited:<eventId>` from either form.
- The in-memory twin mirrors all of it. There is no production data to migrate; databases of earlier versions get
  the new table and column the next time settlement starts (`LedgerSchema` applies the schema when a table is
  missing).

### M2. A consumer remembers which topic it read

`TopicIdentity` (contracts) compares each topic's id (`describeTopics` → `topicId()`) with the id recorded in the
consumer's own store, records it on the first start (trust on first use), and refuses to start on a difference.
Settlement records in PostgreSQL (`consumer_topics`, per group and topic), risk sync in Redis
(`risk:topic-id:<group>:<topic>`), each beside the state the record vouches for. A Redis rebuilt from the ledger
records the current id again on risk sync's next start; the quiet check of the rebuild has established by then
that the offsets are right.

### M3. Names resolved by the JVM, and readiness that says what the service needs

- Every Lettuce client shares one `ClientResources` with Netty's `DefaultAddressResolverGroup` (the JVM resolver).
  The services set `networkaddress.cache.ttl` to 5 s (and the negative TTL to 1 s) when `Startup` is loaded; the
  image passes `-Dsun.net.inetaddr.ttl=5` as well, which applies even if something resolved a name earlier.
- Settlement's `/ready`: the consumer is ready (below, L2), Redis answers `PING` within 2 s, and reconciliation is
  running: a pass completed within three periods, or the service started less than three periods ago. Risk sync's:
  the consumer is ready and Redis answers.

### M4. Drift: recent accounts every pass, the whole ledger on a schedule

- **Chosen:** every pass checks the accounts changed within the lookback window (at most
  `VORTEX_RECONCILE_MAX_ACCOUNTS`), each through the `(account_id, asset)` index; a full scan runs on its own thread
  every `VORTEX_RECONCILE_FULL_SCAN_SECONDS` (default 3600) with its own statement timeout
  (`VORTEX_RECONCILE_FULL_SCAN_TIMEOUT_SECONDS`, default 1800, socket timeout above it on that connection only).
  Its findings stand until the next full scan; a failed scan is counted (`vortex_ledger_full_scan_errors_total`) and
  logged at ERROR, and `vortex_ledger_full_scan_last_success_timestamp_seconds` shows its age.
- *Running totals per account, maintained in the same transaction (or by a trigger)* — **Rejected**: one more write
  per ledger row on the one consumer thread that bounds the ledger's throughput (ADR 0014), and a second derived
  state to keep right. The point of the drift check is that it compares two independently written things; a total
  maintained by the same code path that writes the balance would weaken it, and one maintained by a trigger adds a
  hot row per account.
- Limit: a hot account with very many entries still costs that many rows to sum each pass it is touched.

### L1. Gateway readiness per symbol partition
`OrderLogReadiness` keeps the last write's outcome and the probe's answer per symbol, and probes that symbol's own
partition of `orders.inbound`. The gateway is ready when every configured symbol's partition is writable.

### L2. Consumer readiness requires contact with the broker
`KafkaContact` (contracts): while polls return records, or within 15 s of the broker last answering an end-offsets
request, which the consumer sends every 5 s from its own thread when its polls come back empty. Used by settlement
and risk sync.

### L3. Single-node depth snapshot
`depthSnapshot` waits for the last submitted command and folds in only commands up to it
(`L2OrderBookView.settleThrough`).

### L4. Limits that mean the same in both stores, and scales that leave them meaningful
- `settleTrade` refuses a credit that would take an account above `AmountLimits.MAX_ACCOUNT_BALANCE`
  (`AccountLimitExceededException`, nothing written), as `apply_trade.lua` does.
- `SymbolCatalog` refuses an asset whose units per whole (`qtyScale` for a base asset, `priceScale x qtyScale` for a
  quote asset) exceed 10^12: then an account can hold at least 2.3 million whole units and one order can spend at
  least a million. The default `BTC-USD:...:100:100000000` (10^10) passes; `10^8 x 10^8` is refused, naming the
  asset and what the limit would have meant.

### Minor
- `chaos.sh post_matching` fails when either offset could not be read.
- s10 compares, right after the rebuild and before anything starts, every balance in the ledger with Redis (and
  that Redis has no other balance), not only its own accounts'.
- `VORTEX_DB_PASSWORD` is refused when it is the `.env.example` placeholder or contains `change-me`.

## Consequences

- **More ways to stop, all loud**: `LedgerEventMismatchException` (settlement), `TradeMismatchException` and
  `RiskStoreInconsistentException` on a trade (risk sync), `TopicRecreatedException` and the trade-numbering
  refusal at start (both consumers / settlement), exit 5 of the rebuild. Each has a runbook entry.
- **Schema**: `order_holds.amount`, `deposits`, `consumer_topics`; deposit keys in `processed_events` are
  `deposit:<eventId>`. **Redis**: `risk:last-trade-hash`, `risk:topic-id:*`.
- **API**: admin deposit ids are restricted (400 otherwise); `FundsDepositMessage` ids at most 120 characters.
- **Configuration**: `VORTEX_RECONCILE_FULL_SCAN_SECONDS`, `VORTEX_RECONCILE_FULL_SCAN_TIMEOUT_SECONDS`; a catalog
  with very fine scales and the placeholder database password now stop a service at start.
- **Signatures**: `BalanceHoldStore.TradeStatus` gains `MISMATCH` and `INCONSISTENT` (an exhaustive switch over it
  must handle them); `BalanceHoldStore.tradeFingerprint`; `RedisBalanceHoldStore.ping(Duration)`;
  `ReconciliationLoop.Stores` has `recentLedgerDrift()` and `fullLedgerDrift()` instead of `ledgerDrift()`;
  `OrderLogReadiness` takes a per-symbol probe and the symbols; `RiskStoreRebuild.run` has an overload with an
  account scope and its `Report` lists `foreign` state; `RebuildTarget.foreignState`; `LedgerState.SymbolTrades`
  carries the last trade's fingerprint; `RebuildPlan.Counts` counts mark fingerprints; new
  `PostgresSettlementRepository.findRecentAccountDrift` and `findAccountDrift(Duration)`; new contracts classes
  `TopicIdentity`, `KafkaContact`.
- **Cost**: one more round trip for a duplicate event only; an end-offsets request every 5 s from an idle
  consumer; four more `HINCRBY`s per trade inside `apply_trade.lua`.

## Verification

Run on zangetsu at commit `043b959` (suite totals in ADR 0018: **442 run, 0 failures, 71 skipped** without
`VORTEX_LIVE`, **442 run, 0 failures, 0 skipped** with it). Two of the new live tests failed on the first run, for
reasons in the tests, not the code: `PostgresSettlementLiveTest` did not apply the schema (the shared database
predated the `deposits` table), and its new tests used account ids inside another test's range; both fixed.

"Before" is what the test reported against the code before the fixes (commit `f54ec36`), run on zangetsu on the
same infrastructure. Where the test needs an API the fix adds, a copy written against the old API was run (named
`BeforeFix*`, kept out of the repository); its assertion is the same.

| # | Test | Before the fix (observed) |
| :--- | :--- | :--- |
| H1 ledger | trade / hold under an applied event id | `Expected java.lang.RuntimeException to be thrown, but nothing was thrown` (both: the old ledger returned `DUPLICATE_IGNORED` / `false`) |
| H1 risk | another trade under the mark's id | `expected: not equal but was: <ALREADY_APPLIED>` |
| H2 | a trade over a hold its account does not cover (live Redis) | `TradeResult[status=APPLIED, ...]`, buyer USD `Balance[available=0, locked=-100]` |
| M1 | a deposit whose id is an engine event id, then the real trade | `expected: <SETTLED> but was: <DUPLICATE_IGNORED>`: the ledger skipped the real trade |
| M1 | gateway: a deposit id of 97 characters (and the engine prefixes) | `expected: <400> but was: <202>` |
| M1 | `FundsDepositMessage` with a 121-character id | `Expected java.lang.IllegalArgumentException to be thrown, but nothing was thrown` |
| L1 | a failed write for one symbol, then a write for another | `ETH-USD's partition just refused a write ==> expected: <false> but was: <true>` |
| L2 | 17 s with the broker not answering | `still ready ==> expected: <false> but was: <true>` |
| L4 | a trade credit above the account limit (live ledger) | `Expected AccountLimitExceededException to be thrown, but nothing was thrown` |
| L4 | `SymbolCatalog.parse("BTC-USD:1:BTC:USD:100000000:100000000")` | `Expected java.lang.IllegalArgumentException to be thrown, but nothing was thrown` |
| Minor | placeholder database password | `Expected java.lang.IllegalStateException to be thrown, but nothing was thrown` |
| H1(c), M2, M3, M4, L3 | `TradeNumberingCheckTest`, `TopicIdentityTest`, `RedisConnectionSettingsTest.clientsResolveNamesThroughTheJvm`, the drift tests, `settleThroughFoldsInOnlyCommandsKnownToBeComplete` | not run before: new classes or methods; they pass now |

The table below lists the committed tests per finding.

| # | Test | Before the fix |
| :--- | :--- | :--- |
| H1 | `PostgresSettlementLiveTest.aTradeEventIdAppliedBeforeForADifferentTradeStopsInsteadOfBeingSkipped`, `aHoldEventAppliedBeforeForADifferentHoldStops` (live); `DoubleEntryLedgerServiceTest.anEventIdAppliedBeforeWithOtherContentIsRefusedNotSkipped` | the trade and hold tests compile against the old code and would see `DUPLICATE_IGNORED` / `false` instead of the exception |
| H1 | `ReserveSemanticsChecks.aDifferentTradeUnderTheMarksIdIsAMismatchNotARedelivery` (in memory and live), `RiskHoldSyncConsumerTest.aDifferentTradeUnderTheLastTradesIdStopsTheConsumer`, `tradesBelowTheMarkAreCountedApartFromRedeliveriesOfTheMark`; `RebuildPlanTest.theMarkCarriesTheFingerprintOfItsTrade`; `RiskStoreRebuildLiveTest` compares the rebuilt fingerprint | need `TradeStatus.MISMATCH` (new); the old store answered `ALREADY_APPLIED` |
| H1(c) | `TradeNumberingCheckTest` | new check |
| H2 | `RiskStoreRebuildTest.stateTheLedgerCannotAccountForIsRefusedEvenWhenForced`; `RedisBalanceHoldStoreLiveTest.aTradeSpendingAHoldItsAccountDoesNotCoverIsRefusedAndWritesNothing` (live) | the old rebuild wrote over a stale hold (`WRITTEN`); the old script applied the trade and left `locked` at −100 |
| M1 | `PostgresSettlementLiveTest.depositIdsAreNamespacedAndARedeliveryIsComparedWithTheFirst` (live); `GatewayHttpApiTest` (new bad ids); `VortexWireCodecTest` (120) | the old ledger returned `false` for a deposit under an engine event id (no credit) |
| M2 | `TopicIdentityTest` | new check |
| M3 | `RedisConnectionSettingsTest.clientsResolveNamesThroughTheJvm` | the default resources used Netty's DNS resolver |
| M4 | `CrossStoreReconcilerTest.theFullScanFindsDriftThePassesDoNotLookAtAndAFailedScanIsCounted`; `PostgresSettlementLiveTest.theRecentDriftCheckFindsAChangedAccountWithoutScanningTheLedger` (live) | new interface |
| L1 | `OrderLogReadinessTest.eachSymbolsPartitionIsJudgedOnItsOwnWritesAndProbe` | one "last write" made it ready after another symbol's write |
| L2 | `RiskHoldSyncConsumerTest.readinessLapsesWhenTheBrokerStopsAnsweringAndReturnsWhenItAnswers` | stayed ready |
| L3 | `L2OrderBookViewTest.settleThroughFoldsInOnlyCommandsKnownToBeComplete` | `settle()` showed command 8 |
| L4 | `PostgresSettlementLiveTest.aTradeThatWouldTakeAnAccountAboveTheLimitIsRefusedAndWritesNothing` (live), `SymbolCatalogTest.scalesThatMakeTheAmountLimitsMeaninglessAreRefused` | the ledger settled to `max + 50`; the catalog was accepted |
| Minor | `ServiceConfigTest.thePlaceholderDatabasePasswordIsRefused` | accepted |

## Risks & open items

- **s10 has not been run** (left to the owner); everything else above was run.
- **Below the mark a regression is only counted in Redis**; the ledger stops at its first trade.
- **`deposit-id:*` bindings** are still not rebuilt (ADR 0018 open item).
- **The topic-id record of risk sync is lost with Redis** and taken on trust on the next start.
- **A hot account with very many ledger entries** is expensive to sum on every pass that touches it (M4).
- **Settlement now refuses to start with the placeholder database password**: a stack set up from
  `.env.example` without changing it stops there.

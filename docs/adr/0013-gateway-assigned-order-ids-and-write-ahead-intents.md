# ADR 0013: Gateway-Assigned Order Ids, Write-Ahead Intents & a Reserve That Decides Once

- **Status**: Accepted (replaces decision 2 of ADR 0010; amends 0004 and 0009; amended by 0016, see the notes marked *Amended*)
- **Date**: 2026-12-20
- **Deciders**: Rohith Rajan V
- **Modules**: `vortex-api-gateway`, `vortex-risk-engine`, `vortex-exchange-app`

## Context

Order ids were chosen by the client, and three things keyed on them: the funds hold (`hold:<orderId>`), the
ledger's event ids (`lock-<orderId>`, `release-<orderId>`) and the engine's duplicate check. Reading the code
found three ways to lose money or lock it for ever.

1. **A reused id rode on another order's hold.** `reserve_balance.lua` answered "duplicate, accepted" whenever
   `hold:<orderId>` existed, without comparing account, asset or amount. Cancel order X and at once resubmit X
   a hundred times larger: the old hold is still there until the asynchronous risk sync releases it, so the big
   order is accepted with nothing reserved and can match. Reusing an id after its order finished also collides
   with the ledger's `lock-X` / `release-X` events, which are applied at most once.
2. **The documented retry could execute twice.** ADR 0010 decision 2: on an order-log write failure, free the
   idempotency key and tell the client to retry with the same order id. A failed write is not a "no". If the
   first copy was logged and had already filled, the engine no longer knew the id and the retry was a new order.
3. **Holds could leak for ever.** A gateway that died between reserving and publishing, or a client that never
   retried a 503, left a hold with no TTL and nothing that would ever release or use it.

Two smaller items from ADR 0010's open list are closed here too: the JWT and the HTTP body were parsed with
regular expressions over raw text, and the Redis rate-limit script existed but the pipeline only used the
per-instance in-memory limiter.

This ADR relies on one property of the matching engine that is being added in parallel (the engine's anti-replay
window): a second `NEW_ORDER` with an order id the engine has already seen is dropped as `DUPLICATE_ORDER_ID`
even if the first copy has finished, and an id far below the newest is rejected as `STALE_ORDER_ID`, which
releases its hold through the existing `HoldReleaseRule`. That makes **publishing the same command again always
safe**, and the gateway is built around it.

## Decisions

### 1. The gateway assigns order ids
`OrderIdAllocator.next()` returns ids that are global, strictly increasing and never reused: `INCR
vortex:order-seq` in Redis (shared by every gateway), an `AtomicLong` in the single-node runtime.
(*Amended:* the Redis sequence is no longer a plain `INCR`; see ADR 0016 section 5 and ADR 0017.)
*Amended (ADR 0016 §5): the Redis sequence is now `max(current + 1, Redis time in ms × 8)`, computed in
`order_id.lua`, so that it survives losing the key.* For
`NEW_ORDER` the pipeline ignores whatever id the client sent; the accepted response carries the assigned id
(`ACCEPTED:<orderId>`, HTTP `{"orderId":N,"status":"ACCEPTED"}`) and cancels refer to it. The account is taken
from the verified token, never from the request.

- *Client ids plus a permanent registry of used ids* — **Rejected**: the registry grows without bound (every id
  ever used must be remembered for ever, or reuse becomes possible again when an entry is dropped), and ids
  would still have to be scoped per account everywhere they are used as a key (holds, ledger events, engine
  index), which is a wider change than assigning them.
- **Chosen:** ids from one counter. Uniqueness is a property of the counter, not of a lookup.

### 2. Write-ahead intent; one way to finish a request
After auth, rate limit and the Idempotency-Key check, the pipeline allocates the order id, builds the final
command and claims the idempotency key **with the intent as its first value**:
`I|<orderId>|<marketBuyCap>|<base64 of the wire-encoded command>`. A key therefore never exists without the
exact command needed to finish it. Everything after the claim is one function, `resume`:

| Step | Repeat-safe because |
| :--- | :--- |
| reserve funds | the hold store decides once per order id (decision 3) |
| publish to the order log | same command, same bytes; the engine drops a second copy |
| store `D|<status>|<body>` | every resumer arrives at the same response |

- Key already holds a response → replay it exactly, status code included (previously `200 DUPLICATE_REPLAY:…`).
- Key already holds an intent → resume the **stored** command; the new request's body is ignored.
  *Amended (ADR 0016 §4): "ignored" was the defect. A request is now compared with the one the key was created
  for (a fingerprint stored in the intent and in the response); a different request gets `422
  IDEMPOTENCY_KEY_REUSED` and resumes or replays nothing. The same request still resumes the stored command.*
- Risk rejects → store `422`. Publish fails → answer `503 ORDER_LOG_UNAVAILABLE` and leave the intent in place.
- Reserve reports `ALREADY_PROCESSED` → the order reached the engine and finished; store `202`, do not publish.
- Cancels take the same path with no reserve step.

`IdempotencyStore.release` no longer exists: nothing frees a key.

- *Free the key and tell the client to retry (ADR 0010)* — **Rejected**: double execution, failure mode 2.
- *A lock around resume so only one resumer runs* — **Rejected**: a lock holder that dies needs a timeout, and
  after the timeout two resumers run anyway; making every step repeat-safe is needed regardless, and then the
  lock adds nothing.

### 3. A reserve that decides once and cannot be fooled
The hold now records `original` (the amount first reserved; `amount` shrinks as trades spend it), and the first
reserve for an id writes a tombstone `ordseen:<orderId>` = `R|account|asset|amount` with a TTL (default 7 days).

| State found | Result |
| :--- | :--- |
| hold exists, account + asset + original amount all equal | `DUPLICATE_IDEMPOTENT` (accepted, nothing moves) |
| hold exists, anything differs | `ORDER_ID_CONFLICT` (rejected) |
| no hold, tombstone `R` for the same reservation | `ALREADY_PROCESSED` (not "accepted": no hold backs it) |
| no hold, tombstone `X` for the same reservation | `INSUFFICIENT_FUNDS` again |
| no hold, tombstone for a different reservation | `ORDER_ID_CONFLICT` |
| nothing | reserve and write `R`, or refuse and write `X` |

Two things go beyond the minimum, both to make concurrent resumers agree:

- **The refusal is recorded too (`X`).** Without it, resumer A could be refused, a deposit could land, and
  resumer B could then reserve and publish the order that A's client was told was rejected.
- **The tombstone stores what the id was used for**, so `ALREADY_PROCESSED` is only reported for the same
  account, asset and amount; anything else under a spent id is a conflict.

Amounts are compared as strings, not as Lua doubles (2^53 and 2^53+1 are the same double). All writes stay
`HINCRBY` with string amounts.
*Amended (ADR 0016 §1): this was true only of the equality checks in the table above. "Is there enough?"
(`available < amount`) and "the smaller of hold and request" in the release, consume and apply-trade scripts
were still `tonumber()` comparisons, and the amounts in the replies went through a Lua number. Since ADR 0016
no script compares two amounts as numbers (it does the exact `HINCRBY` and looks at the sign of the result),
equality is string equality, and replies carry amounts as strings.* `AtomicInMemoryBalanceHoldStore` mirrors the same table; its tombstones are an
in-memory map that is never pruned (acceptable for the single-node demo store only).

`creditAvailableOnce(eventId, …)` credits `available` at most once per event id (`SET NX EX` marker in Lua, a
set in memory), for mirroring ledger deposits that may be delivered more than once.
*Amended (ADR 0016 §2): the marker no longer expires, and the non-idempotent `creditAvailable` is gone.*

- *A reaper that releases holds older than N minutes* — **Rejected**: a hold's age says nothing about its
  order. A resting GTC order legitimately holds funds for days; releasing its hold lets the account spend the
  same money twice. The only safe direction is forward: finish the request, then the hold follows the order.

### 4. Recovery sweeper instead of a hold TTL
`PendingIntentRecovery` asks the store for intents pending longer than a threshold and resumes each through the
same `resume` a client retry uses. In Redis the claim script also `ZADD`s the key into a pending index scored by
time and the completion script `ZREM`s it, each atomically with the key write. `stalePending` re-stamps what it
returns (a lease, not a lock), so one intent that keeps failing cannot starve the rest and several sweepers do
not all take the same batch. This is what closes failure mode 3: a hold either gets its order logged or is
refused; it is never just dropped.

### 5. Real parsers at the edge
`JwtVerifier` and `VortexHttpServer` use Jackson (`jackson-databind` 2.23.1, the newest 2.x release on Maven
Central on 2026-12-20) configured to reject duplicate keys and trailing content. The verifier requires exactly
three unpadded base64url segments, `alg` exactly the string `HS256`, verifies the signature in constant time
before reading any payload field, then requires `sub` to be a string of digits naming a positive account,
`exp` an integer, and honours `nbf`. The HTTP server caps the body at 16 KiB (413), rejects unknown
`side` / `orderType` / `timeInForce` / `stpMode` values and non-integral or out-of-range numbers with 400 before
the pipeline, and answers JSON. The pipeline itself refuses a command with an unknown enum value before it can
become an intent (an intent that can never be published would hold funds until it expired).

### 6. Shared rate limit
The pipeline takes a `RateLimiter`; `RedisRateLimiter` runs the existing `rate_limit.lua`, so the limit holds
across gateway instances. `SlidingWindowRateLimiter` remains for the single-node runtime.

## Consequences

- **An order id is consumed per request, even one that turns out to be a duplicate or is rejected.** The id is
  allocated before the claim so that the intent is complete the moment the key exists. Gaps in the sequence are
  normal and mean nothing.
- **An intent holds funds until it is resumed** (or, unfinished, until it expires: see the next point). Between a failed publish and the next resume (client retry or
  sweeper) the funds are locked with no order in the log. The sweeper bounds this to its stale threshold plus
  its period while the order log is reachable.
- **The tombstone TTL must exceed the intent TTL** (7 days vs 24 hours by default). Within the tombstone's life
  a resumed reserve cannot reserve twice. `theOrderIdTombstoneLastsExactlyItsTtl` pins both sides of that
  boundary. An intent that is still unfinished when it expires (the order log unreachable for 24 hours) leaves
  its hold behind; that needs an operator, and `PendingIntentRecovery.failedCount()` is the signal.
- **The same command can be logged more than once** (client retry and sweeper together, or a completion write
  that failed). Correctness then depends on the engine's anti-replay window, which lands separately.
- **`vortex:order-seq` must never go backwards.** It needs the same durability as the holds (Redis AOF); losing
  it re-issues ids, which the hold store then refuses as `ORDER_ID_CONFLICT` or reports as `ALREADY_PROCESSED`
  rather than double-reserving, but those orders are rejected or swallowed until the counter passes the old ids.
  *Amended (ADR 0016 §5): this understated it. The tombstones that produce those answers expire after 7 days;
  after that a re-issued id is reserved and published, and the engine's replay window drops it as a duplicate
  without releasing its hold. The sequence now heals itself instead of having to be protected.*
- **Four more Redis round trips per order** on the distributed path (rate limit, `INCR`, claim and complete,
  on top of the existing reserve). Not yet measured end to end; see open items.
  *Amended (ADR 0020): measured, and removed: with `appendfsync always` each was an fsync waited for in turn
  (p50 54–59 ms per request). Rate limit, lookup, order id, claim and reserve are now one script
  (`admit_order.lua`, intents `I3|<orderId>|…`), and the completion is not waited for.*
- API changes for clients: `orderId` and `accountId` in a new-order request are ignored; a replay returns the
  original status (202 / 422), not `200 DUPLICATE_REPLAY`; HTTP bodies and errors are JSON;
  `DELETE /v1/orders/{orderId}` cancels.

## Verification

All runs used `eclipse-temurin:25-jdk` on the compose network against the Redis 7.4.8 container, on the laptop
described in ADR 0009, **while other builds were running on the same machine**, so the timings printed by
these tests are not benchmarks and none are quoted.

| Claim | Test(s) | Result |
| :--- | :--- | :--- |
| A reused id cannot ride on another hold (failure mode 1) | `ReserveSemanticsChecks` run by `InMemoryReserveSemanticsTest` and, on the real Lua, `RedisBalanceHoldStoreLiveTest`: different amount / account / asset → `ORDER_ID_CONFLICT`, balance unchanged, original hold releases exactly its 100 | Pass in memory and live. With the previous `reserve_balance.lua` restored, 6 of the 10 live tests fail (`expected ORDER_ID_CONFLICT but was DUPLICATE_IDEMPOTENT`, `expected ALREADY_PROCESSED but was RESERVED`, …); with the old rules in the in-memory store, 4 of 5 fail. |
| The gateway ignores client ids | `clientSuppliedOrderIdIsIgnoredAndIdsAreNeverReused`, `HoldAccountingTest.aClientSuppliedOrderIdIsIgnoredSoAnIdCanNeverBeReusedForABiggerOrder`, `VortexGrpcServerTest`, `VortexHttpServerTest.acceptsAnOrderAssignsItsIdAndTakesTheAccountFromTheToken` | Pass. With the pipeline changed to honour a client-supplied id, the first three fail (`expected ACCEPTED:5001 but was ACCEPTED:77`; `expected: not equal but was: <7>`). |
| A retry after a failed publish is the same order (failure mode 2) | `publishFailureThenRetryPublishesTheSameOrderIdAndBytesAndReservesOnce` (the retry's body is deliberately different), `HoldAccountingTest.aPublishFailureFollowedByARetry…` through the real engine and ledger | Pass: two log writes, identical bytes, one hold, ledger = risk store. With the store changed so a pending key can be claimed again (the old "free the key"), both fail, along with four other pipeline tests and the pending-index test (the retry gets a new order id and a second reserve). |
| An order that already finished is not published again | `retryAfterTheOrderAlreadyFinishedIsAcceptedWithoutPublishingAgain` | Pass. Fails without the tombstone (`expected: <1> but was: <2>` log writes). |
| An abandoned intent is finished, not leaked (failure mode 3) | `anIntentLeftBehindIsCompletedByTheRecoverySweeper`, `anIntentWhoseGatewayDiedBeforeReservingIsCompletedByTheSweeper`, `theScheduledSweeperFinishesAnAbandonedRequestOnItsOwn`, `HoldAccountingTest.anIntentLeftBehindIsCompletedByTheSweeper…`; live across two Redis clients: `anotherGatewaysSweeperFinishesAnAbandonedRequestWithTheSameOrderId` | Pass. Live: gateway A reserves and fails to publish; gateway B's sweeper logs the order with the id A allocated; funds reserved once; a late retry at B replays it. |
| Concurrent resumers agree | `racingRequestsWithTheSameKeyAllReturnTheSameOrderId` (8 threads × 100 rounds), `sweeperAndClientRetryResumingTheSameIntentAtOnce…` (both held inside the log write by a barrier), `anInsufficientFundsDecisionIsStickyForThatId`, live `onlyOneOfManyConcurrentClaimsWinsAndAllSeeTheWinnersIntent` (16 threads, 2 clients) | Pass: one order id, byte-identical log records, one hold. |
| Existing contention guarantee still holds | `concurrentReservesNeverSpendMoreThanTheAccountHas` (live): 16,000 reserves from 32 threads on funds for 1,428 holds | Exactly 1,428 reserved, funds conserved (the 14,572 refusals now each write a tombstone). |
| String comparison of amounts | `equalityOfAmountsIsExactAboveTwoToThe53` (live): 2^53+1 reserved, 2^53 offered under the same id | `ORDER_ID_CONFLICT`. Found while writing it: amounts the scripts *return* pass through a Lua double and are exact only below 2^53; stored balances are exact. *Amended: "stored balances are exact" did not hold either once a magnitude comparison went wrong (ADR 0016 §1 has the failing cases); both are fixed there.* |
| Token parsing | `JwtVerifierTest` (11 tests): `alg` none / other / missing / non-string / duplicate / nested, nested `sub`, non-digit `sub`, non-integral `exp`, `nbf`, trailing content, wrong segment count, non-base64url, padding, second spelling of a signature, tampered payload, wrong key | Pass. Run against the previous regex verifier, 9 of 11 fail. First failure in each: it authenticated `{"meta":{"sub":"999"},"sub":"7",…}` as account 999; accepted a header with two `alg` keys, `"sub":"+7"`, `"exp":1700000060.0`, a payload followed by `{}`, a token with a leading space, a future `nbf`, and a second spelling of the signature; and rejected a valid token whose header had spaces around the colon. (Each test stops at its first failed assertion, so later cases in those tests were not exercised against the old code.) |
| HTTP body parsing | `VortexHttpServerTest` (7 tests): unknown enums, floats / strings / 2^63 / zero / negative numbers, duplicate keys, concatenated objects, 16 KiB cap → 413, JSON errors, cancel by returned id | Pass. |
| Shared rate limit | live `rateLimitIsSharedAcrossGatewayInstances` (N+1 requests alternating over two clients → exactly N), `rateLimitHoldsUnderConcurrencyFromTwoInstances` (400 concurrent → exactly 40) | Pass. |
| Shared order ids | live `orderIdsAreUniqueAndIncreasingAcrossGatewayInstances`: 4,000 ids from 8 threads over two clients | 4,000 distinct, no gaps, increasing per caller. |
| A re-issued id is refused, not double-reserved | Not planned: the first version of the live end-to-end test drew ids from a per-run sequence. Its second run re-issued ids whose tombstones the first run had left in the same Redis | The second run's order was answered 422 instead of being reserved a second time under a used id (`ordseen:1` still held `R|<first run's account>|USD|20000`). The test now uses the deployment's one sequence and passes on consecutive runs. This is the behaviour to expect if `vortex:order-seq` is ever lost. |
| Suites | unit: `scripts/mvn-docker.sh -pl vortex-risk-engine,vortex-api-gateway,vortex-exchange-app -am test`; live: the three modules' tests with `VORTEX_LIVE=1`, excluding `DistributedExchangeLiveTest` | Unit (all 7 modules the command builds): 115 tests, 0 failures, 22 skipped (the live tests skip themselves); baseline before this change: 60 tests, 9 skipped. Live, three modules: 71 tests, 0 failures, 0 skipped (risk 18, gateway 36, app 17), twice in a row. |

## Risks & open items

- **`DistributedExchangeLiveTest` was adapted but not run.** It now takes order ids from responses and uses the
  Redis idempotency store, rate limiter, order sequence and a sweeper; it compiles. It needs the engine's
  anti-replay window and a database another change is using, so it must be run after the merge. The gateway
  latency figures in ADR 0010 predate the extra Redis round trips and should be re-measured then.
- **Not testable until the engine change lands:** a second copy of a `NEW_ORDER` whose first copy has already
  *finished* being dropped by the engine. Until then the single-node runtime only drops a duplicate of a live
  order (covered by `HoldAccountingTest`); the window is narrow because a resumed reserve reports
  `ALREADY_PROCESSED` once the hold is gone, but it is not zero.
- **An intent that outlives its TTL leaks its hold** (see Consequences). There is no alert yet; the counters
  exist but are not exported as metrics.
- **The pending index and the `GET`s in `idempotency_stale.lua` assume one Redis node.** Redis Cluster would
  need hash tags on the idempotency keys.
- **Rate-limit windows use each gateway's clock.** Skew shifts a window by the skew.
- `VortexHttpServer` still speaks plain HTTP and the gRPC server has no TLS; both bind loopback by default.

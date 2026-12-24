# Engineering log: production hardening

A running record of what was changed, why, how each change was verified, and what was decided along the way.
Design decisions with rejected alternatives live in [docs/adr](adr/README.md); this file is the narrative that
connects them. Entries are in the order the work happened.

## 0. Method

1. **Review before changing anything.** The whole money path (gateway → risk hold → order log → matching engine →
   settlement stream → ledger and risk sync) was read end to end, looking for places where two components could
   disagree about who owns funds. Findings are listed in section 1, ordered by impact.
2. **A failing test before every fix.** Each defect gets a test that fails on the old code for the right reason,
   then the fix. Where the original authors' mutation-check habit applied (put the bug back, see the test fail),
   it was kept.
3. **One owner per module, parallel work in isolated git worktrees.** The fixes were split along module
   boundaries so that independent pieces could be built and tested at the same time without two writers touching
   the same files: matching engine; risk + gateway + single-node app; settlement + wire codec; web frontend.
   Cross-module contracts (new reject reason, reserve outcomes, the deposit message, the HTTP API) were fixed in
   writing before the work started. Each piece came back with its test totals and was re-verified after merging.
4. **Everything runs in containers.** The build machine has no JDK, so the build and all tests run inside
   `eclipse-temurin:25-jdk` attached to the compose network (`scripts/mvn-docker.sh`). A side effect: anyone with
   Docker can reproduce every number in this repository without installing Java.
5. **Measure on one machine, state which.** Benchmarks are recorded in `docs/benchmarks/results.json` with the
   environment that produced them. Numbers from the original author's laptop are kept and labelled; they are not
   mixed with numbers from the hardening machine.
6. **Independent review at the end.** The merged diff is reviewed by a reviewer that did not write it and was not
   given the author's conclusions.

## 1. Findings from the initial review (2026-12-20)

| # | Finding | Where | Consequence |
| - | :--- | :--- | :--- |
| 1 | Client-chosen order ids; a reserve for an existing hold is accepted without comparing account, asset or amount; the engine only remembers ids of *resting* orders | `reserve_balance.lua`, `OrderBook.processNewOrder`, `VortexHttpServer` | Cancel X then resubmit X larger → accepted with nothing reserved. The documented "retry with the same order id after a 503" executes twice if the first copy had filled. Any reuse of an id starves the ledger of a hold and stops settlement for everyone. |
| 2 | Self-trade (STP mode `NONE`) settles with a stale second write in PostgreSQL | `PostgresSettlementRepository.settleTradeOnce` | `locked` never reduced; account total inflated by notional + quantity; ledger entries disagree with balances. |
| 3 | Engine output sends are never checked | `KafkaEventPublisher` | A failed send is dropped, the snapshot and offset advance, and a trade exists in the book that the ledger never sees. |
| 4 | No retention policy on the input log; `auto.offset.reset=earliest` | `KafkaMatchingConsumerLoop`, compose | After the broker's default 7 days, a restart without a snapshot silently replays a truncated log into a wrong book. |
| 5 | Holds have no owner once the gateway forgets them | `ApiGatewayPipeline` | A crash between reserve and publish, or a 503 the client never retries, locks funds forever. |
| 6 | "Distributed" existed only as threads inside one test JVM | repo layout | Only the matching node had an entry point; no images; CI ran none of the live tests. |
| 7 | Headline throughput is the bare order book | README | The Kafka path does not use the Disruptor; sustained capacity is bounded by the ledger at roughly 600–2,300 events/s, three events per order; no end-to-end number was reported. |
| 8 | Redis and PostgreSQL balances had no production reconciliation; `outbox_events` written on every trade and never read | settlement | Dead code and no drift detection between the two stores. |
| 9 | Hand-rolled JWT and JSON parsing with regexes; "gRPC" endpoint uses a custom codec, so `vortex.proto` is not what is on the wire; plaintext | gateway | Brittle and misleading. |
| 10 | Snapshots are taken on the matching thread | `KafkaMatchingConsumerLoop` | Each snapshot allocates, hashes and fsyncs on the hot path. |

## 2. Groundwork

- **Line endings.** A Windows checkout with `core.autocrlf=true` turned `mvnw` into CRLF, which a Linux container
  cannot execute. `.gitattributes` now pins LF for everything except `.cmd`/`.bat`.
- **Containerised build.** `scripts/mvn-docker.sh` runs Maven in a Java 25 container on the compose network.
- **Kafka listeners.** The broker advertised only `localhost:9092`, so nothing inside the compose network could
  connect to it. A second listener `INTERNAL://kafka:29092` serves in-network clients; the host listener is unchanged.
  The compose project is now named explicitly (`name: vortex`) so the network name does not depend on the
  directory the repository is checked out into.

## 3. The four parallel pieces (2026-12-20 to 21)

Each piece was specified in writing (what is wrong, the design to implement, the tests that must fail first,
what "done" means, what not to touch), built in its own git worktree, and reported back with test totals.
All four merged without conflicts because the ownership boundaries were files, not features.

| Piece | Finding(s) | What changed | ADR |
| :--- | :--- | :--- | :--- |
| Matching engine | 1, 3, 4 | Sliding-bitmap anti-replay window over order ids, stored in a v2 snapshot (v1 still loads); a failed Kafka send stops the engine before the next snapshot or offset commit; the engine refuses to start when the offset it must resume from is gone or the snapshot is ahead of the log; `auto.offset.reset=none`; snapshot directory fsync; restore inserts levels worst-to-best (50,000 levels: 741–1,372 ms → 33–44 ms). | [0011](adr/0011-order-id-replay-window.md), [0012](adr/0012-engine-fail-stop-and-log-truncation-guard.md) |
| Risk + gateway + single-node app | 1, 5, 9 | Gateway-assigned order ids; write-ahead intent in the idempotency store with one resume path; recovery sweeper for intents nobody retried; reserve decides once per order id (match on account, asset, original amount; tombstone for finished ids); JWT and request bodies parsed with Jackson; Redis-backed rate limit wired in. | [0013](adr/0013-gateway-assigned-order-ids-and-write-ahead-intents.md) |
| Settlement + wire codec | 2, 8 | Self-trade settled correctly (each account row locked once, written once); dead outbox removed; deposits as a `funds.commands` event applied ledger-first, then credited to Redis; 23 → 3 round trips per trade; one disk flush per poll batch before Kafka offsets are committed; visible fail-stop with an `onFailure` hook. | [0014](adr/0014-ledger-self-trades-deposits-and-outbox-removal.md) |
| Web frontend | n/a | Lessons, in-browser simulator (a TypeScript port of the matching rules and hold accounting with its own property tests), live console, benchmark charts, decision browser. | n/a |

Things the pieces found that the review had not:

- `deposit` accepted negative amounts (settlement).
- The old regex JWT verifier authenticated `{"meta":{"sub":"999"},"sub":"7",…}` as account 999, and rejected valid
  tokens with spaces in the header JSON (gateway; proven by putting the old verifier back).
- `scripts/mvn-docker.sh` computed a two-line repository root under Git Bash (all three hit it; fixed).
- The Kafka health check (`kafka-topics.sh`, a JVM per probe) reported a healthy broker as unhealthy under load;
  replaced with a TCP probe.

### First run of everything together

After merging all three backend branches: **179 tests, 0 failures, 0 skipped**, with every live test running
against real Kafka, PostgreSQL and Redis. A step was added to the distributed end-to-end test for the headline
fix: after the random flow, a second copy of every fifth order command is put on `orders.inbound` byte for byte
(514 commands; some originals had filled, some were cancelled, some still rested). Result: 0 new trades, no
settlement failure, ledger = risk store for every account, nothing locked, funds conserved.

## 4. Independent review of the merged diff (2026-12-21)

A reviewer that wrote none of the code and was given only the claimed guarantees, not the reasoning behind them,
was asked to break each one. It read the files in full and reported concrete failure scenarios. The anti-replay
window and the JWT/HTTP handling held; these did not:

| # | Severity | Finding | Fix |
| - | :--- | :--- | :--- |
| R1 | High | Lua compares amounts as doubles: above 2^53 Redis accepts a hold of B+1 against a balance of B; the ledger compares exactly, refuses the ORDER_HOLD, and settlement stops on a poison event. | No magnitude comparison in Lua at all: exact `HINCRBY`, decide on the sign, roll back with the exact inverse. Amounts returned as strings. |
| R2 | High (multi-symbol) | `settlement.events` was keyed by symbol across 3 partitions, so an ORDER_HOLD on one symbol could reach the ledger before the trade on another symbol that funded it. | One partition for the settlement stream. Redis only makes funds spendable after reading the funding event from that log, so the hold is always appended after its cause. |
| R3 | Medium | The per-batch flush is not a durability barrier if PostgreSQL crashes and the pool silently reconnects mid-batch. | Capture the server's start time with the batch's first commit; verify it in the flush; mismatch fail-stops and Kafka redelivers. |
| R4 | Medium | Redis dedupe markers expired after 7 days, but a replay from offset 0 re-emits every trade ever: old trades would be credited again. | Permanent per-symbol high-water mark on trade id (ids are monotonic and identical on replay); permanent deposit markers. |
| R5 | Medium | Deposit flow and fail-stop exit existed but were wired to nothing outside tests. | Service entry points (section 5). |
| R6 | Medium | An Idempotency-Key reused with a different request replayed the first response (a cancel could be reported accepted and never published). | Request fingerprint stored with the intent; mismatch → 422 `IDEMPOTENCY_KEY_REUSED`. |
| R7 | Medium | If the Redis order-id counter ever went backwards, re-issued ids were dropped by the engine as duplicates and their holds leaked. | Self-healing sequence: `max(current + 1, server time in ms × 8)`. |
| R8 | Low | ADR 0011 said staleness needs a million later orders "in the same partition"; ids are global, so it is a million orders exchange-wide. | ADR corrected. |
| R9 | Low | A command the engine dead-letters (client-supplied `symbolId` mismatch over gRPC) leaked its hold. | Gateway overwrites `symbolId` from its own symbol configuration. |
| R10 | Low | Market data: WebSocket upgrade with a query string hung; one undecodable record crash-looped the feed; a truncated diff log produced a wrong book silently; an `Error` left a zombie serving a stale book. | Query string stripped before the upgrade; bad records counted and skipped; truncation reported by `/ready` and a metric; any `Throwable` marks the consumer failed. |
| R11 | Low | A trade for an order with no hold row silently spent the account's other orders' locked funds. | Settlement is strict: both hold rows must exist and cover the trade, or it fail-stops. |

The reviewer also listed what it tried to break and could not (bitmap arithmetic at every boundary, hold release
through a stale or duplicate reject, snapshot v1 → v2, replay determinism, two resumers of one intent, cancel
authorisation, self-trade settlement, JWT algorithm confusion). That list is the coverage statement for the review.

How each review fix was shown to be needed before it was made (the failing test's own message on the old code):

- R1: `hold of 9007199254740993 against 9007199254740992 ==> expected INSUFFICIENT_FUNDS but was RESERVED`; a
  consume one unit above a hold of 2^53 left `Balance[available=0, locked=-1]`.
- R3: with one applied event's row removed before the flush, `Expected java.sql.SQLException to be thrown, but
  nothing was thrown`. The fix checks two things in the flush's own round trip: the server incarnation, and that
  every event id of the batch is present in `processed_events` (a backend crash can lose commits without
  restarting the postmaster, so the start time alone is not enough).
- R4: with the trade's marker deleted to stand in for its TTL passing, the redelivered trade was applied again.
- R6: a cancel under an order's key got `202` where `422` was expected; so did a different order body.
- R7: `after losing the key: 1 must be above 400`.
- R9: the published `symbolId` was 999 through the pipeline and 4242 over gRPC instead of 1.
- R11: both unfunded trades settled where an exception was expected.

Decisions inside the fixes worth knowing ([ADR 0016](adr/0016-review-fixes.md) has the alternatives):

- Trade ids are compared as zero-padded strings in Lua rather than bounding symbol ids, so nothing depends on 2^53.
- Order ids now advance at least 8 per millisecond. The engine's 2^20-id replay window therefore spans about 131
  seconds of wall time: an intent re-published later than that behind newer orders is rejected as stale and its
  hold released. No funds are lost, but the recovery sweeper's stale threshold must stay below it, and the code
  now checks that relationship at startup.
- Old idempotency payload formats are still read, so intents written before the upgrade survive it.

## 5. Running as services (2026-12-21)

Until now the "distributed" system existed as threads in one test. It is now one image with one entry point per
process ([ADR 0015](adr/0015-running-as-services.md), [runbook](RUNBOOK.md)):

- `TopicProvisionerMain` creates every topic with explicit retention. The log the engine rebuilds from, the
  settlement stream, the funds topic and the dead-letter queue never expire. `settlement.events` and
  `funds.commands` always have one partition, and the settlement and risk-sync services refuse to start otherwise.
- `MatchingServiceMain`, `SettlementServiceMain`, `RiskSyncServiceMain`, `GatewayServiceMain`,
  `MarketDataServiceMain`: configured from the environment, retry their connections at start, expose `/health`,
  `/ready` and `/metrics`, and exit non-zero when their loop stops on an error so the supervisor restarts them.
- The settlement service also reconciles: the in-database drift query, and PostgreSQL against Redis for recently
  touched accounts. The two stores are updated by different consumers and differ for moments under load, so an
  account is reported only when the same mismatch is seen on three consecutive passes.
- The gateway serves the public HTTP API (symbols, demo sessions, admin deposits, balances, orders, cancels) and a
  bounded in-memory view of each account's recent orders built from the order-events topic. Deposits enter through
  the log: ledger commit first, then the Redis credit.
- `scripts/smoke.sh` exercises a running stack end to end with curl and a WebSocket probe: 72 checks, including
  killing the matching container and confirming it resumes from its snapshot with a resting order intact.
- `LoadGeneratorMain` drives orders over HTTP at a target rate and ends by asserting the money invariants through
  the public surfaces.

Found while making it run:

- Two Netty versions on one classpath (one via Lettuce) made market data fail its first request with
  `NoSuchMethodError`. A BOM pins one version and the build now fails on duplicate artifact versions.
- The single-node HTTP server validated the body before checking the token, so an unauthenticated request got 400
  instead of 401.
- `docker kill` is treated as a manual stop and does not trigger the restart policy; the supervisor path was
  checked separately by crashing the JVM inside the container (restart count 0 → 1, resumed from snapshot).
- The broker in the compose file had no data volume: recreating the container deleted the log that is the system
  of record.
- No SLF4J binding was on the classpath, so the Kafka client's own logs were discarded.

## 6. The frontend, twice (2026-12-20 to 21)

**First build.** A static Vite + React + TypeScript site: eight lessons, a playground, a live console, benchmark
charts and a decision browser. The playground's simulator is a TypeScript port of the Java matching rules and hold
accounting, tested by mirroring the Java order-book tests and by 40 seeded random runs that assert conservation,
risk store = ledger, and nothing locked after cancelling everything.

**Redesign.** The owner asked for a far more ambitious design, so the brief changed from restraint to a
cinematic, dark-first direction. [vortex-web/DESIGN.md](../vortex-web/DESIGN.md) records every design decision as
choice, alternatives, reason and measurement. The main ones:

- Home is one persistent three.js scene the camera travels through as the page scrolls natively, following a
  single order from client to ledger. Every object stands for something in the system; the story lives in real
  DOM text, and the canvas is described rather than relied on.
- The 3D code is lazy: first-route JavaScript went from 160 kB to 65 kB gzipped while three.js (127 kB) loads only
  when a 3D view is shown.
- A quality governor measures frame time and steps down (depth of field, then bloom, then pixel ratio). On the
  integrated GPU used for testing, 60 fps holds only without bloom, so this is what makes the scene usable there.
- An audit for generic generated-looking design produced twelve findings, all fixed (card-on-everything, pill
  navigation, decorative animation unrelated to the simulator, toggle buttons that changed label and state
  together, reduced motion that only shortened durations, and more).
- Accessibility was measured, not assumed: axe violations 270 → 0 across 36 route/theme/width combinations,
  Lighthouse accessibility 100 on every measured page, a scripted keyboard walk of 211 tab stops.
- The price: Home's Lighthouse performance score fell (72 → 65 mobile) because it now runs a WebGL scene.
- React Bits components were permitted and considered; none were used, because each effect already existed in a
  few lines tied to the site's tokens and reduced-motion path, and importing them would have added GSAP, Motion or
  OGL.
- Amounts on the Live page are formatted with exact integer arithmetic for any price and quantity scale, and the
  API client no longer rounds integers above 2^53.

## 7. Verifying the whole thing together (2026-12-21)

After bringing every piece onto one branch:

- **281 JVM tests, 0 failures, 0 skipped**, with every live test against real Kafka, PostgreSQL and Redis; 139
  frontend tests; clean `npm ci`, build and image builds.
- **Smoke test 72/72** against the stack built from the final images.
- **Seen in a browser against the running stack:** the Home scroll world rendering; on the Live page a demo
  account was created, a sell of 2 at 50.00 filled against resting bids, the book level went from 12 to 10, the
  tape showed the prints, BTC went 1,000 → 998 and USD 1,000,000.00 → 1,000,100.00, with no console errors.
- **Load runs** at three target rates ended with every money invariant holding and no request errors.

Mistakes made during verification, kept here because they are how the numbers should be read:

- The first combined test run failed the crash-recovery test. The engine had been killed at offset 511, not
  halfway. Cause: the test left six output topics to be auto-created, and on a busy machine that outlasted its
  kill window, so it killed an engine that had barely started and then blamed the snapshot. The test now creates
  the topics first and stops with a clear message if the engine never reaches the kill point.
- The first load runs were taken with the matching service still on the smoke test's setting of a snapshot every
  5 inputs. The engine fell thousands of orders behind. Those runs proved correctness under a badly backed-up
  engine, but their throughput was discarded and the runs repeated at the default interval, where engine lag was 0.
- The benchmark machine was not quiet: two unrelated projects were running on it, one using more than a full core,
  and the broker carried 87 topics from earlier test runs. The recorded numbers say so and are presented as a
  floor. The matching-core benchmark varied 2.6× across three consecutive runs for the same reason.
- The gateway was found at 506 MiB of its 512 MiB limit under load; the limit was raised.

What the load runs show about the design: the matching engine kept up with zero lag while settlement built a
backlog of up to 4,912 events and took 26–36 s to drain. Sustained throughput is bounded by the ledger and by the
gateway's per-order round trips, exactly as the initial review predicted (finding 7), not by the matching core.

## 8. Second independent review, CI's first runs, and a second machine (2026-12-21)

**Second review.** A reviewer that had read none of it went through the code written after the first review:
the service entry points and HTTP API, the first review's fixes, the deployment files and the live frontend
client. It could not create or lose money on the default single-symbol setup, and the Lua arithmetic, the
idempotency fingerprint, the lock order and the durability barrier held up to re-derivation. What did not:

| # | Severity | Finding | Status |
| - | :--- | :--- | :--- |
| S1 | High | Kafka, PostgreSQL, Redis, Prometheus and Grafana were published on all interfaces; Redis and Kafka have no authentication, so anyone who could reach the host could write a balance or a deposit. The README claimed loopback only. | Fixed: every port is loopback only. |
| S2 | Medium | Redis fsynced once a second while Kafka offsets were committed against its contents: a host crash could lose holds and credits that would never be replayed. | Mitigated: `appendfsync always`. A lost Redis is still not rebuildable. |
| S3 | Medium | A failed engine send could leave a gap in the trade stream that the risk store's high-water mark then skips for ever. | In progress |
| S4 | Medium | The replay-window bound was stated the wrong way round ("at least 131 s"; it is at most, and less under load). | In progress |
| S5 | Medium | Multi-symbol catalogs were accepted with inconsistent units for a shared asset, and with two symbols on one partition. | In progress |
| S6 | Medium | Market data served a half-rebuilt book as live after a restart; a snapshot could be torn inside one command. | In progress |
| S7 | Medium | `/ready` reported ready when it was not; no database timeouts, so a held row lock stalled settlement silently. | In progress |
| S8 | Medium | A very large admin deposit overflowed a 64-bit counter in Redis and crash-looped settlement. | In progress |
| S9 | Medium/Low | Unbounded growth an authenticated account could cause; spoofable rate-limit key; placeholder secrets accepted; the admin endpoint reachable through the web proxy; about ten statements in the runbook and ADR 0015 the code did not back. | In progress |

**CI found a real defect on its first runs.** With the `workflow` scope available, the new jobs were installed
(unit, live infrastructure, frontend, image builds). The live job failed two runs out of three, always in the
test that checks the order-id sequence never reissues an id after Redis loses its counter. On the slow laptop it
had always passed. The cause was in the claim, not the test: the sequence restarts from the clock in
milliseconds, so two restarts inside one millisecond return the same id. Any real loss takes far longer than a
millisecond, but "never" was false at clock granularity. The guarantee is being restated precisely and the test
made deterministic.

**A secret scanner flagged the pull request.** No real secret is in the repository: `.env` is not tracked and
none of its values appears in any tracked file or commit (checked by searching history for each value). What
the repository does contain are test signing keys and placeholders. The CI file's literal throwaway passwords
were replaced with credentials generated per run.

**The laptop's Docker Desktop stopped** during this work (backend exit status 143, cause unknown; its system
drive had under 2 GB free). It was restarted, the same infrastructure containers were started again, and the
agent that had been blocked resumed from committed work.

**A second machine.** The owner made another PC available (24 threads; this project capped at 8 CPUs and about
6 GB there, shared with another project's jobs). On a clean stack there, built from this branch with the
default topic names for the first time:

- Smoke test: 71 of 71.
- The broker's data volume, untested until now: the Kafka container was replaced (new container id) and the
  topic list and the end offsets of `orders.inbound` were identical before and after; the smoke test passed
  again afterwards.

Mistakes made getting there, for the record: the first start failed because Docker's compose plugin is not
found through a separate config directory until it is listed there; the second because a file copy had failed
and its error output had been discarded; the third because port 5432 was already taken on that machine.
Nothing ran uncapped in between: each attempt stopped before starting a container.

## 9. Real fault injection (2026-12-21)

Until now the failure handling had been tested with mocks: Kafka's `MockProducer`, a simulated PostgreSQL
restart. [`scripts/chaos.sh`](../scripts/chaos.sh) kills real components of a running stack under load and
judges each scenario independently of the load generator ([docs/CHAOS.md](CHAOS.md) has every result):

- **Scenarios:** kill the matching engine (SIGKILL, and a JVM crash left to the restart policy), settlement, risk
  sync, the gateway, PostgreSQL, Redis and Kafka; pause settlement and Kafka; kill every container at once; make
  the engine's output topic refuse every record; wipe Redis and rebuild it from the ledger.
- **First run: 308 checks, 0 failed.** No invariant was violated anywhere.
- **What it found that the tests had not:**
  - the load generator forgot orders when the gateway died;
  - the gateway made clients wait many seconds in an outage instead of answering 503;
  - a broker outage cannot reach the engine's fail-stop on a single-broker stack, because the gateway cannot log
    orders either, so the check was wrong. The new `s7c_output_rejected` exercises the fail-stop against a real
    broker for the first time: the engine stopped 8 times without a snapshot or offset commit, was restarted each
    time, and replayed exactly.
- **On the second-review code:**
  - a restarted Redis came back on a new address, and settlement's client, whose DNS answers are cached for
    Docker's 600 s TTL, kept using the old one for 7 minutes while reconciliation stalled silently;
  - the web container's fixed address was handed to another container while everything was down.
  - Fix: fixed addresses for dependencies, with dynamic allocation kept out of their range, and a code-level fix
    (JVM resolver, short DNS cache, readiness that includes Redis and reconciliation freshness) so production does
    not depend on the pins.
- **Mistakes of my own the runs exposed:**
  - the chaos script assumed consecutive demo account ids after the fixes made them follow the clock;
  - the smoke test's unfundable order had become too large to be about money;
  - the first Redis-rebuild run used the database the JVM tests share, and the rebuild rightly refused it.

## 10. The Redis rebuild, bounded waits, and a third review (2026-12-21)

- **Rebuilding Redis from the ledger** ([ADR 0018](adr/0018-risk-store-rebuild-fail-fast-and-load-generator.md)):
  - A lost risk store used to be unrecoverable. `RiskStoreRebuildMain` reads the ledger in one consistent
    snapshot and writes exactly the keys the Lua scripts read.
  - It refuses while anything is live (consumer groups with members or lag, an engine behind its log) and when
    the ledger is inconsistent with itself, and writes nothing in those cases.
  - The runbook states what the ledger genuinely cannot restore.
  - Proven end to end by `s10_lose_redis`.
- **Bounded waits.** With the broker unreachable the gateway now answers 503 in about 1.5 s (it used to hold for
  the 60 s default), and with Redis silent in about 0.4 s. Tests show a request whose Redis reply was lost after
  the script ran is still finished exactly once.
- **A third independent review** of the second-review fixes and the unmerged rebuild found two high and four
  medium issues ([ADR 0019](adr/0019-third-review-fixes.md)):
  - **H1:** a restarted trade-id sequence was silently accepted by both stores. Orders filled, no money moved,
    reconciliation was blind.
  - **H2:** the rebuild could be pushed, by its own advice, into keeping stale holds.
  - **Medium:** a deposit id could collide with an engine event id; a recreated topic went unnoticed; the DNS
    issue was still present in code; the drift query would eventually always time out.
  - All fixed with tests. For the ones that could run against the old code, the record shows what they reported
    before the fix (for example `status=APPLIED, locked=-100` for a trade spending a hold its account did not
    cover).

**State at the end of this section:** 442 JVM tests, 0 failures, 0 skipped with live infrastructure; 148
frontend tests; smoke test 72/72; every chaos scenario passes.

## 11. Quiet-machine benchmarks, a throughput pass, and a pause (2026-12-21)

- **The final merged code, on a quiet 24-thread machine:**
  - The matching core runs at 4.64M orders/s (median of 5).
  - End to end, the exchange tops out at 516–553 requests/s with every request taking about 55–60 ms even at low
    load.
  - The cause is `appendfsync always` (ADR 0017): each Redis write is an fsync, the gateway did several per order,
    and risk sync did one per event.
- **A throughput pass** (branch `wip/throughput-adr-0020`, ADR 0020 there):
  - one Redis script call per poll of settlement events in risk sync;
  - one Redis script for rate limit, key claim, order id and reserve at the gateway.
  - Measured on the same quiet machine: the ceiling went from 556 to 2,060 requests/s (1,030 new orders/s) and
    p50 latency from 58 to 11 ms, with every money invariant holding. Settlement became the next bottleneck.
  - Its full test and chaos verification had not finished, so it is not merged.
- **Paused** at the owner's request with everything pushed; [STATUS.md](STATUS.md) lists what is left.

## 12. Finishing: the paused work verified, and settlement batched (2026-12-24)

Two goals were set from what STATUS.md listed as left.

- **Goal 1: verify the throughput work of ADR 0020.**
  - Every live suite passed: 486 tests, 0 skipped.
  - The combined admission script was read against the guarantees of ADR 0013, 0016 and 0017, looking at what each lost
    reply or crash leaves behind. No defect was found. This was a second look by the people finishing the work, not an
    independent review.
- **Goal 2: settlement must keep up** ([ADR 0021](adr/0021-one-ledger-transaction-per-poll.md)).
  - A poll of engine events is now one ledger transaction instead of one per event.
  - Under the same load the backlog went from 53,852 and 61,127 events to 0 and 0.
  - The batch decides nothing unusual. It rolls back and lets the single-event code decide, so there is still one place
    that refuses to move money. A live test applies random streams both ways and compares every ledger table.
- **Found on the way:**
  - the load generator cancelled its last orders one after another, ran into its own deadline on a busy laptop, and
    reported a failed run although every balance was right;
  - `chaos.sh` and `smoke.sh` ignored `VORTEX_DB_NAME` in `.env`, which compose honours. They read an empty database and
    failed a healthy stack;
  - the metric for retried ledger transactions could only ever show 0;
  - Prometheus and Grafana, never checked live before: all 5 targets are scraped and every dashboard query returns data.
- **False alarms of our own making:** three gateway tests failed because their proxy connects to Redis database 0 while the
  rest of the run used another one. On database 0 they pass.

- **Fault injection on the finished code:** 15 scenarios, all with every money invariant intact. The PostgreSQL and
  settlement kills were repeated at ten times the load, because at the default load the kill had fallen between two ledger
  batches and proved little. Smoke test 72 of 72. One check in `s7b_kill_kafka_long`, known since 2026-12-21 to expect the
  wrong thing, was removed.
- **Caught by CI, not locally:** the new ledger test wrote order ids above 2^53, which broke the rebuild test in a shared
  database. Local runs gave each module its own database and hid it.
## 13. Measuring the final code (2026-12-24)

After the merge, every benchmark was run on the merged code with one script, `scripts/bench.sh`, which keeps the raw output
([raw/2026-12-24](benchmarks/raw/2026-12-24)). The snapshot-restore benchmark had never been recorded before.

- **A slowdown that was not in the code.** The matching core first gave 2.55M orders/s, half of the 5.05M recorded on this
  laptop on 2026-12-19. The code from before hardening, run in turn with the final code, gave the same 2.4 to 2.7M, and
  changing the garbage collector did not help. Windows battery saver was on. With it off both versions gave 3.7 to 3.9M.
  The laptop was still on battery, and the power mode of 2026-12-19 was not recorded, so the rest of the gap is unexplained.
- **A neighbour started in the middle.** Another project's container started during the second attempt and the matching core
  fell from 3.7M to about 2.1M. The matching, ladder, restore and WebSocket suites were run again on a machine with no other
  container.
- **Lesson:** write down the power mode and what else is running with every number.

## 14. Looking for the laptop's ceiling (2026-12-24)

- **A wrong claim, corrected.** 1,362 to 1,476 requests/s had been called the ceiling of this laptop. The load generator
  had only 32 connections, and each waits for its answer, so it could not ask for more. With 64, 128 and 256 connections
  the laptop gave 1,469, 1,631 and 1,676 (one run each). The last step doubles the waiting time for 3% more work: that is
  the ceiling. `scripts/ceiling.sh` repeats the sweep.
- **One change that helped.** The trade script in Redis makes 15 commands instead of 39
  ([ADR 0022](adr/0022-short-way-for-exact-amounts-in-the-trade-script.md)): 1,313 to 1,470 requests/s on average.
- **One that did not.** Two hot spots in a CPU profile of the gateway were removed and nothing changed, so the code was put
  back. A profile shows where CPU goes, not what the requests are waiting for.
- **A test that depended on the machine's mood.** The test that a write to an unreachable Kafka gives up in time failed on
  a busy laptop (3.6 to 4.9 s, limit 3 s). It also timed the loading of the Kafka client's classes. An untimed write now
  comes first; the next run measured 1.55 s. The limit is unchanged.
- **Lesson:** alternate the versions, and compare runs of the same age. A service that has just started uses about twice
  the CPU per request.

<!-- Sections 15+ are appended as each piece of work lands. -->

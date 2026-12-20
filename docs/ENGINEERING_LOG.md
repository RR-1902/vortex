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

<!-- Sections 3+ are appended as each piece of work lands. -->

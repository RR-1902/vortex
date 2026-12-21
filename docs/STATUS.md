# Project status and what is left

Snapshot taken 2026-12-21, when work was paused at the owner's request. Branch `production-hardening`,
pull request [RR-1902/vortex#1](https://github.com/RR-1902/vortex/pull/1) (draft, not merged into `main`).
The full story is in [ENGINEERING_LOG.md](ENGINEERING_LOG.md); decisions are in [adr/](adr/README.md).

## Where things stand

### Done and verified on this branch

| Area | State | Evidence |
| :--- | :--- | :--- |
| Money-path fixes from the initial review | Merged | ADRs 0011–0014; every fix has a test that failed first |
| Three independent reviews | All findings fixed and merged | ADRs 0016, 0017, 0019 |
| Running as services | Five services + topic provisioner from one image, compose stack, runbook | ADR 0015, [RUNBOOK.md](RUNBOOK.md) |
| Redis risk store rebuilt from the ledger | Merged | ADR 0018; `RiskStoreRebuildLiveTest`; chaos `s10_lose_redis` 49/49 |
| Bounded waits in outages, load generator that never loses an order | Merged | ADR 0018 |
| JVM tests | **442 run, 0 failures, 0 skipped** with live Kafka, PostgreSQL and Redis | run on the second PC, commit 043b959 |
| Frontend tests | 148 passed | `vortex-web`, `npm test` |
| Smoke test against a running stack | 72 of 72 | `scripts/smoke.sh` |
| Fault injection under load | Every scenario passes, incl. engine output rejected and Redis wiped | `scripts/chaos.sh`, [CHAOS.md](CHAOS.md) |
| Benchmarks, quiet machine | Matching core 4.64M orders/s; end to end 516–553 requests/s | README "Measured results", `benchmarks/results.json` |
| CI | Unit, live-infrastructure, frontend and image jobs; Pages deploy | `.github/workflows/` |

### Done, measured, **not yet verified**: branch `wip/throughput-adr-0020`

Reduces the number of fsynced Redis writes per order (ADR 0020 on that branch):

- risk sync applies a whole poll of settlement events in one Redis script call;
- the gateway does rate limit, key claim, order id and funds reserve in one Redis script, and stores the final
  response without waiting for Redis.

Measured on the quiet second PC, same load settings as the baseline (40 accounts, 32 connections, 10 s warm-up,
45 s), every money invariant held and 0 errors in every run:

| Target | Before | After |
| :--- | :--- | :--- |
| 200 requests/s | p50 54 ms, p99 77 ms | p50 10 ms, p99 48 ms |
| 1,000 requests/s | 543 achieved, p50 59 ms; risk sync 49,945 events behind | 1,000 achieved, p50 11 ms; risk sync 37 behind |
| 2,000 requests/s | 556 achieved, p50 58 ms | **2,060 achieved (1,030 new orders/s), p50 11 ms**; settlement now 114,790 events behind, drained in 52 s |

What is missing before it may be merged: the whole-reactor unit and `VORTEX_LIVE=1` suites on that branch, the
full chaos run (`scripts/chaos.sh` default scenarios plus `s7c_output_rejected` and `s10_lose_redis` on a stack
with its own `VORTEX_DB_NAME`), and an independent review of the combined admission script (it now carries the
intent/resume guarantees of ADR 0013 in one place). The work was stopped while the chaos run was in progress.

## Left to do, in order

1. **Finish `wip/throughput-adr-0020`**: run the suites and the chaos run, have it reviewed, merge into
   `production-hardening`, and move its numbers into the README as the headline figures.
2. **Settlement is the next ceiling** at about 1,000 new orders/s (it fell 114,790 events behind at a target of
   2,000 requests/s). Options to measure: group several events per database transaction while keeping
   exactly-once per event id and the durability barrier; a second settlement consumer is not possible on one
   ordered partition, so batching is the lever.
3. **Mark the pull request ready and merge it into `main`** (owner's decision). The GitGuardian check on the
   pull request flags a test placeholder in history, not a real secret; mark it as a test credential on the
   GitGuardian dashboard.
4. **Not production-grade yet**, as listed in the README:
   - single broker, single Redis and single PostgreSQL, with no failover;
   - no TLS and no authentication between services;
   - gRPC uses a custom codec;
   - `orderbook.diffs` grows without bound;
   - snapshots are taken on the matching thread;
   - host-level crashes (fsync of the Redis AOF, Kafka log and PostgreSQL WAL) and network partitions are not
     fault-injected.
5. **Frontend**: the owner is taking the UI over. The research brief for it is
   [design/INSPIRATION.md](design/INSPIRATION.md) (references, glass system spec, three logo concepts, loader
   patterns, a 60-question rubric). The live API client already handles amounts above 2^53 exactly.

## Environment notes for whoever picks this up

- **No JDK is needed.** `sh scripts/mvn-docker.sh test` runs Maven in a Java 25 container; prefix
  `VORTEX_LIVE=1` for the live tests against `docker compose up -d kafka postgres redis`.
- **Database separation.** The JVM live tests and a running stack should not share a ledger database: the
  rebuild tool rightly refuses a ledger containing test accounts. Use `VORTEX_DB_NAME`.
- **Existing local networks.** After pulling, run `docker compose --profile app down` once (no `-v`) before
  `up`: the project network now has a fixed subnet (172.30.250.0/24) with fixed addresses for web, Kafka,
  PostgreSQL and Redis.
- **What is running.** All Vortex containers are stopped on both machines; volumes, images and data are kept.

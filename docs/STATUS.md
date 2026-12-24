# Project status and what is left

Updated 2026-12-24.
The full story is in [ENGINEERING_LOG.md](ENGINEERING_LOG.md); decisions are in [adr/](adr/README.md).

## Where things stand

### Done by 2026-12-21

| Area | State | Evidence |
| :--- | :--- | :--- |
| Money-path fixes from the initial review | Merged | ADRs 0011–0014; every fix has a test that failed first |
| Three independent reviews | All findings fixed and merged | ADRs 0016, 0017, 0019 |
| Running as services | Five services + topic provisioner from one image, compose stack, runbook | ADR 0015, [RUNBOOK.md](RUNBOOK.md) |
| Redis risk store rebuilt from the ledger | Merged | ADR 0018; `RiskStoreRebuildLiveTest`; chaos `s10_lose_redis` 49/49 |
| Bounded waits in outages, load generator that never loses an order | Merged | ADR 0018 |
| JVM tests | **442 run, 0 failures, 0 skipped** with live Kafka, PostgreSQL and Redis | run on the second PC, commit 043b959 |
| Frontend tests | 165 passed | `vortex-web`, `npm test` |
| Smoke test against a running stack | 72 of 72 | `scripts/smoke.sh` |
| Fault injection under load | Every scenario passes, incl. engine output rejected and Redis wiped | `scripts/chaos.sh`, [CHAOS.md](CHAOS.md) |
| Benchmarks, quiet machine | Matching core 4.64M orders/s; end to end 516–553 requests/s | README "Measured results", `benchmarks/results.json` |
| CI | Unit, live-infrastructure, frontend and image jobs; Pages deploy | `.github/workflows/` |

### Finished on 2026-12-24

| Area | State | Evidence |
| :--- | :--- | :--- |
| Fewer fsynced Redis writes per order | Verified | [ADR 0020](adr/0020-one-fsync-per-step-batch-risk-sync-and-one-step-admission.md): 556 to 2,060 requests/s on the quiet second PC |
| Settlement keeps up with the load | Verified | [ADR 0021](adr/0021-one-ledger-transaction-per-poll.md): backlog after 45 s of load 53,852 and 61,127 events before, 0 and 0 after |
| Cheaper trade script in Redis | Verified | [ADR 0022](adr/0022-short-way-for-exact-amounts-in-the-trade-script.md): 1,313 to 1,470 requests/s on average on the laptop, four runs each |
| JVM tests | **497 run, 0 failures, 0 skipped** with live Kafka, PostgreSQL and Redis | `VORTEX_LIVE=1 sh scripts/mvn-docker.sh test` |
| Fault injection and smoke test on the final code | 15 scenarios, every money invariant held; smoke test 72 of 72 | [CHAOS.md](CHAOS.md) |
| Benchmarks on the final code | Every suite run with one script, raw output kept | `scripts/bench.sh`, [benchmarks/raw/2026-12-24](benchmarks/raw/2026-12-24) |
| Prometheus and Grafana | Checked live: 5 of 5 targets scraped, every dashboard query returns data | [RUNBOOK.md](RUNBOOK.md) |

How the system works, in one page: [HOW_IT_WORKS.md](HOW_IT_WORKS.md). Every benchmark: [benchmarks/RESULTS.md](benchmarks/RESULTS.md).

## Known limits

1. **Throughput above 2,060 requests/s is not measured.** The laptop saturates at 1,400 to 1,700 requests/s. ADRs 0021 and
   0022 were not run on the faster machine that reached 2,060.
2. **The combined admission script had no independent review.** It was read again while finishing the work, and the live
   suites and fault injection pass.
3. **Not production-grade**, as listed in the README:
   - single broker, single Redis and single PostgreSQL, with no failover;
   - no TLS and no authentication between services;
   - gRPC uses a custom codec;
   - `orderbook.diffs` grows without bound;
   - snapshots are taken on the matching thread;
   - host-level crashes and network partitions are not fault-injected.
4. **Frontend**: the Lighthouse and frame-time figures in `vortex-web/DESIGN.md` predate the current design and need a new run; Safari, Firefox and a real phone were not tested.

## Environment notes for whoever picks this up

- **No JDK is needed.** `sh scripts/mvn-docker.sh test` runs Maven in a Java 25 container; prefix
  `VORTEX_LIVE=1` for the live tests against `docker compose up -d kafka postgres redis`.
- **Database separation.** The JVM live tests and a running stack should not share a ledger database: the
  rebuild tool rightly refuses a ledger containing test accounts. Use `VORTEX_DB_NAME`.
- **Existing local networks.** After pulling, run `docker compose --profile app down` once (no `-v`) before
  `up`: the project network now has a fixed subnet (172.30.250.0/24) with fixed addresses for web, Kafka,
  PostgreSQL and Redis.

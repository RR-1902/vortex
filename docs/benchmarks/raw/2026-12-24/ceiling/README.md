# Ceiling runs, 2026-12-24

Intel i5-1345U laptop on its charger, 128 accounts, closed loop, 10 s warm-up and 20 s measured per run, 20 s pause
between runs, `scripts/ceiling.sh`. Each folder has one line per run in `summary.txt` and the load generator's full
output beside it. The containers of another project were nearly idle; they are listed as `other-1` and `other-2`.

| Folder | A | B |
| :--- | :--- | :--- |
| `trade-script` | risk sync as on `main` before ADR 0022 | risk sync with ADR 0022 |
| `gateway-experiment` | gateway as on `main` | gateway that verified the token once and fetched order events in groups; **not kept**, see ADR 0022 |
| `sweep` | 32, 64, 128 and 256 connections, one run each, without ADR 0022 | |

`summary.txt` names the commit of the script. The gateway of the experiment was never committed.

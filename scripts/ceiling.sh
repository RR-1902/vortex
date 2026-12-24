#!/usr/bin/env sh
# Finds what this machine can sustain end to end, and compares two images of one service at that load.
#   scripts/ceiling.sh <output folder> sweep                     closed loop at 32, 64, 128, 256 connections
#   scripts/ceiling.sh <output folder> compare <image A> <image B> [service]
#       alternates A B B A A B B A in <service> (default risk-sync), at VORTEX_CEILING_CONNECTIONS (default 128)
# Needs .env and the app images (docs/RUNBOOK.md). Every run ends by checking the money invariants; the script stops at
# the first run that fails. Each result line has the CPU time the stack spent per request (from the containers' cgroups,
# warm-up included, load generator excluded), which says more than requests/s on a machine whose clock speed changes.
set -eu
cd "$(dirname "$0")/.."
OUT="${1:?usage: scripts/ceiling.sh <output folder> sweep|compare ...}"; MODE="${2:?sweep or compare}"
mkdir -p "$OUT"
export VORTEX_LOAD_ACCOUNTS=128 VORTEX_LOAD_RATE=0 VORTEX_LOAD_WARMUP_SECONDS=10 VORTEX_LOAD_DURATION_SECONDS=20
export VORTEX_DEMO_SESSIONS_PER_MINUTE=2000
COOL="${VORTEX_CEILING_COOLDOWN_SECONDS:-20}"
SERVICES="gateway matching settlement risk-sync market-data"
STACK="vortex-redis vortex-kafka vortex-postgres vortex-gateway-1 vortex-matching-1 vortex-settlement-1 vortex-risk-sync-1 vortex-market-data-1"

cpu() {
  for c in $STACK; do
    echo "$c $(MSYS_NO_PATHCONV=1 docker exec "$c" cat /sys/fs/cgroup/cpu.stat | awk '/^usage_usec/ {print $2}')"
  done
}
field() { grep -o "\"$2\":[0-9.a-z]*" "$1" | head -1 | cut -d: -f2; }

run() { # name, connections
  sleep "$COOL"
  f="$OUT/$1.txt"
  others="$(docker stats --no-stream --format '{{.Name}}={{.CPUPerc}}' | grep -v '^vortex' | tr '\n' ' ')"
  cpu > "$OUT/.before"
  VORTEX_LOAD_CONNECTIONS="$2" docker compose --profile app --profile load run --rm --no-deps loadgen > "$f" 2>&1 ||
    { echo "FAILED: $1"; tail -5 "$f"; exit 1; }
  cpu > "$OUT/.after"
  rps="$(field "$f" requestsPerSecond)"
  {
    printf '%s connections=%s requests/s=%s p50=%s p99=%s moneyChecks=%s cpu-us/request: ' \
      "$1" "$2" "$rps" "$(field "$f" p50)" "$(field "$f" p99)" "$(field "$f" allHeld)"
    paste -d' ' "$OUT/.before" "$OUT/.after" | awk -v n="$rps" -v s=30 '
      { d = ($4 - $2) / (n * s); t += d; sub("^vortex-", "", $1); sub("-1$", "", $1); printf "%s=%.0f ", $1, d }
      END { printf "total=%.0f", t }'
    echo " others: ${others:-none}"
  } | tee -a "$OUT/summary.txt"
}

{ echo "commit $(git rev-parse HEAD)"; date -u +%Y-%m-%dT%H:%M:%SZ
  docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes, Docker {{.ServerVersion}}'; } | tee -a "$OUT/summary.txt"
# shellcheck disable=SC2086
docker compose --profile app up -d --no-build --wait $SERVICES
case "$MODE" in
  sweep)
    run warmup 32
    for c in 32 64 128 256; do run "sweep-$c" "$c"; done ;;
  compare)
    A="${3:?image A}"; B="${4:?image B}"; SVC="${5:-risk-sync}"; n=0
    for v in warmup A B B A A B B A; do
      if [ "$v" = B ]; then image="$B"; else image="$A"; fi
      printf 'services:\n  %s:\n    image: %s\n' "$SVC" "$image" > "$OUT/override.yml"
      docker compose -f docker-compose.yml -f "$OUT/override.yml" --profile app up -d --no-build --no-deps --wait "$SVC"
      run "compare-$n-$v" "${VORTEX_CEILING_CONNECTIONS:-128}"; n=$((n + 1))
    done ;;
  *) echo "unknown mode: $MODE" >&2; exit 2 ;;
esac
echo "raw output in $OUT"

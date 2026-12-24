#!/usr/bin/env sh
# Runs every benchmark on the current checkout and keeps the raw output, one file per run.
#   scripts/bench.sh <output folder> [core|ladder|restore|websocket|load ...]     default: all of them
# Run it on a machine that is doing nothing else. "load" needs a .env (see docs/RUNBOOK.md) and starts the app profile.
set -eu
cd "$(dirname "$0")/.."
OUT="${1:?usage: scripts/bench.sh <output folder> [suite ...]}"; shift
[ $# -gt 0 ] || set -- core ladder restore websocket load
mkdir -p "$OUT"

VORTEX_BENCH_IMAGE="${VORTEX_BENCH_IMAGE:-vortex/app:local}"
bench() { # name, docker options, class and arguments
  name="$1"; opts="$2"; shift 2
  echo "== $name"
  # shellcheck disable=SC2086
  docker run --rm --name vortex-bench $opts "$VORTEX_BENCH_IMAGE" "$@" > "$OUT/$name.txt" 2>&1 ||
    { echo "FAILED: $name"; tail -5 "$OUT/$name.txt"; exit 1; }
}

{
  echo "commit $(git rev-parse HEAD)"
  git diff --quiet HEAD || echo "with uncommitted changes"
  date -u +%Y-%m-%dT%H:%M:%SZ
  docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes, Docker {{.ServerVersion}}'
  echo "other containers running at the start:"
  docker ps --format '{{.Names}}' | grep -v '^vortex' || echo none
} > "$OUT/environment.txt"

for suite in "$@"; do
  case "$suite" in
    core) for i in 1 2 3 4 5; do bench "core-$i" "--cpus 4 --memory 4g" com.vortex.matching.bench.MatchingEngineBenchmark; done ;;
    ladder) for i in 1 2 3; do bench "ladder-$i" "--cpus 4 --memory 4g" com.vortex.matching.bench.LadderDepthBenchmark; done ;;
    restore) for i in 1 2 3; do bench "restore-$i" "--cpus 4 --memory 4g" com.vortex.matching.bench.RestoreDepthBenchmark; done ;;
    websocket) for i in 1 2 3; do
        bench "websocket-$i" "--memory 6g --ulimit nofile=65536:65536" com.vortex.marketdata.NettyWebSocketLoadBenchmark 10000 60 10
      done ;;
    load)
      docker compose --profile app up -d --wait gateway matching settlement risk-sync market-data
      export VORTEX_LOAD_ACCOUNTS=40 VORTEX_LOAD_CONNECTIONS=32 VORTEX_LOAD_WARMUP_SECONDS=10 VORTEX_LOAD_DURATION_SECONDS=45
      # The first run only warms the JVMs up; it is kept but not reported.
      for run in warmup:1000 1:200 1:1000 1:2000 2:200 2:1000 2:2000; do
        name="load-${run#*:}-${run%%:*}"
        echo "== $name"
        VORTEX_LOAD_RATE="${run#*:}" docker compose --profile app --profile load run --rm --no-deps loadgen \
          > "$OUT/$name.txt" 2>&1 || { echo "FAILED: $name"; tail -5 "$OUT/$name.txt"; exit 1; }
      done ;;
    *) echo "unknown suite: $suite" >&2; exit 2 ;;
  esac
done
echo "raw output in $OUT"

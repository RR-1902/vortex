#!/usr/bin/env sh
# Runs Maven inside a Java 25 container attached to the compose network, so the build needs no local JDK
# and the live tests reach Kafka, PostgreSQL and Redis by service name.
#   scripts/mvn-docker.sh test                         # unit tests (live tests skip themselves)
#   VORTEX_LIVE=1 scripts/mvn-docker.sh test           # everything, against `docker compose up -d kafka postgres redis`
set -eu
ROOT="$(cd "$(dirname "$0")/.." && pwd -W 2>/dev/null || cd "$(dirname "$0")/.." && pwd)"
if [ -f "$ROOT/.env" ]; then set -a; . "$ROOT/.env"; set +a; fi
NET_ARGS=""
if docker network inspect vortex_default >/dev/null 2>&1; then NET_ARGS="--network vortex_default"; fi
MSYS_NO_PATHCONV=1 exec docker run --rm $NET_ARGS \
  -v "$ROOT:/src" -v vortex-m2:/root/.m2 -w /src \
  -e VORTEX_LIVE="${VORTEX_LIVE:-}" \
  -e VORTEX_KAFKA_BOOTSTRAP="${VORTEX_KAFKA_BOOTSTRAP_IN_NETWORK:-kafka:29092}" \
  -e VORTEX_DB_URL="${VORTEX_DB_URL_IN_NETWORK:-jdbc:postgresql://postgres:5432/vortex}" \
  -e VORTEX_DB_USER="${VORTEX_DB_USER:-vortex}" -e VORTEX_DB_PASSWORD="${VORTEX_DB_PASSWORD:-}" \
  -e VORTEX_REDIS_URL="${VORTEX_REDIS_URL_IN_NETWORK:-redis://redis:6379}" \
  ${VORTEX_DOCKER_ARGS:-} \
  eclipse-temurin:25-jdk sh ./mvnw -B -ntp "$@"

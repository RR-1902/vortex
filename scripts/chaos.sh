#!/usr/bin/env sh
# Fault injection against the running stack (docker compose --profile app up -d): kill, pause and restart real
# containers while orders flow, then check through public surfaces that no money was created, lost or left
# locked. See docs/CHAOS.md for what each scenario does and what a failure means.
#
#   sh scripts/chaos.sh                      every scenario, in order
#   sh scripts/chaos.sh s5_kill_postgres     one scenario (any number of names)
#   sh scripts/chaos.sh list                 the scenario names (the last four only run when named)
#   sh scripts/chaos.sh s10_lose_redis       Redis emptied (FLUSHALL in vortex-redis) and rebuilt from the ledger
#   sh scripts/chaos.sh reset                move the app services to a fresh topic suffix + symbol id (clean book)
#   sh scripts/chaos.sh snapshot_interval 500    recreate matching with that VORTEX_SNAPSHOT_INTERVAL
#
# Prints one PASS/FAIL line per check and exits non-zero if any check failed. INFO lines are observations, not
# checks. Evidence (request logs, service logs since the scenario began) is kept under $CHAOS_OUT when a
# scenario fails.
#
# Needs: POSIX sh, awk, curl, docker (compose v2). The gateway must run with VORTEX_DEMO_MODE=true. The
# stack must be dedicated to the test: one symbol, nobody else trading it, and an empty book before each
# scenario (run "reset" if it is not).
#
# IT KILLS CONTAINERS. Never point it at a stack whose data matters.
#
# Overrides (defaults match docker-compose.yml):
#   CHAOS_COMPOSE        compose command, default "docker compose --profile app"
#   CHAOS_GATEWAY, CHAOS_MARKET_DATA, CHAOS_MATCHING_OPS, CHAOS_SETTLEMENT_OPS, CHAOS_RISK_OPS
#   CHAOS_MID            mid price the load trades around (default 10000)
#   CHAOS_OUT            where evidence goes (default: a new directory under $TMPDIR)
#   CHAOS_KEEP=1         keep the evidence of passing scenarios too
#   CHAOS_EXPECT_SNAPSHOT=1   s1 fails unless the engine resumed from a snapshot (start offset > 0)
#   CHAOS_LG_ACCOUNTS / CHAOS_LG_RATE / CHAOS_LG_CONNECTIONS   load generator size (10 / 150 / 4)
#   CHAOS_WORKERS / CHAOS_ACCOUNTS   curl driver size (6 workers / 8 accounts)
#   TMPDIR
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT" || exit 2

GATEWAY="${CHAOS_GATEWAY:-http://127.0.0.1:8080}"
MARKET_DATA="${CHAOS_MARKET_DATA:-http://127.0.0.1:8081}"
MATCHING_OPS="${CHAOS_MATCHING_OPS:-http://127.0.0.1:8082}"
SETTLEMENT_OPS="${CHAOS_SETTLEMENT_OPS:-http://127.0.0.1:8083}"
RISK_OPS="${CHAOS_RISK_OPS:-http://127.0.0.1:8084}"
COMPOSE="${CHAOS_COMPOSE:-docker compose --profile app}"
MID="${CHAOS_MID:-10000}"
LG_ACCOUNTS="${CHAOS_LG_ACCOUNTS:-10}"
LG_RATE="${CHAOS_LG_RATE:-150}"
LG_CONNECTIONS="${CHAOS_LG_CONNECTIONS:-4}"
WORKERS="${CHAOS_WORKERS:-6}"
DRIVER_ACCOUNTS="${CHAOS_ACCOUNTS:-8}"
RUN="chaos-$(date +%s)-$$"
OUT="${CHAOS_OUT:-${TMPDIR:-/tmp}/vortex-$RUN}"

SCENARIOS="s0_baseline s1_kill_matching s1b_crash_matching_supervised s2_kill_settlement s3_kill_risk_sync s4_kill_gateway s5_kill_postgres s6_kill_redis s7_kill_kafka s8a_pause_settlement s8b_pause_kafka s9_kill_everything"

# Runnable by name only: s7b takes seven minutes; probe_loadgen leaves orders behind;
# s10 empties the project's Redis (FLUSHALL) and needs an image that contains the rebuild tool.
EXTRA_SCENARIOS="s7b_kill_kafka_long s7c_output_rejected probe_loadgen s10_lose_redis"

FAILED=0
CHECKS=0
pass() { CHECKS=$((CHECKS + 1)); printf 'PASS  %s\n' "$1"; }
fail() { CHECKS=$((CHECKS + 1)); FAILED=$((FAILED + 1)); printf 'FAIL  %s\n' "$1"; [ $# -gt 1 ] && printf '      %s\n' "$2"; return 0; }
info() { printf 'INFO  %s\n' "$1"; }
# check <description> <actual> <expected>
check() { if [ "$2" = "$3" ]; then pass "$1"; else fail "$1" "expected: $3 | got: $2"; fi; }

# ---- small helpers (the same conventions as smoke.sh) ----------------------------------------------------------
http() { # http <method> <url> [curl args...] -> body on stdout, status in $OUT/status
  _m="$1"; _u="$2"; shift 2
  curl -sS -m 20 -o "$OUT/body" -w '%{http_code}' -X "$_m" "$@" "$_u" > "$OUT/status" 2> "$OUT/curl.err" || echo 000 > "$OUT/status"
  cat "$OUT/body" 2>/dev/null
}
status() { cat "$OUT/status"; }
num() { printf '%s' "$1" | sed -n 's/.*"'"$2"'":\(-\{0,1\}[0-9][0-9]*\).*/\1/p' | head -n 1; }
str() { printf '%s' "$1" | sed -n 's/.*"'"$2"'":"\([^"]*\)".*/\1/p' | head -n 1; }
wait_for() { # wait_for <seconds> <command...>
  _t="$1"; shift
  _end=$(( $(date +%s) + _t ))
  while :; do
    if "$@" > /dev/null 2>&1; then return 0; fi
    [ "$(date +%s)" -ge "$_end" ] && return 1
    sleep 0.5 2>/dev/null || sleep 1
  done
}
healthy() { [ "$(curl -s -m 5 -o /dev/null -w '%{http_code}' "$1")" = "200" ]; }
metric() { curl -s -m 5 "$1" | sed -n 's/^'"$2"'\({[^}]*}\)\{0,1\} \(.*\)$/\2/p' | head -n 1; }
now_utc() { date -u +%Y-%m-%dT%H:%M:%SZ; }
psql_q() { MSYS_NO_PATHCONV=1 docker exec "$C_POSTGRES" psql -U "$DB_USER" -d "$DB_NAME" -At -F ' ' -c "$1" 2>> "$OUT/psql.err" | tr -d '\r'; }
rcli() { MSYS_NO_PATHCONV=1 docker exec "$C_REDIS" redis-cli "$@" 2>> "$OUT/redis.err" | tr -d '\r'; }
csv() { printf '%s' "$1" | tr -s ' \n' ',,' | sed 's/^,//; s/,$//'; }

# ---- containers -------------------------------------------------------------------------------------------------
cid() { $COMPOSE ps -aq "$1" 2>/dev/null | head -n 1; }
container_of() {
  case "$1" in
    kafka) echo "$C_KAFKA" ;; postgres) echo "$C_POSTGRES" ;; redis) echo "$C_REDIS" ;;
    gateway) echo "$C_GATEWAY" ;; matching) echo "$C_MATCHING" ;; settlement) echo "$C_SETTLEMENT" ;;
    risk-sync) echo "$C_RISK" ;; market-data) echo "$C_MD" ;; web) echo "$C_WEB" ;;
  esac
}
APP_SERVICES="gateway matching settlement risk-sync market-data"
INFRA_SERVICES="kafka postgres redis"
resolve_containers() {
  C_KAFKA="$(cid kafka)"; C_POSTGRES="$(cid postgres)"; C_REDIS="$(cid redis)"; C_GATEWAY="$(cid gateway)"
  C_MATCHING="$(cid matching)"; C_SETTLEMENT="$(cid settlement)"; C_RISK="$(cid risk-sync)"; C_MD="$(cid market-data)"
  C_WEB="$(cid web)"
  for _s in $INFRA_SERVICES $APP_SERVICES; do
    [ -n "$(container_of "$_s")" ] || { echo "ABORT no container for service $_s via: $COMPOSE ps -aq $_s"; exit 2; }
  done
}
state_of() { docker inspect -f '{{.State.Status}}' "$1" 2>/dev/null; }
restarts_of() { docker inspect -f '{{.RestartCount}}' "$1" 2>/dev/null; }
started_at() { docker inspect -f '{{.State.StartedAt}}' "$1" 2>/dev/null; }
is_running() { [ "$(docker inspect -f '{{.State.Running}} {{.State.Paused}}' "$1" 2>/dev/null)" = "true false" ]; }
restart_counts() { for _s in $APP_SERVICES; do printf '%s=%s ' "$_s" "$(restarts_of "$(container_of "$_s")")"; done; }

# Whatever a scenario did, leave nothing paused or stopped behind (also runs when the script is interrupted).
restore_all() {
  for _s in $INFRA_SERVICES; do
    _c="$(container_of "$_s")"
    [ "$(docker inspect -f '{{.State.Paused}}' "$_c" 2>/dev/null)" = "true" ] && { docker unpause "$_c" > /dev/null 2>&1; info "restore: unpaused $_s"; }
    [ "$(state_of "$_c")" = "running" ] || { docker start "$_c" > /dev/null 2>&1; info "restore: started $_s"; }
  done
  for _s in $APP_SERVICES web; do
    _c="$(container_of "$_s")"; [ -n "$_c" ] || continue
    # s10 emptied Redis and the rebuild has not run: starting these now would trade on empty balances.
    if [ "${REDIS_LOST:-0}" = "1" ]; then
      case "$_s" in gateway|settlement|risk-sync) info "restore: NOT starting $_s: Redis was emptied and not rebuilt (run the rebuild first: docs/CHAOS.md, s10)"; continue ;; esac
    fi
    [ "$(docker inspect -f '{{.State.Paused}}' "$_c" 2>/dev/null)" = "true" ] && { docker unpause "$_c" > /dev/null 2>&1; info "restore: unpaused $_s"; }
    case "$(state_of "$_c")" in running|restarting) ;; *) docker start "$_c" > /dev/null 2>&1; info "restore: started $_s" ;; esac
  done
}
# Only this compose project's load generator container, never anything else on the host.
remove_loadgen() {
  [ -n "${PROJECT:-}" ] || return 0
  for _c in $(docker ps -aq --filter "label=com.docker.compose.project=$PROJECT" --filter "label=com.docker.compose.service=loadgen" 2>/dev/null); do docker rm -f "$_c" > /dev/null 2>&1; done
}
on_exit() {
  touch "$OUT/stop" 2>/dev/null
  [ -n "${LG_PID:-}" ] && kill "$LG_PID" 2>/dev/null
  remove_loadgen
  restore_all > /dev/null 2>&1
  rm -f "$OUT"/*/accts* "$OUT"/*/*.cfg 2>/dev/null   # bearer tokens
}

# ---- stack state ------------------------------------------------------------------------------------------------
all_ready() {
  healthy "$GATEWAY/ready" && healthy "$MARKET_DATA/ready" && healthy "$MATCHING_OPS/ready" \
    && healthy "$SETTLEMENT_OPS/ready" && healthy "$RISK_OPS/ready"
}
lags() {
  printf 'engine=%s settlement=%s risk-sync=%s intents=%s' \
    "$(metric "$MATCHING_OPS/metrics" vortex_matching_input_lag)" \
    "$(metric "$SETTLEMENT_OPS/metrics" vortex_settlement_consumer_lag)" \
    "$(metric "$RISK_OPS/metrics" vortex_risk_sync_consumer_lag)" \
    "$(metric "$GATEWAY/metrics" vortex_gateway_pending_intents)"
}
ZERO_LAGS='engine=0 settlement=0 risk-sync=0 intents=0'
drained() { [ "$(lags)" = "$ZERO_LAGS" ] && sleep 1 && [ "$(lags)" = "$ZERO_LAGS" ]; }
book() { curl -s -m 10 "$MARKET_DATA/v1/orderbook/$SYMBOL?depth=100000"; }
book_empty() { book | grep -q '"bids":\[\],"asks":\[\]}'; }
# book_side <json> <bids|asks> -> one "price qty" line per level
book_side() {
  if [ "$2" = "bids" ]; then _x="$(printf '%s' "$1" | sed 's/.*"bids":\[\(.*\)\],"asks":.*/\1/')"
  else _x="$(printf '%s' "$1" | sed 's/.*"asks":\[\(.*\)\]}.*/\1/')"; fi
  printf '%s' "$_x" | tr ']' '\n' | tr -d '[' | sed 's/^,//' | awk -F, 'NF == 2 { print $1, $2 }'
}

# settle <label>: every service ready again, then all lags and pending intents at zero.
settle() {
  if wait_for 300 all_ready; then pass "$1: every service answers /ready again"; else
    fail "$1: every service answers /ready again" "gateway $(curl -s -m 5 -o /dev/null -w '%{http_code}' "$GATEWAY/ready") market-data $(curl -s -m 5 -o /dev/null -w '%{http_code}' "$MARKET_DATA/ready") matching $(curl -s -m 5 -o /dev/null -w '%{http_code}' "$MATCHING_OPS/ready") settlement $(curl -s -m 5 -o /dev/null -w '%{http_code}' "$SETTLEMENT_OPS/ready") risk-sync $(curl -s -m 5 -o /dev/null -w '%{http_code}' "$RISK_OPS/ready")"; fi
  if wait_for 300 drained; then pass "$1: engine, settlement and risk-sync lag and pending intents are back to 0"; else
    fail "$1: engine, settlement and risk-sync lag and pending intents are back to 0" "$(lags)"; fi
}

# ---- accounts ---------------------------------------------------------------------------------------------------
# new_session <file>: one funded demo account; appends "accountId token" to the file
new_session() {
  _try=0
  while :; do
    _r="$(http POST "$GATEWAY/v1/demo/session")"
    if [ "$(status)" = "200" ]; then
      printf '%s %s\n' "$(num "$_r" accountId)" "$(str "$_r" token)" >> "$1"; return 0
    fi
    _try=$((_try + 1)); [ "$_try" -ge 30 ] && return 1
    sleep 2
  done
}
ids_of() { awk '{ print $1 }' "$1" | tr '\n' ' '; }

# ---- request batches: one curl process per batch, one line of result per request ----------------------------
# Request lines ("meta") are:  key accountId kind(P|C) side price qty targetOrderId
# Result lines add:            httpCode orderId errorCode seconds   ("-" where there is none; 000 = no HTTP answer)
BATCH_AWK='
function q(s) { return "\\\"" s "\\\"" }
function block(method, url, token, key, body) {
  if (blocks++ > 0) print "next"
  print "url = \"" url "\""
  print "request = \"" method "\""
  print "header = \"Authorization: Bearer " token "\""
  print "header = \"Idempotency-Key: " key "\""
  if (body != "") { print "header = \"Content-Type: application/json\""; print "data = \"" body "\"" }
  print "silent"
  print "max-time = 9"
  print "connect-timeout = 2"
  print "write-out = \"\\n@@ " key " %{http_code} %{time_total}\\n\""
}
function emit(key, acct, kind, side, price, qty, target) {
  if (kind == "P") {
    block("POST", gw "/v1/orders", tok[acct], key, "{" q("symbol") ":" q(sym) "," q("side") ":" q(side) "," q("orderType") ":" q("LIMIT") "," q("timeInForce") ":" q("GTC") "," q("stpMode") ":" q("CANCEL_RESTING") "," q("price") ":" price "," q("quantity") ":" qty "}")
  } else {
    block("DELETE", gw "/v1/orders/" target "?symbol=" sym, tok[acct], key, "")
  }
  print key, acct, kind, side, price, qty, target > metafile
}
'
# Generates one round of a worker: np passive orders, nx crossing ones, up to nc cancels of its oldest orders.
ROUND_AWK="$BATCH_AWK"'
BEGIN { srand(seed) }
FILENAME == acctfile { n++; id[n] = $1; tok[$1] = $2; next }
{ m++; ooid[m] = $1; oacct[m] = $2 }
END {
  k = 0
  for (i = 1; i <= np + nx; i++) {
    a = id[int(rand() * n) + 1]; buy = (rand() < 0.5); cross = (i > np)
    off = int(rand() * spread) + 1
    price = mid + ((buy == cross) ? off : -off)
    emit(prefix "-" (++k), a, "P", buy ? "BUY" : "SELL", price, int(rand() * maxq) + 1, "-")
  }
  for (i = 1; i <= nc && i <= m; i++) emit(prefix "-" (++k), oacct[i], "C", "-", "-", "-", ooid[i])
}
'
# Re-sends request lines exactly as they were (same key, same body): a client retry.
REPLAY_AWK="$BATCH_AWK"'
FILENAME == acctfile { tok[$1] = $2; next }
{ emit($1, $2, $3, $4, $5, $6, $7) }
'
PARSE_AWK='
{ sub(/\r$/, "") }
FILENAME == metafile { n++; k[n] = $1; meta[$1] = $0; next }
/^@@ / { code[$2] = $3; secs[$2] = $4; body[$2] = last; last = ""; next }
$0 != "" { last = $0 }
END {
  for (i = 1; i <= n; i++) {
    key = k[i]; c = (key in code) ? code[key] : "000"; b = body[key]; oid = "-"; err = "-"; t = (key in secs && secs[key] != "") ? secs[key] : "-"
    if (match(b, /"orderId":[0-9]+/)) oid = substr(b, RSTART + 10, RLENGTH - 10)
    if (match(b, /"error":"[^"]*"/)) err = substr(b, RSTART + 9, RLENGTH - 10)
    print meta[key], c, oid, err, t
  }
}
'
# run_batch <name>: sends $D/<name>.cfg (its meta is $D/<name>.meta), writes result lines to $D/<name>.res
run_batch() {
  curl -K - < "$D/$1.cfg" > "$D/$1.out" 2>> "$D/curl.err"
  awk -v metafile="$D/$1.meta" "$PARSE_AWK" "$D/$1.meta" "$D/$1.out" > "$D/$1.res"
}
# replay <request-lines file> <name>: sends the same requests again
replay() {
  : > "$D/$2.meta"
  awk -v acctfile="$D/accts.all" -v metafile="$D/$2.meta" -v gw="$GATEWAY" -v sym="$SYMBOL" "$REPLAY_AWK" "$D/accts.all" "$1" > "$D/$2.cfg"
  run_batch "$2"
}

# ---- load: the curl driver --------------------------------------------------------------------------------------
# For scenarios in which the gateway itself fails or answers 503: every request and its answer is recorded, so
# requests with an unknown outcome can be retried and reconciled afterwards (the Java load generator cannot).
driver_worker() { # driver_worker <index> <end epoch>
  _w="$1"; _r=0; : > "$D/w$_w.open"; : > "$D/w$_w.req"
  while [ "$(date +%s)" -lt "$2" ] && [ ! -f "$OUT/stop" ]; do
    _r=$((_r + 1))
    awk -v acctfile="$D/w$_w.accts" -v metafile="$D/w$_w.meta" -v gw="$GATEWAY" -v sym="$SYMBOL" -v mid="$MID" \
        -v spread=50 -v maxq=5 -v np=2 -v nx=1 -v nc=2 -v seed="$(( $$ + _w * 100003 + _r * 7919 ))" \
        -v prefix="$RUN-$SCN-w$_w-r$_r" "$ROUND_AWK" "$D/w$_w.accts" "$D/w$_w.open" > "$D/w$_w.cfg"
    run_batch "w$_w"
    cat "$D/w$_w.res" >> "$D/w$_w.req"
    { tail -n +3 "$D/w$_w.open"; awk '$3 == "P" && $8 == "202" { print $9, $2 }' "$D/w$_w.res"; } > "$D/w$_w.open.new"
    mv "$D/w$_w.open.new" "$D/w$_w.open"
    sleep 0.2 2>/dev/null || sleep 1
  done
}
driver_start() { # driver_start <seconds>
  : > "$D/accts"
  _i=0
  while [ "$_i" -lt "$DRIVER_ACCOUNTS" ]; do
    new_session "$D/accts" || { fail "driver: $DRIVER_ACCOUNTS funded demo accounts" "POST /v1/demo/session answered $(status)"; return 1; }
    _i=$((_i + 1))
  done
  cat "$D/accts" >> "$D/accts.all"
  _w=0
  while [ "$_w" -lt "$WORKERS" ]; do
    # every worker trades all the accounts, so orders cross between workers
    cp "$D/accts" "$D/w$_w.accts"
    _w=$((_w + 1))
  done
  _end=$(( $(date +%s) + $1 ))
  DRIVER_PIDS=""
  _w=0
  while [ "$_w" -lt "$WORKERS" ]; do
    driver_worker "$_w" "$_end" &
    DRIVER_PIDS="$DRIVER_PIDS $!"
    _w=$((_w + 1))
  done
  info "driver: $WORKERS workers, $DRIVER_ACCOUNTS accounts ($(ids_of "$D/accts")), $1 s"
}
driver_wait() {
  for _p in $DRIVER_PIDS; do wait "$_p" 2>/dev/null; done
  cat "$D"/w*.req > "$D/driver.req" 2>/dev/null
  info "driver: $(awk '{ c[$3 " " $8]++ } END { for (x in c) printf "%s=%d  ", x, c[x] }' "$D/driver.req") (kind httpCode=count; 000 = no answer)"
  info "driver: errors by code: $(awk '$8 != "202" { c[$8 " " $10]++; if ($11 + 0 > m[$8 " " $10]) m[$8 " " $10] = $11 + 0 } END { for (x in c) printf "%s x%d (slowest %.1f s)  ", x, c[x], m[x] }' "$D/driver.req")"
}

# ---- load: the Java load generator ----------------------------------------------------------------------------
# For scenarios in which the gateway keeps answering. Its accounts are the demo ids allocated while it started.
loadgen_start() { # loadgen_start <measured seconds>
  _seq0="$(rcli get vortex:demo-account-seq)"
  ( VORTEX_LOAD_ACCOUNTS="$LG_ACCOUNTS" VORTEX_LOAD_CONNECTIONS="$LG_CONNECTIONS" VORTEX_LOAD_RATE="$LG_RATE" \
    VORTEX_LOAD_WARMUP_SECONDS=5 VORTEX_LOAD_DURATION_SECONDS="$1" VORTEX_LOAD_MID_PRICE="$MID" VORTEX_LOAD_SYMBOL="$SYMBOL" \
    $COMPOSE --profile load run --rm -T -e VORTEX_LOAD_DRAIN_TIMEOUT_SECONDS=240 loadgen < /dev/null > "$D/loadgen.json" 2> "$D/loadgen.err"
    echo $? > "$D/loadgen.exit" ) &
  LG_PID=$!
  if ! wait_for 180 grep -q 'accounts ready' "$D/loadgen.err"; then
    fail "load generator started" "$(tail -n 3 "$D/loadgen.err" 2>/dev/null | tr '\n' ' ')"; return 1
  fi
  _seq1="$(rcli get vortex:demo-account-seq)"
  # Demo account ids follow the clock (ADR 0017), so they are not consecutive: take the accounts that were
  # funded while the generator started, i.e. the ids in (seq0, seq1] that have a balance in Redis.
  LG_IDS="$(rcli --scan --pattern 'bal:*' | cut -d: -f2 | sort -un | awk -v lo="$_seq0" -v hi="$_seq1" '$1 > lo && $1 <= hi' | tr '\n' ' ')"
  _n="$(printf '%s' "$LG_IDS" | wc -w | tr -d ' ')"
  if [ "$_n" != "$LG_ACCOUNTS" ]; then
    fail "the load generator's accounts are the $LG_ACCOUNTS demo accounts funded while it started" "found $_n accounts with ids in ($_seq0, $_seq1]: someone else is creating demo sessions"; return 1
  fi
  info "load generator: $LG_ACCOUNTS accounts ($LG_IDS), $LG_RATE req/s on $LG_CONNECTIONS connections, 5 s warm-up + $1 s"
}
loadgen_wait() { # loadgen_wait <max seconds>
  _end=$(( $(date +%s) + $1 ))
  while kill -0 "$LG_PID" 2>/dev/null; do
    if [ "$(date +%s)" -ge "$_end" ]; then
      kill "$LG_PID" 2>/dev/null
      remove_loadgen
      break
    fi
    sleep 2
  done
  wait "$LG_PID" 2>/dev/null; LG_PID=""
  _x="$(cat "$D/loadgen.exit" 2>/dev/null)"; _j="$(cat "$D/loadgen.json" 2>/dev/null)"
  info "load generator: exit ${_x:-none}; requests $(num "$_j" requests), accepted orders $(num "$_j" acceptedOrders), errors $(printf '%s' "$_j" | sed -n 's/.*"errors":\({[^}]*}\).*/\1/p')"
  if [ "$_x" = "0" ] && printf '%s' "$_j" | grep -q '"result":"PASS"'; then pass "the load generator's own verdict is PASS (exit 0)"; else
    fail "the load generator's own verdict is PASS (exit 0)" "exit ${_x:-none}; violations: $(printf '%s' "$_j" | sed -n 's/.*"violations":\(\[[^]]*\]\).*/\1/p' | cut -c1-600) $(grep -v '^$' "$D/loadgen.err" 2>/dev/null | tail -n 2 | cut -c1-300 | tr '\n' ' ')"; fi
}

# ---- sentinels: resting orders far from the load's prices, to compare the engine's book with market data ------
SENT_LEVELS=""
sentinels_place() {
  : > "$D/accts.sent"
  new_session "$D/accts.sent" && new_session "$D/accts.sent" || { fail "sentinel accounts" "POST /v1/demo/session answered $(status)"; return 1; }
  cat "$D/accts.sent" >> "$D/accts.all"
  _sa="$(sed -n 1p "$D/accts.sent" | awk '{ print $1 }')"; _sb="$(sed -n 2p "$D/accts.sent" | awk '{ print $1 }')"
  : > "$D/sent.lines"; SENT_LEVELS=""
  for _k in 1 2 3; do
    _ap=$((MID + 5000 + _k * 10)); _bp=$((MID - 5000 - _k * 10))
    echo "$RUN-$SCN-sent-a$_k $_sa P SELL $_ap $_k -" >> "$D/sent.lines"
    echo "$RUN-$SCN-sent-b$_k $_sb P BUY $_bp $_k -" >> "$D/sent.lines"
    SENT_LEVELS="$SENT_LEVELS [$_ap,$_k] [$_bp,$_k]"
  done
  replay "$D/sent.lines" sent
  cp "$D/sent.res" "$D/sent.req"
  if [ "$(awk '$8 == "202"' "$D/sent.req" | wc -l | tr -d ' ')" = "6" ] && wait_for 30 sentinels_in_book; then
    pass "6 sentinel orders rest in the book before the fault (accounts $_sa, $_sb)"
  else
    fail "6 sentinel orders rest in the book before the fault" "$(awk '{ print $8, $10 }' "$D/sent.req" | tr '\n' ';') book: $(book | cut -c1-300)"
  fi
}
sentinels_in_book() {
  _b="$(book)"
  for _l in $SENT_LEVELS; do
    case "$_b" in *"$_l"*) ;; *) return 1 ;; esac
  done
  return 0
}

# ---- after the fault: reconcile what the driver sent -------------------------------------------------------
# Retries every order whose outcome the client never learned (no answer, or 5xx) with the same Idempotency-Key,
# then retries every accepted order as well: each key must still mean the one order it meant the first time.
driver_reconcile() {
  awk '$3 == "P" && $8 != "202" && $8 !~ /^4/' "$D/driver.req" > "$D/unknown.req"
  _unk="$(wc -l < "$D/unknown.req" | tr -d ' ')"
  if [ "$_unk" -gt 0 ]; then
    replay "$D/unknown.req" unknown
    _bad="$(awk '$8 != "202" && $8 !~ /^4/' "$D/unknown.res" | wc -l | tr -d ' ')"
    if [ "$_bad" = "0" ]; then
      pass "all $_unk orders with an unknown outcome (no answer or 5xx) got a definite answer on retry with the same key ($(awk '{ c[$8]++ } END { for (x in c) printf "%s=%d ", x, c[x] }' "$D/unknown.res"))"
    else
      fail "all $_unk orders with an unknown outcome got a definite answer on retry with the same key" "$_bad still not definite: $(awk '$8 != "202" && $8 !~ /^4/ { print $1, $8, $10 }' "$D/unknown.res" | head -n 5 | tr '\n' ';')"
    fi
  else
    : > "$D/unknown.res"; info "driver: no order had an unknown outcome"
  fi
  # final view: the retry's answer replaces the unknown one
  awk 'FILENAME == ARGV[1] { r[$1] = $0; next } ($1 in r) { print r[$1]; next } { print }' "$D/unknown.res" "$D/driver.req" > "$D/final.req"
  cat "$D/sent.req" >> "$D/final.req"

  awk '$3 == "P" && $8 == "202"' "$D/driver.req" | head -n 400 > "$D/accepted.sample"
  _n="$(wc -l < "$D/accepted.sample" | tr -d ' ')"
  if [ "$_n" -gt 0 ]; then
    replay "$D/accepted.sample" idem
    _diff="$(awk 'FILENAME == ARGV[1] { o[$1] = $9; next } $8 != "202" || $9 != o[$1] { print $1, "was", o[$1], "now", $8, $9, $10 }' "$D/accepted.sample" "$D/idem.res")"
    if [ -z "$_diff" ]; then pass "$_n accepted orders retried with their Idempotency-Key: every one answers 202 with the same order id"; else
      fail "$_n accepted orders retried with their Idempotency-Key: every one answers 202 with the same order id" "$(printf '%s' "$_diff" | head -n 5 | tr '\n' ';')"; fi
  fi
  _dup="$(awk '$3 == "P" && $8 == "202" { if (($9 in k) && k[$9] != $1) print $9, k[$9], $1; k[$9] = $1 }' "$D/final.req")"
  if [ -z "$_dup" ]; then pass "no order id was handed out for two different requests"; else fail "no order id was handed out for two different requests" "$(printf '%s' "$_dup" | head -n 5 | tr '\n' ';')"; fi
}

# cancel_open: cancels every order the ledger still holds funds for, for the accounts we have tokens for.
cancel_open() {
  _pass=0
  while [ "$_pass" -lt 4 ]; do
    _pass=$((_pass + 1))
    psql_q "SELECT order_id, account_id FROM order_holds WHERE remaining > 0 AND account_id IN ($(csv "$(ids_of "$D/accts.all")")) ORDER BY 1" > "$D/open.$_pass"
    [ -s "$D/open.$_pass" ] || break
    awk -v p="$RUN-$SCN-fin$_pass" '{ print p "-" NR, $2, "C", "-", "-", "-", $1 }' "$D/open.$_pass" > "$D/fin$_pass.lines"
    replay "$D/fin$_pass.lines" "fin$_pass"
    info "final cancels, pass $_pass: $(wc -l < "$D/open.$_pass" | tr -d ' ') open orders, answers $(awk '{ c[$8]++ } END { for (x in c) printf "%s=%d ", x, c[x] }' "$D/fin$_pass.res")"
    wait_for 60 drained
    sleep 1
  done
}

# ---- the verdict ------------------------------------------------------------------------------------------------
redis_balances() { # "accountId asset available locked" per line, sorted
  _keys=""; _n=0
  for _a in $1; do for _s in $BASE $QUOTE; do _keys="$_keys bal:$_a:$_s"; _n=$((_n + 1)); done; done
  # shellcheck disable=SC2086
  rcli eval "local o={} for i=1,#KEYS do local v=redis.call('HMGET',KEYS[i],'available','locked') o[#o+1]=KEYS[i]..' '..(v[1] or '0')..' '..(v[2] or '0') end return o" "$_n" $_keys \
    | sed 's/^bal:\([0-9]*\):\([^ ]*\) /\1 \2 /' | sort
}
ledger_balances() { psql_q "SELECT account_id, asset, available, locked FROM accounts WHERE account_id IN ($(csv "$1")) AND asset IN ('$BASE','$QUOTE')" | sort; }
stores_agree() {
  REDIS_VIEW="$(redis_balances "$JUDGE_IDS")"; LEDGER_VIEW="$(ledger_balances "$JUDGE_IDS")"
  [ -n "$LEDGER_VIEW" ] && [ "$REDIS_VIEW" = "$LEDGER_VIEW" ]
}
redis_holds() { # redis_holds <ids> -> "count" of live holds owned by those accounts
  # shellcheck disable=SC2086
  rcli eval "local w={} for i=1,#ARGV do w[ARGV[i]]=true end local n=0 for _,k in ipairs(redis.call('KEYS','hold:*')) do if w[redis.call('HGET',k,'accountId')] then n=n+1 end end return n" 0 $1
}
redis_hold_sum() { # redis_hold_sum <asset> <ids> -> sum of the live hold amounts in that asset
  _asset="$1"; shift
  # shellcheck disable=SC2086
  rcli eval "local w={} for i=2,#ARGV do w[ARGV[i]]=true end local s=0 for _,k in ipairs(redis.call('KEYS','hold:*')) do local h=redis.call('HMGET',k,'accountId','asset','amount') if w[h[1]] and h[2]==ARGV[1] then s=s+tonumber(h[3]) end end return string.format('%.0f',s)" 0 "$_asset" $*
}

# book_vs_ledger: with everything drained, what market data serves must be what the ledger (fed by the engine's
# settlement stream, a different topic) holds funds for. Asks: total quantity = base-asset holds, exactly.
# Bids: total notional <= quote holds (a partly filled buy keeps its price improvement on hold until it ends).
book_vs_ledger() {
  _b="$(book)"
  MD_ASK="$(book_side "$_b" asks | awk '{ s += $2 } END { printf "%.0f", s }')"
  MD_BID="$(book_side "$_b" bids | awk '{ s += $1 * $2 } END { printf "%.0f", s }')"
  PG_BASE="$(psql_q "SELECT COALESCE(SUM(remaining),0) FROM order_holds WHERE remaining > 0 AND asset = '$BASE' AND account_id IN ($(csv "$JUDGE_IDS"))")"
  PG_QUOTE="$(psql_q "SELECT COALESCE(SUM(remaining),0) FROM order_holds WHERE remaining > 0 AND asset = '$QUOTE' AND account_id IN ($(csv "$JUDGE_IDS"))")"
  [ -n "$PG_BASE" ] && [ "$MD_ASK" = "$PG_BASE" ] && [ "$MD_BID" -le "$PG_QUOTE" ]
}

judge() { # judge <ids>: the independent checks, after the final cancels
  JUDGE_IDS="$1"; _cnt="$(printf '%s\n' $JUDGE_IDS | wc -l | tr -d ' ')"
  if wait_for 60 stores_agree; then pass "Redis balance = PostgreSQL balance for all $_cnt accounts (both assets)"; else
    stores_agree
    printf '%s\n' "$REDIS_VIEW" > "$D/balances.redis"; printf '%s\n' "$LEDGER_VIEW" > "$D/balances.ledger"
    fail "Redis balance = PostgreSQL balance for all $_cnt accounts (both assets)" "differing (account asset available locked): redis: $(printf '%s\n' "$REDIS_VIEW" | grep -v -x -F -f "$D/balances.ledger" | head -n 6 | tr '\n' ';') ledger: $(printf '%s\n' "$LEDGER_VIEW" | grep -v -x -F -f "$D/balances.redis" | head -n 6 | tr '\n' ';')"
  fi
  _locked="$(printf '%s\n%s\n' "$REDIS_VIEW" "$LEDGER_VIEW" | awk '$4 != 0')"
  if [ -z "$_locked" ]; then pass "nothing is locked in either store after the final cancels"; else
    fail "nothing is locked in either store after the final cancels" "$(printf '%s' "$_locked" | head -n 8 | tr '\n' ';')"; fi

  _want="$(printf '%s' "$DEMO_FUNDS" | tr ',' '\n' | awk -F: -v n="$_cnt" '{ printf "%s %.0f\n", $1, $2 * n }' | sort | tr '\n' ' ')"
  _redis="$(printf '%s\n' "$REDIS_VIEW" | awk '{ s[$2] += $3 + $4 } END { for (a in s) printf "%s %.0f\n", a, s[a] }' | sort | tr '\n' ' ')"
  _ledger="$(printf '%s\n' "$LEDGER_VIEW" | awk '{ s[$2] += $3 + $4 } END { for (a in s) printf "%s %.0f\n", a, s[a] }' | sort | tr '\n' ' ')"
  check "funds conserved in Redis: the $_cnt accounts together hold exactly what was deposited" "$_redis" "$_want"
  check "funds conserved in PostgreSQL: the $_cnt accounts together hold exactly what was deposited" "$_ledger" "$_want"

  _open="$(psql_q "SELECT count(*) FROM order_holds WHERE remaining > 0 AND account_id IN ($(csv "$JUDGE_IDS"))")"
  check "the ledger holds funds for no open order of these accounts" "$_open" 0
  check "Redis has no live hold (hold:*) of these accounts" "$(redis_holds "$JUDGE_IDS")" 0
  if wait_for 30 book_empty; then pass "market data serves an empty book, like the engine (every order was cancelled or filled)"; else
    fail "market data serves an empty book, like the engine (every order was cancelled or filled)" "$(book | cut -c1-400)"; fi

  check "vortex_ledger_drift_accounts" "$(metric "$SETTLEMENT_OPS/metrics" vortex_ledger_drift_accounts)" 0
  # one more reconciliation pass over the final state
  _p0="$(metric "$SETTLEMENT_OPS/metrics" vortex_reconcile_passes_total)"
  new_pass() { [ "$(metric "$SETTLEMENT_OPS/metrics" vortex_reconcile_passes_total)" != "$_p0" ]; }
  wait_for 75 new_pass || fail "a reconciliation pass ran after the scenario" "vortex_reconcile_passes_total stays at $_p0, errors $(metric "$SETTLEMENT_OPS/metrics" vortex_reconcile_errors_total)"
  recon_check "$JUDGE_IDS"
  if drained; then pass "lags and pending intents are 0 at the end"; else fail "lags and pending intents are 0 at the end" "$(lags)"; fi

  _r0="$(restart_counts)"; sleep 20; _r1="$(restart_counts)"
  _down=""; for _s in $APP_SERVICES $INFRA_SERVICES; do is_running "$(container_of "$_s")" || _down="$_down $_s"; done
  if [ "$_r0" = "$_r1" ] && [ -z "$_down" ]; then pass "no service is crash-looping: restart counts unchanged over 20 s, all containers running ($_r1)"; else
    fail "no service is crash-looping: restart counts unchanged over 20 s, all containers running" "before: $_r0 | after: $_r1 | not running:$_down"; fi
}
recon_check() { # recon_check <ids>
  _rec="$(curl -s -m 10 "$SETTLEMENT_OPS/reconciliation")"
  _hit=""
  for _a in $1; do
    case "$_rec" in *"\"accountId\":$_a,"*|*"Account $_a "*) _hit="$_hit $_a" ;; esac
  done
  if [ -n "$_rec" ] && [ -z "$_hit" ]; then pass "reconciliation lists none of these accounts (drift $(metric "$SETTLEMENT_OPS/metrics" vortex_ledger_drift_accounts), mismatch $(metric "$SETTLEMENT_OPS/metrics" vortex_risk_ledger_mismatch_accounts), passes $(num "$_rec" passes))"; else
    fail "reconciliation lists none of these accounts" "accounts:$_hit | $(printf '%s' "$_rec" | cut -c1-600)"; fi
}

# driver_judge: what only a recorded request log can tell.
driver_judge() {
  _ids="$(csv "$(ids_of "$D/accts.all")")"
  _acc="$(awk '$3 == "P" && $8 == "202" { print $9 }' "$D/final.req" | sort -u | wc -l | tr -d ' ')"
  _held="$(psql_q "SELECT count(*) FROM ledger_entries WHERE reason = 'ORDER_HOLD' AND bucket = 'LOCKED' AND account_id IN ($_ids)")"
  check "every accepted order reached the ledger exactly once: ORDER_HOLD entries = distinct accepted order ids" "$_held" "$_acc"
  psql_q "SELECT order_id, SUM(q) FROM (SELECT buy_order_id AS order_id, quantity AS q FROM trades WHERE buyer_account_id IN ($_ids) UNION ALL SELECT sell_order_id, quantity FROM trades WHERE seller_account_id IN ($_ids)) t GROUP BY 1" > "$D/fills"
  _over="$(awk 'FILENAME == ARGV[1] { if ($3 == "P" && $8 == "202") qty[$9] = $6; next } !($1 in qty) { print $1 " filled " $2 " but was never acknowledged to us"; next } $2 > qty[$1] { print $1 " filled " $2 " of " qty[$1] }' "$D/final.req" "$D/fills")"
  if [ -z "$_over" ]; then pass "no order executed twice: $(wc -l < "$D/fills" | tr -d ' ') traded orders, each filled at most its quantity and each one we were told about"; else
    fail "no order executed twice: every traded order filled at most its quantity and is one we were told about" "$(printf '%s' "$_over" | head -n 6 | tr '\n' ';')"; fi

  # the gateway's own order view (in memory, begins at its last start): nothing open, nothing we do not know
  awk '{ print "GET-" $1, $1, "G", "-", "-", "-", "-" }' "$D/accts.all" > "$D/view.lines"
  awk -v acctfile="$D/accts.all" -v gw="$GATEWAY" '
    function block(a, t) { if (b++ > 0) print "next"; print "url = \"" gw "/v1/orders?limit=200\""; print "header = \"Authorization: Bearer " t "\""; print "silent"; print "max-time = 9"; print "write-out = \"\\n@@ " a " %{http_code}\\n\"" }
    { block($1, $2) }' "$D/accts.all" > "$D/view.cfg"
  curl -K - < "$D/view.cfg" > "$D/view.out" 2>> "$D/curl.err"
  _view="$(awk 'FILENAME == ARGV[1] { if ($3 == "P" && $8 == "202") known[$9] = 1; next }
    { sub(/\r$/, "") }
    /^@@ / { if ($3 != "200") print "account " $2 " answered " $3; n = split(last, part, "{"); last = ""
             for (i = 1; i <= n; i++) if (match(part[i], /"orderId":[0-9]+/)) { oid = substr(part[i], RSTART + 10, RLENGTH - 10); st = "?"
               if (match(part[i], /"status":"[A-Z_]*"/)) st = substr(part[i], RSTART + 10, RLENGTH - 11); seen++
               if (!(oid in known)) print "order " oid " (" st ") is not one we were told about"
               else if (st != "FILLED" && st != "CANCELLED" && st != "REJECTED") print "order " oid " is still " st }
             next }
    $0 != "" { last = $0 }
    END { print "SEEN " seen + 0 }' "$D/final.req" "$D/view.out")"
  _seen="$(printf '%s\n' "$_view" | sed -n 's/^SEEN //p')"; _view="$(printf '%s\n' "$_view" | grep -v '^SEEN ')"
  if [ -z "$_view" ]; then pass "GET /v1/orders: all $_seen orders the gateway lists are ours and finished (FILLED, CANCELLED or REJECTED)"; else
    fail "GET /v1/orders: every order the gateway lists is ours and finished" "$(printf '%s' "$_view" | head -n 6 | tr '\n' ';')"; fi
}

# ---- faults -----------------------------------------------------------------------------------------------------
kill_container() { # kill_container <service>: SIGKILL from outside (a manual stop: the restart policy does not fire)
  _c="$(container_of "$1")"
  if docker kill "$_c" > /dev/null 2>&1; then pass "docker kill (SIGKILL) of $1 at $(now_utc)"; else fail "docker kill (SIGKILL) of $1"; fi
}
start_container() {
  _c="$(container_of "$1")"
  if docker start "$_c" > /dev/null 2>&1; then pass "docker start of $1 at $(now_utc)"; else fail "docker start of $1"; fi
}
infra_healthy() { [ "$(docker inspect -f '{{.State.Health.Status}}' "$(container_of "$1")" 2>/dev/null)" = "healthy" ]; }

fault_none() { sleep 10; }
fault_kill_service() { # FAULT_SERVICE, FAULT_DOWN seconds
  [ "$FAULT_SERVICE" = "matching" ] && { M_BEFORE="$(metric "$MATCHING_OPS/metrics" vortex_matching_last_processed_offset)"; M_START_BEFORE="$(metric "$MATCHING_OPS/metrics" vortex_matching_start_offset)"; }
  kill_container "$FAULT_SERVICE"
  sleep "$FAULT_DOWN"
  start_container "$FAULT_SERVICE"
}
fault_crash_supervised() { # the JVM dies by itself (a fatal signal from inside); only the restart policy may start it
  _c="$(container_of "$FAULT_SERVICE")"; _s0="$(started_at "$_c")"; _n0="$(restarts_of "$_c")"
  M_BEFORE="$(metric "$MATCHING_OPS/metrics" vortex_matching_last_processed_offset)"; M_START_BEFORE="$(metric "$MATCHING_OPS/metrics" vortex_matching_start_offset)"
  if MSYS_NO_PATHCONV=1 docker exec "$_c" sh -c 'kill -SEGV 1' > /dev/null 2>&1; then pass "fatal signal (SIGSEGV) sent to the JVM inside $FAULT_SERVICE at $(now_utc)"; else fail "fatal signal sent to the JVM inside $FAULT_SERVICE"; fi
  came_back() { [ "$(started_at "$_c")" != "$_s0" ] && is_running "$_c"; }
  if wait_for 90 came_back; then pass "the restart policy started $FAULT_SERVICE again without help (restart count $_n0 -> $(restarts_of "$_c"))"; else
    fail "the restart policy started $FAULT_SERVICE again without help" "state $(state_of "$_c"), restart count $(restarts_of "$_c")"; docker start "$_c" > /dev/null 2>&1; fi
}
fault_pause() { # FAULT_SERVICE, FAULT_DOWN
  _c="$(container_of "$FAULT_SERVICE")"
  if docker pause "$_c" > /dev/null 2>&1; then pass "docker pause of $FAULT_SERVICE at $(now_utc)"; else fail "docker pause of $FAULT_SERVICE"; fi
  sleep "$FAULT_DOWN"
  if docker unpause "$_c" > /dev/null 2>&1; then pass "docker unpause of $FAULT_SERVICE after $FAULT_DOWN s"; else fail "docker unpause of $FAULT_SERVICE"; fi
}
fault_kill_everything() {
  _all=""; for _s in $APP_SERVICES web $INFRA_SERVICES; do _all="$_all $(container_of "$_s")"; done
  # shellcheck disable=SC2086
  if docker kill $_all > /dev/null 2>&1; then pass "docker kill (SIGKILL) of all 9 containers at once at $(now_utc)"; else fail "docker kill (SIGKILL) of all 9 containers at once"; fi
  sleep 10
  for _s in $INFRA_SERVICES; do start_container "$_s"; done
  infra_up() { infra_healthy kafka && infra_healthy postgres && infra_healthy redis; }
  if wait_for 180 infra_up; then pass "kafka, postgres and redis are healthy again"; else fail "kafka, postgres and redis are healthy again"; fi
  for _s in $APP_SERVICES web; do start_container "$_s"; done
}
# after the fault, once settled: what is specific to the engine
post_matching() {
  _after="$(metric "$MATCHING_OPS/metrics" vortex_matching_last_processed_offset)"; _start="$(metric "$MATCHING_OPS/metrics" vortex_matching_start_offset)"
  # Both offsets must have been read: an unreadable metric is a failure, not "0 >= 0" (third review).
  case "$_after:$M_BEFORE" in
    *[!0-9:-]*|:*|*:) fail "the engine is past the offset it had when it died" "an offset could not be read: before '$M_BEFORE', now '$_after'" ;;
    *) if [ "$_after" -ge "$M_BEFORE" ] 2>/dev/null; then pass "the engine is past the offset it had when it died ($M_BEFORE -> $_after)"; else fail "the engine is past the offset it had when it died" "before $M_BEFORE, now $_after"; fi ;;
  esac
  _interval="$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$C_MATCHING" | sed -n 's/^VORTEX_SNAPSHOT_INTERVAL=//p')"
  if [ "${_start:-0}" -gt 0 ] 2>/dev/null; then pass "it resumed from a snapshot: start offset $_start (snapshot every ${_interval} commands), not from the beginning of the log"
  elif [ "${CHAOS_EXPECT_SNAPSHOT:-0}" = "1" ] || [ "${M_START_BEFORE:-0}" -gt 0 ] 2>/dev/null || [ "${M_BEFORE:-0}" -ge "${_interval:-10000}" ] 2>/dev/null; then
    fail "it resumed from a snapshot" "start offset $_start although a snapshot should exist (offset before the kill $M_BEFORE, interval $_interval)"
  else info "no snapshot existed yet (offset $M_BEFORE < interval $_interval): the engine replayed the whole log. Use: sh scripts/chaos.sh snapshot_interval 500"; fi
}
# The engine must stop rather than go on without its output, and the supervisor must bring it back.
post_failstop() {
  _c="$(container_of matching)"
  if [ "$(restarts_of "$_c")" -gt "${M_RESTARTS_BEFORE:-0}" ] 2>/dev/null; then pass "the engine fail-stopped while its output could not be written and the restart policy started it again (restart count $M_RESTARTS_BEFORE -> $(restarts_of "$_c"))"; else
    fail "the engine fail-stopped while its output could not be written" "matching restart count stayed at $(restarts_of "$_c")"; fi
  info "matching log: $(docker logs --since "$T0" "$_c" 2>&1 | grep -E 'ERROR|SEVERE|fail-stop|exits' | head -n 3 | cut -c1-300 | tr '\n' '|')"
}
fault_kill_kafka_long() {
  M_RESTARTS_BEFORE="$(restarts_of "$(container_of matching)")"
  fault_kill_service
}
post_none() { :; }
# The engine's output topic starts refusing every record (a non-retriable error, unlike a broker outage, which
# the producer rides out by retrying for its delivery timeout). Input keeps flowing. The engine must stop rather
# than snapshot or commit past what it could not write, crash-loop visibly while the topic refuses, and after
# the topic is fixed replay from its snapshot and re-emit the same event ids, so the ledger ends up exact.
kafka_cfg() { _topic="$1"; shift; MSYS_NO_PATHCONV=1 docker exec "$C_KAFKA" /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type topics --entity-name "$_topic" "$@" > /dev/null 2>&1; }
fault_output_rejected() {
  M_RESTARTS_BEFORE="$(restarts_of "$(container_of matching)")"
  _t="settlement.events${VORTEX_TOPIC_SUFFIX:+.$VORTEX_TOPIC_SUFFIX}"
  if kafka_cfg "$_t" --alter --add-config max.message.bytes=16; then pass "$_t now refuses every record (max.message.bytes=16) at $(now_utc)"; else fail "set max.message.bytes on $_t"; fi
  sleep "$FAULT_DOWN"
  if kafka_cfg "$_t" --alter --delete-config max.message.bytes; then pass "$_t accepts records again after $FAULT_DOWN s"; else fail "restore max.message.bytes on $_t"; fi
}

# ---- one scenario -----------------------------------------------------------------------------------------------
# scenario <name> <loadgen|driver> <load seconds> <seconds before the fault> <fault function> <post function>
scenario() {
  SCN="$1"; D="$OUT/$1"; mkdir -p "$D"; : > "$D/accts.all"; LG_IDS=""; rm -f "$OUT/stop"
  _f0="$FAILED"; T0="$(now_utc)"
  printf '\n== %s  (%s, load: %s)\n' "$1" "$T0" "$2"
  if ! wait_for 180 all_ready || ! wait_for 120 drained; then
    fail "precondition: every service ready and drained" "$(lags)"; finish_scenario "$_f0"; return
  fi
  if ! book_empty; then
    fail "precondition: the book is empty" "$(book | cut -c1-300) -- run: sh scripts/chaos.sh reset"; finish_scenario "$_f0"; return
  fi
  info "restart counts before: $(restart_counts)"
  sentinels_place || { finish_scenario "$_f0"; return; }
  if [ "$2" = "loadgen" ]; then
    loadgen_start "$3" || { finish_scenario "$_f0"; return; }
    sleep $(( 5 + $4 ))
  else
    driver_start "$3" || { finish_scenario "$_f0"; return; }
    sleep "$4"
  fi
  "$5"
  if [ "$2" = "loadgen" ]; then loadgen_wait $(( $3 + 600 )); else driver_wait; fi
  restore_all
  settle "after the fault"
  info "restart counts after: $(restart_counts)"
  info "gateway recovery sweeper since the gateway last started: resumed $(metric "$GATEWAY/metrics" vortex_gateway_intents_resumed_total), finished $(metric "$GATEWAY/metrics" vortex_gateway_intents_recovered_total), failed attempts $(metric "$GATEWAY/metrics" vortex_gateway_intent_resume_failures_total)"
  "$6"
  if [ "$2" = "driver" ]; then driver_reconcile; settle "after the retries"; else cp "$D/sent.req" "$D/final.req"; fi

  JUDGE_IDS="$(ids_of "$D/accts.all") $LG_IDS"
  if wait_for 30 sentinels_in_book; then pass "the 6 sentinel levels are still exactly what market data serves"; else
    fail "the 6 sentinel levels are still exactly what market data serves" "want$SENT_LEVELS | book: $(book | cut -c1-400)"; fi
  if wait_for 45 book_vs_ledger; then pass "engine book = market data: asks $MD_ASK $BASE = the ledger's open $BASE holds; bids $MD_BID <= open $QUOTE holds $PG_QUOTE"; else
    book_vs_ledger; fail "engine book = market data (asks quantity = ledger's open $BASE holds, bids notional <= open $QUOTE holds)" "market data asks $MD_ASK bids $MD_BID | ledger holds $BASE $PG_BASE $QUOTE $PG_QUOTE | redis holds $BASE $(redis_hold_sum "$BASE" $JUDGE_IDS)"; fi

  cancel_open
  settle "after the final cancels"
  judge "$JUDGE_IDS"
  [ "$2" = "driver" ] && driver_judge
  printf '%s\n' $JUDGE_IDS >> "$OUT/all-accounts"
  finish_scenario "$_f0"
}
finish_scenario() {
  restore_all
  _nf=$(( FAILED - $1 ))
  mkdir -p "$D/logs"
  for _s in $APP_SERVICES $INFRA_SERVICES; do docker logs --since "$T0" "$(container_of "$_s")" > "$D/logs/$_s.log" 2>&1; done
  if [ "$_nf" -eq 0 ]; then
    echo "$SCN PASS" >> "$OUT/summary"; printf -- '-- %s: PASS\n' "$SCN"
    [ "${CHAOS_KEEP:-0}" = "1" ] || rm -rf "$D"
  else
    echo "$SCN FAIL ($_nf)" >> "$OUT/summary"; printf -- '-- %s: FAIL (%s checks); evidence in %s\n' "$SCN" "$_nf" "$D"
    info "ERROR lines since $T0: $(for _s in $APP_SERVICES; do printf '%s=%s ' "$_s" "$(grep -c 'ERROR' "$D/logs/$_s.log")"; done)"
  fi
  rm -f "$D"/accts* "$D"/*.cfg 2>/dev/null
}

# ---- the scenarios ----------------------------------------------------------------------------------------------
s0_baseline()        { scenario s0_baseline driver 40 10 fault_none post_none; }
s1_kill_matching()   { FAULT_SERVICE=matching; FAULT_DOWN=10; scenario s1_kill_matching loadgen 50 12 fault_kill_service post_matching; }
s1b_crash_matching_supervised() { FAULT_SERVICE=matching; scenario s1b_crash_matching_supervised loadgen 50 12 fault_crash_supervised post_matching; }
s2_kill_settlement() { FAULT_SERVICE=settlement; FAULT_DOWN=10; scenario s2_kill_settlement loadgen 50 12 fault_kill_service post_none; }
s3_kill_risk_sync()  { FAULT_SERVICE=risk-sync; FAULT_DOWN=10; scenario s3_kill_risk_sync loadgen 50 12 fault_kill_service post_none; }
s4_kill_gateway()    { FAULT_SERVICE=gateway; FAULT_DOWN=10; scenario s4_kill_gateway driver 80 20 fault_kill_service post_none; }
s5_kill_postgres()   { FAULT_SERVICE=postgres; FAULT_DOWN=20; scenario s5_kill_postgres loadgen 70 12 fault_kill_service post_none; }
s6_kill_redis()      { FAULT_SERVICE=redis; FAULT_DOWN=20; scenario s6_kill_redis driver 100 20 fault_kill_service post_none; }
s7_kill_kafka()      { FAULT_SERVICE=kafka; FAULT_DOWN=30; scenario s7_kill_kafka driver 120 20 fault_kill_service post_none; }
s7c_output_rejected() { FAULT_DOWN=45; scenario s7c_output_rejected driver 150 20 fault_output_rejected post_failstop; }
# The broker is down for longer than the engine producer's delivery timeout. The engine stops itself only if it
# had output in flight when the broker died, so neither outcome is a failure. s7c is the test of its fail-stop.
s7b_kill_kafka_long() { FAULT_SERVICE=kafka; FAULT_DOWN=150; scenario s7b_kill_kafka_long driver 260 20 fault_kill_kafka_long post_none; }
s8a_pause_settlement() { FAULT_SERVICE=settlement; FAULT_DOWN=30; scenario s8a_pause_settlement loadgen 70 12 fault_pause post_none; }
s8b_pause_kafka()    { FAULT_SERVICE=kafka; FAULT_DOWN=15; scenario s8b_pause_kafka driver 90 20 fault_pause post_none; }
s9_kill_everything() { scenario s9_kill_everything driver 150 20 fault_kill_everything post_none; }

# probe_loadgen: what the Java load generator does when the gateway dies under it. Not part of the default run:
# orders whose answer it never saw stay in the book and it has no way to cancel them, so run "reset" afterwards.
probe_loadgen() {
  SCN=probe_loadgen; D="$OUT/$SCN"; mkdir -p "$D"; : > "$D/accts.all"; T0="$(now_utc)"; _f0="$FAILED"
  printf '\n== probe_loadgen  (%s)\n' "$T0"
  loadgen_start 40 || { finish_scenario "$_f0"; return; }
  sleep 17
  FAULT_SERVICE=gateway; FAULT_DOWN=10; fault_kill_service
  loadgen_wait 700
  settle "after the gateway kill"
  info "open orders the generator left behind (ledger holds with remaining > 0): $(psql_q "SELECT count(*) FROM order_holds WHERE remaining > 0 AND account_id IN ($(csv "$LG_IDS"))")"
  info "load generator stderr tail: $(grep -v '^$' "$D/loadgen.err" | tail -n 4 | cut -c1-400 | tr '\n' '|')"
  CHAOS_KEEP=1; finish_scenario "$_f0"
}

# ---- s10: Redis is lost and rebuilt from the ledger ---------------------------------------------------------------
# Load, then a quiet system: traffic stopped, gateway / settlement / risk-sync stopped. Then this project's Redis
# loses everything (FLUSHALL, inside the vortex-redis container only), the risk store is rebuilt from the ledger with
# the rebuild tool (RiskStoreRebuildMain, compose service risk-rebuild), everything is started again, and fresh load
# trades against the orders that were resting across the loss. The usual independent checks judge the end state.
redis_is_ours() { # the Redis container is this compose project's own, and nothing else's
  _n="$(docker inspect -f '{{.Name}}' "$C_REDIS" 2>/dev/null)"
  _p="$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$C_REDIS" 2>/dev/null)"
  _v="$(docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}}' "$C_REDIS" 2>/dev/null)"
  REDIS_IDENTITY="name $_n, project $_p, service $_v"
  [ "$_n" = "/vortex-redis" ] && [ -n "$PROJECT" ] && [ "$_p" = "$PROJECT" ] && [ "$_v" = "redis" ]
}
# rebuild_run <name> [args...]: the rebuild tool, retried while it only says "not quiet yet" (a stopped consumer's
# group can take a moment to empty). Sets REBUILD_EXIT; the report is $D/<name>.json.
rebuild_run() {
  _rn="$1"; shift; _try=0
  while :; do
    $COMPOSE --profile tools run --rm -T risk-rebuild com.vortex.app.service.RiskStoreRebuildMain "$@" < /dev/null > "$D/$_rn.json" 2> "$D/$_rn.err"
    REBUILD_EXIT=$?
    _try=$((_try + 1))
    if [ "$REBUILD_EXIT" = "3" ] && grep -q '"status" : "NOT_QUIET"' "$D/$_rn.json" && [ "$_try" -lt 12 ]; then sleep 5; continue; fi
    return 0
  done
}
rebuild_summary() { tr -d '\n ' < "$D/$1.json" | sed -n 's/.*"written":\({[^}]*}\).*/\1/p'; }
s10_lose_redis() {
  SCN=s10_lose_redis; D="$OUT/$SCN"; mkdir -p "$D"; : > "$D/accts.all"; LG_IDS=""; rm -f "$OUT/stop"
  _f0="$FAILED"; T0="$(now_utc)"
  printf '\n== %s  (%s, load: driver before and after the loss)\n' "$SCN" "$T0"
  if ! wait_for 180 all_ready || ! wait_for 120 drained; then
    fail "precondition: every service ready and drained" "$(lags)"; finish_scenario "$_f0"; return
  fi
  if ! book_empty; then
    fail "precondition: the book is empty" "$(book | cut -c1-300) -- run: sh scripts/chaos.sh reset"; finish_scenario "$_f0"; return
  fi
  if redis_is_ours; then pass "the Redis container is this project's own ($REDIS_IDENTITY)"; else
    fail "the Redis container is this project's own" "$REDIS_IDENTITY (expected /vortex-redis of project $PROJECT): nothing is flushed"; finish_scenario "$_f0"; return; fi
  info "restart counts before: $(restart_counts)"
  sentinels_place || { finish_scenario "$_f0"; return; }

  # 1. Load before the loss. Every unknown outcome is settled now, while the idempotency keys still exist.
  driver_start 40 || { finish_scenario "$_f0"; return; }
  driver_wait
  driver_reconcile
  settle "before the loss"
  grep -v -- '-sent-' "$D/final.req" > "$D/final.before"
  _ids="$(ids_of "$D/accts.all")"; JUDGE_IDS="$_ids"
  if wait_for 60 stores_agree; then pass "before the loss: Redis = PostgreSQL for all $(printf '%s\n' $_ids | wc -l | tr -d ' ') accounts"; else
    fail "before the loss: Redis = PostgreSQL" "$(printf '%s' "$REDIS_VIEW" | head -n 4 | tr '\n' ';')"; fi
  _bal0="$(redis_balances "$_ids")"; _holds0="$(redis_holds "$_ids")"
  # shellcheck disable=SC2086
  _hb0="$(redis_hold_sum "$BASE" $_ids)"; _hq0="$(redis_hold_sum "$QUOTE" $_ids)"
  _open0="$(psql_q "SELECT count(*) FROM order_holds WHERE remaining > 0 AND account_id IN ($(csv "$_ids"))")"
  info "before the loss: $_holds0 live holds in Redis ($BASE $_hb0, $QUOTE $_hq0), $_open0 open orders in the ledger"

  # 2. A quiet system: no traffic (the driver has finished), nothing that writes to Redis or the ledger.
  for _s in gateway settlement risk-sync; do
    if docker stop -t 30 "$(container_of "$_s")" > /dev/null 2>&1; then pass "docker stop of $_s at $(now_utc)"; else fail "docker stop of $_s"; fi
  done
  # The tool must exist in the image, see a quiet system and a consistent ledger before anything is destroyed:
  # a dry run over the intact Redis must refuse because Redis is not empty: exit 5 (idempotency keys, which the
  # ledger cannot account for, are there) or 4 (only keys it would write itself). 1, 2 or 3 stop the scenario.
  rebuild_run rebuild-dry --dry-run
  if [ "$REBUILD_EXIT" = "5" ] || [ "$REBUILD_EXIT" = "4" ]; then pass "dry run before the loss: quiet, ledger consistent, Redis still full (exit $REBUILD_EXIT)"; else
    fail "dry run before the loss: quiet, ledger consistent, Redis still full (exit 4 or 5)" "exit $REBUILD_EXIT: $(tr -d '\n' < "$D/rebuild-dry.json" | cut -c1-600) $(tail -n 3 "$D/rebuild-dry.err" | tr '\n' ' ' | cut -c1-300)"
    for _s in settlement risk-sync gateway; do start_container "$_s"; done
    finish_scenario "$_f0"; return
  fi

  # 3. The loss.
  REDIS_LOST=1
  if [ "$(rcli FLUSHALL)" = "OK" ] && [ "$(rcli DBSIZE)" = "0" ]; then pass "FLUSHALL in vortex-redis at $(now_utc): DBSIZE 0"; else
    fail "FLUSHALL in vortex-redis" "DBSIZE $(rcli DBSIZE)"; fi

  # 4. The rebuild.
  rebuild_run rebuild
  if [ "$REBUILD_EXIT" = "0" ]; then pass "the risk store was rebuilt from the ledger (exit 0): $(rebuild_summary rebuild)"; REDIS_LOST=0; else
    fail "the risk store was rebuilt from the ledger (exit 0)" "exit $REBUILD_EXIT: $(tr -d '\n' < "$D/rebuild.json" | cut -c1-800) $(tail -n 3 "$D/rebuild.err" | tr '\n' ' ' | cut -c1-300)"
    finish_scenario "$_f0"; return
  fi
  info "rebuild report: order id floor $(num "$(tr -d '\n ' < "$D/rebuild.json")" orderIdFloor), warnings $(tr -d '\n' < "$D/rebuild.json" | sed -n 's/.*"warnings" : \(\[[^]]*\]\).*/\1/p' | cut -c1-300)"
  # The same tool again over its own result: refused without --force (exit 4).
  rebuild_run rebuild-again
  check "a second rebuild without --force is refused because Redis is no longer empty (exit 4)" "$REBUILD_EXIT" 4

  # 5. The rebuilt store is what was lost: balances to the unit, live holds by count and by amount.
  check "rebuilt balances = the balances just before the loss (every account, both assets)" "$(redis_balances "$_ids")" "$_bal0"
  check "rebuilt live holds = the live holds just before the loss (count)" "$(redis_holds "$_ids")" "$_holds0"
  # shellcheck disable=SC2086
  check "rebuilt hold amounts = before the loss ($BASE / $QUOTE)" "$(redis_hold_sum "$BASE" $_ids) $(redis_hold_sum "$QUOTE" $_ids)" "$_hb0 $_hq0"

  # 5b. Not only this run's accounts: every account the ledger has must be in Redis exactly as in the ledger, and
  # Redis must have no balance the ledger lacks. Nothing runs yet, so the comparison is exact.
  psql_q "SELECT account_id || ':' || asset || ' ' || available || ' ' || locked FROM accounts ORDER BY 1" > "$D/all.ledger"
  rcli eval "local o={} for _,k in ipairs(redis.call('KEYS','bal:*')) do local v=redis.call('HMGET',k,'available','locked') o[#o+1]=string.sub(k,5)..' '..(v[1] or '0')..' '..(v[2] or '0') end return o" 0 | sort > "$D/all.redis"
  sort "$D/all.ledger" -o "$D/all.ledger"
  if [ -s "$D/all.ledger" ] && cmp -s "$D/all.ledger" "$D/all.redis"; then pass "after the rebuild every one of the $(wc -l < "$D/all.ledger" | tr -d ' ') balances in the ledger is in Redis exactly, and Redis has no other"; else
    fail "after the rebuild every balance in the ledger is in Redis exactly, and Redis has no other" "ledger $(wc -l < "$D/all.ledger" | tr -d ' ') rows, redis $(wc -l < "$D/all.redis" | tr -d ' ') keys; first differences: $(diff "$D/all.ledger" "$D/all.redis" | head -n 6 | tr '\n' ';')"; fi

  # 6. Start everything again; then fresh load, with new accounts, against the orders that rested across the loss.
  for _s in settlement risk-sync gateway; do start_container "$_s"; done
  settle "after the rebuild"
  driver_start 40 || { finish_scenario "$_f0"; return; }
  driver_wait
  driver_reconcile
  cat "$D/final.before" >> "$D/final.req"
  _dup="$(awk '$3 == "P" && $8 == "202" { if (($9 in k) && k[$9] != $1) print $9, k[$9], $1; k[$9] = $1 }' "$D/final.req")"
  if [ -z "$_dup" ]; then pass "no order id issued after the rebuild repeats one issued before it"; else
    fail "no order id issued after the rebuild repeats one issued before it" "$(printf '%s' "$_dup" | head -n 5 | tr '\n' ';')"; fi
  settle "after the fresh load"

  # 7. The usual verdict, over every account of both phases.
  JUDGE_IDS="$(ids_of "$D/accts.all")"
  if wait_for 30 sentinels_in_book; then pass "the 6 sentinel levels are still exactly what market data serves"; else
    fail "the 6 sentinel levels are still exactly what market data serves" "want$SENT_LEVELS | book: $(book | cut -c1-400)"; fi
  if wait_for 45 book_vs_ledger; then pass "engine book = market data: asks $MD_ASK $BASE = the ledger's open $BASE holds; bids $MD_BID <= open $QUOTE holds $PG_QUOTE"; else
    book_vs_ledger; fail "engine book = market data" "market data asks $MD_ASK bids $MD_BID | ledger holds $BASE $PG_BASE $QUOTE $PG_QUOTE"; fi
  cancel_open
  settle "after the final cancels"
  judge "$JUDGE_IDS"
  driver_judge
  printf '%s\n' $JUDGE_IDS >> "$OUT/all-accounts"
  finish_scenario "$_f0"
}

# ---- maintenance ------------------------------------------------------------------------------------------------
# reset: a clean book without deleting anything: fresh topics (suffix) and a symbol id no trade id was ever made
# from. The old topics, ledger rows and balances stay where they are.
reset() {
  _a="$(psql_q "SELECT COALESCE(MAX(symbol_id),0) FROM trades")"; _b="$(rcli hkeys risk:last-trade | sort -n | tail -n 1)"
  _c="$(printf '%s' "$VORTEX_SYMBOLS" | cut -d: -f2)"
  _new="$(printf '%s\n%s\n%s\n' "${_a:-0}" "${_b:-0}" "${_c:-0}" | sort -n | tail -n 1)"; _new=$((_new + 1))
  VORTEX_SYMBOLS="$(printf '%s' "$VORTEX_SYMBOLS" | awk -F: -v OFS=: -v id="$_new" '{ $2 = id; print }')"
  VORTEX_TOPIC_SUFFIX="chaos$(date +%s)"
  export VORTEX_SYMBOLS VORTEX_TOPIC_SUFFIX
  echo "reset: VORTEX_SYMBOLS=$VORTEX_SYMBOLS VORTEX_TOPIC_SUFFIX=$VORTEX_TOPIC_SUFFIX"
  $COMPOSE up -d topics matching settlement risk-sync gateway market-data 2>&1 | tail -n 8
  resolve_containers
  if wait_for 300 all_ready && wait_for 60 book_empty; then pass "reset: services ready on $VORTEX_SYMBOLS / suffix $VORTEX_TOPIC_SUFFIX with an empty book"; else fail "reset: services ready with an empty book" "$(lags) $(book | cut -c1-200)"; fi
}
snapshot_interval() {
  VORTEX_SNAPSHOT_INTERVAL="$1"; export VORTEX_SNAPSHOT_INTERVAL
  $COMPOSE up -d --no-deps matching 2>&1 | tail -n 3
  resolve_containers
  if wait_for 180 all_ready; then pass "matching runs with VORTEX_SNAPSHOT_INTERVAL=$1"; else fail "matching runs with VORTEX_SNAPSHOT_INTERVAL=$1"; fi
}

# ---- main -------------------------------------------------------------------------------------------------------
if [ "${1:-}" = "list" ]; then printf '%s\n' $SCENARIOS $EXTRA_SCENARIOS; exit 0; fi
mkdir -p "$OUT" || exit 2
resolve_containers
PROJECT="$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$C_GATEWAY" 2>/dev/null)"
trap on_exit EXIT
trap 'exit 130' INT TERM
# Every compose call below must describe the services as they run now, or it would recreate them differently.
_genv="$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$C_GATEWAY")"
_menv="$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$C_MATCHING")"
VORTEX_SYMBOLS="${VORTEX_SYMBOLS:-$(printf '%s\n' "$_genv" | sed -n 's/^VORTEX_SYMBOLS=//p')}"
VORTEX_TOPIC_SUFFIX="${VORTEX_TOPIC_SUFFIX:-$(printf '%s\n' "$_genv" | sed -n 's/^VORTEX_TOPIC_SUFFIX=//p')}"
VORTEX_SNAPSHOT_INTERVAL="${VORTEX_SNAPSHOT_INTERVAL:-$(printf '%s\n' "$_menv" | sed -n 's/^VORTEX_SNAPSHOT_INTERVAL=//p')}"
DEMO_FUNDS="$(printf '%s\n' "$_genv" | sed -n 's/^VORTEX_DEMO_FUNDS=//p')"
export VORTEX_SYMBOLS VORTEX_TOPIC_SUFFIX VORTEX_SNAPSHOT_INTERVAL
# One symbol is assumed: the first of VORTEX_SYMBOLS (symbol:symbolId:base:quote:priceScale:qtyScale).
SYMBOL="$(printf '%s' "$VORTEX_SYMBOLS" | cut -d, -f1 | cut -d: -f1)"
BASE="$(printf '%s' "$VORTEX_SYMBOLS" | cut -d, -f1 | cut -d: -f3)"; QUOTE="$(printf '%s' "$VORTEX_SYMBOLS" | cut -d, -f1 | cut -d: -f4)"
DB_USER="$(sed -n 's/^VORTEX_DB_USER=//p' .env 2>/dev/null | head -n 1)"; DB_USER="${DB_USER:-vortex}"
# The database the services use: compose reads .env too, so an unset variable does not mean the default.
DB_NAME="${VORTEX_DB_NAME:-$(sed -n 's/^VORTEX_DB_NAME=//p' .env 2>/dev/null | head -n 1)}"; DB_NAME="${DB_NAME:-vortex}"

case "${1:-}" in
  reset) reset; printf '\n%s checks, %s failed\n' "$CHECKS" "$FAILED"; [ "$FAILED" -eq 0 ]; exit ;;
  snapshot_interval) snapshot_interval "${2:?usage: chaos.sh snapshot_interval <commands>}"; [ "$FAILED" -eq 0 ]; exit ;;
esac

restore_all   # a previous run that was cut off may have left something paused or stopped
wait_for 120 all_ready || { echo "ABORT the stack is not ready; start it with: docker compose --profile app up -d"; exit 1; }
[ -n "$SYMBOL" ] && [ -n "$BASE" ] && [ -n "$QUOTE" ] && [ -n "$DEMO_FUNDS" ] || { echo "ABORT no VORTEX_SYMBOLS or VORTEX_DEMO_FUNDS on the gateway container (demo mode off?)"; exit 1; }
echo "chaos run $RUN: $SYMBOL ($VORTEX_SYMBOLS), topic suffix '${VORTEX_TOPIC_SUFFIX}', demo funds $DEMO_FUNDS, evidence in $OUT"

[ $# -gt 0 ] || set -- $SCENARIOS
for _name in "$@"; do
  case " $SCENARIOS $EXTRA_SCENARIOS " in
    *" $_name "*) "$_name" ;;
    *) echo "unknown scenario: $_name (try: sh scripts/chaos.sh list)"; FAILED=$((FAILED + 1)) ;;
  esac
done

if [ -s "$OUT/all-accounts" ]; then
  printf '\n== final: the stack after every scenario\n'
  # A cross-store difference only becomes a finding after it stayed identical for three reconciliation passes.
  _p0="$(metric "$SETTLEMENT_OPS/metrics" vortex_reconcile_passes_total)"
  three_passes() { [ "$(( $(metric "$SETTLEMENT_OPS/metrics" vortex_reconcile_passes_total) - _p0 ))" -ge 3 ]; }
  if wait_for 200 three_passes; then recon_check "$(tr '\n' ' ' < "$OUT/all-accounts")"; else fail "three reconciliation passes ran after the last scenario" "vortex_reconcile_passes_total $_p0 -> $(metric "$SETTLEMENT_OPS/metrics" vortex_reconcile_passes_total)"; fi
  # Exchange-wide this counts every recently touched account, including ones the JVM live tests write to the
  # ledger only (they share this database), so it is reported, not judged; recon_check above is the verdict
  # for the accounts this run created.
  info "vortex_risk_ledger_mismatch_accounts (whole database) = $(metric "$SETTLEMENT_OPS/metrics" vortex_risk_ledger_mismatch_accounts)"
  check "vortex_ledger_drift_accounts" "$(metric "$SETTLEMENT_OPS/metrics" vortex_ledger_drift_accounts)" 0
  if all_ready && drained; then pass "every service is ready and drained"; else fail "every service is ready and drained" "$(lags)"; fi
fi
printf '\n== summary\n'; cat "$OUT/summary" 2>/dev/null
printf '\n%s checks, %s failed\n' "$CHECKS" "$FAILED"
[ -s "$OUT/summary" ] && grep -q FAIL "$OUT/summary" && echo "evidence: $OUT"
[ "$FAILED" -eq 0 ]

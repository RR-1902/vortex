#!/usr/bin/env sh
# End-to-end smoke test of the running stack (docker compose --profile app up -d), through its public surfaces
# only: curl against the published ports, one WebSocket client, and psql for the ledger comparison.
#
#   sh scripts/smoke.sh
#
# Prints one PASS/FAIL line per check and exits non-zero if any check failed. Safe to rerun: every run creates
# two fresh demo accounts and cancels the orders it leaves resting.
#
# Needs: POSIX sh, curl, docker (compose v2). The gateway must run with VORTEX_DEMO_MODE=true.
# The WebSocket check starts one short-lived container from the application image on the compose network.
# It restarts the matching container on purpose (the crash-recovery check); SMOKE_SKIP_RESTART=1 skips that.
#
# Overrides (defaults match docker-compose.yml):
#   SMOKE_GATEWAY, SMOKE_MARKET_DATA, SMOKE_WEB, SMOKE_MATCHING_OPS, SMOKE_SETTLEMENT_OPS, SMOKE_RISK_OPS
#   SMOKE_PRICE (fixed-point price the test trades at; pick one away from other resting orders)
#   SMOKE_EXPECT_SNAPSHOT=1  also require that the restarted engine resumed from a snapshot (offset > 0);
#                            only true if VORTEX_SNAPSHOT_INTERVAL is small enough for one to exist
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT" || exit 2

GATEWAY="${SMOKE_GATEWAY:-http://127.0.0.1:8080}"
MARKET_DATA="${SMOKE_MARKET_DATA:-http://127.0.0.1:8081}"
WEB="${SMOKE_WEB:-http://127.0.0.1:8088}"
MATCHING_OPS="${SMOKE_MATCHING_OPS:-http://127.0.0.1:8082}"
SETTLEMENT_OPS="${SMOKE_SETTLEMENT_OPS:-http://127.0.0.1:8083}"
RISK_OPS="${SMOKE_RISK_OPS:-http://127.0.0.1:8084}"
PRICE="${SMOKE_PRICE:-123400}"
COMPOSE="${SMOKE_COMPOSE:-docker compose --profile app}"
RUN="smoke-$(date +%s)-$$"
TMP="${TMPDIR:-/tmp}/vortex-$RUN"
mkdir -p "$TMP" || exit 2

FAILED=0
CHECKS=0
pass() { CHECKS=$((CHECKS + 1)); printf 'PASS  %s\n' "$1"; }
fail() { CHECKS=$((CHECKS + 1)); FAILED=$((FAILED + 1)); printf 'FAIL  %s\n' "$1"; [ $# -gt 1 ] && printf '      %s\n' "$2"; return 0; }
# check <description> <actual> <expected>
check() { if [ "$2" = "$3" ]; then pass "$1"; else fail "$1" "expected: $3 | got: $2"; fi; }
die() { printf 'ABORT %s\n' "$1"; printf '\n%s checks, %s failed (aborted)\n' "$CHECKS" "$((FAILED + 1))"; exit 1; }

# ---- tiny HTTP and JSON helpers (flat JSON only; no jq needed) ------------------------------------------------
# http <method> <url> [curl args...]  -> body on stdout, status in $TMP/status
http() {
  _m="$1"; _u="$2"; shift 2
  curl -sS -m 20 -o "$TMP/body" -w '%{http_code}' -X "$_m" "$@" "$_u" > "$TMP/status" 2> "$TMP/curl.err" || echo 000 > "$TMP/status"
  cat "$TMP/body" 2>/dev/null
}
status() { cat "$TMP/status"; }
num() { printf '%s' "$1" | sed -n 's/.*"'"$2"'":\(-\{0,1\}[0-9][0-9]*\).*/\1/p' | head -n 1; }
str() { printf '%s' "$1" | sed -n 's/.*"'"$2"'":"\([^"]*\)".*/\1/p' | head -n 1; }
# balance <balances-json> <asset> -> "available locked"
balance() { printf '%s' "$1" | sed -n 's/.*{"asset":"'"$2"'","available":\([0-9]*\),"locked":\([0-9]*\)}.*/\1 \2/p'; }
# order_field <orders-json> <orderId> <field> -> the value of a string or number field of that order
order_field() {
  printf '%s' "$1" | tr '{' '\n' | grep '^"orderId":'"$2"',' | sed -n 's/.*"'"$3"'":"\{0,1\}\([^",}]*\).*/\1/p' | head -n 1
}
auth() { printf 'Authorization: Bearer %s' "$1"; }
balances_of() { http GET "$GATEWAY/v1/balances" -H "$(auth "$1")"; }
orders_of() { http GET "$GATEWAY/v1/orders?limit=50" -H "$(auth "$1")"; }

# wait_for <seconds> <command...>: reruns the command until it succeeds or the time is up
wait_for() {
  _t="$1"; shift
  _end=$(( $(date +%s) + _t ))
  while :; do
    if "$@" > /dev/null 2>&1; then return 0; fi
    [ "$(date +%s)" -ge "$_end" ] && return 1
    sleep 0.25 2>/dev/null || sleep 1
  done
}
healthy() { [ "$(curl -s -m 5 -o /dev/null -w '%{http_code}' "$1")" = "200" ]; }
order_is() { [ "$(order_field "$(orders_of "$1")" "$2" status)" = "$3" ]; }
balance_is() { [ "$(balance "$(balances_of "$1")" "$2")" = "$3" ]; }
book_has() { http GET "$MARKET_DATA/v1/orderbook/$SYMBOL?depth=1000" | grep -q "$1"; }
metric() { curl -s -m 5 "$1" | sed -n 's/^'"$2"'\({[^}]*}\)\{0,1\} \(.*\)$/\2/p' | head -n 1; }

place() { # place <token> <key> <side> <price> <qty>  -> response body
  http POST "$GATEWAY/v1/orders" -H "$(auth "$1")" -H "Idempotency-Key: $2" -H 'Content-Type: application/json' \
    -d '{"symbol":"'"$SYMBOL"'","side":"'"$3"'","orderType":"LIMIT","timeInForce":"GTC","stpMode":"CANCEL_RESTING","price":'"$4"',"quantity":'"$5"'}'
}
cancel() { # cancel <token> <key> <orderId>
  http DELETE "$GATEWAY/v1/orders/$3?symbol=$SYMBOL" -H "$(auth "$1")" -H "Idempotency-Key: $2"
}

echo "== 1. every service is up"
for svc in "gateway $GATEWAY/health" "market-data $MARKET_DATA/health" "matching $MATCHING_OPS/health" \
           "settlement $SETTLEMENT_OPS/health" "risk-sync $RISK_OPS/health" "web $WEB/" "web->gateway $WEB/api/health" \
           "gateway-ready $GATEWAY/ready" "market-data-ready $MARKET_DATA/ready" "matching-ready $MATCHING_OPS/ready" \
           "settlement-ready $SETTLEMENT_OPS/ready" "risk-sync-ready $RISK_OPS/ready"; do
  name="${svc%% *}"; url="${svc#* }"
  if wait_for 120 healthy "$url"; then pass "$name answers 200 at $url"; else fail "$name answers 200 at $url"; fi
done
[ "$FAILED" -eq 0 ] || die "the stack is not up; start it with: docker compose --profile app up -d --build"
check "gateway /health body" "$(http GET "$GATEWAY/health")" '{"status":"ok"}'

echo "== 2. symbols"
SYMBOLS="$(http GET "$GATEWAY/v1/symbols")"
SYMBOL="$(str "$SYMBOLS" symbol)"; BASE="$(str "$SYMBOLS" baseAsset)"; QUOTE="$(str "$SYMBOLS" quoteAsset)"
[ -n "$SYMBOL" ] && [ -n "$BASE" ] && [ -n "$QUOTE" ] || die "GET /v1/symbols returned no symbol: $SYMBOLS"
pass "GET /v1/symbols lists $SYMBOL ($BASE/$QUOTE)"

echo "== 3. two funded demo accounts"
# Right after start-up the settlement consumer may still be joining its group, and a demo session then answers
# 503 (the deposit is logged but not credited within the gateway's 5 s wait). Give it a minute.
demo_session() { # demo_session <base-url> <file>
  http POST "$1/v1/demo/session" > "$2"; [ "$(status)" = "200" ]
}
if wait_for 60 demo_session "$GATEWAY" "$TMP/s1"; then pass "POST /v1/demo/session (seller) answers 200"; else fail "POST /v1/demo/session (seller) answers 200" "$(status) $(cat "$TMP/s1")"; fi
if wait_for 60 demo_session "$WEB/api" "$TMP/s2"; then pass "POST /api/v1/demo/session through nginx (buyer) answers 200"; else fail "POST /api/v1/demo/session through nginx (buyer) answers 200" "$(status) $(cat "$TMP/s2")"; fi
S1="$(cat "$TMP/s1")"; S2="$(cat "$TMP/s2")"
A="$(num "$S1" accountId)"; TA="$(str "$S1" token)"
B="$(num "$S2" accountId)"; TB="$(str "$S2" token)"
[ -n "$A" ] && [ -n "$TA" ] && [ -n "$B" ] && [ -n "$TB" ] || die "demo sessions did not return an account and a token"
A0="$(balances_of "$TA")"; B0="$(balances_of "$TB")"
A_BASE0="$(balance "$A0" "$BASE")"; A_QUOTE0="$(balance "$A0" "$QUOTE")"
B_BASE0="$(balance "$B0" "$BASE")"; B_QUOTE0="$(balance "$B0" "$QUOTE")"
a_base="${A_BASE0% *}"; a_quote="${A_QUOTE0% *}"; b_base="${B_BASE0% *}"; b_quote="${B_QUOTE0% *}"
if [ "${a_base:-0}" -ge 10 ] && [ "${b_quote:-0}" -ge "$((PRICE * 10))" ]; then
  pass "accounts $A and $B are funded ($BASE $a_base, $QUOTE $b_quote) with nothing locked"
else
  die "demo accounts are not funded enough for the test: seller $A0 / buyer $B0"
fi
check "GET /v1/balances without a token answers 401" "$(http GET "$GATEWAY/v1/balances" > /dev/null; status)" 401

echo "== 4. market data subscriber"
MD_CONTAINER="$($COMPOSE ps -q market-data 2>/dev/null | head -n 1)"
if [ -n "$MD_CONTAINER" ]; then
  # The probe is a WebSocket client that needs a JVM. It runs in a throwaway container of the same image on
  # the compose network, NOT inside the market-data container: a second JVM in there would compete with the
  # service for the container's memory limit (and can get the service OOM-killed in the middle of the test).
  # It connects through the web container, so the nginx WebSocket upgrade is tested too.
  PROBE_IMAGE="$(docker inspect -f '{{.Config.Image}}' "$MD_CONTAINER" 2>/dev/null)"
  PROBE_NET="$(docker inspect -f '{{range $name, $net := .NetworkSettings.Networks}}{{$name}} {{end}}' "$MD_CONTAINER" 2>/dev/null | awk '{print $1}')"
  PROBE_NAME="vortex-$RUN-probe"
  MSYS_NO_PATHCONV=1 docker run --rm --name "$PROBE_NAME" --network "$PROBE_NET" --memory 256m \
    -e JAVA_OPTS="-Xmx64m" "${PROBE_IMAGE:-vortex/app:local}" com.vortex.app.service.MarketDataProbe \
    ws://web/ws/market-data "$SYMBOL" 180 > "$TMP/ws.out" 2> "$TMP/ws.err" &
  WS_PID=$!
  if wait_for 90 grep -q CONNECTED "$TMP/ws.out"; then pass "WebSocket connected via nginx (/ws/market-data)"; else fail "WebSocket connected via nginx (/ws/market-data)" "$(cat "$TMP/ws.err" 2>/dev/null | head -n 3)"; fi
else
  WS_PID=""; fail "market-data container found for the WebSocket probe"
fi
if book_has "\[$PRICE,"; then die "the book already has an order at $PRICE; rerun with another SMOKE_PRICE"; fi

echo "== 5. a resting sell, an idempotent retry, a crossing buy"
R1="$(place "$TA" "$RUN-sell" SELL "$PRICE" 3)"; check "POST /v1/orders (sell 3 @ $PRICE) answers 202" "$(status)" 202
SELL_ID="$(num "$R1" orderId)"
check "the response is {orderId, ACCEPTED}" "$R1" '{"orderId":'"$SELL_ID"',"status":"ACCEPTED"}'
if wait_for 20 order_is "$TA" "$SELL_ID" ACCEPTED; then pass "GET /v1/orders shows order $SELL_ID ACCEPTED"; else fail "GET /v1/orders shows order $SELL_ID ACCEPTED" "$(orders_of "$TA")"; fi
if wait_for 20 balance_is "$TA" "$BASE" "$((a_base - 3)) 3"; then pass "seller has 3 $BASE locked"; else fail "seller has 3 $BASE locked" "$(balances_of "$TA")"; fi
if wait_for 20 book_has "\"asks\":\[\[$PRICE,3\]"; then pass "REST depth snapshot shows the ask [$PRICE,3]"; else fail "REST depth snapshot shows the ask [$PRICE,3]" "$(http GET "$MARKET_DATA/v1/orderbook/$SYMBOL")"; fi
check "the snapshot is also served through nginx (/api/v1/orderbook)" "$(http GET "$WEB/api/v1/orderbook/$SYMBOL?depth=5" > /dev/null; status)" 200

R1B="$(place "$TA" "$RUN-sell" SELL "$PRICE" 3)"
check "same Idempotency-Key: identical response and order id" "$(status) $R1B" "202 $R1"
sleep 1
check "the retry did not hold funds twice" "$(balance "$(balances_of "$TA")" "$BASE")" "$((a_base - 3)) 3"

# Someone else's cancel must change nothing and must not show up in their own order list.
cancel "$TB" "$RUN-foreign-cancel" "$SELL_ID" > /dev/null
check "a cancel of another account's order is accepted into the log (202)" "$(status)" 202

R2="$(place "$TB" "$RUN-buy" BUY "$PRICE" 3)"; check "POST /v1/orders (buy 3 @ $PRICE) answers 202" "$(status)" 202
BUY_ID="$(num "$R2" orderId)"
if wait_for 30 order_is "$TA" "$SELL_ID" FILLED; then pass "sell order $SELL_ID is FILLED (the foreign cancel did not cancel it)"; else fail "sell order $SELL_ID is FILLED" "$(orders_of "$TA")"; fi
if wait_for 30 order_is "$TB" "$BUY_ID" FILLED; then pass "buy order $BUY_ID is FILLED"; else fail "buy order $BUY_ID is FILLED" "$(orders_of "$TB")"; fi
BO="$(orders_of "$TB")"
if printf '%s' "$BO" | grep -q '"orderId":'"$SELL_ID"','; then fail "the buyer's order list does not mention the seller's order" "$BO"; else pass "the buyer's order list does not mention the seller's order"; fi

echo "== 6. funds moved exactly"
NOTIONAL=$((PRICE * 3))
if wait_for 30 balance_is "$TA" "$BASE" "$((a_base - 3)) 0"; then pass "seller $BASE: $a_base -> $((a_base - 3)), 0 locked"; else fail "seller $BASE is $((a_base - 3)) with 0 locked" "$(balances_of "$TA")"; fi
if wait_for 30 balance_is "$TA" "$QUOTE" "$((a_quote + NOTIONAL)) 0"; then pass "seller $QUOTE: $a_quote -> $((a_quote + NOTIONAL))"; else fail "seller $QUOTE is $((a_quote + NOTIONAL))" "$(balances_of "$TA")"; fi
if wait_for 30 balance_is "$TB" "$BASE" "$((b_base + 3)) 0"; then pass "buyer $BASE: $b_base -> $((b_base + 3))"; else fail "buyer $BASE is $((b_base + 3))" "$(balances_of "$TB")"; fi
if wait_for 30 balance_is "$TB" "$QUOTE" "$((b_quote - NOTIONAL)) 0"; then pass "buyer $QUOTE: $b_quote -> $((b_quote - NOTIONAL)), 0 locked"; else fail "buyer $QUOTE is $((b_quote - NOTIONAL)) with 0 locked" "$(balances_of "$TB")"; fi

echo "== 7. the WebSocket saw it"
if [ -n "$WS_PID" ]; then
  wait "$WS_PID" 2>/dev/null
  if grep -q '"type":"diff"' "$TMP/ws.out"; then pass "a diff frame arrived: $(grep '"type":"diff"' "$TMP/ws.out" | head -n 1)"; else fail "a diff frame arrived" "$(cat "$TMP/ws.out" "$TMP/ws.err" 2>/dev/null | tail -n 3)"; fi
  if grep -q '"type":"trade"' "$TMP/ws.out"; then pass "a trade frame arrived: $(grep '"type":"trade"' "$TMP/ws.out" | head -n 1)"; else fail "a trade frame arrived" "$(cat "$TMP/ws.out" "$TMP/ws.err" 2>/dev/null | tail -n 3)"; fi
fi

echo "== 8. cancel releases the hold"
BID=$((PRICE - 100))
R3="$(place "$TB" "$RUN-bid" BUY "$BID" 2)"; BID_ID="$(num "$R3" orderId)"
q_now=$((b_quote - NOTIONAL)); held=$((BID * 2))
if wait_for 20 balance_is "$TB" "$QUOTE" "$((q_now - held)) $held"; then pass "a resting buy of 2 @ $BID locks $held $QUOTE"; else fail "a resting buy of 2 @ $BID locks $held $QUOTE" "$(balances_of "$TB")"; fi
R4="$(cancel "$TB" "$RUN-bid-cancel" "$BID_ID")"
check "DELETE /v1/orders/$BID_ID answers 202 CANCEL_ACCEPTED" "$(status) $R4" '202 {"orderId":'"$BID_ID"',"status":"CANCEL_ACCEPTED"}'
if wait_for 30 order_is "$TB" "$BID_ID" CANCELLED; then pass "order $BID_ID is CANCELLED"; else fail "order $BID_ID is CANCELLED" "$(orders_of "$TB")"; fi
if wait_for 30 balance_is "$TB" "$QUOTE" "$q_now 0"; then pass "the hold is released: $QUOTE back to $q_now, 0 locked"; else fail "the hold is released" "$(balances_of "$TB")"; fi

echo "== 9. bad requests"
place "$TB" "$RUN-huge" BUY 9000000000000 1000000 > /dev/null
check "an order above the size bounds answers 422 AMOUNT_TOO_LARGE" "$(status) $(str "$(cat "$TMP/body")" error)" "422 AMOUNT_TOO_LARGE"
# Far more than the demo funds, but inside the order bounds (price x quantity <= 10^18), so the refusal is
# about money, not size.
place "$TB" "$RUN-broke" BUY 9000000000 1000000 > /dev/null
check "an order the account cannot fund answers 422 INSUFFICIENT_FUNDS" "$(status) $(str "$(cat "$TMP/body")" error)" "422 INSUFFICIENT_FUNDS"
http POST "$GATEWAY/v1/orders" -H "$(auth "$TB")" -H "Idempotency-Key: $RUN-unknown" -H 'Content-Type: application/json' \
  -d '{"symbol":"NOPE-XYZ","side":"BUY","orderType":"LIMIT","timeInForce":"GTC","stpMode":"NONE","price":1,"quantity":1}' > /dev/null
check "an unknown symbol answers 400 UNKNOWN_SYMBOL" "$(status) $(str "$(cat "$TMP/body")" error)" "400 UNKNOWN_SYMBOL"
http POST "$GATEWAY/v1/orders" -H "Idempotency-Key: $RUN-noauth" -d '{}' > /dev/null
check "an order without a token answers 401" "$(status)" 401
check "the gateway's /metrics is not exposed through nginx" "$(http GET "$WEB/api/metrics" > /dev/null; status)" 404

echo "== 10. the matching engine restarts and the book is intact"
ASK=$((PRICE + 500))
R5="$(place "$TA" "$RUN-rest" SELL "$ASK" 1)"; REST_ID="$(num "$R5" orderId)"
if wait_for 20 book_has "\[$ASK,1\]"; then pass "a sell of 1 @ $ASK rests in the book"; else fail "a sell of 1 @ $ASK rests in the book"; fi
if [ "${SMOKE_SKIP_RESTART:-0}" = "1" ]; then
  echo "      (restart skipped: SMOKE_SKIP_RESTART=1)"
else
  MATCHING="$($COMPOSE ps -q matching 2>/dev/null | head -n 1)"
  [ -n "$MATCHING" ] || die "no matching container found via: $COMPOSE ps -q matching"
  BEFORE="$(metric "$MATCHING_OPS/metrics" vortex_matching_last_processed_offset)"
  STARTED_BEFORE="$(docker inspect -f '{{.State.StartedAt}}' "$MATCHING")"
  docker kill "$MATCHING" > /dev/null 2>&1 && pass "docker kill of the matching container (last processed offset $BEFORE)" || fail "docker kill of the matching container"
  restarted() { [ "$(docker inspect -f '{{.State.Running}} {{.State.StartedAt}}' "$MATCHING" 2>/dev/null)" != "true $STARTED_BEFORE" ] && [ "$(docker inspect -f '{{.State.Running}}' "$MATCHING" 2>/dev/null)" = "true" ]; }
  if wait_for 10 restarted; then
    pass "the restart policy started it again"
  else
    # Docker does not apply a restart policy to a container stopped by "docker kill"; start it like a supervisor would.
    docker start "$MATCHING" > /dev/null 2>&1
    echo "      (docker treats 'docker kill' as a manual stop and does not apply the restart policy; started it with 'docker start')"
  fi
  if wait_for 120 healthy "$MATCHING_OPS/ready"; then pass "matching is ready again"; else fail "matching is ready again" "$(docker logs --tail 5 "$MATCHING" 2>&1 | tail -n 3)"; fi
  START="$(metric "$MATCHING_OPS/metrics" vortex_matching_start_offset)"
  AFTER="$(metric "$MATCHING_OPS/metrics" vortex_matching_last_processed_offset)"
  caught_up() { [ "$(metric "$MATCHING_OPS/metrics" vortex_matching_last_processed_offset)" -ge "$BEFORE" ] 2>/dev/null; }
  if wait_for 60 caught_up; then pass "it resumed at offset $START and is back at offset >= $BEFORE"; else fail "it is back at offset >= $BEFORE" "start $START, now $AFTER"; fi
  if [ "${SMOKE_EXPECT_SNAPSHOT:-0}" = "1" ]; then
    if [ "${START:-0}" -gt 0 ] 2>/dev/null; then pass "it resumed from a snapshot (start offset $START > 0), not from the beginning of the log"; else fail "it resumed from a snapshot" "start offset: $START"; fi
  fi
fi
if wait_for 30 book_has "\[$ASK,1\]"; then pass "the resting order is still in the book after the restart"; else fail "the resting order is still in the book after the restart" "$(http GET "$MARKET_DATA/v1/orderbook/$SYMBOL")"; fi
cancel "$TA" "$RUN-rest-cancel" "$REST_ID" > /dev/null
check "the resting order can still be cancelled (202)" "$(status)" 202
if wait_for 30 order_is "$TA" "$REST_ID" CANCELLED; then pass "order $REST_ID is CANCELLED by the restarted engine"; else fail "order $REST_ID is CANCELLED by the restarted engine" "$(orders_of "$TA")"; fi
if wait_for 30 balance_is "$TA" "$BASE" "$((a_base - 3)) 0"; then pass "its hold is released: seller $BASE $((a_base - 3)), 0 locked"; else fail "its hold is released" "$(balances_of "$TA")"; fi
no_ask() { ! book_has "\[$ASK,1\]"; }
if wait_for 20 no_ask; then pass "the level is gone from the book"; else fail "the level is gone from the book"; fi

echo "== 11. the PostgreSQL ledger agrees with the Redis balances"
PG="${SMOKE_POSTGRES_CONTAINER:-vortex-postgres}"
DB_USER="$(sed -n 's/^VORTEX_DB_USER=//p' .env 2>/dev/null | head -n 1)"; DB_USER="${DB_USER:-vortex}"
# The database the services use: compose reads .env too, so an unset variable does not mean the default.
DB_NAME="${VORTEX_DB_NAME:-$(sed -n 's/^VORTEX_DB_NAME=//p' .env 2>/dev/null | head -n 1)}"; DB_NAME="${DB_NAME:-vortex}"
for who in "$A $TA" "$B $TB"; do
  acct="${who%% *}"; tok="${who#* }"
  agree() {
    REDIS_VIEW="$(for asset in $BASE $QUOTE; do printf '%s %s\n' "$asset" "$(balance "$(balances_of "$tok")" "$asset")"; done | sort)"
    LEDGER_VIEW="$(MSYS_NO_PATHCONV=1 docker exec "$PG" psql -U "$DB_USER" -d "$DB_NAME" -At -F ' ' \
      -c "SELECT asset, available, locked FROM accounts WHERE account_id = $acct AND asset IN ('$BASE','$QUOTE') ORDER BY asset" 2>/dev/null | tr -d '\r' | sort)"
    [ -n "$LEDGER_VIEW" ] && [ "$REDIS_VIEW" = "$LEDGER_VIEW" ]
  }
  if wait_for 30 agree; then pass "account $acct: ledger = risk store ($(printf '%s' "$LEDGER_VIEW" | tr '\n' ';'))"; else agree; fail "account $acct: ledger = risk store" "ledger: $(printf '%s' "$LEDGER_VIEW" | tr '\n' ';') | redis: $(printf '%s' "$REDIS_VIEW" | tr '\n' ';')"; fi
done
TRADES="$(MSYS_NO_PATHCONV=1 docker exec "$PG" psql -U "$DB_USER" -d "$DB_NAME" -At -c "SELECT count(*) FROM trades WHERE buy_order_id = $BUY_ID AND sell_order_id = $SELL_ID AND quantity = 3 AND price = $PRICE" 2>/dev/null | tr -d '\r')"
check "the ledger holds exactly one trade for the two orders" "$TRADES" 1
REC="$(http GET "$SETTLEMENT_OPS/reconciliation")"
if printf '%s' "$REC" | grep -q -e "\"accountId\":$A," -e "\"accountId\":$B," -e "Account $A " -e "Account $B "; then fail "reconciliation lists neither test account" "$REC"; else pass "reconciliation lists neither test account (passes so far: $(num "$REC" passes))"; fi

echo "== 12. metrics"
for m in "$GATEWAY/metrics vortex_gateway_http_requests_total" "$GATEWAY/metrics vortex_gateway_pending_intents" \
         "$MATCHING_OPS/metrics vortex_matching_last_processed_offset" "$MATCHING_OPS/metrics vortex_matching_input_lag" \
         "$SETTLEMENT_OPS/metrics vortex_settlement_events_applied_total" "$SETTLEMENT_OPS/metrics vortex_settlement_consumer_lag" \
         "$SETTLEMENT_OPS/metrics vortex_ledger_drift_accounts" "$SETTLEMENT_OPS/metrics vortex_risk_ledger_mismatch_accounts" \
         "$RISK_OPS/metrics vortex_risk_sync_events_applied_total" "$RISK_OPS/metrics vortex_risk_sync_consumer_lag" \
         "$MARKET_DATA/metrics vortex_market_data_diffs_applied_total"; do
  url="${m%% *}"; name="${m#* }"; v="$(metric "$url" "$name")"
  if [ -n "$v" ]; then pass "$name = $v"; else fail "$name is exported at $url"; fi
done
settled() { [ "$(metric "$SETTLEMENT_OPS/metrics" vortex_settlement_consumer_lag)" = "0" ] && [ "$(metric "$RISK_OPS/metrics" vortex_risk_sync_consumer_lag)" = "0" ] && [ "$(metric "$GATEWAY/metrics" vortex_gateway_pending_intents)" = "0" ]; }
if wait_for 30 settled; then pass "settlement lag, risk-sync lag and pending intents are all 0 at the end"; else fail "settlement lag, risk-sync lag and pending intents are all 0 at the end"; fi

[ -n "${PROBE_NAME:-}" ] && docker rm -f "$PROBE_NAME" > /dev/null 2>&1
rm -rf "$TMP"
printf '\n%s checks, %s failed\n' "$CHECKS" "$FAILED"
[ "$FAILED" -eq 0 ]

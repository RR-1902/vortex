-- Applies a list of settlement events to the hot risk store in ONE script call, in order, and stops at the first
-- event that is refused. One script call is one write command: under appendfsync always, Redis fsyncs once for
-- the whole list instead of once per event (ADR 0020).
--
-- This file is not run on its own. RedisBalanceHoldStore prepends the two per-event scripts, unchanged, each
-- wrapped as a function whose parameters are named KEYS and ARGV:
--     local function apply_trade(KEYS, ARGV) <apply_trade.lua> end
--     local function release_balance(KEYS, ARGV) <release_balance.lua> end
-- so every event is decided by exactly the code that decides it when it is applied alone: the same exact
-- integer arithmetic by sign, the same per-symbol high-water mark and fingerprint, the same gap, mismatch,
-- balance-limit and inconsistency checks made before anything of that event is written. Those scripts return
-- redis.error_reply(...) (a table with an `err` field) instead of raising, before they write; here that stops the
-- list like any other refusal.
--
-- ARGV[1]: the number of events n. Then, per event, its fields; KEYS likewise, per event:
--   trade:   ARGV 'T', then apply_trade.lua's ARGV[1..7]          KEYS: apply_trade.lua's KEYS[1..8]
--   release: ARGV 'R', then the amount ('0' = all that is left)    KEYS: the hold ("hold:<orderId>")
-- A release's balance key is read from its hold (accountId, asset), as RedisBalanceHoldStore.release does with
-- HGETALL before it runs release_balance.lua. That key is not declared in KEYS: this needs every key on one
-- node, which is true of the single Redis this project runs (idempotency_stale.lua makes the same assumption).
--
-- Returns a flat list, two entries per event looked at, in order:
--   trade:   status of apply_trade.lua (1 applied, 0 already applied, 2 gap, 3 balance limit, 4 mismatch,
--            5 inconsistent), then the symbol's mark (19 digits, "" if none)
--   release: 1 released, then "<released>|<available>|<locked>"; 0 no hold left, then "";
--            -2 inconsistent, then "<held>|<available>|<locked>|<balance key>" (nothing written)
--   either:  100, then the error message, for a refusal by redis.error_reply (nothing of that event written)
-- The list ends after all n events, or after the first event whose status is not 1 or 0. The events before it
-- were applied (or found already applied), it and the ones after it were not. A Redis error raised by a command
-- (not returned by a script) aborts the call as it always did; every event is idempotent, so the caller
-- redelivers from its last committed offset.
local n = tonumber(ARGV[1])
if not n or n < 0 or n ~= math.floor(n) then
    return redis.error_reply('apply_batch: the first argument must be the number of events')
end
-- The layout is checked as a whole before anything is written, so a malformed call changes nothing.
do
    local a, k = 2, 1
    for _ = 1, n do
        if ARGV[a] == 'T' then
            a, k = a + 8, k + 8
        elseif ARGV[a] == 'R' then
            a, k = a + 2, k + 1
        else
            return redis.error_reply('apply_batch: unknown event kind ' .. tostring(ARGV[a]))
        end
    end
    if a - 1 ~= #ARGV or k - 1 ~= #KEYS then
        return redis.error_reply('apply_batch: arguments and keys do not match the events')
    end
end
local out = {}
local a, k = 2, 1
for _ = 1, n do
    local kind = ARGV[a]
    local status, detail
    if kind == 'T' then
        local r = apply_trade({KEYS[k], KEYS[k + 1], KEYS[k + 2], KEYS[k + 3], KEYS[k + 4], KEYS[k + 5],
            KEYS[k + 6], KEYS[k + 7]},
            {ARGV[a + 1], ARGV[a + 2], ARGV[a + 3], ARGV[a + 4], ARGV[a + 5], ARGV[a + 6], ARGV[a + 7]})
        a, k = a + 8, k + 8
        if r.err then
            status, detail = 100, r.err
        else
            status, detail = r[1], r[4]
        end
    elseif kind == 'R' then
        local holdKey = KEYS[k]
        local amount = ARGV[a + 1]
        a, k = a + 2, k + 1
        local h = redis.call('HMGET', holdKey, 'accountId', 'asset')
        if redis.call('EXISTS', holdKey) == 0 then
            status, detail = 0, '' -- no hold left: released before, or spent to zero
        elseif not h[1] or not string.match(h[1], '^[1-9]%d*$') or not h[2] or #h[2] == 0 then
            status, detail = 100, 'hold ' .. holdKey .. ' has a corrupt accountId or asset'
        else
            local balKey = 'bal:' .. h[1] .. ':' .. h[2]
            local r = release_balance({balKey, holdKey}, {amount})
            if r.err then
                status, detail = 100, r.err
            elseif r[1] == -2 then
                status, detail = -2, r[2] .. '|' .. r[3] .. '|' .. r[4] .. '|' .. balKey
            elseif r[1] == 1 then
                status, detail = 1, r[2] .. '|' .. r[3] .. '|' .. r[4]
            elseif r[1] == 0 then
                status, detail = 0, ''
            else
                status, detail = 100, 'release_balance refused amount ' .. tostring(amount)
            end
        end
    end
    out[#out + 1] = status
    out[#out + 1] = detail
    if status ~= 1 and status ~= 0 then
        break
    end
end
return out

-- Applies one executed trade to the hot risk store, atomically and at most once.
--
-- At most once, for ever: trade ids are (symbolId << 40) | n with n = 1, 2, 3, ...: consecutive per symbol,
-- identical when the engine replays its input log, and each symbol's trades arrive in id order. So one
-- permanent value per symbol, the highest trade id applied, is enough: a trade is applied only if its id is
-- above it. Nothing expires, so a replay from offset 0 years later is still skipped.
--
-- And never past a hole: because the ids are consecutive, the next trade to apply is exactly "mark + 1". A
-- trade further ahead means the trades in between never reached this store (the engine lost output between
-- two records, this store was rolled back, or the consumer's offset was moved). Applying it would raise the
-- mark over the missing trades, and they would then be skipped as "already applied" when they do arrive: a
-- wrong balance for ever, silently. The script refuses instead (status 2, nothing written) and the consumer
-- stops. A symbol without a mark accepts any first id: a store that starts mid-stream (a new deployment of
-- this version, a rebuilt store) has nothing to compare with.
--
-- KEYS[1]: high-water marks, a hash: field = symbol id, value = last applied trade id (e.g. "risk:last-trade")
-- KEYS[2]: buy order hold  ("hold:<buyOrderId>")    KEYS[3]: sell order hold ("hold:<sellOrderId>")
-- KEYS[4]: buyer quote balance   KEYS[5]: seller base balance
-- KEYS[6]: seller quote balance  KEYS[7]: buyer base balance
-- ARGV[1]: notional (quote units)  ARGV[2]: quantity (base units): canonical decimal strings, positive
-- ARGV[3]: symbol id (field of KEYS[1])
-- ARGV[4]: trade id as exactly 19 decimal digits, zero-padded on the left. Ids are compared digit by digit,
--          so the comparison is exact for every positive 64-bit id and no bound on the symbol id is needed.
-- ARGV[5]: the id before it (trade id - 1) in the same form. "mark + 1 == id" is checked as "mark == id - 1",
--          a string equality, so no arithmetic on ids happens here.
-- ARGV[6]: the most an account may hold of one asset, available + locked (canonical decimal string)
-- KEYS[8]: fingerprints of each symbol's last applied trade, a hash: field = symbol id (e.g. "risk:last-trade-hash")
-- ARGV[7]: this trade's fingerprint (orders, accounts, notional, quantity; computed by the caller)
-- Returns: {status, spentFromBuyHold, spentFromSellHold, mark}
--   status 1: applied.
--   status 0: not above the symbol's mark: already applied (a redelivery or a replay). Nothing written.
--   status 2: a GAP: above mark + 1. Nothing written. mark = the symbol's current mark.
--   status 3: a credit would take an account above ARGV[6] (or out of the 64-bit range). Nothing written.
--   status 4: the trade id IS the mark but the trade is a different one (its fingerprint differs from the one
--             stored with the mark): a trade id used twice, i.e. an engine numbering its trades from 1 again. A
--             redelivery or a replay carries the same trade. Nothing written.
--   status 5: STORE INCONSISTENT: a hold would spend more than its account has locked. Nothing written.
--   The amounts are decimal STRINGS; mark is the stored 19-digit string ("" when the symbol has none).
-- No amounts are compared as Lua numbers and none is returned as one: see reserve_balance.lua.
local function canonical(s)
    return type(s) == 'string' and #s <= 19 and string.match(s, '^[1-9]%d*$') ~= nil
end

if not canonical(ARGV[1]) or not canonical(ARGV[2]) or not canonical(ARGV[6])
        or type(ARGV[7]) ~= 'string' or #ARGV[7] == 0 then
    return redis.error_reply('apply_trade: notional, quantity and balance limit must be canonical positive integers')
end
for _, id in ipairs({ARGV[4], ARGV[5]}) do
    if #id ~= 19 or not string.match(id, '^%d+$') then
        return redis.error_reply('apply_trade: trade ids must be 19 decimal digits')
    end
end
if ARGV[4] == '0000000000000000000' then
    return redis.error_reply('apply_trade: trade id must be positive')
end

-- a > b for two strings of 19 digits, byte by byte (no locale, no doubles).
local function above(a, b)
    for i = 1, 19 do
        local x, y = string.byte(a, i), string.byte(b, i)
        if x ~= y then
            return x > y
        end
    end
    return false
end

local last = redis.call('HGET', KEYS[1], ARGV[3])
if last then
    if not above(ARGV[4], last) then
        -- Only the last trade's fingerprint is kept, so only a trade under exactly the mark can be checked.
        if ARGV[4] == last then
            local seen = redis.call('HGET', KEYS[8], ARGV[3])
            if seen and seen ~= ARGV[7] then
                return {4, '0', '0', last}
            end
        end
        return {0, '0', '0', last}
    end
    if last ~= ARGV[5] then
        return {2, '0', '0', last}
    end
end

-- Checked before the first write, so a damaged hold stops the script with nothing changed.
for _, holdKey in ipairs({KEYS[2], KEYS[3]}) do
    local held = redis.call('HGET', holdKey, 'amount')
    if held and not canonical(held) then
        return redis.error_reply('apply_trade: ' .. holdKey .. ' has a corrupt amount')
    end
end

-- Would crediting `amount` take the account's available + locked above the limit? Decided before anything
-- real is written, by letting Redis add exactly and looking only at the sign of the result (a double keeps the
-- sign of a 64-bit integer, and zero is exact): a scratch field in the same hash receives available + locked +
-- amount - limit and is removed again. Any step that leaves the 64-bit range fails inside pcall, which is also
-- "too much". An account that does not exist yet is left not existing (HDEL of the last field removes the key).
local function exceeds(balKey, amount)
    local over = true
    redis.call('HSET', balKey, '_sum', redis.call('HGET', balKey, 'available') or '0')
    local r = redis.pcall('HINCRBY', balKey, '_sum', redis.call('HGET', balKey, 'locked') or '0')
    if type(r) == 'number' then
        r = redis.pcall('HINCRBY', balKey, '_sum', amount)
        if type(r) == 'number' then
            r = redis.pcall('HINCRBY', balKey, '_sum', '-' .. ARGV[6])
            if type(r) == 'number' then
                over = r > 0
            end
        end
    end
    redis.call('HDEL', balKey, '_sum')
    return over
end

if exceeds(KEYS[6], ARGV[1]) or exceeds(KEYS[7], ARGV[2]) then
    return {3, '0', '0', last or ''}
end

-- What a hold will spend (the smaller of the hold and the trade), decided without comparing amounts as numbers
-- and without leaving a trace: take, look at the sign, put back.
local function takeOf(holdKey, amount)
    local held = redis.call('HGET', holdKey, 'amount')
    if not held then
        return nil
    end
    local left = redis.call('HINCRBY', holdKey, 'amount', '-' .. amount)
    redis.call('HINCRBY', holdKey, 'amount', amount)
    if left < 0 then
        return held
    end
    return amount
end
-- Does the account have at least `take` locked? The same sign test, undone at once.
local function covered(balKey, take)
    if not take then
        return true
    end
    if redis.call('HEXISTS', balKey, 'locked') == 0 then
        return false -- a hold, and nothing locked at all: inconsistent (and nothing is created to find that out)
    end
    local r = redis.call('HINCRBY', balKey, 'locked', '-' .. take)
    redis.call('HINCRBY', balKey, 'locked', take)
    return r >= 0
end
-- A hold that claims more than its account has locked is a store that was written outside these scripts or
-- partly restored. Spending it would take locked below zero; release_balance.lua refuses the same (status -2).
if not covered(KEYS[4], takeOf(KEYS[2], ARGV[1])) or not covered(KEYS[5], takeOf(KEYS[3], ARGV[2])) then
    return {5, '0', '0', last or ''}
end
redis.call('HINCRBY', KEYS[6], 'available', ARGV[1])
redis.call('HINCRBY', KEYS[7], 'available', ARGV[2])

-- Spends min(held, amount) of an order's hold without comparing the two: take the amount from the hold and
-- look at the sign; below zero means the trade asked for more than was held, so exactly the held amount is
-- spent. A hold that reaches zero is deleted. An order without a hold spends nothing.
local function spend(holdKey, balKey, amount)
    local held = redis.call('HGET', holdKey, 'amount')
    if not held then
        return '0'
    end
    local take = amount
    local left = redis.call('HINCRBY', holdKey, 'amount', '-' .. amount)
    if left < 0 then
        take = held
        left = 0
    end
    if left == 0 then
        redis.call('DEL', holdKey)
    end
    redis.call('HINCRBY', balKey, 'locked', '-' .. take)
    return take
end

local spentBuy = spend(KEYS[2], KEYS[4], ARGV[1])
local spentSell = spend(KEYS[3], KEYS[5], ARGV[2])
redis.call('HSET', KEYS[1], ARGV[3], ARGV[4])
redis.call('HSET', KEYS[8], ARGV[3], ARGV[7])
return {1, spentBuy, spentSell, ARGV[4]}

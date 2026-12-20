-- Applies one executed trade to the hot risk store, atomically and at most once.
--
-- At most once, for ever: trade ids are (symbolId << 40) | n, strictly increasing per symbol, identical when
-- the engine replays its input log, and each symbol's trades arrive in id order. So one permanent value per
-- symbol, the highest trade id applied, is enough: a trade is applied only if its id is above it. Nothing
-- expires, so a replay from offset 0 years later is still skipped (the per-event marker with a TTL that this
-- replaces forgot old trades, and a replayed old trade then credited both sides a second time).
--
-- KEYS[1]: high-water marks, a hash: field = symbol id, value = last applied trade id (e.g. "risk:last-trade")
-- KEYS[2]: buy order hold  ("hold:<buyOrderId>")    KEYS[3]: sell order hold ("hold:<sellOrderId>")
-- KEYS[4]: buyer quote balance   KEYS[5]: seller base balance
-- KEYS[6]: seller quote balance  KEYS[7]: buyer base balance
-- ARGV[1]: notional (quote units)  ARGV[2]: quantity (base units): canonical decimal strings, positive
-- ARGV[3]: symbol id (field of KEYS[1])
-- ARGV[4]: trade id as exactly 19 decimal digits, zero-padded on the left. Ids are compared digit by digit,
--          so the comparison is exact for every positive 64-bit id and no bound on the symbol id is needed.
-- Returns: {1, spentFromBuyHold, spentFromSellHold}, or {0, "0", "0"} if this trade id is not above the
--          symbol's high-water mark (already applied). The amounts are decimal STRINGS.
-- No amounts are compared as Lua numbers and none is returned as one: see reserve_balance.lua.
local function canonical(s)
    return type(s) == 'string' and #s <= 19 and string.match(s, '^[1-9]%d*$') ~= nil
end

if not canonical(ARGV[1]) or not canonical(ARGV[2]) then
    return redis.error_reply('apply_trade: notional and quantity must be canonical positive integers')
end
if #ARGV[4] ~= 19 or not string.match(ARGV[4], '^%d+$') or ARGV[4] == '0000000000000000000' then
    return redis.error_reply('apply_trade: trade id must be 19 decimal digits and positive')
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
if last and not above(ARGV[4], last) then
    return {0, '0', '0'}
end

-- Checked before the first write, so a damaged hold stops the script with nothing changed.
for _, holdKey in ipairs({KEYS[2], KEYS[3]}) do
    local held = redis.call('HGET', holdKey, 'amount')
    if held and not canonical(held) then
        return redis.error_reply('apply_trade: ' .. holdKey .. ' has a corrupt amount')
    end
end

-- Credits first: they are the only steps that can fail (a balance leaving the 64-bit range), and failing
-- before anything else was written leaves nothing to undo but the first credit.
local c1 = redis.pcall('HINCRBY', KEYS[6], 'available', ARGV[1])
if type(c1) == 'table' and c1.err then
    return redis.error_reply('apply_trade: seller quote credit failed: ' .. c1.err)
end
local c2 = redis.pcall('HINCRBY', KEYS[7], 'available', ARGV[2])
if type(c2) == 'table' and c2.err then
    redis.call('HINCRBY', KEYS[6], 'available', '-' .. ARGV[1])
    return redis.error_reply('apply_trade: buyer base credit failed: ' .. c2.err)
end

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
return {1, spentBuy, spentSell}

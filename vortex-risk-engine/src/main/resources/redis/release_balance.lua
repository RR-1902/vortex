-- Atomic Pre-Trade Risk Engine hold release script (used on cancel, reject, or unfilled IOC/FOK).
-- KEYS[1]: account balance hash (e.g. "bal:<accountId>:<asset>")
-- KEYS[2]: hold record key (e.g. "hold:<orderId>")
-- ARGV[1]: amount to release: "0" (everything that is left) or a canonical decimal string of a positive
--          64-bit integer. Asking for more than the hold has releases exactly what the hold has.
-- Returns: {status, releasedAmount, available, locked}; the three amounts are decimal STRINGS
--   status: 1 = released, 0 = no_active_hold (idempotent), -1 = invalid amount argument,
--           -2 = STORE INCONSISTENT: the hold exists but the account has less locked than the hold says.
--                Nothing is changed. The caller must stop and say so, not carry on: see RiskHoldSyncConsumer.
-- No amounts are compared as Lua numbers and none is returned as one: see reserve_balance.lua.
local function canonical(s)
    return type(s) == 'string' and #s <= 19 and string.match(s, '^[1-9]%d*$') ~= nil
end

local function balance()
    return redis.call('HGET', KEYS[1], 'available') or '0', redis.call('HGET', KEYS[1], 'locked') or '0'
end

if ARGV[1] ~= '0' and not canonical(ARGV[1]) then
    return {-1, '0', '0', '0'}
end
if redis.call('EXISTS', KEYS[2]) == 0 then
    local available, locked = balance()
    return {0, '0', available, locked}
end
local held = redis.call('HGET', KEYS[2], 'amount')
if not canonical(held) then
    return redis.error_reply('hold ' .. KEYS[2] .. ' has a corrupt amount')
end

-- min(held, requested) without comparing the two: take the request from the hold and look at the sign. Below
-- zero means the request was larger, so put it back and take exactly what the hold has.
local take = held
local left = 0
if ARGV[1] ~= '0' then
    left = redis.call('HINCRBY', KEYS[2], 'amount', '-' .. ARGV[1])
    if left < 0 then
        redis.call('HINCRBY', KEYS[2], 'amount', ARGV[1])
        left = 0
    else
        take = ARGV[1]
    end
end
if take == held then
    redis.call('HSET', KEYS[2], 'amount', '0')
end

local function putBack()
    redis.call('HINCRBY', KEYS[2], 'amount', take)
end

-- The account must have at least that much locked. If it does not, the store is inconsistent: undo and say so.
if redis.call('HINCRBY', KEYS[1], 'locked', '-' .. take) < 0 then
    redis.call('HINCRBY', KEYS[1], 'locked', take)
    putBack()
    local available, locked = balance()
    return {-2, held, available, locked}
end
local credited = redis.pcall('HINCRBY', KEYS[1], 'available', take)
if type(credited) == 'table' and credited.err then
    redis.call('HINCRBY', KEYS[1], 'locked', take)
    putBack()
    return redis.error_reply('available balance would overflow: ' .. credited.err)
end
if left == 0 then
    redis.call('DEL', KEYS[2])
end

local available, locked = balance()
return {1, take, available, locked}

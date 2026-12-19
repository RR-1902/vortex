-- Atomic Pre-Trade Risk Engine hold consumption script (a trade spent part of an order's hold).
-- Funds leave the account: locked drops, available is unchanged, the hold shrinks.
-- KEYS[1]: account balance hash (e.g. "bal:<accountId>:<asset>")
-- KEYS[2]: hold record key (e.g. "hold:<orderId>")
-- ARGV[1]: amount to consume (integer fixed-point units, must be > 0)
-- Returns: {status, consumedAmount, available, locked}
--   status: 1 = consumed, 0 = no_active_hold, -1 = invalid_consume
local requested = tonumber(ARGV[1])
if not requested or requested <= 0 then
    return {-1, 0, 0, 0}
end

local available = tonumber(redis.call('HGET', KEYS[1], 'available') or '0')
local locked = tonumber(redis.call('HGET', KEYS[1], 'locked') or '0')

if redis.call('EXISTS', KEYS[2]) == 0 then
    return {0, 0, available, locked}
end

local held = tonumber(redis.call('HGET', KEYS[2], 'amount') or '0')
local toConsume = math.min(requested, held)

if locked < toConsume then
    return {-1, 0, available, locked}
end

local newLocked = locked - toConsume
local remainingHold = held - toConsume

redis.call('HSET', KEYS[1], 'locked', tostring(newLocked))
if remainingHold == 0 then
    redis.call('DEL', KEYS[2])
else
    redis.call('HSET', KEYS[2], 'amount', tostring(remainingHold))
end

return {1, toConsume, available, newLocked}

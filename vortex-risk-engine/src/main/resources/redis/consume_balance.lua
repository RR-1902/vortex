-- Atomic Pre-Trade Risk Engine hold consumption script (a trade spent part of an order's hold).
-- Funds leave the account: locked drops, available is unchanged, the hold shrinks.
-- KEYS[1]: account balance hash (e.g. "bal:<accountId>:<asset>")
-- KEYS[2]: hold record key (e.g. "hold:<orderId>")
-- ARGV[1]: amount to consume (integer fixed-point units, must be > 0)
-- Returns: {status, consumedAmount, available, locked}
--   status: 1 = consumed, 0 = no_active_hold, -1 = invalid_consume
-- All writes use HINCRBY (exact integers); see reserve_balance.lua.
local requested = tonumber(ARGV[1])
if not requested or requested <= 0 then
    return {-1, 0, 0, 0}
end

if redis.call('EXISTS', KEYS[2]) == 0 then
    return {0, 0, tonumber(redis.call('HGET', KEYS[1], 'available') or '0'),
            tonumber(redis.call('HGET', KEYS[1], 'locked') or '0')}
end

local heldStr = redis.call('HGET', KEYS[2], 'amount') or '0'
local takeStr = ARGV[1]
if tonumber(heldStr) < requested then
    takeStr = heldStr
end
local locked = tonumber(redis.call('HGET', KEYS[1], 'locked') or '0')
if locked < tonumber(takeStr) then
    return {-1, 0, tonumber(redis.call('HGET', KEYS[1], 'available') or '0'), locked}
end

local newLocked = redis.call('HINCRBY', KEYS[1], 'locked', '-' .. takeStr)
local remainingHold = redis.call('HINCRBY', KEYS[2], 'amount', '-' .. takeStr)
if remainingHold == 0 then
    redis.call('DEL', KEYS[2])
end

return {1, tonumber(takeStr), tonumber(redis.call('HGET', KEYS[1], 'available') or '0'), newLocked}

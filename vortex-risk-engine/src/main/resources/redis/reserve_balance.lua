-- Atomic Pre-Trade Risk Engine balance reservation script.
-- KEYS[1]: account balance hash (e.g. "bal:<accountId>:<asset>") with fields "available" and "locked"
-- KEYS[2]: idempotent hold record key (e.g. "hold:<orderId>")
-- ARGV[1]: integer hold amount in fixed-point units (must be > 0)
-- ARGV[2]: asset code
-- ARGV[3]: accountId
-- ARGV[4]: hold TTL in seconds (0 = no expiry while order is resting)
-- Returns: {status, available, locked}
--   status: 1 = reserved, 2 = duplicate_hold_idempotent, 0 = insufficient_funds, -1 = invalid_amount
local amount = tonumber(ARGV[1])
if not amount or amount <= 0 then
    return {-1, 0, 0}
end

if redis.call('EXISTS', KEYS[2]) == 1 then
    local avail = tonumber(redis.call('HGET', KEYS[1], 'available') or '0')
    local locked = tonumber(redis.call('HGET', KEYS[1], 'locked') or '0')
    return {2, avail, locked}
end

local available = tonumber(redis.call('HGET', KEYS[1], 'available') or '0')
local locked = tonumber(redis.call('HGET', KEYS[1], 'locked') or '0')

if available < amount then
    return {0, available, locked}
end

local newAvailable = available - amount
local newLocked = locked + amount

redis.call('HSET', KEYS[1], 'available', tostring(newAvailable), 'locked', tostring(newLocked))
redis.call('HSET', KEYS[2], 'accountId', ARGV[3], 'asset', ARGV[2], 'amount', tostring(amount))

local ttl = tonumber(ARGV[4])
if ttl and ttl > 0 then
    redis.call('EXPIRE', KEYS[2], ttl)
end

return {1, newAvailable, newLocked}

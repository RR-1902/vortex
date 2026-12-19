-- Atomic Pre-Trade Risk Engine balance reservation script.
-- KEYS[1]: account balance hash (e.g. "bal:<accountId>:<asset>") with fields "available" and "locked"
-- KEYS[2]: idempotent hold record key (e.g. "hold:<orderId>")
-- ARGV[1]: integer hold amount in fixed-point units (must be > 0)
-- ARGV[2]: asset code
-- ARGV[3]: accountId
-- ARGV[4]: hold TTL in seconds (0 = no expiry while order is resting)
-- Returns: {status, available, locked}
--   status: 1 = reserved, 2 = duplicate_hold_idempotent, 0 = insufficient_funds, -1 = invalid_amount
-- Money is never written back through a Lua number: HINCRBY keeps exact 64-bit integers, while
-- tostring() of a Lua double switches to scientific notation above ~1e14 and drops digits.
local amount = tonumber(ARGV[1])
if not amount or amount <= 0 then
    return {-1, 0, 0}
end

if redis.call('EXISTS', KEYS[2]) == 1 then
    return {2, tonumber(redis.call('HGET', KEYS[1], 'available') or '0'),
            tonumber(redis.call('HGET', KEYS[1], 'locked') or '0')}
end

local available = tonumber(redis.call('HGET', KEYS[1], 'available') or '0')
if available < amount then
    return {0, available, tonumber(redis.call('HGET', KEYS[1], 'locked') or '0')}
end

local newAvailable = redis.call('HINCRBY', KEYS[1], 'available', '-' .. ARGV[1])
local newLocked = redis.call('HINCRBY', KEYS[1], 'locked', ARGV[1])
redis.call('HSET', KEYS[2], 'accountId', ARGV[3], 'asset', ARGV[2], 'amount', ARGV[1])

local ttl = tonumber(ARGV[4])
if ttl and ttl > 0 then
    redis.call('EXPIRE', KEYS[2], ttl)
end

return {1, newAvailable, newLocked}

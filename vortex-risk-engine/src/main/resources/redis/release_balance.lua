-- Atomic Pre-Trade Risk Engine hold release script (used on cancel, reject, or unfilled IOC/FOK).
-- KEYS[1]: account balance hash (e.g. "bal:<accountId>:<asset>")
-- KEYS[2]: hold record key (e.g. "hold:<orderId>")
-- ARGV[1]: amount to release (integer fixed-point units; 0 releases full remaining hold)
-- Returns: {status, releasedAmount, available, locked}
--   status: 1 = released, 0 = no_active_hold (idempotent), -1 = invalid_release
if redis.call('EXISTS', KEYS[2]) == 0 then
    local avail = tonumber(redis.call('HGET', KEYS[1], 'available') or '0')
    local locked = tonumber(redis.call('HGET', KEYS[1], 'locked') or '0')
    return {0, 0, avail, locked}
end

local held = tonumber(redis.call('HGET', KEYS[2], 'amount') or '0')
local requested = tonumber(ARGV[1])
if not requested or requested < 0 then
    return {-1, 0, 0, 0}
end

local toRelease = requested == 0 and held or math.min(requested, held)
local available = tonumber(redis.call('HGET', KEYS[1], 'available') or '0')
local locked = tonumber(redis.call('HGET', KEYS[1], 'locked') or '0')

if locked < toRelease then
    return {-1, 0, available, locked}
end

local newAvailable = available + toRelease
local newLocked = locked - toRelease
local remainingHold = held - toRelease

redis.call('HSET', KEYS[1], 'available', tostring(newAvailable), 'locked', tostring(newLocked))
if remainingHold == 0 then
    redis.call('DEL', KEYS[2])
else
    redis.call('HSET', KEYS[2], 'amount', tostring(remainingHold))
end

return {1, toRelease, newAvailable, newLocked}

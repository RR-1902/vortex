-- Atomic Pre-Trade Risk Engine hold release script (used on cancel, reject, or unfilled IOC/FOK).
-- KEYS[1]: account balance hash (e.g. "bal:<accountId>:<asset>")
-- KEYS[2]: hold record key (e.g. "hold:<orderId>")
-- ARGV[1]: amount to release (integer fixed-point units; 0 releases full remaining hold)
-- Returns: {status, releasedAmount, available, locked}
--   status: 1 = released, 0 = no_active_hold (idempotent), -1 = invalid_release
-- All writes use HINCRBY (exact integers); see reserve_balance.lua.
if redis.call('EXISTS', KEYS[2]) == 0 then
    return {0, 0, tonumber(redis.call('HGET', KEYS[1], 'available') or '0'),
            tonumber(redis.call('HGET', KEYS[1], 'locked') or '0')}
end

local heldStr = redis.call('HGET', KEYS[2], 'amount') or '0'
local held = tonumber(heldStr)
local requested = tonumber(ARGV[1])
if not requested or requested < 0 then
    return {-1, 0, 0, 0}
end

-- Pick the amount as a string so HINCRBY gets the exact integer, not a rounded double.
local toReleaseStr = heldStr
if requested ~= 0 and requested < held then
    toReleaseStr = ARGV[1]
end
local locked = tonumber(redis.call('HGET', KEYS[1], 'locked') or '0')
if locked < tonumber(toReleaseStr) then
    return {-1, 0, tonumber(redis.call('HGET', KEYS[1], 'available') or '0'), locked}
end

local newAvailable = redis.call('HINCRBY', KEYS[1], 'available', toReleaseStr)
local newLocked = redis.call('HINCRBY', KEYS[1], 'locked', '-' .. toReleaseStr)
local remainingHold = redis.call('HINCRBY', KEYS[2], 'amount', '-' .. toReleaseStr)
if remainingHold == 0 then
    redis.call('DEL', KEYS[2])
end

return {1, tonumber(toReleaseStr), newAvailable, newLocked}

-- Credits an account's available balance at most once per event id (deposits mirrored from the ledger).
-- KEYS[1]: applied marker (e.g. "credited:<eventId>")
-- KEYS[2]: account balance hash (e.g. "bal:<accountId>:<asset>")
-- ARGV[1]: amount (integer fixed-point units, must be > 0)   ARGV[2]: marker TTL seconds
-- Returns: {1, newAvailable} if credited, {0, available} if this event was already applied, {-1, 0} if invalid.
-- The write uses HINCRBY with the string amount (exact integers); see reserve_balance.lua.
local amount = tonumber(ARGV[1])
if not amount or amount <= 0 then
    return {-1, 0}
end
if not redis.call('SET', KEYS[1], '1', 'NX', 'EX', tonumber(ARGV[2])) then
    return {0, tonumber(redis.call('HGET', KEYS[2], 'available') or '0')}
end
return {1, redis.call('HINCRBY', KEYS[2], 'available', ARGV[1])}

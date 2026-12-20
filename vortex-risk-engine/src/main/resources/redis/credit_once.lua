-- Credits an account's available balance at most once per event id (deposits mirrored from the ledger).
-- KEYS[1]: applied marker (e.g. "credited:<eventId>"). It is PERMANENT: a deposit can be redelivered at any
--          time (a consumer group reset, a topic replayed from the start), and crediting it again would be
--          money from nothing. Deposits are few, so one small key per deposit for ever is the cheaper side.
-- KEYS[2]: account balance hash (e.g. "bal:<accountId>:<asset>")
-- ARGV[1]: amount: a canonical decimal string of a positive 64-bit integer
-- ARGV[2]: the most the account may hold of this asset, available + locked (canonical decimal string)
-- Returns: {1, newAvailable} if credited, {0, available} if this event was already applied, {-1, "0"} if
--          the amount is invalid, {-2, available} if the credit would take available + locked above ARGV[2]
--          (or out of the 64-bit range): nothing is written and the marker is NOT set, so the deposit is not
--          lost. The balance is a decimal STRING (see reserve_balance.lua).
local function canonical(s)
    return type(s) == 'string' and #s <= 19 and string.match(s, '^[1-9]%d*$') ~= nil
end
if not canonical(ARGV[1]) or not canonical(ARGV[2]) then
    return {-1, '0'}
end
if redis.call('EXISTS', KEYS[1]) == 1 then
    redis.call('PERSIST', KEYS[1]) -- a marker written before markers became permanent still carries a TTL
    return {0, redis.call('HGET', KEYS[2], 'available') or '0'}
end

-- Decided before the credit is written: Redis adds available + locked + amount - limit exactly in a scratch
-- field and only the sign of the result is read (see apply_trade.lua). A step that leaves the 64-bit range
-- fails inside pcall and counts as "too much".
local over = true
redis.call('HSET', KEYS[2], '_sum', redis.call('HGET', KEYS[2], 'available') or '0')
local r = redis.pcall('HINCRBY', KEYS[2], '_sum', redis.call('HGET', KEYS[2], 'locked') or '0')
if type(r) == 'number' then
    r = redis.pcall('HINCRBY', KEYS[2], '_sum', ARGV[1])
    if type(r) == 'number' then
        r = redis.pcall('HINCRBY', KEYS[2], '_sum', '-' .. ARGV[2])
        if type(r) == 'number' then
            over = r > 0
        end
    end
end
redis.call('HDEL', KEYS[2], '_sum')
if over then
    return {-2, redis.call('HGET', KEYS[2], 'available') or '0'}
end

redis.call('HINCRBY', KEYS[2], 'available', ARGV[1])
redis.call('SET', KEYS[1], '1')
return {1, redis.call('HGET', KEYS[2], 'available')}

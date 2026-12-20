-- Atomic Pre-Trade Risk Engine balance reservation script. One decision per order id, for ever (until the
-- tombstone TTL): the first call decides, every later call for the same id gets a consistent answer.
-- KEYS[1]: account balance hash (e.g. "bal:<accountId>:<asset>") with fields "available" and "locked"
-- KEYS[2]: hold record key (e.g. "hold:<orderId>"): accountId, asset, amount (live, shrinks as trades spend
--          it) and original (the amount first reserved, never changed)
-- KEYS[3]: order-id tombstone (e.g. "ordseen:<orderId>") = "<R|X>|<accountId>|<asset>|<amount>"
--          R = funds were reserved for this id, X = this id was refused for insufficient funds
-- ARGV[1]: integer hold amount in fixed-point units (must be > 0), canonical decimal string
-- ARGV[2]: asset code
-- ARGV[3]: accountId
-- ARGV[4]: hold TTL in seconds (0 = no expiry while order is resting)
-- ARGV[5]: tombstone TTL in seconds (must be > 0)
-- Returns: {status, available, locked}
--   status:  1 = reserved
--            2 = duplicate_idempotent: the hold exists and account, asset and original amount all match
--            3 = order_id_conflict: this id is already bound to a different account, asset or amount
--            4 = already_processed: this exact reservation was made before and its hold is gone, i.e. the
--                order reached the engine and finished (or its hold was released)
--            0 = insufficient_funds (sticky: a repeat for the same id is refused again even if funds
--                arrived in between, so two callers resuming one request can never disagree)
--           -1 = invalid_amount
-- Money is never written back through a Lua number: HINCRBY keeps exact 64-bit integers, while
-- tostring() of a Lua double switches to scientific notation above ~1e14 and drops digits. For the same
-- reason amounts are compared for equality as strings, never as doubles (exact only below 2^53).
local amount = tonumber(ARGV[1])
if not amount or amount <= 0 then
    return {-1, 0, 0}
end

local function balance()
    return tonumber(redis.call('HGET', KEYS[1], 'available') or '0'),
           tonumber(redis.call('HGET', KEYS[1], 'locked') or '0')
end

local identity = ARGV[3] .. '|' .. ARGV[2] .. '|' .. ARGV[1]

if redis.call('EXISTS', KEYS[2]) == 1 then
    local h = redis.call('HMGET', KEYS[2], 'accountId', 'asset', 'original')
    local available, locked = balance()
    if h[1] == ARGV[3] and h[2] == ARGV[2] and h[3] == ARGV[1] then
        return {2, available, locked}
    end
    return {3, available, locked}
end

local seen = redis.call('GET', KEYS[3])
if seen then
    local available, locked = balance()
    if seen == 'R|' .. identity then
        return {4, available, locked}
    end
    if seen == 'X|' .. identity then
        return {0, available, locked}
    end
    return {3, available, locked}
end

local ttl = tonumber(ARGV[5])
if not ttl or ttl <= 0 then
    return redis.error_reply('tombstone TTL must be positive')
end

local available, locked = balance()
if available < amount then
    redis.call('SET', KEYS[3], 'X|' .. identity, 'EX', ttl)
    return {0, available, locked}
end

local newAvailable = redis.call('HINCRBY', KEYS[1], 'available', '-' .. ARGV[1])
local newLocked = redis.call('HINCRBY', KEYS[1], 'locked', ARGV[1])
redis.call('HSET', KEYS[2], 'accountId', ARGV[3], 'asset', ARGV[2], 'amount', ARGV[1], 'original', ARGV[1])
redis.call('SET', KEYS[3], 'R|' .. identity, 'EX', ttl)

local holdTtl = tonumber(ARGV[4])
if holdTtl and holdTtl > 0 then
    redis.call('EXPIRE', KEYS[2], holdTtl)
end

return {1, newAvailable, newLocked}

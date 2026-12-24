-- Atomic Pre-Trade Risk Engine balance reservation script. One decision per order id, for ever (until the
-- tombstone TTL): the first call decides, every later call for the same id gets a consistent answer.
-- KEYS[1]: account balance hash (e.g. "bal:<accountId>:<asset>") with fields "available" and "locked"
-- KEYS[2]: hold record key (e.g. "hold:<orderId>"): accountId, asset, amount (live, shrinks as trades spend
--          it) and original (the amount first reserved, never changed)
-- KEYS[3]: order-id tombstone (e.g. "ordseen:<orderId>") = "<R|X>|<accountId>|<asset>|<amount>"
--          R = funds were reserved for this id, X = this id was refused for insufficient funds
-- ARGV[1]: hold amount in fixed-point units: a canonical decimal string of a positive 64-bit integer
--          (digits only, no sign, no leading zero)
-- ARGV[2]: asset code
-- ARGV[3]: accountId
-- ARGV[4]: hold TTL in seconds (0 = no expiry while order is resting)
-- ARGV[5]: tombstone TTL in seconds (must be > 0)
-- Returns: {status, available, locked}; available and locked are decimal STRINGS (see below)
--   status:  1 = reserved
--            2 = duplicate_idempotent: the hold exists and account, asset and original amount all match
--            3 = order_id_conflict: this id is already bound to a different account, asset or amount
--            4 = already_processed: this exact reservation was made before and its hold is gone, i.e. the
--                order reached the engine and finished (or its hold was released)
--            0 = insufficient_funds (sticky: a repeat for the same id is refused again even if funds
--                arrived in between, so two callers resuming one request can never disagree)
--           -1 = invalid_amount
--
-- How money is handled in every script of this directory. A Lua number is a double: exact only up to 2^53,
-- while balances are 64-bit integers. So:
--   * No two amounts are ever compared as numbers. "Is there enough?" is answered by doing the exact
--     HINCRBY and looking at the SIGN of the result (the sign of a 64-bit integer survives the conversion to
--     a double, and zero converts exactly); a result below zero is undone with the exact inverse HINCRBY.
--   * Equality of amounts is string equality (inputs are canonical, stored values are written by HINCRBY,
--     which always produces the canonical form).
--   * Amounts are never written from a Lua number and never returned as one: every amount in a reply is the
--     stored string (HGET) or the argument string, and the client parses it as a 64-bit integer.
local function canonical(s)
    return type(s) == 'string' and #s <= 19 and string.match(s, '^[1-9]%d*$') ~= nil
end

if not canonical(ARGV[1]) then
    return {-1, '0', '0'}
end

local function balance()
    return redis.call('HGET', KEYS[1], 'available') or '0', redis.call('HGET', KEYS[1], 'locked') or '0'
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

-- An account that has never been credited has nothing to take from (and gets no key created for it here).
local enough = redis.call('HEXISTS', KEYS[1], 'available') == 1
if enough then
    -- Take the amount, then look at the sign. A 19-digit argument beyond the 64-bit range makes this first
    -- write fail and the script stops before changing anything.
    if redis.call('HINCRBY', KEYS[1], 'available', '-' .. ARGV[1]) < 0 then
        redis.call('HINCRBY', KEYS[1], 'available', ARGV[1])
        enough = false
    end
end
if not enough then
    redis.call('SET', KEYS[3], 'X|' .. identity, 'EX', ttl)
    local available, locked = balance()
    return {0, available, locked}
end

-- The only step that can still fail is locked + amount leaving the 64-bit range; give the funds back first.
local moved = redis.pcall('HINCRBY', KEYS[1], 'locked', ARGV[1])
if type(moved) == 'table' and moved.err then
    redis.call('HINCRBY', KEYS[1], 'available', ARGV[1])
    return redis.error_reply('locked balance would overflow: ' .. moved.err)
end
redis.call('HSET', KEYS[2], 'accountId', ARGV[3], 'asset', ARGV[2], 'amount', ARGV[1], 'original', ARGV[1])
redis.call('SET', KEYS[3], 'R|' .. identity, 'EX', ttl)

local holdTtl = tonumber(ARGV[4])
if holdTtl and holdTtl > 0 then
    redis.call('EXPIRE', KEYS[2], holdTtl)
end

local available, locked = balance()
return {1, available, locked}

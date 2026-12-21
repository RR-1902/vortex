-- The gateway's first state change for a request, in ONE script call (ADR 0020): the rate limit, the
-- Idempotency-Key claim with its write-ahead intent, the order id (a new order only) and the funds reserve (a
-- new order only). Under appendfsync always one script call is one fsync; the separate calls were four writes
-- and a read, each waited for in turn.
--
-- Not run on its own: RedisPerimeterClient prepends rate_limit.lua, order_id.lua, idempotency.lua and the risk
-- module's reserve_balance.lua, unchanged, each wrapped as a function whose parameters are named KEYS and ARGV
-- (com.vortex.risk.LuaScripts). Every decision here is therefore made by the same code that makes it when the
-- steps run one by one, in the same order; the combined call only removes the moments between them.
--
-- KEYS[1]: rate-limit key ("rl:acct:<accountId>")      KEYS[2]: idempotency key ("idem:<accountId>:<key>")
-- KEYS[3]: pending-intent index ("idem:pending")       KEYS[4]: order-id sequence ("vortex:order-seq")
-- KEYS[5]: the account's balance of the held asset ("bal:<accountId>:<asset>"); any key when nothing is held
-- ARGV[1]: now (ms)   ARGV[2]: rate window (ms)   ARGV[3]: requests allowed per window   ARGV[4]: rate entry id
-- ARGV[5]: 'N' a new order (allocate an id), 'C' a cancel (the intent is complete as it is)
-- ARGV[6]: 'N': the intent after its order id, "|<cap>|<fingerprint>|<base64 of the command with order id 0>";
--          'C': the whole intent
-- ARGV[7]: intent TTL (s)   ARGV[8]: order ids per millisecond of the sequence's floor
-- ARGV[9]: '1' reserve funds for the new order, '0' not   ARGV[10]: amount   ARGV[11]: asset   ARGV[12]: account
-- ARGV[13]: order-id tombstone TTL (s): the hold store's
-- The hold and tombstone keys are named after the id allocated here ("hold:<id>", "ordseen:<id>"), so they cannot
-- be declared in KEYS. That needs every key on one node: true for the single Redis this project runs (as
-- idempotency_stale.lua already assumes).
--
-- Returns
--   {0}                                            rate limited: nothing else was read or written
--   {2, payload}                                   the key already exists (an intent or a response): nothing else
--                                                  written, no order id taken
--   {1, intent, id, floor}                         claimed; for a cancel id and floor are ""
--   {1, intent, id, floor, status, available, locked}   claimed, and reserve_balance.lua answered
--   {1, intent, id, floor, 'E', message}           claimed, and reserve_balance.lua refused with an error before
--                                                  writing; the intent stands and resuming it reserves again
--
-- Why the order matters. The rate limit is decided first, as before. The key is looked up before an id is
-- taken, so a retry and the loser of two first requests take no id. The intent is written before the reserve:
-- if a command of this script fails after the claim (it cannot be undone; Redis does not roll scripts back),
-- the key holds the complete intent and the resume path reserves for it, which is exactly the state the separate
-- calls left after a crash between claim and reserve. A reserve without its intent can never exist.
if ARGV[5] ~= 'N' and ARGV[5] ~= 'C' then
    return redis.error_reply('admit_order: ARGV[5] must be N or C')
end
local limited = rate_limit({KEYS[1]}, {ARGV[1], ARGV[2], ARGV[3], ARGV[4]})
if limited[1] == 0 then
    return {0}
end
local existing = redis.call('GET', KEYS[2])
if existing then
    return {2, existing}
end
local intent, id, floor = ARGV[6], '', ''
if ARGV[5] == 'N' then
    local seq = order_id({KEYS[4]}, {ARGV[8]})
    if seq.err then
        return seq
    end
    id, floor = seq[1], seq[2]
    intent = 'I3|' .. id .. ARGV[6]
end
local claimed = claim({KEYS[2], KEYS[3]}, {intent, ARGV[7], ARGV[1]})
if claimed[1] ~= 1 then
    return {2, claimed[2]}
end
if ARGV[5] ~= 'N' or ARGV[9] ~= '1' then
    return {1, intent, id, floor}
end
local r = reserve_balance({KEYS[5], 'hold:' .. id, 'ordseen:' .. id},
    {ARGV[10], ARGV[11], ARGV[12], '0', ARGV[13]})
if r.err then
    return {1, intent, id, floor, 'E', r.err}
end
return {1, intent, id, floor, r[1], r[2], r[3]}

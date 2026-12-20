-- Lists pending intents that have been waiting since ARGV[1] or earlier and re-stamps each with ARGV[2], so
-- the same intent is not handed out again until it has gone stale once more (a lease, not a lock).
-- Index entries whose key has expired are dropped.
-- KEYS[1]: pending index (sorted set of idempotency keys scored by time)
-- ARGV[1]: newest score to return (ms)   ARGV[2]: current time (ms)   ARGV[3]: max entries
-- Returns: flat list {key1, payload1, key2, payload2, ...}
-- The member keys are read with GET inside the script; that needs every key on one node (true for the
-- single Redis this project runs; a Redis Cluster deployment would need a hash tag on these keys).
local keys = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[3]))
local out = {}
for _, k in ipairs(keys) do
    local v = redis.call('GET', k)
    if v then
        redis.call('ZADD', KEYS[1], ARGV[2], k)
        out[#out + 1] = k
        out[#out + 1] = v
    else
        redis.call('ZREM', KEYS[1], k)
    end
end
return out

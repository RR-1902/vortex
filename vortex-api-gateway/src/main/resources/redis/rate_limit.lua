-- Atomic sliding-window rate limiter using a Redis sorted set.
-- KEYS[1]: rate limit key (e.g. "rl:<apiKey>")
-- ARGV[1]: current timestamp in milliseconds
-- ARGV[2]: window duration in milliseconds
-- ARGV[3]: maximum allowed requests inside the window
-- ARGV[4]: unique member id for this request
-- Returns: {allowed (1|0), remainingCount, currentCount}
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
local current = redis.call('ZCARD', KEYS[1])

if current >= limit then
    return {0, 0, current}
end

redis.call('ZADD', KEYS[1], now, member)
redis.call('PEXPIRE', KEYS[1], window)
return {1, limit - current - 1, current + 1}

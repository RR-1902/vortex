-- Atomic idempotency claim for API Gateway mutating endpoints. The key is created already holding the
-- write-ahead intent, and is indexed as pending in the same step, so a claimed key can always be resumed.
-- KEYS[1]: idempotency key (e.g. "idem:<accountId>:<idempotencyKey>")
-- KEYS[2]: pending index, a sorted set of idempotency keys scored by claim time (e.g. "idem:pending")
-- ARGV[1]: intent payload
-- ARGV[2]: intent TTL in seconds
-- ARGV[3]: current time in milliseconds
-- Returns: {1, ARGV[1]} if newly claimed, {0, existingValue} if the key already exists.
local existing = redis.call('GET', KEYS[1])
if existing then
    return {0, existing}
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[2]))
redis.call('ZADD', KEYS[2], ARGV[3], KEYS[1])
return {1, ARGV[1]}

-- Stores the final response for an idempotency key and removes it from the pending index, atomically.
-- KEYS[1]: idempotency key        KEYS[2]: pending index (sorted set)
-- ARGV[1]: response payload       ARGV[2]: response TTL in seconds
-- Returns: 1
redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[2]))
redis.call('ZREM', KEYS[2], KEYS[1])
return 1

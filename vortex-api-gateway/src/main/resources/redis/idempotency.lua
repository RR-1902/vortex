-- Atomic idempotency check-and-reserve script for API Gateway mutating endpoints.
-- KEYS[1]: idempotency key (e.g. "idem:<accountId>:<idempotencyKey>")
-- ARGV[1]: initial marker payload (e.g. "IN_PROGRESS" or serialized response)
-- ARGV[2]: TTL in seconds
-- Returns: {1, ARGV[1]} if newly claimed, {0, existingValue} if duplicate request.
local existing = redis.call('GET', KEYS[1])
if existing then
    return {0, existing}
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[2]))
return {1, ARGV[1]}

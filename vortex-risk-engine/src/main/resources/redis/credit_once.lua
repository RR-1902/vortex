-- Credits an account's available balance at most once per event id (deposits mirrored from the ledger).
-- KEYS[1]: applied marker (e.g. "credited:<eventId>"). It is PERMANENT: a deposit can be redelivered at any
--          time (a consumer group reset, a topic replayed from the start), and crediting it again would be
--          money from nothing. Deposits are few, so one small key per deposit for ever is the cheaper side.
-- KEYS[2]: account balance hash (e.g. "bal:<accountId>:<asset>")
-- ARGV[1]: amount: a canonical decimal string of a positive 64-bit integer
-- Returns: {1, newAvailable} if credited, {0, available} if this event was already applied, {-1, "0"} if
--          the amount is invalid. The balance is a decimal STRING (see reserve_balance.lua).
if not (#ARGV[1] <= 19 and string.match(ARGV[1], '^[1-9]%d*$')) then
    return {-1, '0'}
end
if redis.call('EXISTS', KEYS[1]) == 1 then
    redis.call('PERSIST', KEYS[1]) -- a marker written before markers became permanent still carries a TTL
    return {0, redis.call('HGET', KEYS[2], 'available') or '0'}
end
-- Credit first: if the amount is out of range or the balance would overflow, HINCRBY fails here and the
-- marker is not written, so the deposit is not lost.
redis.call('HINCRBY', KEYS[2], 'available', ARGV[1])
redis.call('SET', KEYS[1], '1')
return {1, redis.call('HGET', KEYS[2], 'available')}

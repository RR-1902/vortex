-- Allocates the next id of a sequence that follows the clock: next = max(current + 1, floor).
-- KEYS[1]: the sequence key (e.g. "vortex:order-seq")
-- ARGV[1]: N, ids per millisecond of the floor, an integer from 1 to 1000
-- Returns: {id, floor}, both decimal strings. floor is returned so the caller can see how far the sequence
--          runs ahead of the clock (id - floor), with the same clock that produced the id.
--
-- floor = Redis TIME in microseconds * N / 1000, rounded down
--       = seconds * 1000 * N + floor(microseconds * N / 1000)
-- For N = 8 (order ids) the floor advances by one id every 125 microseconds: the same 8,000 ids per second in
-- id space as "milliseconds * 8", but in steps of one id instead of eight ids once a millisecond.
--
-- Why not a plain INCR: if the key is ever lost or rolled back (restore from a backup, an AOF tail lost in a
-- power cut, an operator's DEL), INCR starts again below ids that were already issued and hands every one of
-- them out a second time. With the floor, the sequence restarts at "now".
--
-- WHAT THAT GUARANTEES, PRECISELY. After the key is lost, rolled back or reset, no id is issued a second time
-- provided that between the last id issued before the loss and the first allocation after it
--   (a) at least as much time passes as the sequence was ahead of the clock (id - floor, in floor steps;
--       zero if ids were issued at a long-run rate below N per millisecond), plus one floor step
--       (1000 / N microseconds: 125 microseconds for order ids), and
--   (b) the Redis server's clock did not go backwards.
-- It is NOT guaranteed inside one floor step: lose the key and allocate again within the same step in which
-- the sequence sat exactly on the floor, and the same id comes out again (floor(T) twice). No real loss is
-- that fast: a restart, a restore and a failover each take many orders of magnitude longer than 125
-- microseconds. A test that deletes the key and allocates at once can be, on a fast machine.
--
-- The arithmetic here is on Lua numbers (doubles) on purpose: these are ids, not money, and every value is far
-- below 2^53 (the floor reaches 2^53 in about the year 37,600 at 8 ids per millisecond), so it is exact. The
-- id is still returned as the stored string (GET), never through tostring() or an integer reply.
local perMilli = tonumber(ARGV[1])
if not perMilli or perMilli < 1 or perMilli > 1000 or perMilli ~= math.floor(perMilli) then
    return redis.error_reply('order_id: ids per millisecond must be an integer from 1 to 1000')
end
local t = redis.call('TIME')
local floor = tonumber(t[1]) * 1000 * perMilli + math.floor(tonumber(t[2]) * perMilli / 1000)
local next = redis.call('INCR', KEYS[1])
if next < floor then
    redis.call('SET', KEYS[1], string.format('%.0f', floor))
end
return {redis.call('GET', KEYS[1]), string.format('%.0f', floor)}

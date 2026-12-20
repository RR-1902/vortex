-- Allocates the next exchange order id: next = max(current + 1, floor), where the floor follows the clock.
-- KEYS[1]: the sequence key (e.g. "vortex:order-seq")
-- ARGV[1]: ids per millisecond of the floor (floor = Redis TIME in milliseconds * ARGV[1])
-- Returns: the id as a decimal string.
--
-- Why not a plain INCR: if the key is ever lost or rolled back (restore from a backup, an AOF tail lost in a
-- power cut, an operator's DEL), INCR starts again below ids that were already issued and hands every one of
-- them out a second time. With the floor, the sequence restarts at "now * ARGV[1]", which is above every id
-- issued earlier as long as ids were issued, on average, more slowly than ARGV[1] per millisecond and the
-- Redis clock did not go backwards across the loss.
--
-- The arithmetic here is on Lua numbers (doubles) on purpose: these are ids, not money, and every value is far
-- below 2^53 (the floor reaches 2^53 in about the year 37,600 at 8 ids per millisecond), so it is exact. The
-- id is still returned as the stored string (GET), never through tostring() or an integer reply.
local perMilli = tonumber(ARGV[1])
if not perMilli or perMilli < 1 then
    return redis.error_reply('order_id: ids per millisecond must be a positive integer')
end
local t = redis.call('TIME')
local floor = (tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)) * perMilli
local next = redis.call('INCR', KEYS[1])
if next < floor then
    next = floor
    redis.call('SET', KEYS[1], string.format('%.0f', next))
end
return redis.call('GET', KEYS[1])

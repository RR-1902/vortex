-- Applies one executed trade to the hot risk store, atomically and at most once per event id.
-- KEYS[1]: applied marker (e.g. "applied:<eventId>")
-- KEYS[2]: buy order hold  ("hold:<buyOrderId>")    KEYS[3]: sell order hold ("hold:<sellOrderId>")
-- KEYS[4]: buyer quote balance   KEYS[5]: seller base balance
-- KEYS[6]: seller quote balance  KEYS[7]: buyer base balance
-- ARGV[1]: notional (quote units)  ARGV[2]: quantity (base units)  ARGV[3]: marker TTL seconds
-- Returns: {1, spentFromBuyHold, spentFromSellHold} or {0, 0, 0} if this event was already applied.
-- All writes use HINCRBY (exact integers); see reserve_balance.lua.
if not redis.call('SET', KEYS[1], '1', 'NX', 'EX', tonumber(ARGV[3])) then
    return {0, 0, 0}
end

local function spend(holdKey, balKey, amountStr)
    if redis.call('EXISTS', holdKey) == 0 then
        return 0
    end
    local heldStr = redis.call('HGET', holdKey, 'amount') or '0'
    local takeStr = amountStr
    if tonumber(heldStr) < tonumber(amountStr) then
        takeStr = heldStr
    end
    redis.call('HINCRBY', balKey, 'locked', '-' .. takeStr)
    if redis.call('HINCRBY', holdKey, 'amount', '-' .. takeStr) == 0 then
        redis.call('DEL', holdKey)
    end
    return tonumber(takeStr)
end

local spentBuy = spend(KEYS[2], KEYS[4], ARGV[1])
local spentSell = spend(KEYS[3], KEYS[5], ARGV[2])
redis.call('HINCRBY', KEYS[6], 'available', ARGV[1])
redis.call('HINCRBY', KEYS[7], 'available', ARGV[2])
return {1, spentBuy, spentSell}

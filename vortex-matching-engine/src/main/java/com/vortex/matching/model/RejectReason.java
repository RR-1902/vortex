package com.vortex.matching.model;

public enum RejectReason {
    NONE,
    INVALID_SYMBOL,
    INVALID_ORDER_ID,
    INVALID_PRICE,
    INVALID_QUANTITY,
    INVALID_TIME_IN_FORCE,
    DUPLICATE_ORDER_ID,
    ORDER_NOT_FOUND,
    POOL_EXHAUSTED,
    FOK_UNFILLABLE,
    NO_LIQUIDITY,
    SELF_TRADE_PREVENTED,
    /** A MARKET BUY stopped because the next unit would exceed its quote spending cap. */
    MARKET_NOTIONAL_CAP,
    /**
     * The order id is so far behind the newest id (at least one replay window) that the engine can no longer
     * tell whether it was already processed, so it is refused. Unlike {@link #DUPLICATE_ORDER_ID} this ends the
     * order's funds hold: whatever the original did, it is not resting any more.
     */
    STALE_ORDER_ID
}

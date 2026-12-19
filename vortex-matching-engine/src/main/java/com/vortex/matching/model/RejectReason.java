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
    MARKET_NOTIONAL_CAP
}

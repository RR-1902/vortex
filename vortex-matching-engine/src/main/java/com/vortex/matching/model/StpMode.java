package com.vortex.matching.model;

/**
 * Self-Trade Prevention (STP) policy applied when maker and taker share the same accountId.
 */
public enum StpMode {
    NONE,
    CANCEL_RESTING,
    CANCEL_INCOMING,
    CANCEL_BOTH
}

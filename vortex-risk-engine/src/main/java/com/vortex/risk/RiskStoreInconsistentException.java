package com.vortex.risk;

/**
 * The risk store contradicts itself: an order's hold says more is locked for it than its account has locked.
 * Nothing was changed. Something wrote to the store outside the scripts, or the store was partly restored.
 */
public final class RiskStoreInconsistentException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public RiskStoreInconsistentException(final String message) {
        super(message);
    }
}

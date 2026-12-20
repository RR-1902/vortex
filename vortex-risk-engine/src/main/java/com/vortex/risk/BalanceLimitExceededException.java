package com.vortex.risk;

import com.vortex.contracts.AmountLimits;

/**
 * A credit would take an account's {@code available + locked} above {@link AmountLimits#MAX_ACCOUNT_BALANCE}
 * (or out of the 64-bit range altogether). Nothing was written.
 */
public final class BalanceLimitExceededException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public BalanceLimitExceededException(final String message) {
        super(message);
    }
}

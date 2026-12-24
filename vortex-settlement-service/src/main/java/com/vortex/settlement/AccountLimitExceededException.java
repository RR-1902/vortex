package com.vortex.settlement;

import com.vortex.contracts.AmountLimits;

/**
 * A deposit would take an account's {@code available + locked} above {@link AmountLimits#MAX_ACCOUNT_BALANCE}.
 * Nothing was written: the event is not marked as processed, so it stays deliverable. The consumer fail-stops
 * on it like on any event it cannot apply (ADR 0014 section 6); the gateway's deposit cap makes this
 * unreachable through the API, so seeing it means something wrote to {@code funds.commands} directly.
 */
public final class AccountLimitExceededException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public AccountLimitExceededException(final String message) {
        super(message);
    }
}

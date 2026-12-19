package com.vortex.risk;

/**
 * Port mirroring the atomic Redis Lua scripts ({@code reserve_balance.lua} / {@code release_balance.lua}).
 */
public interface BalanceHoldStore {
    enum ReserveStatus {
        RESERVED,
        DUPLICATE_IDEMPOTENT,
        INSUFFICIENT_FUNDS,
        INVALID_AMOUNT
    }

    record ReserveResult(ReserveStatus status, long available, long locked) {
        public boolean accepted() {
            return status == ReserveStatus.RESERVED || status == ReserveStatus.DUPLICATE_IDEMPOTENT;
        }
    }

    record ReleaseResult(boolean released, long releasedAmount, long available, long locked) {
    }

    /** {@code consumedAmount} below the requested amount means the hold was smaller than the trade needed. */
    record ConsumeResult(boolean consumed, long consumedAmount, long available, long locked) {
    }

    record Balance(long available, long locked) {
    }

    void creditAvailable(long accountId, String asset, long amount);

    Balance getBalance(long accountId, String asset);

    ReserveResult reserve(long orderId, long accountId, String asset, long amount);

    /** Releases up to {@code amount} of the order's hold back to available ({@code 0} = whatever remains). */
    ReleaseResult release(long orderId, long amount);

    /**
     * A trade spent part of the order's hold: the funds leave the account, so {@code locked} drops
     * and {@code available} does not change. Leaves only the unspent remainder for a later release.
     */
    ConsumeResult consume(long orderId, long amount);
}

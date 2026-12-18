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

    record Balance(long available, long locked) {
    }

    void creditAvailable(long accountId, String asset, long amount);

    Balance getBalance(long accountId, String asset);

    ReserveResult reserve(long orderId, long accountId, String asset, long amount);

    ReleaseResult release(long orderId, long amount);
}

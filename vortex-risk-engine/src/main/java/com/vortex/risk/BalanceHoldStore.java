package com.vortex.risk;

/**
 * Port mirroring the atomic Redis Lua scripts ({@code reserve_balance.lua} / {@code release_balance.lua}).
 */
public interface BalanceHoldStore {
    enum ReserveStatus {
        /** Funds moved from available to locked for this order id. */
        RESERVED,
        /** The order's hold already exists with the same account, asset and original amount: nothing moved. */
        DUPLICATE_IDEMPOTENT,
        /**
         * Not enough available funds. Sticky per order id: asking again for the same id is refused again, even
         * if funds arrived in between, so two callers resuming the same request can never get different answers.
         */
        INSUFFICIENT_FUNDS,
        INVALID_AMOUNT,
        /** The order id is already bound to a different account, asset or amount. Nothing moved. */
        ORDER_ID_CONFLICT,
        /**
         * This exact reservation was made earlier and its hold no longer exists: the order reached the engine
         * and finished. Nothing is reserved again; the caller must not treat this as a fresh acceptance.
         */
        ALREADY_PROCESSED
    }

    record ReserveResult(ReserveStatus status, long available, long locked) {
        /** True only when a live hold backs the order ({@code RESERVED} or {@code DUPLICATE_IDEMPOTENT}). */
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

    /**
     * Credits {@code available} at most once per {@code eventId}; a repeat with the same id is a no-op.
     * Returns {@code true} if this call credited. Used to mirror a ledger deposit after the ledger commit,
     * where the same event can be delivered more than once.
     */
    boolean creditAvailableOnce(String eventId, long accountId, String asset, long amount);

    Balance getBalance(long accountId, String asset);

    /**
     * Makes the one funds decision for {@code orderId}. The first call either reserves or refuses; every later
     * call for the same id reports what happened instead of deciding again (see {@link ReserveStatus}).
     * An id can therefore never be reused to ride on another order's hold.
     */
    ReserveResult reserve(long orderId, long accountId, String asset, long amount);

    /** Releases up to {@code amount} of the order's hold back to available ({@code 0} = whatever remains). */
    ReleaseResult release(long orderId, long amount);

    /**
     * A trade spent part of the order's hold: the funds leave the account, so {@code locked} drops
     * and {@code available} does not change. Leaves only the unspent remainder for a later release.
     */
    ConsumeResult consume(long orderId, long amount);

    /**
     * Applies one executed trade, atomically and at most once per {@code eventId}: the buy order's hold shrinks
     * by {@code notional} and the sell order's by {@code qty} (spent funds leave both accounts), the seller is
     * credited {@code notional} quote and the buyer {@code qty} base. Returns {@code false} for a repeat event.
     */
    boolean applyTrade(String eventId, long buyOrderId, long sellOrderId, long buyerAccountId, long sellerAccountId,
                       String quoteAsset, String baseAsset, long notional, long qty);
}

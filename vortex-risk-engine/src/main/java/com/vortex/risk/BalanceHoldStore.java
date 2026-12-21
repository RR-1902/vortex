package com.vortex.risk;

/**
 * Port mirroring the atomic Redis Lua scripts ({@code reserve_balance.lua}, {@code release_balance.lua},
 * {@code apply_trade.lua}, {@code credit_once.lua}). Every amount in a result is exact over the whole
 * {@code long} range.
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

    record Balance(long available, long locked) {
    }

    enum TradeStatus {
        /** Holds spent, both sides credited, the symbol's mark moved to this trade. */
        APPLIED,
        /** At or below the symbol's mark: a redelivery or a replay. Nothing changed; safe to ignore. */
        ALREADY_APPLIED,
        /**
         * More than one above the symbol's mark: the trades in between never arrived. <b>Not applied.</b> The
         * caller must stop, not skip: see {@link TradeGapException}.
         */
        GAP,
        /**
         * A credit would take an account above {@link com.vortex.contracts.AmountLimits#MAX_ACCOUNT_BALANCE}.
         * <b>Not applied.</b> The caller must stop.
         */
        BALANCE_LIMIT_EXCEEDED,
        /**
         * The trade id is the symbol's mark but the trade is a different one: a trade id used twice (an engine
         * numbering its trades from 1 again). <b>Not applied.</b> The caller must stop: {@link TradeMismatchException}.
         */
        MISMATCH,
        /**
         * One of the trade's holds claims more than its account has locked. <b>Not applied.</b> The caller must
         * stop: {@link RiskStoreInconsistentException}.
         */
        INCONSISTENT
    }

    /**
     * What identifies a trade's content, to tell a redelivery (the same trade under the same id) from a trade id
     * used twice: SHA-256, hex, over the orders, accounts, notional and quantity. The Redis store keeps it with
     * each symbol's mark; the rebuild computes it from the ledger's row.
     */
    static String tradeFingerprint(final long tradeId, final long buyOrderId, final long sellOrderId,
                                   final long buyerAccountId, final long sellerAccountId, final long notional,
                                   final long qty) {
        try {
            final byte[] d = java.security.MessageDigest.getInstance("SHA-256").digest((tradeId + "|" + buyOrderId
                    + "|" + sellOrderId + "|" + buyerAccountId + "|" + sellerAccountId + "|" + notional + "|" + qty)
                    .getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            return java.util.HexFormat.of().formatHex(d);
        } catch (final java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is missing from this JVM", e);
        }
    }

    /**
     * @param lastAppliedTradeId the symbol's mark after the call ({@code 0} if it has none): for
     *                           {@link TradeStatus#GAP} the id the missing trades come after
     */
    record TradeResult(TradeStatus status, long lastAppliedTradeId) {
        public boolean applied() {
            return status == TradeStatus.APPLIED;
        }
    }

    /**
     * Credits {@code available} at most once per {@code eventId}, for ever: a repeat with the same id is a
     * no-op however much later it arrives (the marker never expires). Returns {@code true} if this call
     * credited. Used to mirror a ledger deposit after the ledger commit, where the same event can be delivered
     * more than once. This is the only way to add funds: there is deliberately no credit without an event id.
     *
     * @throws BalanceLimitExceededException if the credit would take the account's {@code available + locked}
     *                                       above {@link com.vortex.contracts.AmountLimits#MAX_ACCOUNT_BALANCE};
     *                                       nothing is written and the event is not marked as applied
     */
    boolean creditAvailableOnce(String eventId, long accountId, String asset, long amount);

    Balance getBalance(long accountId, String asset);

    /**
     * Makes the one funds decision for {@code orderId}. The first call either reserves or refuses; every later
     * call for the same id reports what happened instead of deciding again (see {@link ReserveStatus}).
     * An id can therefore never be reused to ride on another order's hold.
     */
    ReserveResult reserve(long orderId, long accountId, String asset, long amount);

    /**
     * Releases up to {@code amount} of the order's hold back to available ({@code 0} = whatever remains; more
     * than the hold has = exactly what it has).
     *
     * @throws RiskStoreInconsistentException if the hold exists but its account has less locked than the hold
     *                                        says; nothing is changed
     */
    ReleaseResult release(long orderId, long amount);

    /**
     * Applies one executed trade, atomically and at most once: the buy order's hold shrinks by {@code notional}
     * and the sell order's by {@code qty} (spent funds leave both accounts; a hold smaller than the trade is
     * spent entirely, an order without a hold spends nothing), the seller is credited {@code notional} quote
     * and the buyer {@code qty} base.
     *
     * <p>"At most once" rests on the engine's trade ids, not on a per-event marker: ids are
     * {@code (symbolId << 40) | n}, strictly increasing per symbol and the same when the engine replays its
     * log, and each symbol's trades must be passed in id order (they are, on the ordered event stream). The
     * store keeps the highest id applied per symbol, permanently, and applies a trade only if its id is above
     * it: anything at or below that mark is {@link TradeStatus#ALREADY_APPLIED}, a redelivery or a replay of
     * any age.
     *
     * <p>The engine numbers a symbol's trades consecutively, so the next trade is exactly {@code mark + 1}. An
     * id further ahead is a {@link TradeStatus#GAP}: it is <em>not</em> applied and the mark does not move,
     * because moving it would make the missing trades look "already applied" when they arrive. A symbol with
     * no mark yet accepts any id as its first.
     *
     * <p>The result must not be discarded: {@code GAP} and {@code BALANCE_LIMIT_EXCEEDED} mean the store did
     * not take the trade and the caller has to stop.
     *
     * @param tradeId positive; {@code notional} and {@code qty} must be positive too
     */
    TradeResult applyTrade(int symbolId, long tradeId, long buyOrderId, long sellOrderId, long buyerAccountId,
                       long sellerAccountId, String quoteAsset, String baseAsset, long notional, long qty);
}

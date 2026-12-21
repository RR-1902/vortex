package com.vortex.contracts;

/**
 * Command on {@link VortexTopics#FUNDS_COMMANDS}: credit {@code amount} of {@code asset} (in the asset's
 * fixed-point units) to an account's available balance.
 *
 * <p>The settlement service records it in the PostgreSQL ledger first and only then credits the Redis risk
 * store, so funds are never spendable before the ledger holds them (docs/adr/0014). {@code eventId} is the
 * idempotency key in both stores: the producer must reuse it when it retries the same deposit and must never
 * reuse it for a different one. The limits below are the widths of the ledger's columns.
 */
public record FundsDepositMessage(
        String eventId,
        long accountId,
        String asset,
        long amount,
        long timestampNanos
) {
    /**
     * 120, not the column's 128: the ledger records a deposit under {@code deposit:<eventId>} so that a deposit id
     * can never coincide with an engine event id (ADR 0018, third review M1), and that key must still fit.
     */
    public static final int MAX_EVENT_ID_LENGTH = 120;
    public static final int MAX_ASSET_LENGTH = 16;

    public FundsDepositMessage {
        if (eventId == null || eventId.isBlank() || eventId.length() > MAX_EVENT_ID_LENGTH) {
            throw new IllegalArgumentException("deposit event id must be 1.." + MAX_EVENT_ID_LENGTH + " characters");
        }
        if (accountId <= 0L) {
            throw new IllegalArgumentException("deposit account id must be positive: " + accountId);
        }
        if (asset == null || asset.isBlank() || asset.length() > MAX_ASSET_LENGTH) {
            throw new IllegalArgumentException("deposit asset must be 1.." + MAX_ASSET_LENGTH + " characters");
        }
        if (amount <= 0L) {
            throw new IllegalArgumentException("deposit amount must be positive: " + amount);
        }
    }
}

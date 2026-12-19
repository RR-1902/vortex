package com.vortex.contracts;

/**
 * Published by the matching engine on {@link VortexTopics#SETTLEMENT_EVENTS} just before it processes a new
 * order: "this order holds {@code amount} of the side's asset". It comes first in the settlement stream, so
 * the ledger has locked the funds before any trade for the order spends them.
 *
 * <p>{@code amount} is in the asset's fixed-point units: quote for a BUY (LIMIT: price x qty; MARKET: the
 * spending cap), base for a SELL (qty). The event id is deterministic, so replays are deduplicated.
 */
public record OrderHoldMessage(
        String eventId,
        long orderId,
        long accountId,
        int symbolId,
        String side,
        long amount,
        long sequence
) {
}

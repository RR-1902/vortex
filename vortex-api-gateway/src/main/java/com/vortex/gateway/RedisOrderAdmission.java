package com.vortex.gateway;

import com.vortex.risk.PreTradeRiskService.HoldRequest;

import java.time.Duration;
import java.util.Optional;

/**
 * The admission in one Redis script ({@code admit_order.lua}): rate limit, key lookup, order id, claim with the
 * intent and, for a new order, the reserve, as one write command and so one fsync under {@code appendfsync
 * always} (ADR 0020). The script runs the unchanged {@code rate_limit.lua}, {@code order_id.lua},
 * {@code idempotency.lua} and {@code reserve_balance.lua} as its functions, in that order.
 *
 * <p>The intent of a new order is written as {@code I3|<orderId>|<cap>|<fingerprint>|<command with order id 0>}:
 * the id is allocated inside the script, so the script cannot put it into the encoded command; it writes it in
 * front, in the same atomic step, and {@link ApiGatewayPipeline.Intent#decode} puts it into the command. A claimed
 * key therefore still always holds the complete command, id included.
 *
 * <p>The rate limit, the sequence and the pending index are the same keys {@link RedisRateLimiter},
 * {@link RedisOrderIdAllocator} and {@link RedisPerimeterClient#stalePending} use, so this can be mixed with them
 * (and with gateways of the previous version, as long as they can read {@code I3} intents).
 */
public final class RedisOrderAdmission implements OrderAdmission {
    private final RedisPerimeterClient redis;
    private final int maxRequests;
    private final long windowMillis;
    private final RedisOrderIdAllocator orderIds;
    private final Duration orderSeenTtl;

    /**
     * @param maxRequests  requests per account per window, as {@link RedisRateLimiter}
     * @param orderIds     the allocator whose statistics (rate, lead) the ids allocated here are counted in; its
     *                     own {@code next()} is not used
     * @param orderSeenTtl the hold store's order-id tombstone TTL ({@code RedisBalanceHoldStore.orderSeenTtl()}):
     *                     the reserve made here writes the same tombstone the store's own reserve writes
     */
    public RedisOrderAdmission(final RedisPerimeterClient redis, final int maxRequests, final long windowMillis,
                               final RedisOrderIdAllocator orderIds, final Duration orderSeenTtl) {
        if (maxRequests <= 0 || windowMillis <= 0L || orderSeenTtl.toSeconds() <= 0L) {
            throw new IllegalArgumentException("maxRequests, windowMillis and orderSeenTtl must be positive");
        }
        this.redis = redis;
        this.maxRequests = maxRequests;
        this.windowMillis = windowMillis;
        this.orderIds = orderIds;
        this.orderSeenTtl = orderSeenTtl;
    }

    @Override
    public boolean allow(final String rateLimitKey, final long nowMillis) {
        return redis.allowRequest("rl:" + rateLimitKey, nowMillis, windowMillis, maxRequests).allowed();
    }

    @Override
    public Admitted admit(final Request r) {
        final Optional<HoldRequest> hold = r.newOrder() ? r.hold() : Optional.empty();
        final String intent = r.newOrder()
                ? ApiGatewayPipeline.Intent.assignedTail(r.command(), r.marketBuyMaxNotional(), r.fingerprint())
                : ApiGatewayPipeline.Intent.encode(r.command(), r.marketBuyMaxNotional(), r.fingerprint());
        final RedisPerimeterClient.AdmitReply reply = redis.admit("rl:" + r.rateLimitKey(), windowMillis,
                maxRequests, r.idempotencyKey(), r.newOrder(), intent, r.intentTtl(), r.command().accountId(),
                hold.orElse(null), orderSeenTtl, r.nowMillis());
        if (reply.sequence() != null) {
            orderIds.observe(reply.sequence());
        }
        return switch (reply.code()) {
            case 0 -> new Admitted(Outcome.RATE_LIMITED, null, null);
            case 2 -> new Admitted(Outcome.EXISTING, reply.payload(), null);
            case 1 -> new Admitted(Outcome.CLAIMED, reply.payload(), reply.reserve());
            default -> throw new IllegalStateException("admit_order.lua returned " + reply.code());
        };
    }
}

package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;

import java.util.Optional;

/**
 * The admission as separate calls, exactly as the pipeline made them before ADR 0020: the rate limit; a lookup of
 * the key (a key that exists is replayed or resumed, and takes no order id); an order id for a new order, taken
 * before the claim so that the intent is complete the moment the key exists; the claim. The reserve is left to the
 * resume. Its cost is one store call per step; the single-node runtime's in-memory stores make that nothing.
 */
public final class SteppedAdmission implements OrderAdmission {
    private final RateLimiter rateLimiter;
    private final IdempotencyStore idempotencyStore;
    private final OrderIdAllocator orderIds;

    public SteppedAdmission(final RateLimiter rateLimiter, final IdempotencyStore idempotencyStore,
                            final OrderIdAllocator orderIds) {
        this.rateLimiter = rateLimiter;
        this.idempotencyStore = idempotencyStore;
        this.orderIds = orderIds;
    }

    @Override
    public boolean allow(final String rateLimitKey, final long nowMillis) {
        return rateLimiter.allow(rateLimitKey, nowMillis).allowed();
    }

    @Override
    public Admitted admit(final Request r) {
        if (!allow(r.rateLimitKey(), r.nowMillis())) {
            return new Admitted(Outcome.RATE_LIMITED, null, null);
        }
        final Optional<String> existing = idempotencyStore.lookup(r.idempotencyKey(), r.nowMillis());
        if (existing.isPresent()) {
            return new Admitted(Outcome.EXISTING, existing.get(), null);
        }
        // If this request then loses the claim (a race with another first request), its id is never used.
        final OrderCommandMessage command = r.newOrder() ? ApiGatewayPipeline.withOrderId(r.command(), orderIds.next())
                : r.command();
        final IdempotencyStore.ClaimResult claim = idempotencyStore.claim(r.idempotencyKey(),
                ApiGatewayPipeline.Intent.encode(command, r.marketBuyMaxNotional(), r.fingerprint()), r.intentTtl(),
                r.nowMillis());
        return new Admitted(claim.claimed() ? Outcome.CLAIMED : Outcome.EXISTING, claim.payload(), null);
    }
}

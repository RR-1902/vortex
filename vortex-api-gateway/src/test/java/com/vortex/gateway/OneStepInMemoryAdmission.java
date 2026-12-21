package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.risk.BalanceHoldStore;
import com.vortex.risk.BalanceHoldStore.ReserveResult;

import java.util.Optional;

/**
 * In-process twin of {@code admit_order.lua} for the pipeline's unit tests: rate limit, key lookup, order id (new
 * orders), claim with an {@code I3} intent, reserve (new orders), as one step under one lock, in that order.
 */
final class OneStepInMemoryAdmission implements OrderAdmission {
    private final RateLimiter rateLimiter;
    private final IdempotencyStore idempotencyStore;
    private final OrderIdAllocator orderIds;
    private final BalanceHoldStore holds;

    OneStepInMemoryAdmission(final RateLimiter rateLimiter, final IdempotencyStore idempotencyStore,
                             final OrderIdAllocator orderIds, final BalanceHoldStore holds) {
        this.rateLimiter = rateLimiter;
        this.idempotencyStore = idempotencyStore;
        this.orderIds = orderIds;
        this.holds = holds;
    }

    @Override
    public boolean allow(final String rateLimitKey, final long nowMillis) {
        return rateLimiter.allow(rateLimitKey, nowMillis).allowed();
    }

    @Override
    public synchronized Admitted admit(final Request r) {
        if (!allow(r.rateLimitKey(), r.nowMillis())) {
            return new Admitted(Outcome.RATE_LIMITED, null, null);
        }
        final Optional<String> existing = idempotencyStore.lookup(r.idempotencyKey(), r.nowMillis());
        if (existing.isPresent()) {
            return new Admitted(Outcome.EXISTING, existing.get(), null);
        }
        long id = 0L;
        final String intent;
        if (r.newOrder()) {
            id = orderIds.next();
            intent = ApiGatewayPipeline.Intent.ASSIGNED_PREFIX + id
                    + ApiGatewayPipeline.Intent.assignedTail(r.command(), r.marketBuyMaxNotional(), r.fingerprint());
        } else {
            intent = ApiGatewayPipeline.Intent.encode(r.command(), r.marketBuyMaxNotional(), r.fingerprint());
        }
        final IdempotencyStore.ClaimResult claim = idempotencyStore.claim(r.idempotencyKey(), intent, r.intentTtl(),
                r.nowMillis());
        if (!claim.claimed()) {
            return new Admitted(Outcome.EXISTING, claim.payload(), null);
        }
        if (!r.newOrder() || r.hold().isEmpty()) {
            return new Admitted(Outcome.CLAIMED, intent, null);
        }
        final OrderCommandMessage c = r.command();
        final ReserveResult reserved = holds.reserve(id, c.accountId(), r.hold().get().asset(), r.hold().get().amount());
        return new Admitted(Outcome.CLAIMED, intent, reserved);
    }
}

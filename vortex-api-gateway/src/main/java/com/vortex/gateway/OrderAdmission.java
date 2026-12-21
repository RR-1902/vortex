package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.risk.BalanceHoldStore.ReserveResult;
import com.vortex.risk.PreTradeRiskService.HoldRequest;

import java.time.Duration;
import java.util.Optional;

/**
 * The first state change of a request that passed every stateless check: the rate limit, then the claim of its
 * Idempotency-Key holding the write-ahead intent (with a new order id, for a new order), and possibly the funds
 * reserve. What happens after it is always the pipeline's one resume path.
 *
 * <ul>
 *   <li>{@link SteppedAdmission}: the steps as separate calls (rate limit, key lookup, order id, claim; the reserve
 *       is left to the resume). The single-node runtime and most tests use it.</li>
 *   <li>{@link RedisOrderAdmission}: all of it in one Redis script, so one fsync under {@code appendfsync always}
 *       instead of four writes and a read waited for in turn (ADR 0020).</li>
 * </ul>
 * Both leave the store in a state the separate calls could also have left: the combined one only removes the
 * moments between the steps.
 */
public interface OrderAdmission {
    /**
     * @param command for a new order, the command with order id {@code 0}: the admission assigns the id; for a
     *                cancel, the command as it will be published
     * @param hold    for a new order, what it holds ({@link com.vortex.risk.PreTradeRiskService#holdFor}); an
     *                admission may reserve it in the same step, or leave it to the resume
     */
    record Request(String rateLimitKey, String idempotencyKey, OrderCommandMessage command,
                   long marketBuyMaxNotional, String fingerprint, Optional<HoldRequest> hold, Duration intentTtl,
                   long nowMillis) {
        boolean newOrder() {
            return "NEW_ORDER".equals(command.commandType());
        }
    }

    enum Outcome {
        /** The rate limit refused the request; nothing else was done. */
        RATE_LIMITED,
        /** The key already held an intent or a response ({@code payload}); no order id was taken. */
        EXISTING,
        /** This request created the key with its intent ({@code payload}). */
        CLAIMED
    }

    /**
     * @param reserve for {@link Outcome#CLAIMED} of a new order: what the reserve decided, if it was made in the
     *                same step; {@code null} if the resume has to make it (the stepped admission, or a reserve
     *                that failed)
     */
    record Admitted(Outcome outcome, String payload, ReserveResult reserve) {
    }

    /** The rate limit alone, for a request that is refused for its shape (it still counts against the limit). */
    boolean allow(String rateLimitKey, long nowMillis);

    Admitted admit(Request request);
}

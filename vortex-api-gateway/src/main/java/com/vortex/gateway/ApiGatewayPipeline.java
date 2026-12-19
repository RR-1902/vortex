package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.risk.PreTradeRiskService;

import java.time.Duration;
import java.time.Instant;
import java.util.function.Consumer;

/**
 * End-to-end API Gateway request pipeline:
 * Auth (HS256 JWT) -> Sliding-window Rate Limit -> Idempotency Key -> Pre-Trade Risk Hold -> Kafka Publish.
 */
public final class ApiGatewayPipeline {
    public record HttpResponse(int statusCode, String body) {
    }

    private final JwtVerifier jwtVerifier;
    private final SlidingWindowRateLimiter rateLimiter;
    private final IdempotencyStore idempotencyStore;
    private final PreTradeRiskService riskService;
    private final Consumer<OrderCommandMessage> inboundPublisher;
    private final Duration idempotencyTtl;

    public ApiGatewayPipeline(
            final JwtVerifier jwtVerifier,
            final SlidingWindowRateLimiter rateLimiter,
            final IdempotencyStore idempotencyStore,
            final PreTradeRiskService riskService,
            final Consumer<OrderCommandMessage> inboundPublisher,
            final Duration idempotencyTtl) {
        this.jwtVerifier = jwtVerifier;
        this.rateLimiter = rateLimiter;
        this.idempotencyStore = idempotencyStore;
        this.riskService = riskService;
        this.inboundPublisher = inboundPublisher;
        this.idempotencyTtl = idempotencyTtl;
    }

    public HttpResponse submitOrder(
            final String authorizationHeader,
            final String idempotencyKey,
            final OrderCommandMessage order,
            final long marketBuyMaxNotional,
            final Instant now) {
        final var principalOpt = jwtVerifier.verify(authorizationHeader, now);
        if (principalOpt.isEmpty()) {
            return new HttpResponse(401, "UNAUTHORIZED");
        }
        final long accountId = principalOpt.get().accountId();
        if (order.accountId() != accountId) {
            return new HttpResponse(403, "ACCOUNT_MISMATCH");
        }

        final long nowMillis = now.toEpochMilli();
        final var rl = rateLimiter.allow("acct:" + accountId, nowMillis);
        if (!rl.allowed()) {
            return new HttpResponse(429, "RATE_LIMIT_EXCEEDED");
        }

        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            return new HttpResponse(400, "MISSING_IDEMPOTENCY_KEY");
        }
        final String scopedKey = "idem:" + accountId + ":" + idempotencyKey;
        final var claim = idempotencyStore.claim(scopedKey, "IN_PROGRESS", idempotencyTtl, nowMillis);
        if (!claim.claimed()) {
            return new HttpResponse(200, "DUPLICATE_REPLAY:" + claim.payload());
        }

        final var riskDecision = riskService.evaluateAndReserve(order, marketBuyMaxNotional);
        if (!riskDecision.accepted()) {
            final String body = "RISK_REJECTED:" + riskDecision.reason();
            idempotencyStore.storeResponse(scopedKey, body, idempotencyTtl, nowMillis);
            return new HttpResponse(422, body);
        }

        try {
            inboundPublisher.accept(order);
        } catch (final RuntimeException e) {
            // The order may or may not be in the log (a timeout is not a "no"), so the funds hold stays:
            // if the order was logged, the engine will use it. Free the key so the client can retry with the
            // same orderId; risk reuses the existing hold and the engine drops a second copy of the order.
            idempotencyStore.release(scopedKey);
            return new HttpResponse(503, "ORDER_LOG_UNAVAILABLE: retry with the same orderId");
        }
        final String acceptedBody = "ACCEPTED:" + order.orderId();
        idempotencyStore.storeResponse(scopedKey, acceptedBody, idempotencyTtl, nowMillis);
        return new HttpResponse(202, acceptedBody);
    }
}

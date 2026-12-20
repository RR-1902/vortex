package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.gateway.IdempotencyStore.ClaimResult;
import com.vortex.gateway.IdempotencyStore.PendingIntent;
import com.vortex.risk.PreTradeRiskService;

import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Consumer;

/**
 * The gateway's request pipeline:
 * Auth (HS256 JWT) -> rate limit -> Idempotency-Key -> assign order id -> write-ahead intent -> resume.
 *
 * <p><b>Order ids are assigned here</b> ({@link OrderIdAllocator}); an id sent by the client for a new order is
 * ignored. The accepted response carries the id, and cancels refer to it.
 *
 * <p><b>Write-ahead intent.</b> Before anything with a side effect runs, the exact command (with its order id)
 * is stored under the idempotency key. From then on there is one way to finish the request, {@link #resume}:
 * reserve funds (decided once per order id, see {@link com.vortex.risk.BalanceHoldStore#reserve}), publish to
 * the order log, store the final response. Every step can be repeated safely:
 * <ul>
 *   <li>the reserve reports what it decided the first time instead of deciding again;</li>
 *   <li>publishing the same command twice is harmless because the matching engine drops a second copy of an
 *       order id it has already seen;</li>
 *   <li>storing the response twice stores the same response.</li>
 * </ul>
 * So a client retry with the same key, a second gateway, and {@link PendingIntentRecovery} can all resume the
 * same intent, even at the same time. A failure never frees the key: the intent stays until it is finished.
 */
public final class ApiGatewayPipeline {
    public static final Duration DEFAULT_INTENT_TTL = Duration.ofHours(24);
    public static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;

    private static final String ACCEPTED_PREFIX = "ACCEPTED:";
    private static final Set<String> SIDES = Set.of("BUY", "SELL");
    private static final Set<String> ORDER_TYPES = Set.of("LIMIT", "MARKET");
    private static final Set<String> TIME_IN_FORCE = Set.of("GTC", "IOC", "FOK");
    private static final Set<String> STP_MODES = Set.of("NONE", "CANCEL_RESTING", "CANCEL_INCOMING", "CANCEL_BOTH");

    public record HttpResponse(int statusCode, String body) {
        /** The order id of an accepted (202) response, whether first-hand or replayed. */
        public OptionalLong acceptedOrderId() {
            if (statusCode == 202 && body != null && body.startsWith(ACCEPTED_PREFIX)) {
                try {
                    return OptionalLong.of(Long.parseLong(body.substring(ACCEPTED_PREFIX.length())));
                } catch (final NumberFormatException e) {
                    return OptionalLong.empty();
                }
            }
            return OptionalLong.empty();
        }
    }

    private final JwtVerifier jwtVerifier;
    private final RateLimiter rateLimiter;
    private final IdempotencyStore idempotencyStore;
    private final OrderIdAllocator orderIds;
    private final PreTradeRiskService riskService;
    private final Consumer<OrderCommandMessage> inboundPublisher;
    private final Duration responseTtl;
    private final Duration intentTtl;

    public ApiGatewayPipeline(
            final JwtVerifier jwtVerifier,
            final RateLimiter rateLimiter,
            final IdempotencyStore idempotencyStore,
            final OrderIdAllocator orderIds,
            final PreTradeRiskService riskService,
            final Consumer<OrderCommandMessage> inboundPublisher,
            final Duration responseTtl) {
        this(jwtVerifier, rateLimiter, idempotencyStore, orderIds, riskService, inboundPublisher, responseTtl,
                DEFAULT_INTENT_TTL);
    }

    /**
     * @param responseTtl how long a finished request's response is replayed for its Idempotency-Key
     * @param intentTtl   how long an unfinished request stays resumable. Keep it well below the hold store's
     *                    order-id tombstone TTL (7 days by default): within the tombstone's life a resumed
     *                    reserve can never reserve a second time.
     */
    public ApiGatewayPipeline(
            final JwtVerifier jwtVerifier,
            final RateLimiter rateLimiter,
            final IdempotencyStore idempotencyStore,
            final OrderIdAllocator orderIds,
            final PreTradeRiskService riskService,
            final Consumer<OrderCommandMessage> inboundPublisher,
            final Duration responseTtl,
            final Duration intentTtl) {
        if (responseTtl.isZero() || responseTtl.isNegative() || intentTtl.isZero() || intentTtl.isNegative()) {
            throw new IllegalArgumentException("responseTtl and intentTtl must be positive");
        }
        this.jwtVerifier = jwtVerifier;
        this.rateLimiter = rateLimiter;
        this.idempotencyStore = idempotencyStore;
        this.orderIds = orderIds;
        this.riskService = riskService;
        this.inboundPublisher = inboundPublisher;
        this.responseTtl = responseTtl;
        this.intentTtl = intentTtl;
    }

    /**
     * @param order the client's command. For {@code NEW_ORDER} its {@code orderId} is ignored and replaced by a
     *              gateway-assigned id. Its {@code accountId} may be {@code 0} ("the token's account");
     *              any other value must equal the token's account.
     */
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
        if (order.accountId() != 0L && order.accountId() != accountId) {
            return new HttpResponse(403, "ACCOUNT_MISMATCH");
        }

        final long nowMillis = now.toEpochMilli();
        final String scopedKey;
        final ClaimResult claim;
        try {
            final var rl = rateLimiter.allow("acct:" + accountId, nowMillis);
            if (!rl.allowed()) {
                return new HttpResponse(429, "RATE_LIMIT_EXCEEDED");
            }

            if (idempotencyKey == null || idempotencyKey.isBlank()) {
                return new HttpResponse(400, "MISSING_IDEMPOTENCY_KEY");
            }
            if (idempotencyKey.length() > MAX_IDEMPOTENCY_KEY_LENGTH) {
                return new HttpResponse(400, "IDEMPOTENCY_KEY_TOO_LONG");
            }
            final boolean newOrder = "NEW_ORDER".equals(order.commandType());
            if (!newOrder && !"CANCEL_ORDER".equals(order.commandType())) {
                return new HttpResponse(400, "UNSUPPORTED_COMMAND");
            }
            // Refuse a command the engine could never parse before it becomes an intent: an intent that cannot
            // be published would be retried until it expired, holding funds the whole time.
            final String malformed = malformedField(order);
            if (malformed != null) {
                return new HttpResponse(400, "INVALID_ORDER:" + malformed);
            }

            // The id is allocated before the claim so the intent is complete the moment the key exists. If this
            // request loses the claim (a retry or a race), its id is simply never used.
            final long orderId = newOrder ? orderIds.next() : order.orderId();
            final OrderCommandMessage command = new OrderCommandMessage(order.eventId(), order.commandType(),
                    order.symbolId(), order.symbol(), orderId, accountId, order.side(), order.orderType(),
                    order.timeInForce(), order.stpMode(), order.price(), order.quantity(), order.submitTimeNanos(),
                    order.clientSequence());
            scopedKey = "idem:" + accountId + ":" + idempotencyKey;
            claim = idempotencyStore.claim(scopedKey, Intent.encode(command, marketBuyMaxNotional), intentTtl,
                    nowMillis);
        } catch (final RuntimeException e) {
            // Nothing with a side effect has happened yet (at most an order id was skipped).
            return new HttpResponse(503, "GATEWAY_STATE_UNAVAILABLE: retry with the same Idempotency-Key");
        }
        // Whether this request created the key or found it, what the key holds decides what happens next:
        // a stored response is replayed, a stored intent is resumed (ignoring this request's own body).
        return resume(scopedKey, claim.payload(), nowMillis);
    }

    private static String malformedField(final OrderCommandMessage order) {
        if (order.eventId() == null || order.eventId().length() > 256) {
            return "eventId";
        }
        if (order.symbol() == null || order.symbol().isEmpty() || order.symbol().length() > 32) {
            return "symbol";
        }
        if (!SIDES.contains(String.valueOf(order.side()))) {
            return "side";
        }
        if (!ORDER_TYPES.contains(String.valueOf(order.orderType()))) {
            return "orderType";
        }
        if (!TIME_IN_FORCE.contains(String.valueOf(order.timeInForce()))) {
            return "timeInForce";
        }
        if (!STP_MODES.contains(String.valueOf(order.stpMode()))) {
            return "stpMode";
        }
        return null;
    }

    /** Finishes (or replays) a pending intent found by {@link IdempotencyStore#stalePending}. */
    public HttpResponse resume(final PendingIntent pending, final Instant now) {
        return resume(pending.key(), pending.payload(), now.toEpochMilli());
    }

    private HttpResponse resume(final String scopedKey, final String payload, final long nowMillis) {
        if (payload.startsWith(Done.PREFIX)) {
            return Done.decode(payload);
        }
        final Intent intent;
        try {
            intent = Intent.decode(payload);
        } catch (final RuntimeException e) {
            return new HttpResponse(409, "IDEMPOTENCY_KEY_UNREADABLE: use a new Idempotency-Key");
        }
        final OrderCommandMessage command = intent.command();
        final String acceptedBody = ACCEPTED_PREFIX + command.orderId();

        final PreTradeRiskService.RiskDecision risk;
        try {
            risk = riskService.evaluateAndReserve(command, intent.marketBuyMaxNotional());
        } catch (final RuntimeException e) {
            return new HttpResponse(503, "RISK_STORE_UNAVAILABLE: retry with the same Idempotency-Key");
        }
        if (risk.alreadyProcessed()) {
            // Funds were reserved for this very command before and the hold is gone: an earlier attempt got
            // the order into the log and the engine has finished it. Record the outcome; do not publish again.
            return finish(scopedKey, new HttpResponse(202, acceptedBody), nowMillis);
        }
        if (!risk.accepted()) {
            return finish(scopedKey, new HttpResponse(422, "RISK_REJECTED:" + risk.reason()), nowMillis);
        }

        try {
            inboundPublisher.accept(command);
        } catch (final RuntimeException e) {
            // The order may or may not be in the log (a timeout is not a "no"). Keep the hold and the intent:
            // the client's retry or the recovery sweeper resumes this same command with this same order id.
            return new HttpResponse(503, "ORDER_LOG_UNAVAILABLE: retry with the same Idempotency-Key");
        }
        return finish(scopedKey, new HttpResponse(202, acceptedBody), nowMillis);
    }

    private HttpResponse finish(final String scopedKey, final HttpResponse response, final long nowMillis) {
        try {
            idempotencyStore.complete(scopedKey, Done.encode(response), responseTtl, nowMillis);
        } catch (final RuntimeException e) {
            // The outcome is real even if recording it failed; the intent is still pending, so the recovery
            // sweeper resumes it later and arrives at this same response.
        }
        return response;
    }

    /** {@code I|<orderId>|<marketBuyMaxNotional>|<base64 of the wire-encoded command>} */
    record Intent(OrderCommandMessage command, long marketBuyMaxNotional) {
        static final String PREFIX = "I|";

        static String encode(final OrderCommandMessage command, final long marketBuyMaxNotional) {
            return PREFIX + command.orderId() + "|" + marketBuyMaxNotional + "|"
                    + Base64.getEncoder().encodeToString(VortexWireCodec.encodeOrderCommand(command));
        }

        static Intent decode(final String payload) {
            final String[] parts = payload.split("\\|", -1);
            if (parts.length != 4 || !"I".equals(parts[0])) {
                throw new IllegalArgumentException("not an intent payload");
            }
            final OrderCommandMessage command = VortexWireCodec.decodeOrderCommand(Base64.getDecoder().decode(parts[3]));
            if (command.orderId() != Long.parseLong(parts[1])) {
                throw new IllegalArgumentException("intent order id does not match its command");
            }
            return new Intent(command, Long.parseLong(parts[2]));
        }
    }

    /** {@code D|<status>|<body>} */
    private static final class Done {
        static final String PREFIX = "D|";

        static String encode(final HttpResponse response) {
            return PREFIX + response.statusCode() + "|" + response.body();
        }

        static HttpResponse decode(final String payload) {
            final String[] parts = payload.split("\\|", 3);
            try {
                return new HttpResponse(Integer.parseInt(parts[1]), parts[2]);
            } catch (final RuntimeException e) {
                return new HttpResponse(409, "IDEMPOTENCY_KEY_UNREADABLE: use a new Idempotency-Key");
            }
        }
    }
}

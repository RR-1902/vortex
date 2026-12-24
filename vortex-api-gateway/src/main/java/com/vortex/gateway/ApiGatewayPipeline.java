package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.gateway.IdempotencyStore.PendingIntent;
import com.vortex.risk.BalanceHoldStore;
import com.vortex.risk.PreTradeRiskService;

import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Consumer;

/**
 * The gateway's request pipeline:
 * Auth (HS256 JWT) -> rate limit -> Idempotency-Key -> validation (shape, symbol, amounts) -> is the key
 * already known? -> assign order id -> write-ahead intent -> resume.
 *
 * <p><b>When an order id is allocated, and why there.</b> Every id taken from the sequence moves it forward,
 * and ids taken faster than the clock's floor rate shorten the time the engine's replay window covers
 * ({@link RedisOrderIdAllocator}). So an id is taken as late as the design allows and only for a request that
 * can become an order:
 * <ul>
 *   <li>after authentication, the rate limit and every check that needs no state: a request refused for its
 *       shape, its symbol, or an amount that is zero, missing, overflowing or out of bounds
 *       ({@link PreTradeRiskService#staticRejection}) is answered without touching the sequence;</li>
 *   <li>after looking the Idempotency-Key up: a retry or a replay of a key that already exists (the common
 *       case for any client that retries) reuses the stored command and takes no id;</li>
 *   <li>but no later than the claim: the key must be created already holding the complete command, order id
 *       included, in one atomic step. If the id were assigned after the claim, a crash between the two would
 *       leave a claimed key with nothing a sweeper could resume.</li>
 * </ul>
 * The {@link OrderAdmission} makes these steps: {@link SteppedAdmission} as separate calls (the id just before
 * the claim), {@link RedisOrderAdmission} as one Redis script that also makes the reserve (ADR 0020). What still
 * takes an id without producing an order: with the stepped admission, two first requests racing on one key (the
 * loser's id is dropped) and a claim that fails after the id was taken; with either, an order refused for
 * insufficient funds (that decision is made once per order id by the reserve, so it needs the id).
 *
 * <p><b>Order ids are assigned here</b> ({@link OrderIdAllocator}); an id sent by the client for a new order is
 * ignored. The accepted response carries the id, and cancels refer to it. The <b>symbol id</b> is likewise
 * never the client's: it is looked up from the server's configuration for the symbol name, so risk, the Kafka
 * key and the engine can never be told two different things about which book a command is for.
 *
 * <p><b>An Idempotency-Key belongs to one request.</b> The key stores a fingerprint of the request as the
 * client sent it ({@link RequestFingerprint}). The same key with a different request (a cancel under an
 * order's key, a different order body) is answered {@code 422 IDEMPOTENCY_KEY_REUSED}; it neither replays nor
 * resumes what the key holds, and it reserves and publishes nothing.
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
 * same intent, even at the same time. A failure never frees the key.
 *
 * <p><b>An intent does not live for ever.</b> It expires at its TTL ({@link #DEFAULT_INTENT_TTL}, 24 hours by
 * default) whether or not it was finished. If it expires unfinished, nothing resumes it any more, and if funds
 * had been reserved for it their hold stays behind with no order: a leak that needs an operator. What keeps
 * this from happening in practice is the recovery sweeper, which resumes every intent that has been pending
 * longer than its stale threshold, again and again, so an intent can only reach its TTL unfinished if every
 * attempt for 24 hours failed (the order log or Redis unreachable for that long).
 * {@link PendingIntentRecovery#failedCount()} is the signal to watch.
 */
public final class ApiGatewayPipeline {
    public static final Duration DEFAULT_INTENT_TTL = Duration.ofHours(24);
    public static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;

    private static final String ACCEPTED_PREFIX = "ACCEPTED:";
    private static final HttpResponse KEY_REUSED = new HttpResponse(422,
            "IDEMPOTENCY_KEY_REUSED: this Idempotency-Key was used for a different request; use a new key");
    /**
     * The gateway's own state (Redis) did not answer while the request was being registered. The request may
     * nevertheless have been registered, in which case it will be executed.
     */
    static final HttpResponse STATE_UNAVAILABLE = new HttpResponse(503, "GATEWAY_STATE_UNAVAILABLE: the "
            + "gateway could not confirm whether this request was registered. It may still be executed (an "
            + "unfinished request is completed by the recovery sweeper). Retry with the same Idempotency-Key: "
            + "that returns the outcome and can never execute the request twice");
    private static final HttpResponse KEY_UNREADABLE =
            new HttpResponse(409, "IDEMPOTENCY_KEY_UNREADABLE: use a new Idempotency-Key");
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
    private final OrderAdmission admission;
    private final IdempotencyStore idempotencyStore;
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
        this(jwtVerifier, new SteppedAdmission(rateLimiter, idempotencyStore, orderIds), idempotencyStore,
                riskService, inboundPublisher, responseTtl, intentTtl);
    }

    /**
     * @param admission        how a request's first state change is made: {@link RedisOrderAdmission} in one Redis
     *                         script, or {@link SteppedAdmission} as separate calls (what the other constructors use)
     * @param idempotencyStore the store the admission claims keys in: the pipeline records responses there
     */
    public ApiGatewayPipeline(
            final JwtVerifier jwtVerifier,
            final OrderAdmission admission,
            final IdempotencyStore idempotencyStore,
            final PreTradeRiskService riskService,
            final Consumer<OrderCommandMessage> inboundPublisher,
            final Duration responseTtl,
            final Duration intentTtl) {
        if (responseTtl.isZero() || responseTtl.isNegative() || intentTtl.isZero() || intentTtl.isNegative()) {
            throw new IllegalArgumentException("responseTtl and intentTtl must be positive");
        }
        this.jwtVerifier = jwtVerifier;
        this.admission = admission;
        this.idempotencyStore = idempotencyStore;
        this.riskService = riskService;
        this.inboundPublisher = inboundPublisher;
        this.responseTtl = responseTtl;
        this.intentTtl = intentTtl;
    }

    /**
     * @param order the client's command. For {@code NEW_ORDER} its {@code orderId} is ignored and replaced by a
     *              gateway-assigned id. Its {@code symbolId} is always ignored and replaced by the configured
     *              id of {@code symbol}. Its {@code accountId} may be {@code 0} ("the token's account");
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
        final String rateKey = "acct:" + accountId;
        // Everything that needs no state is decided first. A request refused for its shape still counts against
        // the rate limit, and a rate-limited request is told so whatever its shape: the same answers, in the same
        // order of precedence, as when the rate limit was the first call.
        final String scopedKey;
        final String fingerprint;
        final OrderAdmission.Admitted admitted;
        try {
            final HttpResponse refused = refusedForItsShape(idempotencyKey, order, marketBuyMaxNotional);
            if (refused != null) {
                return admission.allow(rateKey, nowMillis) ? refused : RATE_LIMITED;
            }
            final boolean newOrder = "NEW_ORDER".equals(order.commandType());
            final SymbolConfig symbol = riskService.symbolConfig(order.symbol()).orElseThrow();
            fingerprint = RequestFingerprint.of(order, marketBuyMaxNotional);
            scopedKey = "idem:" + accountId + ":" + idempotencyKey;
            // The order id is the admission's to assign (0 here), after it has found the key to be new: a key that
            // already exists is replayed or resumed with what it holds and takes no id.
            final OrderCommandMessage command = new OrderCommandMessage(order.eventId(), order.commandType(),
                    symbol.symbolId(), order.symbol(), newOrder ? 0L : order.orderId(), accountId, order.side(),
                    order.orderType(), order.timeInForce(), order.stpMode(), order.price(), order.quantity(),
                    order.submitTimeNanos(), order.clientSequence());
            admitted = admission.admit(new OrderAdmission.Request(rateKey, scopedKey, command, marketBuyMaxNotional,
                    fingerprint, newOrder ? riskService.holdFor(command, marketBuyMaxNotional) : Optional.empty(),
                    intentTtl, nowMillis));
        } catch (final RuntimeException e) {
            // The store did not answer. That is not the same as "nothing happened": the claim may have been
            // written and only its reply lost, and then the intent exists and the recovery sweeper will
            // execute it. So the honest answer is "outcome unknown"; the same key makes the retry safe.
            return STATE_UNAVAILABLE;
        }
        switch (admitted.outcome()) {
            case RATE_LIMITED -> {
                return RATE_LIMITED;
            }
            case EXISTING -> {
                // The key already exists. It may only be replayed or resumed by the request it was created for.
                final String stored;
                try {
                    stored = storedFingerprint(admitted.payload());
                } catch (final RuntimeException e) {
                    return KEY_UNREADABLE;
                }
                if (stored != null && !stored.equals(fingerprint)) {
                    return KEY_REUSED;
                }
                return resume(scopedKey, admitted.payload(), nowMillis, null);
            }
            case CLAIMED -> {
                return resume(scopedKey, admitted.payload(), nowMillis, admitted.reserve());
            }
            default -> throw new IllegalStateException("unknown admission outcome " + admitted.outcome());
        }
    }

    private static final HttpResponse RATE_LIMITED = new HttpResponse(429, "RATE_LIMIT_EXCEEDED");

    /**
     * The answer for a request that can be refused without reading any state (in the order these checks were
     * always made), or {@code null} if it can become an intent.
     */
    private HttpResponse refusedForItsShape(final String idempotencyKey, final OrderCommandMessage order,
                                            final long marketBuyMaxNotional) {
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
        // Refuse a command the engine could never parse before it becomes an intent: an intent that cannot be
        // published would be retried until it expired, holding funds the whole time.
        final String malformed = malformedField(order);
        if (malformed != null) {
            return new HttpResponse(400, "INVALID_ORDER:" + malformed);
        }
        // The symbol id a client sends is not trusted. Risk and the order log's partition key go by the symbol
        // name; an engine handed a different symbol id dead-letters the command without any order event, and the
        // hold reserved for it would never be released.
        if (riskService.symbolConfig(order.symbol()).isEmpty()) {
            return new HttpResponse(400, "UNKNOWN_SYMBOL");
        }
        // Everything pre-trade risk would refuse without looking at a balance is refused here, before an order id
        // is taken and before the key is claimed. The answer depends on the request alone, so a retry gets it
        // again without it having been stored.
        if (newOrder) {
            final Optional<String> rejected = riskService.staticRejection(order, marketBuyMaxNotional);
            if (rejected.isPresent()) {
                return new HttpResponse(422, "RISK_REJECTED:" + rejected.get());
            }
        }
        return null;
    }

    /** {@code command} with {@code orderId}, everything else unchanged. */
    static OrderCommandMessage withOrderId(final OrderCommandMessage c, final long orderId) {
        return new OrderCommandMessage(c.eventId(), c.commandType(), c.symbolId(), c.symbol(), orderId, c.accountId(),
                c.side(), c.orderType(), c.timeInForce(), c.stpMode(), c.price(), c.quantity(), c.submitTimeNanos(),
                c.clientSequence());
    }

    /**
     * The fingerprint of the request that created a key, or {@code null} for a payload written before
     * fingerprints existed (those are replayed and resumed as before, without the check).
     */
    private static String storedFingerprint(final String payload) {
        if (payload.startsWith(Done.PREFIX)) {
            return Done.fingerprint(payload);
        }
        if (payload.startsWith(Intent.PREFIX) || payload.startsWith(Intent.ASSIGNED_PREFIX)) {
            return Intent.fingerprint(payload);
        }
        if (payload.startsWith(Done.LEGACY_PREFIX) || payload.startsWith(Intent.LEGACY_PREFIX)) {
            return null;
        }
        throw new IllegalArgumentException("neither an intent nor a response");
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

    /**
     * Finishes (or replays) a pending intent found by {@link IdempotencyStore#stalePending}. The intent carries
     * the whole command, so no request (and no fingerprint check) is involved.
     */
    public HttpResponse resume(final PendingIntent pending, final Instant now) {
        return resume(pending.key(), pending.payload(), now.toEpochMilli(), null);
    }

    /**
     * @param reserved what the reserve decided for this intent's command, if the admission made it in the same step
     *                 as the claim; {@code null}: make it now (it decides once per order id, so making it after an
     *                 earlier attempt made it only reports that decision)
     */
    private HttpResponse resume(final String scopedKey, final String payload, final long nowMillis,
                                final BalanceHoldStore.ReserveResult reserved) {
        if (payload.startsWith(Done.PREFIX) || payload.startsWith(Done.LEGACY_PREFIX)) {
            return Done.decode(payload);
        }
        final Intent intent;
        try {
            intent = Intent.decode(payload);
        } catch (final RuntimeException e) {
            return KEY_UNREADABLE;
        }
        final OrderCommandMessage command = intent.command();
        final String acceptedBody = ACCEPTED_PREFIX + command.orderId();

        final PreTradeRiskService.RiskDecision risk;
        try {
            risk = reserved != null
                    ? riskService.decisionFor(command, intent.marketBuyMaxNotional(), reserved)
                    : riskService.evaluateAndReserve(command, intent.marketBuyMaxNotional());
        } catch (final RuntimeException e) {
            return new HttpResponse(503, "RISK_STORE_UNAVAILABLE: retry with the same Idempotency-Key");
        }
        if (risk.alreadyProcessed()) {
            // Funds were reserved for this very command before and the hold is gone: an earlier attempt got
            // the order into the log and the engine has finished it. Record the outcome; do not publish again.
            return finish(scopedKey, intent, new HttpResponse(202, acceptedBody), nowMillis);
        }
        if (!risk.accepted()) {
            return finish(scopedKey, intent, new HttpResponse(422, "RISK_REJECTED:" + risk.reason()), nowMillis);
        }

        try {
            inboundPublisher.accept(command);
        } catch (final RuntimeException e) {
            // The order may or may not be in the log (a timeout is not a "no"). Keep the hold and the intent:
            // the client's retry or the recovery sweeper resumes this same command with this same order id.
            return new HttpResponse(503, "ORDER_LOG_UNAVAILABLE: retry with the same Idempotency-Key");
        }
        return finish(scopedKey, intent, new HttpResponse(202, acceptedBody), nowMillis);
    }

    private HttpResponse finish(final String scopedKey, final Intent intent, final HttpResponse response,
                                final long nowMillis) {
        try {
            // Not waited for (ADR 0020): until the response is stored the key still holds the intent, and resuming
            // it arrives at this same response.
            idempotencyStore.completeWithoutWaiting(scopedKey, Done.encode(response, intent.fingerprint()),
                    responseTtl, nowMillis);
        } catch (final RuntimeException e) {
            // The outcome is real even if recording it failed; the intent is still pending, so the recovery
            // sweeper resumes it later and arrives at this same response.
        }
        return response;
    }

    /**
     * {@code I2|<orderId>|<marketBuyMaxNotional>|<request fingerprint>|<base64 of the wire-encoded command>}.
     * The previous format, {@code I|<orderId>|<marketBuyMaxNotional>|<base64>}, is still read (an intent
     * written by a gateway of the previous version must stay resumable through an upgrade); its
     * {@code fingerprint} is {@code null}.
     */
    record Intent(OrderCommandMessage command, long marketBuyMaxNotional, String fingerprint) {
        static final String PREFIX = "I2|";
        static final String LEGACY_PREFIX = "I|";
        /**
         * {@code I3|<orderId>|<marketBuyMaxNotional>|<fingerprint>|<base64 of the command with order id 0>}: written
         * by {@code admit_order.lua}, which allocates the id in the same step as the claim and so cannot encode it
         * into the command (ADR 0020). The id in front is the order's; {@link #decode} puts it into the command.
         */
        static final String ASSIGNED_PREFIX = "I3|";

        static String encode(final OrderCommandMessage command, final long marketBuyMaxNotional,
                             final String fingerprint) {
            return PREFIX + command.orderId() + "|" + marketBuyMaxNotional + "|" + fingerprint + "|"
                    + Base64.getEncoder().encodeToString(VortexWireCodec.encodeOrderCommand(command));
        }

        /** The part of an {@code I3} intent after its order id, for a command whose id is still {@code 0}. */
        static String assignedTail(final OrderCommandMessage commandWithoutId, final long marketBuyMaxNotional,
                                   final String fingerprint) {
            if (commandWithoutId.orderId() != 0L) {
                throw new IllegalArgumentException("the id of an I3 intent's command is assigned by the store");
            }
            return "|" + marketBuyMaxNotional + "|" + fingerprint + "|"
                    + Base64.getEncoder().encodeToString(VortexWireCodec.encodeOrderCommand(commandWithoutId));
        }

        static Intent decode(final String payload) {
            final String[] parts = payload.split("\\|", -1);
            final boolean assigned = parts.length == 5 && "I3".equals(parts[0]);
            final boolean current = assigned || parts.length == 5 && "I2".equals(parts[0]);
            if (!current && !(parts.length == 4 && "I".equals(parts[0]))) {
                throw new IllegalArgumentException("not an intent payload");
            }
            OrderCommandMessage command = VortexWireCodec.decodeOrderCommand(
                    Base64.getDecoder().decode(parts[parts.length - 1]));
            final long orderId = Long.parseLong(parts[1]);
            if (assigned) {
                if (command.orderId() != 0L || orderId <= 0L) {
                    throw new IllegalArgumentException("an I3 intent carries its order id in front only");
                }
                command = withOrderId(command, orderId);
            } else if (command.orderId() != orderId) {
                throw new IllegalArgumentException("intent order id does not match its command");
            }
            return new Intent(command, Long.parseLong(parts[2]), current ? requireFingerprint(parts[3]) : null);
        }

        /** The fingerprint of a current-format intent, without decoding the command. */
        static String fingerprint(final String payload) {
            final String[] parts = payload.split("\\|", -1);
            if (parts.length != 5) {
                throw new IllegalArgumentException("not an intent payload");
            }
            return requireFingerprint(parts[3]);
        }
    }

    private static String requireFingerprint(final String value) {
        if (value.length() != 64) {
            throw new IllegalArgumentException("not a request fingerprint");
        }
        return value;
    }

    /**
     * {@code D2|<request fingerprint or "-">|<status>|<body>}; the previous format {@code D|<status>|<body>} is
     * still read. "-" marks a response recorded for an intent of the previous format.
     */
    private static final class Done {
        static final String PREFIX = "D2|";
        static final String LEGACY_PREFIX = "D|";
        private static final String NO_FINGERPRINT = "-";

        static String encode(final HttpResponse response, final String fingerprint) {
            return PREFIX + (fingerprint == null ? NO_FINGERPRINT : fingerprint) + "|" + response.statusCode() + "|"
                    + response.body();
        }

        static HttpResponse decode(final String payload) {
            final boolean current = payload.startsWith(PREFIX);
            final String[] parts = payload.split("\\|", current ? 4 : 3);
            try {
                final int at = current ? 2 : 1;
                return new HttpResponse(Integer.parseInt(parts[at]), parts[at + 1]);
            } catch (final RuntimeException e) {
                return KEY_UNREADABLE;
            }
        }

        /** {@code null} if the response was recorded without one. */
        static String fingerprint(final String payload) {
            final String[] parts = payload.split("\\|", 4);
            if (parts.length != 4) {
                throw new IllegalArgumentException("not a response payload");
            }
            return NO_FINGERPRINT.equals(parts[1]) ? null : requireFingerprint(parts[1]);
        }
    }
}

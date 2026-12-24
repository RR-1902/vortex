package com.vortex.app.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpExchange;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.gateway.ApiGatewayPipeline;
import com.vortex.gateway.StrictJson;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/**
 * The HTTP side of the order API, shared by the single-node server ({@code VortexHttpServer}) and the gateway
 * service ({@code GatewayHttpApi}) so both parse, validate and answer identically:
 * <ul>
 *   <li>request bodies are capped at {@link #MAX_BODY_BYTES} and parsed with {@link StrictJson};</li>
 *   <li>a field with the wrong type, an unknown enum value or an out-of-range number is refused (400) before
 *       the request reaches the pipeline;</li>
 *   <li>every non-2xx answer is {@code {"error":"CODE","message":"..."}}, and the pipeline's own outcomes are
 *       mapped to those codes in one place ({@link #fromPipeline}).</li>
 * </ul>
 */
public final class OrderHttp {
    /** Largest request body accepted; anything longer is answered 413 without being parsed. */
    public static final int MAX_BODY_BYTES = 16 * 1024;
    public static final String JSON = "application/json";

    private static final Set<String> SIDES = Set.of("BUY", "SELL");
    private static final Set<String> ORDER_TYPES = Set.of("LIMIT", "MARKET");
    private static final Set<String> TIME_IN_FORCE = Set.of("GTC", "IOC", "FOK");
    private static final Set<String> STP_MODES = Set.of("NONE", "CANCEL_RESTING", "CANCEL_INCOMING", "CANCEL_BOTH");

    /** What the client is told for each reason pre-trade risk can refuse an order (HTTP 422). */
    private static final Map<String, String> RISK_MESSAGES = Map.of(
            "INSUFFICIENT_FUNDS", "not enough available funds to cover the hold for this order",
            "UNKNOWN_SYMBOL", "the symbol is not tradable here",
            "INVALID_QUANTITY", "quantity must be greater than zero",
            "INVALID_PRICE", "price must be greater than zero",
            "MISSING_MARKET_BUY_CAP", "a MARKET BUY needs a positive price: the most quote currency it may spend",
            "NOTIONAL_OVERFLOW", "price x quantity does not fit in 64 bits",
            "AMOUNT_TOO_LARGE", "price, quantity and price x quantity (or a market buy's cap) must each be at most "
                    + com.vortex.contracts.AmountLimits.MAX_ORDER_AMOUNT,
            "ORDER_ID_CONFLICT", "the order id is already bound to a different order",
            "INVALID_AMOUNT", "the amount to hold is not valid");

    /** One HTTP answer. */
    public record Reply(int status, String contentType, String body) {
    }

    /** A request refused before the pipeline; becomes {@code {"error":code,"message":message}}. */
    public static final class RequestRejected extends Exception {
        private static final long serialVersionUID = 1L;
        private final int status;
        private final String code;

        public RequestRejected(final int status, final String code, final String message) {
            super(message, null, false, false);
            this.status = status;
            this.code = code;
        }

        public Reply reply() {
            return error(status, code, getMessage());
        }
    }

    private OrderHttp() {
    }

    public static Reply json(final int status, final String body) {
        return new Reply(status, JSON, body);
    }

    public static Reply error(final int status, final String code, final String message) {
        return new Reply(status, JSON,
                "{\"error\":" + StrictJson.quote(code) + ",\"message\":" + StrictJson.quote(message) + "}");
    }

    /**
     * Reads the request body.
     *
     * @throws RequestRejected 413 if it is longer than {@link #MAX_BODY_BYTES}
     */
    public static byte[] readBody(final HttpExchange ex) throws IOException, RequestRejected {
        final String declared = ex.getRequestHeaders().getFirst("Content-Length");
        if (declared != null) {
            try {
                if (Long.parseLong(declared.trim()) > MAX_BODY_BYTES) {
                    throw tooLarge();
                }
            } catch (final NumberFormatException ignored) {
                // fall through: the read below enforces the cap regardless of what the header says
            }
        }
        try (InputStream in = ex.getRequestBody()) {
            final byte[] body = in.readNBytes(MAX_BODY_BYTES + 1);
            if (body.length > MAX_BODY_BYTES) {
                throw tooLarge();
            }
            return body;
        }
    }

    private static RequestRejected tooLarge() {
        return new RequestRejected(413, "PAYLOAD_TOO_LARGE", "request body exceeds " + MAX_BODY_BYTES + " bytes");
    }

    /** Parses a body that must be exactly one JSON object. */
    public static JsonNode parseObject(final byte[] body) throws RequestRejected {
        final Optional<JsonNode> parsed = StrictJson.parseObject(body);
        if (parsed.isEmpty()) {
            throw badRequest("body must be a single JSON object");
        }
        return parsed.get();
    }

    /**
     * Builds a {@code NEW_ORDER} command from a request body. {@code orderId} and {@code accountId} are left 0:
     * the pipeline assigns the order id and takes the account from the verified token.
     *
     * @param symbolResolver maps the body's {@code symbol} field ({@code null} when absent) to the symbol to
     *                       trade, or returns {@code null} if there is no such symbol (answered 400
     *                       {@code UNKNOWN_SYMBOL})
     */
    public static OrderCommandMessage parseNewOrder(final byte[] body, final String idempotencyKey,
                                                    final Function<String, SymbolConfig> symbolResolver)
            throws RequestRejected {
        final JsonNode json = parseObject(body);
        final JsonNode symbolNode = json.get("symbol");
        if (symbolNode != null && !symbolNode.isTextual()) {
            throw badRequest("symbol must be a string");
        }
        final SymbolConfig symbol = symbolResolver.apply(symbolNode == null ? null : symbolNode.textValue());
        if (symbol == null) {
            throw symbolNode == null
                    ? badRequest("missing field symbol")
                    : new RequestRejected(400, "UNKNOWN_SYMBOL", "no such symbol");
        }
        final String side = enumField(json, "side", SIDES, null);
        final String orderType = enumField(json, "orderType", ORDER_TYPES, null);
        final String timeInForce = enumField(json, "timeInForce", TIME_IN_FORCE,
                "MARKET".equals(orderType) ? "IOC" : "GTC");
        final String stpMode = enumField(json, "stpMode", STP_MODES, "CANCEL_RESTING");
        final long quantity = longField(json, "quantity", 1L, false);
        final boolean marketSell = "MARKET".equals(orderType) && "SELL".equals(side);
        // LIMIT: the limit price. MARKET BUY: the quote spending cap. MARKET SELL: unused, may be omitted.
        final long price = longField(json, "price", marketSell ? 0L : 1L, marketSell);
        if ("MARKET".equals(orderType) && "GTC".equals(timeInForce)) {
            throw badRequest("a MARKET order cannot be GTC");
        }
        return new OrderCommandMessage(
                idempotencyKey != null ? idempotencyKey : "unknown", "NEW_ORDER", symbol.symbolId(), symbol.symbol(),
                0L, 0L, side, orderType, timeInForce, stpMode, price, quantity, System.nanoTime(), 0L);
    }

    /** The {@code {orderId}} path segment of a cancel: digits only, greater than zero, fits 64 bits. */
    public static long parseOrderId(final String segment) throws RequestRejected {
        final long orderId;
        try {
            orderId = Long.parseLong(segment);
        } catch (final NumberFormatException e) {
            throw badRequest("orderId in the path must be an integer");
        }
        if (orderId <= 0L || !segment.chars().allMatch(c -> c >= '0' && c <= '9')) {
            throw badRequest("orderId in the path must be a positive integer");
        }
        return orderId;
    }

    /** A {@code CANCEL_ORDER} command. Side, type, TIF and STP are unused by a cancel; the wire format needs them. */
    public static OrderCommandMessage cancelCommand(final long orderId, final String idempotencyKey,
                                                    final SymbolConfig symbol) {
        return new OrderCommandMessage(
                idempotencyKey != null ? idempotencyKey : "unknown", "CANCEL_ORDER", symbol.symbolId(),
                symbol.symbol(), orderId, 0L, "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 0L, 0L,
                System.nanoTime(), 0L);
    }

    /** For a MARKET BUY the {@code price} field is the most quote currency the order may spend; otherwise 0. */
    public static long marketBuyCap(final OrderCommandMessage order) {
        return "BUY".equals(order.side()) && "MARKET".equals(order.orderType()) ? order.price() : 0L;
    }

    /**
     * Turns a pipeline outcome into the HTTP answer.
     * <ul>
     *   <li>accepted: {@code 202 {"orderId":N,"status":"<acceptedStatus>"}};</li>
     *   <li>refused by pre-trade risk ({@code RISK_REJECTED:<REASON>}): {@code 422} with {@code error} set to the
     *       reason itself, e.g. {@code INSUFFICIENT_FUNDS};</li>
     *   <li>anything else ({@code CODE} or {@code CODE:detail}): {@code error} = CODE, {@code message} = detail.</li>
     * </ul>
     */
    public static Reply fromPipeline(final ApiGatewayPipeline.HttpResponse response, final String acceptedStatus) {
        final var orderId = response.acceptedOrderId();
        if (orderId.isPresent()) {
            return json(response.statusCode(),
                    "{\"orderId\":" + orderId.getAsLong() + ",\"status\":\"" + acceptedStatus + "\"}");
        }
        final String body = response.body() == null ? "" : response.body();
        final int colon = body.indexOf(':');
        final String code = colon < 0 ? body : body.substring(0, colon);
        final String detail = colon < 0 ? "" : body.substring(colon + 1).trim();
        if ("RISK_REJECTED".equals(code) && !detail.isEmpty()) {
            return error(response.statusCode(), detail,
                    RISK_MESSAGES.getOrDefault(detail, "refused by pre-trade risk"));
        }
        return error(response.statusCode(), code.isEmpty() ? "HTTP_" + response.statusCode() : code,
                detail.isEmpty() ? defaultMessage(code) : detail);
    }

    private static String defaultMessage(final String code) {
        return switch (code) {
            case "UNAUTHORIZED" -> "a valid, unexpired bearer token is required";
            case "RATE_LIMIT_EXCEEDED" -> "too many requests; slow down and try again";
            case "MISSING_IDEMPOTENCY_KEY" -> "send an Idempotency-Key header";
            case "IDEMPOTENCY_KEY_TOO_LONG" -> "Idempotency-Key must be at most "
                    + ApiGatewayPipeline.MAX_IDEMPOTENCY_KEY_LENGTH + " characters";
            case "IDEMPOTENCY_KEY_REUSED" -> "this Idempotency-Key was already used for a different request; "
                    + "use a new key for a new request";
            case "ACCOUNT_MISMATCH" -> "the order names a different account than the token";
            default -> "";
        };
    }

    public static void send(final HttpExchange ex, final Reply reply) throws IOException {
        final byte[] bytes = reply.body().getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", reply.contentType());
        ex.sendResponseHeaders(reply.status(), bytes.length);
        ex.getResponseBody().write(bytes);
        ex.close();
    }

    public static RequestRejected badRequest(final String message) {
        return new RequestRejected(400, "BAD_REQUEST", message);
    }

    public static String enumField(final JsonNode json, final String name, final Set<String> allowed,
                                   final String fallback) throws RequestRejected {
        final JsonNode n = json.get(name);
        if (n == null) {
            if (fallback == null) {
                throw badRequest("missing field " + name);
            }
            return fallback;
        }
        if (!n.isTextual() || !allowed.contains(n.textValue())) {
            throw badRequest(name + " must be one of " + allowed.stream().sorted().toList());
        }
        return n.textValue();
    }

    public static long longField(final JsonNode json, final String name, final long min, final boolean optional)
            throws RequestRejected {
        final JsonNode n = json.get(name);
        if (n == null) {
            if (optional) {
                return 0L;
            }
            throw badRequest("missing field " + name);
        }
        if (!StrictJson.isLong(n)) {
            throw badRequest(name + " must be an integer that fits 64 bits");
        }
        if (n.longValue() < min) {
            throw badRequest(name + " must be >= " + min);
        }
        return n.longValue();
    }
}

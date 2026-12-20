package com.vortex.gateway;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;

import java.util.function.Supplier;

/**
 * Lightweight OpenTelemetry 1.69 tracing wrapper for API/gRPC request spans.
 */
public final class VortexTracer {
    private static final AttributeKey<Long> ATTR_ORDER_ID = AttributeKey.longKey("vortex.order_id");
    private static final AttributeKey<String> ATTR_SYMBOL = AttributeKey.stringKey("vortex.symbol");
    private static final AttributeKey<Long> ATTR_STATUS_CODE = AttributeKey.longKey("vortex.status_code");

    private final Tracer tracer;

    public VortexTracer(final OpenTelemetry openTelemetry) {
        this.tracer = openTelemetry.getTracer("com.vortex.gateway", "0.1.0");
    }

    public ApiGatewayPipeline.HttpResponse traceSubmitOrder(
            final String transport,
            final String symbol,
            final Supplier<ApiGatewayPipeline.HttpResponse> action) {
        final Span span = tracer.spanBuilder("vortex." + transport + ".submit_order")
                .setSpanKind(SpanKind.SERVER)
                .setAttribute(ATTR_SYMBOL, symbol != null ? symbol : "unknown")
                .startSpan();
        try (Scope ignored = span.makeCurrent()) {
            final ApiGatewayPipeline.HttpResponse resp = action.get();
            span.setAttribute(ATTR_STATUS_CODE, (long) resp.statusCode());
            // The order id exists only once the gateway has assigned it, so it is read from the response.
            resp.acceptedOrderId().ifPresent(id -> span.setAttribute(ATTR_ORDER_ID, id));
            return resp;
        } catch (final RuntimeException e) {
            span.recordException(e);
            throw e;
        } finally {
            span.end();
        }
    }
}

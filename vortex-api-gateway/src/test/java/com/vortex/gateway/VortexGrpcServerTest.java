package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.risk.AtomicInMemoryBalanceHoldStore;
import com.vortex.risk.PreTradeRiskService;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class VortexGrpcServerTest {
    private static final byte[] SECRET = "vortex-grpc-test-hs256-secret-32-bytes!".getBytes(StandardCharsets.UTF_8);
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);

    @Test
    void processesGrpcOrderCallsAndExportsOpenTelemetrySpans() throws Exception {
        final InMemorySpanExporter spanExporter = InMemorySpanExporter.create();
        final SdkTracerProvider tracerProvider = SdkTracerProvider.builder()
                .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
                .build();
        final OpenTelemetrySdk otel = OpenTelemetrySdk.builder()
                .setTracerProvider(tracerProvider)
                .build();

        final JwtVerifier jwt = new JwtVerifier(SECRET);
        final AtomicInMemoryBalanceHoldStore holdStore = new AtomicInMemoryBalanceHoldStore();
        holdStore.creditAvailable(42L, "USD", 100_000L);
        final List<OrderCommandMessage> published = new ArrayList<>();

        final ApiGatewayPipeline pipeline = new ApiGatewayPipeline(
                jwt,
                new SlidingWindowRateLimiter(100, 1_000L),
                new InMemoryIdempotencyStore(),
                new PreTradeRiskService(holdStore, Map.of("BTC-USD", BTC_USD)),
                published::add,
                Duration.ofMinutes(5));

        try (VortexGrpcServer server = new VortexGrpcServer(0, pipeline, new VortexTracer(otel))) {
            server.start();
            final ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", server.port())
                    .usePlaintext()
                    .build();
            try {
                final String token = "Bearer " + jwt.issueToken(42L, Instant.now().plusSeconds(60));
                final OrderCommandMessage order = new OrderCommandMessage(
                        "grpc-1", "NEW_ORDER", 1, "BTC-USD", 77L, 42L,
                        "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 10_000L, 3L, 1L, 77L);

                final var resp = VortexGrpcServer.callSubmitOrder(channel, token, "grpc-idem-1", order);
                assertEquals(202, resp.statusCode());
                assertEquals("ACCEPTED:77", resp.body());
                assertEquals(1, published.size());

                // Duplicate replay over gRPC returns cached result without double publishing
                final var replay = VortexGrpcServer.callSubmitOrder(channel, token, "grpc-idem-1", order);
                assertEquals(200, replay.statusCode());
                assertTrue(replay.body().contains("DUPLICATE_REPLAY"));
                assertEquals(1, published.size());
            } finally {
                channel.shutdownNow();
            }

            tracerProvider.forceFlush();
            final List<SpanData> spans = spanExporter.getFinishedSpanItems();
            assertEquals(2, spans.size());
            assertEquals("vortex.grpc.submit_order", spans.get(0).getName());
            assertEquals("vortex.grpc.submit_order", spans.get(1).getName());
        } finally {
            tracerProvider.close();
        }
    }
}

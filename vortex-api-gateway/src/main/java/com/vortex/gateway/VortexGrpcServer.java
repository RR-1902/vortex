package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.VortexWireCodec;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ServerCalls;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

/**
 * High-throughput gRPC 1.86 HTTP/2 order gateway server using {@link VortexWireCodec} binary
 * marshalling (zero native {@code protoc} build dependency; canonical contract in {@code vortex.proto}).
 *
 * <p>Propagates {@code authorization} and {@code idempotency-key} via gRPC {@link Metadata} headers
 * and wraps each call in an OpenTelemetry span via {@link VortexTracer}.
 *
 * <p>For {@code NEW_ORDER} the request's {@code orderId} is ignored: the gateway assigns the id and returns it
 * in the response body ({@code ACCEPTED:<orderId>}, see {@link GrpcOrderResponse#acceptedOrderId()}).
 */
public final class VortexGrpcServer implements AutoCloseable {
    public static final Metadata.Key<String> AUTH_HEADER =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    public static final Metadata.Key<String> IDEM_HEADER =
            Metadata.Key.of("idempotency-key", Metadata.ASCII_STRING_MARSHALLER);

    private static final io.grpc.Context.Key<String> CTX_AUTH = io.grpc.Context.key("vortex.auth");
    private static final io.grpc.Context.Key<String> CTX_IDEM = io.grpc.Context.key("vortex.idem");

    public record GrpcOrderResponse(int statusCode, String body) {
        /** The gateway-assigned order id when the order was accepted (202), first-hand or replayed. */
        public java.util.OptionalLong acceptedOrderId() {
            return new ApiGatewayPipeline.HttpResponse(statusCode, body).acceptedOrderId();
        }
    }

    public static final MethodDescriptor<OrderCommandMessage, GrpcOrderResponse> SUBMIT_ORDER_METHOD =
            MethodDescriptor.<OrderCommandMessage, GrpcOrderResponse>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName("vortex.v1.OrderGatewayService/SubmitOrder")
                    .setRequestMarshaller(new OrderCommandMarshaller())
                    .setResponseMarshaller(new GrpcResponseMarshaller())
                    .build();

    private final Server server;

    public VortexGrpcServer(
            final int port,
            final ApiGatewayPipeline pipeline,
            final VortexTracer tracer) {
        final ServerServiceDefinition service = ServerServiceDefinition.builder("vortex.v1.OrderGatewayService")
                .addMethod(SUBMIT_ORDER_METHOD, ServerCalls.asyncUnaryCall((req, observer) -> {
                    final String auth = CTX_AUTH.get();
                    final String idem = CTX_IDEM.get();
                    final ApiGatewayPipeline.HttpResponse resp = tracer.traceSubmitOrder(
                            "grpc",
                            req.symbol(),
                            () -> pipeline.submitOrder(auth, idem, req,
                                    "BUY".equals(req.side()) && "MARKET".equals(req.orderType()) ? req.price() : 0L,
                                    Instant.now()));
                    observer.onNext(new GrpcOrderResponse(resp.statusCode(), resp.body()));
                    observer.onCompleted();
                }))
                .build();

        this.server = NettyServerBuilder.forPort(port)
                .addService(ServerInterceptors.intercept(service, new MetadataInterceptor()))
                .build();
    }

    public void start() throws IOException {
        server.start();
    }

    public int port() {
        return server.getPort();
    }

    public static GrpcOrderResponse callSubmitOrder(
            final Channel channel,
            final String authorization,
            final String idempotencyKey,
            final OrderCommandMessage order) {
        final Metadata headers = new Metadata();
        if (authorization != null) {
            headers.put(AUTH_HEADER, authorization);
        }
        if (idempotencyKey != null) {
            headers.put(IDEM_HEADER, idempotencyKey);
        }
        final Channel intercepted = io.grpc.ClientInterceptors.intercept(
                channel, io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(headers));
        return ClientCalls.blockingUnaryCall(intercepted, SUBMIT_ORDER_METHOD, CallOptions.DEFAULT, order);
    }

    @Override
    public void close() {
        server.shutdown();
        try {
            if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                server.shutdownNow();
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            server.shutdownNow();
        }
    }

    private static final class MetadataInterceptor implements ServerInterceptor {
        @Override
        public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                final ServerCall<ReqT, RespT> call,
                final Metadata headers,
                final ServerCallHandler<ReqT, RespT> next) {
            final io.grpc.Context ctx = io.grpc.Context.current()
                    .withValue(CTX_AUTH, headers.get(AUTH_HEADER))
                    .withValue(CTX_IDEM, headers.get(IDEM_HEADER));
            return io.grpc.Contexts.interceptCall(ctx, call, headers, next);
        }
    }

    private static final class OrderCommandMarshaller implements MethodDescriptor.Marshaller<OrderCommandMessage> {
        @Override
        public InputStream stream(final OrderCommandMessage value) {
            return new ByteArrayInputStream(VortexWireCodec.encodeOrderCommand(value));
        }

        @Override
        public OrderCommandMessage parse(final InputStream stream) {
            try {
                return VortexWireCodec.decodeOrderCommand(stream.readAllBytes());
            } catch (final IOException e) {
                throw new IllegalArgumentException("Failed reading gRPC OrderCommand payload", e);
            }
        }
    }

    private static final class GrpcResponseMarshaller implements MethodDescriptor.Marshaller<GrpcOrderResponse> {
        @Override
        public InputStream stream(final GrpcOrderResponse value) {
            final byte[] body = value.body().getBytes(StandardCharsets.UTF_8);
            final ByteBuffer buf = ByteBuffer.allocate(4 + body.length);
            buf.putInt(value.statusCode());
            buf.put(body);
            return new ByteArrayInputStream(buf.array());
        }

        @Override
        public GrpcOrderResponse parse(final InputStream stream) {
            try {
                final ByteBuffer buf = ByteBuffer.wrap(stream.readAllBytes());
                final int status = buf.getInt();
                final byte[] body = new byte[buf.remaining()];
                buf.get(body);
                return new GrpcOrderResponse(status, new String(body, StandardCharsets.UTF_8));
            } catch (final IOException e) {
                throw new IllegalArgumentException("Failed reading gRPC response payload", e);
            }
        }
    }
}

package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.VortexWireCodec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/**
 * Writes accepted orders to {@code orders.inbound}, keyed by symbol so every order for one book lands on the
 * same partition (the one the symbol's matching engine reads).
 *
 * <p>{@link #accept} blocks until the broker acknowledges the write ({@code acks=all}, idempotent producer),
 * so the gateway's {@code 202 Accepted} means the order is durably in the log. Any failure is rethrown; the
 * gateway then answers 503 and keeps both the funds hold and the write-ahead intent, and the same command is
 * published again when the request is resumed (see {@link ApiGatewayPipeline}). Publishing a command twice is
 * therefore normal: the wire encoding is deterministic, so both records are byte-identical, and the matching
 * engine drops the second copy by order id.
 *
 * <p><b>One deadline for the whole write.</b> {@link #accept} returns or throws within the ack timeout
 * (at least one second), whatever the broker does. {@code producer.send()} itself can block before it returns
 * a future: while the producer has no metadata for the partition (right after a broker disappears) and while
 * its buffer is full. That wait is bounded by {@code max.block.ms}, which used to be Kafka's default of 60
 * seconds while only the wait <em>after</em> {@code send()} was bounded by the ack timeout, so an order could
 * hang for a minute (chaos finding F2). Now {@code max.block.ms} is the ack timeout too, and the wait for the
 * acknowledgement gets only what is left of it.
 */
public final class KafkaOrderPublisher implements Consumer<OrderCommandMessage>, AutoCloseable {
    private final KafkaProducer<String, byte[]> producer;
    private final String topic;
    private final long timeoutMillis;

    public KafkaOrderPublisher(final String bootstrapServers, final TopicNames topics, final Duration ackTimeout) {
        this.producer = new KafkaProducer<>(producerConfig(bootstrapServers, ackTimeout));
        this.topic = topics.ordersInbound();
        this.timeoutMillis = deadlineMillis(ackTimeout);
    }

    /**
     * The producer settings for a write a client waits on: acks from every in-sync replica, idempotent, no
     * batching delay, and every wait inside the producer ({@code max.block.ms}, {@code request.timeout.ms},
     * {@code delivery.timeout.ms}) at the ack timeout, at least one second.
     */
    public static Properties producerConfig(final String bootstrapServers, final Duration ackTimeout) {
        final String timeout = String.valueOf(deadlineMillis(ackTimeout));
        final Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "0"); // a client is waiting on every send
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, timeout);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, timeout);
        // Without this, send() waits up to 60 s for metadata before the deadline below even starts.
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, timeout);
        return props;
    }

    private static long deadlineMillis(final Duration ackTimeout) {
        return Math.max(1_000L, ackTimeout.toMillis());
    }

    @Override
    public void accept(final OrderCommandMessage order) {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        try {
            final Future<RecordMetadata> ack = producer.send(
                    new ProducerRecord<>(topic, order.symbol(), VortexWireCodec.encodeOrderCommand(order)));
            ack.get(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while logging order " + order.orderId(), e);
        } catch (final ExecutionException | TimeoutException | RuntimeException e) {
            // RuntimeException: send() itself gave up (no metadata within max.block.ms, producer closed, ...).
            throw new IllegalStateException("order log write failed for order " + order.orderId(), e);
        }
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));
    }
}

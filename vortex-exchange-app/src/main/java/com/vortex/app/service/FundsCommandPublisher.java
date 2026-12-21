package com.vortex.app.service;

import com.vortex.contracts.FundsDepositMessage;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.gateway.KafkaOrderPublisher;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Writes deposit commands to {@code funds.commands}, keyed by account id so one account's deposits stay in
 * order. {@link #publish} returns only after the broker acknowledged the write ({@code acks=all}, idempotent
 * producer) and throws otherwise.
 *
 * <p>The gateway never credits a balance itself. The settlement service consumes the command, commits it to
 * the PostgreSQL ledger and only then credits the Redis risk store (ADR 0014), so money is never spendable
 * before the ledger holds it. Publishing the same {@code eventId} twice is safe: both stores apply an event id
 * at most once.
 */
public final class FundsCommandPublisher implements AutoCloseable {
    /** Publishes one deposit command or throws; implemented here over Kafka and by fakes in tests. */
    @FunctionalInterface
    public interface Sink {
        void publish(FundsDepositMessage deposit);
    }

    private final KafkaProducer<String, byte[]> producer;
    private final String topic;
    private final long timeoutMillis;

    /**
     * Same producer settings as the order log ({@link KafkaOrderPublisher#producerConfig}): every wait inside
     * the producer, {@code max.block.ms} included, is the ack timeout, so {@link #publish} returns or throws
     * within it (at least one second) even while the broker is unreachable.
     */
    public FundsCommandPublisher(final String bootstrapServers, final TopicNames topics, final Duration ackTimeout) {
        this.producer = new KafkaProducer<>(KafkaOrderPublisher.producerConfig(bootstrapServers, ackTimeout));
        this.topic = topics.fundsCommands();
        this.timeoutMillis = Math.max(1_000L, ackTimeout.toMillis());
    }

    public void publish(final FundsDepositMessage deposit) {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        try {
            final Future<RecordMetadata> ack = producer.send(new ProducerRecord<>(topic,
                    String.valueOf(deposit.accountId()), VortexWireCodec.encodeFundsDeposit(deposit)));
            ack.get(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while logging deposit " + deposit.eventId(), e);
        } catch (final ExecutionException | TimeoutException | RuntimeException e) {
            throw new IllegalStateException("funds log write failed for deposit " + deposit.eventId(), e);
        }
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));
    }
}

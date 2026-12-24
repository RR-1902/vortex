package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.TopicNames;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Chaos finding F2: with the broker gone, an order waited far longer than the ack timeout, because
 * {@code send()} blocks for metadata up to {@code max.block.ms} (Kafka's default: 60 s) before the ack timeout
 * starts. Needs no broker: the bootstrap address is a local port nothing listens on.
 */
class KafkaOrderPublisherTest {
    private static final OrderCommandMessage ORDER = new OrderCommandMessage("e-1", "NEW_ORDER", 1, "BTC-USD", 42L,
            7L, "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 10_000L, 1L, 0L, 0L);

    @Test
    void everyWaitInsideTheProducerIsTheAckTimeout() {
        final Properties p = KafkaOrderPublisher.producerConfig("127.0.0.1:1", Duration.ofMillis(5_000));
        assertEquals("5000", p.get(ProducerConfig.MAX_BLOCK_MS_CONFIG));
        assertEquals("5000", p.get(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG));
        assertEquals("5000", p.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG));
        assertEquals("all", p.get(ProducerConfig.ACKS_CONFIG));
        assertEquals("1000", KafkaOrderPublisher.producerConfig("127.0.0.1:1", Duration.ofMillis(10))
                .get(ProducerConfig.MAX_BLOCK_MS_CONFIG), "never below one second");
    }

    @Test
    void anUnreachableBrokerFailsTheWriteWithinTheAckTimeout() throws Exception {
        final int port;
        try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            port = s.getLocalPort(); // closed again at once: connections to it are refused
        }
        final Duration ack = Duration.ofMillis(1_500);
        // Not timed: the first write of a JVM also loads the Kafka client's classes, which took over two seconds
        // more on a busy machine. The bound below is about waiting for the broker, on a producer that is new.
        try (KafkaOrderPublisher first = new KafkaOrderPublisher("127.0.0.1:" + port,
                TopicNames.withSuffix("unreachable"), ack)) {
            assertThrows(IllegalStateException.class, () -> first.accept(ORDER));
        }
        try (KafkaOrderPublisher log = new KafkaOrderPublisher("127.0.0.1:" + port,
                TopicNames.withSuffix("unreachable"), ack)) {
            for (int attempt = 0; attempt < 2; attempt++) { // the second write must not wait longer than the first
                final long t0 = System.nanoTime();
                // Before the fix this blocked in send() for max.block.ms = 60 s; the preemptive limit ends it sooner.
                final IllegalStateException e = assertTimeoutPreemptively(Duration.ofSeconds(15),
                        () -> assertThrows(IllegalStateException.class, () -> log.accept(ORDER)));
                final long ms = (System.nanoTime() - t0) / 1_000_000L;
                assertTrue(e.getMessage().contains("order 42"), e.getMessage());
                assertTrue(ms <= ack.toMillis() + 1_500L,
                        "write " + attempt + " took " + ms + " ms, the bound is the ack timeout " + ack.toMillis() + " ms");
                System.out.printf("[F2] unreachable broker: write %d answered after %d ms (ack timeout %d ms)%n",
                        attempt, ms, ack.toMillis());
            }
        }
    }
}

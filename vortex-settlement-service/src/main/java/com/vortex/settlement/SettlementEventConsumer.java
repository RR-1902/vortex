package com.vortex.settlement;

import com.vortex.contracts.HoldReleaseRule;
import com.vortex.contracts.OrderHoldMessage;
import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.contracts.VortexWireCodec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Applies the engine's ordered {@code settlement.events} stream to the PostgreSQL ledger:
 * <ul>
 *   <li>{@code ORDER_HOLD} → lock the order's funds ({@link PostgresSettlementRepository#placeHold}).</li>
 *   <li>{@code TRADE_EXECUTED} → double-entry settlement, shrinking both orders' holds.</li>
 *   <li>terminal {@code ORDER_LIFECYCLE} (FILLED / CANCELLED / REJECTED) → release what the order did not spend.
 *       Events about other commands (failed cancels, reused ids) are skipped: see {@link HoldReleaseRule}.</li>
 * </ul>
 * Delivery is at-least-once (offsets are committed after the batch is in the database); every operation is
 * idempotent on the event id, so redelivery after a crash cannot double-apply anything.
 */
public final class SettlementEventConsumer implements Runnable, AutoCloseable {
    private final KafkaConsumer<String, byte[]> consumer;
    private final String topic;
    private final PostgresSettlementRepository repo;
    private final Map<Integer, SymbolConfig> symbols;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong applied = new AtomicLong();
    private volatile Throwable failure;

    public SettlementEventConsumer(final String bootstrapServers, final String groupId, final TopicNames topics,
                                   final PostgresSettlementRepository repo, final Map<Integer, SymbolConfig> symbols) {
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");
        this.consumer = new KafkaConsumer<>(props);
        this.topic = topics.settlementEvents();
        this.repo = repo;
        this.symbols = Map.copyOf(symbols);
    }

    @Override
    public void run() {
        running.set(true);
        consumer.subscribe(List.of(topic));
        try {
            while (running.get()) {
                final ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(50));
                for (final ConsumerRecord<String, byte[]> rec : records) {
                    apply(rec.value());
                    applied.incrementAndGet();
                }
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        } catch (final WakeupException e) {
            if (running.get()) {
                failure = e;
            }
        } catch (final RuntimeException e) {
            failure = e; // stop rather than skip: an unapplied ledger event must never be committed past
        }
    }

    private void apply(final byte[] payload) {
        try {
            switch (VortexWireCodec.messageType(payload)) {
                case ORDER_HOLD -> {
                    final OrderHoldMessage hold = VortexWireCodec.decodeOrderHold(payload);
                    final SymbolConfig sym = symbol(hold.symbolId());
                    final String asset = "BUY".equals(hold.side()) ? sym.quoteAsset() : sym.baseAsset();
                    repo.placeHold(hold.eventId(), hold.orderId(), hold.accountId(), asset, hold.amount());
                }
                case TRADE_EXECUTED -> {
                    final TradeExecutedMessage trade = VortexWireCodec.decodeTradeExecuted(payload);
                    repo.settleTrade(trade, symbol(trade.symbolId()));
                }
                case ORDER_LIFECYCLE -> {
                    final OrderLifecycleMessage ev = VortexWireCodec.decodeOrderLifecycle(payload);
                    if (HoldReleaseRule.releasesHold(ev.status(), ev.rejectReason())) {
                        repo.releaseRemaining("sym-" + ev.symbolId() + "-release-" + ev.orderId(), ev.orderId());
                    }
                }
                default -> {
                    // book diffs and commands are not settlement events
                }
            }
        } catch (final SQLException e) {
            throw new IllegalStateException("settlement failed; will retry from the last committed offset", e);
        }
    }

    private SymbolConfig symbol(final int symbolId) {
        final SymbolConfig sym = symbols.get(symbolId);
        if (sym == null) {
            throw new IllegalStateException("no SymbolConfig for symbolId " + symbolId);
        }
        return sym;
    }

    /** Events applied since start (including redelivered ones, which are no-ops in the database). */
    public long appliedCount() {
        return applied.get();
    }

    /** Non-null if the loop stopped because of an error. */
    public Throwable failure() {
        return failure;
    }

    public void stop() {
        running.set(false);
        consumer.wakeup();
    }

    @Override
    public void close() {
        running.set(false);
        consumer.close(Duration.ofSeconds(5));
    }
}

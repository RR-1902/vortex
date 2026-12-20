package com.vortex.risk;

import com.vortex.contracts.HoldReleaseRule;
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

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Keeps the hot risk store (the balances the gateway checks before accepting an order) in step with what the
 * engine actually did, from the same ordered {@code settlement.events} stream the ledger consumes:
 * <ul>
 *   <li>{@code TRADE_EXECUTED} → spend both orders' holds and credit both sides ({@link BalanceHoldStore#applyTrade},
 *       at most once: the store keeps a permanent per-symbol high-water mark of trade ids, so a replay of any
 *       age is skipped). This relies on each symbol's trades arriving in trade-id order, which one ordered
 *       stream gives.</li>
 *   <li>terminal {@code ORDER_LIFECYCLE} → release the order's unspent hold (naturally idempotent: a second
 *       release finds no hold). Events about other commands are skipped: see {@link HoldReleaseRule}.</li>
 * </ul>
 * Holds themselves are placed by the gateway before the order is logged, so {@code ORDER_HOLD} is ignored here.
 */
public final class RiskHoldSyncConsumer implements Runnable, AutoCloseable {
    private final KafkaConsumer<String, byte[]> consumer;
    private final String topic;
    private final BalanceHoldStore store;
    private final Map<Integer, SymbolConfig> symbols;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong applied = new AtomicLong();
    private volatile Throwable failure;

    public RiskHoldSyncConsumer(final String bootstrapServers, final String groupId, final TopicNames topics,
                                final BalanceHoldStore store, final Map<Integer, SymbolConfig> symbols) {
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
        this.store = store;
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
            failure = e;
        }
    }

    private void apply(final byte[] payload) {
        switch (VortexWireCodec.messageType(payload)) {
            case TRADE_EXECUTED -> {
                final TradeExecutedMessage t = VortexWireCodec.decodeTradeExecuted(payload);
                final SymbolConfig sym = symbols.get(t.symbolId());
                if (sym == null) {
                    throw new IllegalStateException("no SymbolConfig for symbolId " + t.symbolId());
                }
                store.applyTrade(t.symbolId(), t.tradeId(), t.buyOrderId(), t.sellOrderId(), t.buyerAccountId(),
                        t.sellerAccountId(), sym.quoteAsset(), sym.baseAsset(),
                        Math.multiplyExact(t.price(), t.quantity()), t.quantity());
            }
            case ORDER_LIFECYCLE -> {
                final OrderLifecycleMessage ev = VortexWireCodec.decodeOrderLifecycle(payload);
                if (HoldReleaseRule.releasesHold(ev.status(), ev.rejectReason())) {
                    store.release(ev.orderId(), 0L);
                }
            }
            default -> {
                // holds are placed by the gateway; book diffs are market data
            }
        }
    }

    public long appliedCount() {
        return applied.get();
    }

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

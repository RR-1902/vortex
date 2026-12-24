package com.vortex.app.service;

import com.vortex.app.service.TopicProvisioner.TopicSpec;
import com.vortex.contracts.TopicNames;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What the provisioner asks the broker for, computed without a broker. */
class TopicProvisionerTest {
    private static Map<String, TopicSpec> plan(final int partitions, final int replication) {
        return TopicProvisioner.plan(TopicNames.defaults(), partitions, replication).stream()
                .collect(Collectors.toMap(TopicSpec::name, Function.identity()));
    }

    @Test
    void everyTopicIsPlannedExactlyOnce() {
        final TopicNames t = TopicNames.defaults();
        assertEquals(Set.of(t.ordersInbound(), t.tradesExecuted(), t.ordersEvents(), t.orderbookDiffs(),
                t.ordersDlq(), t.settlementEvents(), t.fundsCommands()), plan(3, 1).keySet());
        assertEquals(7, TopicProvisioner.plan(t, 3, 1).size());
    }

    @Test
    void systemOfRecordTopicsAreKeptForEverAndNeverCompacted() {
        final Map<String, TopicSpec> plan = plan(3, 1);
        for (final String name : List.of("orders.inbound", "settlement.events", "funds.commands", "orders.dlq",
                "orderbook.diffs")) {
            final TopicSpec spec = plan.get(name);
            assertTrue(spec.durable(), name);
            assertEquals("-1", spec.configs().get("retention.ms"), name);
            assertEquals("-1", spec.configs().get("retention.bytes"), name);
            assertEquals("delete", spec.configs().get("cleanup.policy"), name);
            assertEquals(List.of(), TopicProvisioner.retentionProblems(name, spec.configs()), name);
        }
    }

    @Test
    void notificationTopicsAreKeptSevenDays() {
        final Map<String, TopicSpec> plan = plan(3, 1);
        for (final String name : List.of("trades.executed", "orders.events")) {
            assertFalse(plan.get(name).durable(), name);
            assertEquals("604800000", plan.get(name).configs().get("retention.ms"), name);
            assertEquals("-1", plan.get(name).configs().get("retention.bytes"), name);
        }
    }

    @Test
    void settlementAndFundsTopicsAlwaysHaveOnePartition() {
        final Map<String, TopicSpec> plan = plan(12, 1);
        assertEquals(1, plan.get("settlement.events").partitions());
        assertEquals(1, plan.get("funds.commands").partitions());
        for (final String name : List.of("orders.inbound", "trades.executed", "orders.events", "orderbook.diffs",
                "orders.dlq")) {
            assertEquals(12, plan.get(name).partitions(), name);
        }
        assertEquals(List.of("settlement.events.x", "funds.commands.x"),
                TopicProvisioner.singlePartitionTopics(TopicNames.withSuffix("x")));
    }

    @Test
    void minInsyncReplicasIsTwoOnceThereAreTwoReplicas() {
        assertEquals("1", plan(3, 1).get("orders.inbound").configs().get("min.insync.replicas"));
        assertEquals("2", plan(3, 2).get("orders.inbound").configs().get("min.insync.replicas"));
        assertEquals("2", plan(3, 3).get("orders.events").configs().get("min.insync.replicas"));
        assertEquals(3, plan(3, 3).get("orders.inbound").replication());
    }

    @Test
    void suffixedDeploymentsGetSuffixedTopics() {
        assertTrue(TopicProvisioner.plan(TopicNames.withSuffix("e2e"), 3, 1).stream()
                .allMatch(s -> s.name().endsWith(".e2e")));
    }

    @Test
    void nonsensePartitionOrReplicationCountsAreRefused() {
        assertThrows(IllegalArgumentException.class, () -> TopicProvisioner.plan(TopicNames.defaults(), 0, 1));
        assertThrows(IllegalArgumentException.class, () -> TopicProvisioner.plan(TopicNames.defaults(), 3, 0));
        assertThrows(IllegalArgumentException.class, () -> TopicProvisioner.plan(TopicNames.defaults(), 3, 40_000));
    }

    @Test
    void retentionProblemsNameEachSettingThatCanDeleteRecords() {
        assertEquals(List.of(), TopicProvisioner.retentionProblems("t",
                Map.of("retention.ms", "-1", "retention.bytes", "-1", "cleanup.policy", "delete")));
        // the broker default: seven days
        final List<String> finite = TopicProvisioner.retentionProblems("orders.inbound",
                Map.of("retention.ms", "604800000", "retention.bytes", "-1", "cleanup.policy", "delete"));
        assertEquals(1, finite.size());
        assertTrue(finite.get(0).contains("orders.inbound") && finite.get(0).contains("retention.ms is 604800000"),
                finite.toString());
        assertEquals(1, TopicProvisioner.retentionProblems("t",
                Map.of("retention.ms", "-1", "retention.bytes", "1073741824", "cleanup.policy", "delete")).size());
        assertEquals(1, TopicProvisioner.retentionProblems("t",
                Map.of("retention.ms", "-1", "retention.bytes", "-1", "cleanup.policy", "compact")).size());
        // values that could not be read are not assumed to be fine
        assertEquals(3, TopicProvisioner.retentionProblems("t", Map.of()).size());
    }

    @Test
    void onlyDifferingConfigsAreChanged() {
        final Map<String, String> wanted = plan(3, 1).get("orders.inbound").configs();
        assertEquals(Map.of(), TopicProvisioner.configChanges(wanted, wanted));
        assertEquals(Map.of("retention.ms", "-1"), TopicProvisioner.configChanges(wanted, Map.of(
                "retention.ms", "604800000", "retention.bytes", "-1", "cleanup.policy", "delete",
                "min.insync.replicas", "1", "segment.bytes", "1073741824")));
        assertEquals(wanted, TopicProvisioner.configChanges(wanted, Map.of()));
    }

    private static com.vortex.contracts.SymbolCatalog catalogOf(final List<String> names) {
        final List<com.vortex.contracts.SymbolConfig> symbols = new java.util.ArrayList<>();
        for (int i = 0; i < names.size(); i++) {
            // Each its own base asset, all quoted in USD with one unit: a catalog SymbolCatalog accepts.
            symbols.add(new com.vortex.contracts.SymbolConfig(i + 1, names.get(i), "B" + i, "USD", 100L, 1L));
        }
        return com.vortex.contracts.SymbolCatalog.of(symbols);
    }

    private static int partitionOf(final String symbol, final int partitions) {
        // The very function the engine uses to pick its partition and Kafka uses to place a keyed record.
        return com.vortex.matching.eventsource.KafkaMatchingConsumerLoop.partitionFor(symbol, partitions);
    }

    /**
     * Two symbols on one partition: each engine reads the other's orders and dead-letters them. The pair is
     * found with the real partitioner, not assumed: among four names on three partitions two must collide.
     */
    @Test
    void twoSymbolsThatHashToOnePartitionAreRefusedNamingThemAndAPartitionCountThatSeparatesThem() {
        final int partitions = 3;
        final List<String> names = List.of("BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD");
        String a = null;
        String b = null;
        for (int i = 0; i < names.size() && a == null; i++) {
            for (int j = i + 1; j < names.size(); j++) {
                if (partitionOf(names.get(i), partitions) == partitionOf(names.get(j), partitions)) {
                    a = names.get(i);
                    b = names.get(j);
                    break;
                }
            }
        }
        assertTrue(a != null, "four symbols on three partitions: two share one");
        final String first = a;
        final String second = b;
        final com.vortex.contracts.SymbolCatalog colliding = catalogOf(List.of(first, second));

        final TopicProvisioner.TopicLayoutException e = assertThrows(TopicProvisioner.TopicLayoutException.class,
                () -> TopicProvisioner.requireOnePartitionPerSymbol(colliding, "orders.inbound", partitions));
        assertTrue(e.getMessage().contains(first) && e.getMessage().contains(second), e.getMessage());
        assertTrue(e.getMessage().contains("partition " + partitionOf(first, partitions)), e.getMessage());
        assertTrue(e.getMessage().contains("DLQ"), e.getMessage());

        // The suggested count really separates them, and is the smallest one above the current count that does.
        final java.util.regex.Matcher m = java.util.regex.Pattern.compile("With (\\d+) partitions no two")
                .matcher(e.getMessage());
        assertTrue(m.find(), e.getMessage());
        final int suggested = Integer.parseInt(m.group(1));
        assertTrue(suggested > partitions);
        assertTrue(partitionOf(first, suggested) != partitionOf(second, suggested));
        for (int n = partitions + 1; n < suggested; n++) {
            assertEquals(partitionOf(first, n), partitionOf(second, n), "a smaller count would have been suggested");
        }
        TopicProvisioner.requireOnePartitionPerSymbol(colliding, "orders.inbound", suggested);
        assertTrue(e.getMessage().contains("VORTEX_TOPIC_PARTITIONS=" + suggested), e.getMessage());
    }

    @Test
    void symbolsOnTheirOwnPartitionsAndASingleSymbolAreAccepted() {
        TopicProvisioner.requireOnePartitionPerSymbol(catalogOf(List.of("BTC-USD")), "orders.inbound", 1);
        TopicProvisioner.requireOnePartitionPerSymbol(catalogOf(List.of("BTC-USD")), "orders.inbound", 3);
        // Two symbols can never both have their own partition when there is only one.
        assertThrows(TopicProvisioner.TopicLayoutException.class, () -> TopicProvisioner.requireOnePartitionPerSymbol(
                catalogOf(List.of("BTC-USD", "ETH-USD")), "orders.inbound", 1));
        final Map<Integer, List<String>> layout =
                TopicProvisioner.symbolsByPartition(catalogOf(List.of("BTC-USD", "ETH-USD", "SOL-USD")), 64);
        assertEquals(3, layout.values().stream().mapToInt(List::size).sum());
    }

    /**
     * A broker that is not up yet is worth waiting for. A topic with the wrong layout is not: it will be just
     * as wrong in two minutes, and the operator should see the message now.
     */
    @Test
    void aWrongTopicLayoutFailsAtOnceWhileAnUnreachableBrokerIsRetried() {
        final java.util.concurrent.atomic.AtomicInteger attempts = new java.util.concurrent.atomic.AtomicInteger();
        final List<Long> sleeps = new java.util.ArrayList<>();
        final TopicProvisioner.TopicLayoutException e = assertThrows(TopicProvisioner.TopicLayoutException.class,
                () -> TopicProvisionerMain.provisionWithRetry("topics", () -> {
                    attempts.incrementAndGet();
                    throw new TopicProvisioner.TopicLayoutException("topic orders.inbound has 6 partitions but the plan says 3");
                }, java.time.Duration.ofMinutes(2), sleeps::add));
        assertTrue(e.getMessage().contains("6 partitions"));
        assertEquals(1, attempts.get(), "not retried");
        assertEquals(List.of(), sleeps, "and not waited for");

        attempts.set(0);
        TopicProvisionerMain.provisionWithRetry("topics", () -> {
            if (attempts.incrementAndGet() < 3) {
                throw new java.util.concurrent.TimeoutException("broker not reachable yet");
            }
            return null;
        }, java.time.Duration.ofMinutes(2), sleeps::add);
        assertEquals(3, attempts.get());
        assertEquals(List.of(500L, 1_000L), sleeps);
    }
}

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
}

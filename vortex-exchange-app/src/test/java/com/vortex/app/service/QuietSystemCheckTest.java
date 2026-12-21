package com.vortex.app.service;

import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.config.Env;
import com.vortex.matching.eventsource.KafkaMatchingConsumerLoop;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The rebuild's refusal to run on a live system, decided from what Kafka says (no broker needed here). */
class QuietSystemCheckTest {
    private static final TopicNames TOPICS = TopicNames.withSuffix("x");
    private static final SymbolCatalog CATALOG = SymbolCatalog.parse("BTC-USD:7:BTC:USD:100:1");
    private static final List<QuietSystemCheck.Requirement> REQUIRED = QuietSystemCheck.requirements(TOPICS, CATALOG, 3);
    private static final TopicPartition SETTLE = new TopicPartition(TOPICS.settlementEvents(), 0);
    private static final TopicPartition FUNDS = new TopicPartition(TOPICS.fundsCommands(), 0);
    private static final TopicPartition ORDERS =
            new TopicPartition(TOPICS.ordersInbound(), KafkaMatchingConsumerLoop.partitionFor("BTC-USD", 3));
    private static final String SETTLEMENT_GROUP = "vortex-settlement-" + TOPICS.settlementEvents();
    private static final String RISK_GROUP = "vortex-risk-sync-" + TOPICS.settlementEvents();
    private static final String MATCHING_GROUP = "vortex-matching-" + TOPICS.ordersInbound() + "-7";

    private static Map<TopicPartition, Long> ends(final long settle, final long funds, final long orders) {
        return Map.of(SETTLE, settle, FUNDS, funds, ORDERS, orders);
    }

    private static Map<String, QuietSystemCheck.Group> groups(final int settlementMembers, final long settlementAt,
                                                             final long fundsAt, final int riskMembers,
                                                             final long riskAt, final Long matchingAt) {
        final Map<String, QuietSystemCheck.Group> g = new HashMap<>();
        g.put(SETTLEMENT_GROUP, new QuietSystemCheck.Group(SETTLEMENT_GROUP, settlementMembers,
                Map.of(SETTLE, settlementAt, FUNDS, fundsAt)));
        g.put(RISK_GROUP, new QuietSystemCheck.Group(RISK_GROUP, riskMembers, Map.of(SETTLE, riskAt)));
        g.put(MATCHING_GROUP, new QuietSystemCheck.Group(MATCHING_GROUP, 0,
                matchingAt == null ? Map.of() : Map.of(ORDERS, matchingAt)));
        return g;
    }

    @Test
    void theRequirementsAreTheDeploymentsOwnGroupsAndPartitions() {
        assertEquals(List.of(SETTLEMENT_GROUP, RISK_GROUP, MATCHING_GROUP),
                REQUIRED.stream().map(QuietSystemCheck.Requirement::groupId).toList());
        assertEquals(List.of(SETTLE, FUNDS), REQUIRED.get(0).partitions());
        assertEquals(List.of(ORDERS), REQUIRED.get(2).partitions());
        assertFalse(REQUIRED.get(2).checkMembers(), "the engine assigns its partition: it is never a group member");
    }

    @Test
    void stoppedAndCaughtUpIsQuiet() {
        assertEquals(List.of(), QuietSystemCheck.problems(REQUIRED, groups(0, 500, 20, 0, 500, 900L), ends(500, 20, 900)));
        // An engine that never committed is quiet only if its partition is empty.
        assertEquals(List.of(), QuietSystemCheck.problems(REQUIRED, groups(0, 500, 20, 0, 500, null), ends(500, 20, 0)));
    }

    @Test
    void aRunningConsumerIsNotQuiet() {
        final List<String> p = QuietSystemCheck.problems(REQUIRED, groups(1, 500, 20, 2, 500, 900L), ends(500, 20, 900));
        assertEquals(2, p.size(), p.toString());
        assertTrue(p.get(0).startsWith("settlement is running"), p.toString());
        assertTrue(p.get(1).startsWith("risk sync is running"), p.toString());
    }

    @Test
    void aConsumerOrAnEngineThatIsBehindIsNotQuiet() {
        final List<String> p = QuietSystemCheck.problems(REQUIRED, groups(0, 500, 19, 0, 498, null), ends(500, 20, 900));
        assertEquals(3, p.size(), p.toString());
        assertTrue(p.get(0).contains("settlement is behind on " + FUNDS + ": committed 19, log end 20 (1 records)"),
                p.toString());
        assertTrue(p.get(1).contains("risk sync is behind on " + SETTLE + ": committed 498, log end 500 (2 records)"),
                p.toString());
        assertTrue(p.get(2).contains("matching engine for BTC-USD is behind on " + ORDERS + ": committed nothing"),
                p.toString());
    }

    @Test
    void anEndOffsetThatCouldNotBeReadIsNotQuiet() {
        final List<String> p = QuietSystemCheck.problems(REQUIRED, groups(0, 0, 0, 0, 0, 0L), Map.of());
        assertEquals(4, p.size(), p.toString());
        assertTrue(p.get(0).contains("could not be read"), p.toString());
    }

    @Test
    void optionsComeFromArgumentsOrTheEnvironment() {
        final RiskStoreRebuildMain.Options d = RiskStoreRebuildMain.options(new String[0], Env.of(Map.of()));
        assertEquals(new RiskStoreRebuildMain.Options(false, false, 1_000, 0L), d);
        assertEquals(new RiskStoreRebuildMain.Options(true, true, 50, 7L), RiskStoreRebuildMain.options(
                new String[]{"--force", "--dry-run", "--batch-size", "50", "--order-id-margin", "7"}, Env.of(Map.of())));
        assertEquals(new RiskStoreRebuildMain.Options(true, false, 10, 0L), RiskStoreRebuildMain.options(new String[0],
                Env.of(Map.of("VORTEX_REBUILD_FORCE", "true", "VORTEX_REBUILD_BATCH_SIZE", "10"))));
        assertThrows(RiskStoreRebuildMain.UsageException.class,
                () -> RiskStoreRebuildMain.options(new String[]{"--batch-size"}, Env.of(Map.of())));
        assertThrows(RiskStoreRebuildMain.UsageException.class,
                () -> RiskStoreRebuildMain.options(new String[]{"--batch-size", "0"}, Env.of(Map.of())));
        assertThrows(RiskStoreRebuildMain.UsageException.class,
                () -> RiskStoreRebuildMain.options(new String[]{"--yes"}, Env.of(Map.of())));
    }

    @Test
    void aBadArgumentIsExit64WithAJsonReport() {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final int status = RiskStoreRebuildMain.run(new String[]{"--yes"}, Env.of(Map.of()),
                new PrintStream(out, true, StandardCharsets.UTF_8));
        assertEquals(64, status);
        final String json = out.toString(StandardCharsets.UTF_8);
        assertTrue(json.contains("\"exitStatus\" : 64") && json.contains("unknown argument"), json);
    }
}

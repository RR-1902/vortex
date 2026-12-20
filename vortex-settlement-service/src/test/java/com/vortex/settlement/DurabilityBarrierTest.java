package com.vortex.settlement;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The rules of {@link DurabilityBarrier}, with the database replaced by two variables. */
class DurabilityBarrierTest {
    private final DurabilityBarrier barrier = new DurabilityBarrier();
    private String serverStartTime = "2026-12-21 08:00:00+00";
    private final Set<String> rowsOnServer = new HashSet<>();
    private final List<String> synchronousCommits = new ArrayList<>();

    private void applyDeferred(final String eventId) throws SQLException {
        barrier.observe(serverStartTime);
        rowsOnServer.add(eventId);
        barrier.committed(eventId);
    }

    private void flush() throws SQLException {
        barrier.flush((eventIds, check) -> {
            long found = 0;
            for (final String id : eventIds) {
                found += rowsOnServer.contains(id) ? 1 : 0;
            }
            check.verify(serverStartTime, found);
            synchronousCommits.add(String.join(",", eventIds));
        });
    }

    /** The server crashed and recovered: a new start time, and the commits that were not on disk are gone. */
    private void crashAndRecover() {
        serverStartTime = "2026-12-21 08:05:00+00";
        rowsOnServer.clear();
    }

    @Test
    void anUndisturbedBatchFlushesOnceAndAnEmptyFlushDoesNothing() throws SQLException {
        flush();
        assertTrue(synchronousCommits.isEmpty(), "nothing pending: no round trip");
        applyDeferred("e1");
        applyDeferred("e2");
        applyDeferred("e1"); // redelivered inside the batch
        flush();
        flush();
        assertEquals(List.of("e1,e2"), synchronousCommits);
    }

    @Test
    void aRestartBetweenApplyAndFlushFailsTheFlushForGood() throws SQLException {
        applyDeferred("e1");
        crashAndRecover();
        final SQLException e = assertThrows(SQLException.class, this::flush);
        assertTrue(e.getMessage().contains("restarted"), e.getMessage());
        assertTrue(synchronousCommits.isEmpty(), "the flush transaction must not commit");
        rowsOnServer.add("e1"); // even if someone re-applied it behind the barrier's back
        assertThrows(SQLException.class, this::flush, "a failed barrier stays failed");
        assertThrows(SQLException.class, () -> applyDeferred("e2"));
    }

    @Test
    void aRestartIsNoticedByTheNextDeferredTransactionBeforeItCommits() throws SQLException {
        applyDeferred("e1");
        crashAndRecover();
        assertThrows(SQLException.class, () -> applyDeferred("e2"));
        assertTrue(rowsOnServer.isEmpty(), "e2 was not applied on the restarted server");
        assertThrows(SQLException.class, this::flush);
    }

    @Test
    void lostCommitsAreNoticedEvenWhenTheStartTimeDidNotChange() throws SQLException {
        // A backend crash makes the postmaster reset every session and replay the WAL without restarting
        // itself: same start time, but commits that were only in memory are gone.
        applyDeferred("e1");
        applyDeferred("e2");
        rowsOnServer.remove("e2");
        final SQLException e = assertThrows(SQLException.class, this::flush);
        assertTrue(e.getMessage().contains("1 of the 2 events"), e.getMessage());
        assertTrue(synchronousCommits.isEmpty());
    }

    @Test
    void aConnectionErrorInsideTheBatchFailsTheFlush() throws SQLException {
        applyDeferred("e1");
        barrier.connectionError(new SQLException("connection reset", "08006"));
        final SQLException e = assertThrows(SQLException.class, this::flush);
        assertTrue(e.getMessage().contains("connection"), e.getMessage());
        assertTrue(synchronousCommits.isEmpty());
    }

    @Test
    void aRestartBetweenTwoBatchesIsNotAnError() throws SQLException {
        applyDeferred("e1");
        flush();
        serverStartTime = "2026-12-21 09:00:00+00"; // clean restart; e1 was flushed, so it survived
        applyDeferred("e2");
        flush();
        assertEquals(List.of("e1", "e2"), synchronousCommits);
    }

    @Test
    void aFlushTransactionThatFailsLeavesTheBatchPendingSoItCanBeRetried() throws SQLException {
        applyDeferred("e1");
        assertThrows(SQLException.class, () -> barrier.flush((eventIds, check) -> {
            check.verify(serverStartTime, 1);
            throw new SQLException("disk full");
        }));
        flush();
        assertEquals(List.of("e1"), synchronousCommits);
    }
}

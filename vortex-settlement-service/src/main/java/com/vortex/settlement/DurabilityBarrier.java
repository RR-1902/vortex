package com.vortex.settlement;

import java.sql.SQLException;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Decides whether "flush succeeded" may be read as "everything applied since the last flush is on disk".
 *
 * <p>A batch is applied as many transactions that commit without waiting for the disk, then one synchronous
 * commit flushes the WAL. That last commit only covers the earlier ones if they are still in the WAL of the
 * <em>same server run</em>. If PostgreSQL crashed and recovered in the middle of the batch, the commits before
 * the crash that had not reached the disk are gone; a connection pool reconnects without a word, the rest of
 * the batch applies, the flush succeeds, and the caller would move on past events whose effects no longer
 * exist. This class holds what is needed to notice, and {@link PostgresSettlementRepository} feeds it:
 * <ol>
 *   <li><b>Server incarnation.</b> Every deferred transaction reads the server's start time in its first round
 *       trip (no extra round trip). The first one of a batch is remembered; a different value later, in another
 *       deferred transaction or in the flush transaction itself, means the server restarted inside the
 *       batch.</li>
 *   <li><b>Connection errors.</b> Any connection-level failure seen since the batch began makes the next flush
 *       fail: what such a transaction did or did not commit is unknown.</li>
 *   <li><b>The effects themselves.</b> Every applied event leaves a row in {@code processed_events}. The flush
 *       transaction counts the batch's event ids there before it commits. A crash recovery that keeps the
 *       postmaster alive (one backend killed, all others reset) does not change the start time, but it does
 *       lose the rows, and this catches it.</li>
 * </ol>
 * Once a check has failed the barrier stays failed: the batch must be applied again from the last point known
 * to be durable (for the settlement consumer: the last committed Kafka offsets, after a restart), and a new
 * repository instance starts a new barrier. All methods are thread-safe.
 */
final class DurabilityBarrier {
    private final Set<String> pendingEventIds = new LinkedHashSet<>();
    private String incarnation;
    private String broken;

    /**
     * A deferred transaction (or the flush transaction) saw the server's incarnation. Called before that
     * transaction commits, so a transaction that finds itself on a restarted server never commits.
     */
    synchronized void observe(final String serverIncarnation) throws SQLException {
        failIfBroken();
        if (serverIncarnation == null) {
            throw fail("the server did not report its start time");
        }
        if (incarnation == null) {
            incarnation = serverIncarnation;
        } else if (!incarnation.equals(serverIncarnation)) {
            throw fail("PostgreSQL restarted inside the batch (started " + incarnation + " when the batch began, "
                    + serverIncarnation + " now); commits that had not reached the disk are lost");
        }
    }

    /** A deferred transaction for {@code eventId} committed (or found the event already applied). */
    synchronized void committed(final String eventId) {
        pendingEventIds.add(eventId);
    }

    /** A connection-level error happened on this repository; nothing since the last flush can be vouched for. */
    synchronized void connectionError(final SQLException cause) {
        if (broken == null) {
            broken = "a database connection failed inside the batch (" + cause.getMessage() + ")";
        }
    }

    /** The flush transaction's view of the server, handed to {@link Check#verify} before it commits. */
    @FunctionalInterface
    interface Check {
        /**
         * @param serverIncarnation the server's incarnation as the flush transaction sees it
         * @param eventsFound       how many of the batch's event ids it found in {@code processed_events}
         */
        void verify(String serverIncarnation, long eventsFound) throws SQLException;
    }

    /** The one database round trip of a flush; the repository implements it with JDBC, tests with variables. */
    @FunctionalInterface
    interface FlushTransaction {
        /**
         * Runs one transaction that reads the server's incarnation and counts {@code eventIds} in
         * {@code processed_events}, passes both to {@code check}, writes a WAL record and commits
         * <em>synchronously</em>. Must not commit if {@code check} throws.
         */
        void run(String[] eventIds, Check check) throws SQLException;
    }

    /**
     * Makes everything committed since the last flush durable, or throws. A no-op if nothing is pending.
     * If the flush transaction itself fails (I/O), the batch stays pending and the flush can be tried again; if
     * a check fails, the barrier stays failed.
     */
    void flush(final FlushTransaction transaction) throws SQLException {
        final String[] eventIds;
        synchronized (this) {
            failIfBroken();
            if (pendingEventIds.isEmpty()) {
                return;
            }
            eventIds = pendingEventIds.toArray(String[]::new);
        }
        transaction.run(eventIds, (serverIncarnation, eventsFound) -> verify(serverIncarnation, eventIds, eventsFound));
        synchronized (this) {
            for (final String id : eventIds) {
                pendingEventIds.remove(id);
            }
            if (pendingEventIds.isEmpty() && broken == null) {
                incarnation = null; // the next batch may begin on a restarted server; this one is on disk
            }
        }
    }

    private synchronized void verify(final String serverIncarnation, final String[] expected, final long found)
            throws SQLException {
        observe(serverIncarnation);
        if (found != expected.length) {
            throw fail((expected.length - found) + " of the " + expected.length + " events applied since the last "
                    + "flush are no longer recorded in the database; their commits were lost");
        }
    }

    private void failIfBroken() throws SQLException {
        if (broken != null) {
            throw new SQLException("durability of the batch cannot be guaranteed: " + broken
                    + ". Apply it again from the last durable point with a new repository.");
        }
    }

    private SQLException fail(final String reason) {
        broken = reason;
        return new SQLException("durability of the batch cannot be guaranteed: " + reason);
    }
}

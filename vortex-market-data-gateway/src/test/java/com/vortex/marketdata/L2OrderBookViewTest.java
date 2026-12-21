package com.vortex.marketdata;

import com.vortex.contracts.BookDiffMessage;
import com.vortex.marketdata.L2OrderBookView.Level;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** A snapshot shows whole commands only: see the class comment of {@link L2OrderBookView}. */
class L2OrderBookViewTest {
    private static BookDiffMessage diff(final String side, final long price, final long qty, final long seq) {
        return new BookDiffMessage(1, side, price, qty, qty > 0L ? 1 : 0, 0L, seq);
    }

    /**
     * Command 10 is a buy that takes the whole 103 ask and rests its remainder as a 103 bid: two diffs with
     * sequence 10. Between them the snapshot must not claim sequence 10, and must not show the ask gone while
     * the bid is not there yet.
     */
    @Test
    void aSnapshotTakenBetweenTwoDiffsOfOneCommandShowsTheBookBeforeThatCommand() {
        final L2OrderBookView view = new L2OrderBookView(1);
        view.apply(diff("SELL", 103L, 4L, 8L));
        view.apply(diff("BUY", 100L, 7L, 9L));
        view.apply(diff("SELL", 103L, 0L, 10L)); // first half of command 10

        final var between = view.snapshot(10);
        assertEquals(9L, between.lastSequence(), "the snapshot must not claim command 10: it has half of it");
        assertEquals(List.of(new Level(103L, 4L, 1)), between.asks(), "the ask command 10 removes is still there");
        assertEquals(List.of(new Level(100L, 7L, 1)), between.bids());

        view.apply(diff("BUY", 103L, 2L, 10L)); // second half
        final var stillPending = view.snapshot(10);
        assertEquals(9L, stillPending.lastSequence(), "command 10 is still arriving: only 9 is complete");
        assertEquals(List.of(new Level(103L, 4L, 1)), stillPending.asks(), "the ask of command 10 is not half-applied");
        assertEquals(List.of(new Level(100L, 7L, 1)), stillPending.bids());
        assertEquals(2, view.pendingDiffCount());

        // A diff of the next command proves 10 complete: both of its changes appear together, stamped 10.
        view.apply(diff("BUY", 99L, 1L, 11L));
        final var after = view.snapshot(10);
        assertEquals(10L, after.lastSequence());
        assertEquals(List.of(), after.asks());
        assertEquals(List.of(new Level(103L, 2L, 1), new Level(100L, 7L, 1)), after.bids());
    }

    @Test
    void settleMakesTheLastCommandVisibleWhenNothingFollowsIt() {
        final L2OrderBookView view = new L2OrderBookView(1);
        assertEquals(-1L, view.snapshot(5).lastSequence());
        view.apply(diff("BUY", 100L, 5L, 3L));
        assertEquals(-1L, view.snapshot(5).lastSequence());
        assertEquals(0, view.bidLevelCount());

        view.settle();
        assertEquals(3L, view.snapshot(5).lastSequence());
        assertEquals(List.of(new Level(100L, 5L, 1)), view.snapshot(5).bids());
        assertEquals(0, view.pendingDiffCount());
        view.settle(); // nothing pending: nothing changes
        assertEquals(3L, view.snapshot(5).lastSequence());
    }

    /** After an engine restart diffs since its snapshot are published again, with sequences that go back. */
    @Test
    void aReplayWithAnOlderSequenceAlsoCompletesTheCommandBeforeIt() {
        final L2OrderBookView view = new L2OrderBookView(1);
        view.apply(diff("BUY", 100L, 5L, 20L));
        view.apply(diff("BUY", 100L, 5L, 18L)); // replayed
        assertEquals(20L, view.snapshot(5).lastSequence());
        view.apply(diff("BUY", 100L, 6L, 19L));
        view.settle();
        assertEquals(19L, view.snapshot(5).lastSequence());
        assertEquals(List.of(new Level(100L, 6L, 1)), view.snapshot(5).bids());
    }

    @Test
    void twoDiffsForTheSameLevelInOneCommandApplyInOrder() {
        final L2OrderBookView view = new L2OrderBookView(1);
        view.apply(diff("SELL", 105L, 9L, 1L));
        view.apply(diff("SELL", 105L, 4L, 2L));
        view.apply(diff("SELL", 105L, 0L, 2L));
        view.settle();
        assertEquals(List.of(), view.snapshot(5).asks());
        assertEquals(2L, view.snapshot(5).lastSequence());
    }

    /** L3 (third review): only commands known to be complete are folded in; one still arriving stays invisible. */
    @Test
    void settleThroughFoldsInOnlyCommandsKnownToBeComplete() {
        final L2OrderBookView view = new L2OrderBookView(1);
        view.apply(diff("SELL", 101L, 5L, 7L));
        view.apply(diff("BUY", 99L, 3L, 8L)); // command 7 is complete (another command began); 8 is still arriving
        view.settleThrough(7L); // the engine has finished command 7 only
        assertEquals(7L, view.snapshot(10).lastSequence(), "command 8 may be half applied: not shown");
        assertEquals(1, view.pendingDiffCount());
        view.settleThrough(8L);
        assertEquals(8L, view.snapshot(10).lastSequence());
        assertEquals(0, view.pendingDiffCount());
    }
}

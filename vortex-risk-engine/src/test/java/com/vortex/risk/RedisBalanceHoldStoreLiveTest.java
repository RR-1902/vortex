package com.vortex.risk;

import com.vortex.risk.BalanceHoldStore.ReserveStatus;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Runs the real Lua scripts against Redis from docker-compose. Skipped unless {@code VORTEX_LIVE=1}.
 */
class RedisBalanceHoldStoreLiveTest {
    private static RedisBalanceHoldStore store;
    private static final String REDIS_URL =
            System.getenv().getOrDefault("VORTEX_REDIS_URL", "redis://127.0.0.1:6379");
    /** Fresh accounts and order ids per run: far above anything the gateway's order sequence hands out. */
    private static final long RUN = 4_000_000_000_000_000L + System.currentTimeMillis() % 100_000_000_000L * 10_000L;
    /**
     * Symbol ids for the trades these tests apply: fresh per run, and below 2^23 so that
     * {@code (symbolId << 40) | n} is a positive trade id, as the engine's are.
     */
    private static final int SYMBOL = 2_000_000 + (int) (System.currentTimeMillis() % 2_000_000L);
    private static TestFunds funds;
    private static final List<String> creditEvents = new ArrayList<>();

    @BeforeAll
    static void connect() {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        store = new RedisBalanceHoldStore(REDIS_URL);
        funds = new TestFunds(store, SYMBOL, RUN + 9_999L);
    }

    @AfterAll
    static void close() {
        if (store != null) {
            store.close();
            // The deposit markers and trade high-water marks this run created are permanent by design: remove
            // exactly those (and nothing else) so repeated test runs do not grow the shared Redis for ever.
            creditEvents.addAll(funds.creditEvents());
            final io.lettuce.core.RedisClient client = io.lettuce.core.RedisClient.create(REDIS_URL);
            try (var connection = client.connect()) {
                for (final String event : creditEvents) {
                    connection.sync().del("credited:" + event);
                }
                for (final String key : List.of(RedisBalanceHoldStore.LAST_TRADE_KEY,
                        RedisBalanceHoldStore.LAST_TRADE_HASH_KEY)) {
                    connection.sync().hdel(key, String.valueOf(SYMBOL),
                            String.valueOf(SYMBOL + 1), String.valueOf(SYMBOL + 2), String.valueOf(SYMBOL + 3),
                            String.valueOf(SYMBOL + 4), String.valueOf(SYMBOL + 5), String.valueOf(SYMBOL + 6),
                            String.valueOf(SYMBOL + 7));
                }
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void holdIsReservedConsumedByTradeAndRemainderReleased() {
        final long acct = RUN + 1, order = RUN + 1;
        funds.fund(acct, "USD", 1_000L);

        assertEquals(ReserveStatus.RESERVED, store.reserve(order, acct, "USD", 1_000L).status());
        assertEquals(ReserveStatus.DUPLICATE_IDEMPOTENT, store.reserve(order, acct, "USD", 1_000L).status());
        assertEquals(new BalanceHoldStore.Balance(0L, 1_000L), store.getBalance(acct, "USD"));

        funds.spend(order, acct, "USD", 400L); // a trade spent 400
        assertEquals(new BalanceHoldStore.Balance(0L, 600L), store.getBalance(acct, "USD"));

        assertEquals(600L, store.release(order, 0L).releasedAmount());    // cancel: rest comes back
        assertEquals(new BalanceHoldStore.Balance(600L, 0L), store.getBalance(acct, "USD"));
        assertEquals(0L, store.release(order, 0L).releasedAmount(), "second release must be a no-op");
    }

    @Test
    void reusingAnIdWithADifferentAmountAccountOrAssetIsAConflict() {
        ReserveSemanticsChecks.reusingAnIdWithADifferentAmountAccountOrAssetIsAConflict(store, funds, RUN + 1_000L);
    }

    @Test
    void aPartlySpentHoldIsStillRecognisedByItsOriginalAmount() {
        ReserveSemanticsChecks.aPartlySpentHoldIsStillRecognisedByItsOriginalAmount(store, funds, RUN + 2_000L);
    }

    @Test
    void aFinishedOrdersIdIsNeverReservedAgain() {
        ReserveSemanticsChecks.aFinishedOrdersIdIsNeverReservedAgain(store, funds, RUN + 3_000L);
    }

    @Test
    void anInsufficientFundsDecisionIsStickyForThatId() {
        ReserveSemanticsChecks.anInsufficientFundsDecisionIsStickyForThatId(store, funds, RUN + 4_000L);
    }

    @Test
    void creditAvailableOnceCreditsOncePerEventId() {
        creditEvents.addAll(ReserveSemanticsChecks.creditAvailableOnceCreditsOncePerEventId(store, RUN + 5_000L));
    }

    @Test
    void aTradeIsAppliedOncePerSymbolInTradeIdOrder() {
        ReserveSemanticsChecks.aTradeIsAppliedOncePerSymbolInTradeIdOrder(store, funds, RUN + 8_000L,
                SYMBOL + 1, SYMBOL + 2);
    }

    @Test
    void aTradeAheadOfTheNextIdIsAGapAndIsNotApplied() {
        ReserveSemanticsChecks.aTradeAheadOfTheNextIdIsAGapAndIsNotApplied(store, funds, RUN + 9_100L,
                SYMBOL + 3, SYMBOL + 4);
    }

    @Test
    void aTradeCreditBeyondTheAccountLimitIsRefusedBeforeAnythingIsWritten() {
        ReserveSemanticsChecks.aTradeCreditBeyondTheAccountLimitIsRefusedBeforeAnythingIsWritten(store, funds,
                RUN + 9_200L, SYMBOL + 5);
    }

    @Test
    void aDifferentTradeUnderTheMarksIdIsAMismatchNotARedelivery() {
        ReserveSemanticsChecks.aDifferentTradeUnderTheMarksIdIsAMismatchNotARedelivery(store, funds, RUN + 9_400L,
                SYMBOL + 6);
    }

    /**
     * H2 (third review): a hold that claims more than its account has locked (Redis written outside the scripts,
     * or partly restored) must stop a trade, as it stops a release, instead of taking {@code locked} below zero.
     */
    @Test
    void aTradeSpendingAHoldItsAccountDoesNotCoverIsRefusedAndWritesNothing() {
        final long buyer = RUN + 9_501L, seller = RUN + 9_502L, buyOrder = RUN + 9_501L, sellOrder = RUN + 9_502L;
        funds.fund(buyer, "USD", 1_000L);
        funds.fund(seller, "BTC", 10L);
        assertEquals(ReserveStatus.RESERVED, store.reserve(buyOrder, buyer, "USD", 1_000L).status());
        assertEquals(ReserveStatus.RESERVED, store.reserve(sellOrder, seller, "BTC", 10L).status());
        final io.lettuce.core.RedisClient client = io.lettuce.core.RedisClient.create(REDIS_URL);
        try (var connection = client.connect()) {
            connection.sync().hincrby("bal:" + buyer + ":USD", "locked", -600L); // the hold says 1,000, locked 400
        } finally {
            client.shutdown();
        }
        final long t1 = ((long) (SYMBOL + 7) << 40) | 1L;
        assertEquals(BalanceHoldStore.TradeStatus.INCONSISTENT, store.applyTrade(SYMBOL + 7, t1, buyOrder, sellOrder,
                buyer, seller, "USD", "BTC", 500L, 5L).status());
        assertEquals(new BalanceHoldStore.Balance(0L, 400L), store.getBalance(buyer, "USD"), "locked not taken below 0");
        assertEquals(new BalanceHoldStore.Balance(0L, 0L), store.getBalance(seller, "USD"), "nobody credited");
        assertEquals(new BalanceHoldStore.Balance(0L, 10L), store.getBalance(seller, "BTC"));
        // A trade the hold's account does cover still goes through.
        assertTrue(store.applyTrade(SYMBOL + 7, t1, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 400L, 4L).applied());
        assertEquals(new BalanceHoldStore.Balance(0L, 0L), store.getBalance(buyer, "USD"));
    }

    @Test
    void aDepositBeyondTheAccountLimitIsRefusedAndStaysDeliverable() {
        creditEvents.addAll(ReserveSemanticsChecks.aDepositBeyondTheAccountLimitIsRefusedAndStaysDeliverable(
                store, funds, RUN + 9_300L));
    }

    @Test
    void equalityOfAmountsIsExactAboveTwoToThe53() {
        // 2^53 + 1 and 2^53 are the same double. Compared as numbers the second reserve would look like a
        // harmless duplicate; compared as strings it is the conflict it really is.
        final long acct = RUN + 6_001L, order = RUN + 6_001L;
        final long amount = (1L << 53) + 1L;
        funds.fund(acct, "USD", amount);
        assertEquals(ReserveStatus.RESERVED, store.reserve(order, acct, "USD", amount).status());
        assertEquals(ReserveStatus.ORDER_ID_CONFLICT, store.reserve(order, acct, "USD", amount - 1L).status());
        assertEquals(ReserveStatus.DUPLICATE_IDEMPOTENT, store.reserve(order, acct, "USD", amount).status());
        // Stored money is exact at this size, and so is every amount a script returns (they are strings).
        assertEquals(new BalanceHoldStore.Balance(0L, amount), store.getBalance(acct, "USD"));
        final var released = store.release(order, 0L);
        assertTrue(released.released());
        assertEquals(amount, released.releasedAmount());
        assertEquals(amount, released.available());
        assertEquals(new BalanceHoldStore.Balance(amount, 0L), store.getBalance(acct, "USD"));
    }

    @Test
    void theOrderIdTombstoneLastsExactlyItsTtl() throws Exception {
        // The protection against re-reserving a finished id lasts as long as the tombstone. This pins both
        // sides of that boundary, which is why the gateway's intent TTL must stay below the tombstone TTL.
        final long acct = RUN + 7_001L, order = RUN + 7_001L;
        try (RedisBalanceHoldStore shortLived = new RedisBalanceHoldStore(REDIS_URL, java.time.Duration.ofSeconds(2))) {
            funds.fund(acct, "USD", 100L);
            assertEquals(ReserveStatus.RESERVED, shortLived.reserve(order, acct, "USD", 100L).status());
            assertEquals(100L, shortLived.release(order, 0L).releasedAmount());
            assertEquals(ReserveStatus.ALREADY_PROCESSED, shortLived.reserve(order, acct, "USD", 100L).status());
            Thread.sleep(3_000L);
            assertEquals(ReserveStatus.RESERVED, shortLived.reserve(order, acct, "USD", 100L).status(),
                    "after the tombstone expires the id is unknown again");
            shortLived.release(order, 0L);
        }
    }

    @Test
    void largeAmountsStayExactToTheLastUnit() {
        // 1 BTC at $50,000.00 in cents x satoshis is ~5e14 units: past where Lua's tostring() switches to
        // scientific notation and drops digits.
        final long acct = RUN + 3, order = RUN + 3;
        final long deposit = 987_654_321_987_654L;
        final long hold = 123_456_789_012_345L;
        funds.fund(acct, "USD", deposit);
        assertEquals(ReserveStatus.RESERVED, store.reserve(order, acct, "USD", hold).status());
        assertEquals(new BalanceHoldStore.Balance(deposit - hold, hold), store.getBalance(acct, "USD"));
        funds.spend(order, acct, "USD", 1L);
        assertEquals(hold - 1L, store.release(order, 0L).releasedAmount());
        assertEquals(new BalanceHoldStore.Balance(deposit - 1L, 0L), store.getBalance(acct, "USD"));
    }

    @Test
    void concurrentReservesNeverSpendMoreThanTheAccountHas() throws Exception {
        final long acct = RUN + 2;
        final int threads = 32, attemptsPerThread = 500, holdAmount = 7;
        final long deposit = 10_000L; // enough for 1,428 holds of 7; 16,000 attempts race for them
        funds.fund(acct, "USD", deposit);

        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        final List<Future<Integer>> results = new ArrayList<>();
        final long start = System.nanoTime();
        try {
            for (int t = 0; t < threads; t++) {
                final int thread = t;
                results.add(pool.submit(() -> {
                    int won = 0;
                    for (int i = 0; i < attemptsPerThread; i++) {
                        final long order = RUN * 100L + (long) thread * attemptsPerThread + i;
                        if (store.reserve(order, acct, "USD", holdAmount).status() == ReserveStatus.RESERVED) {
                            won++;
                        }
                    }
                    return won;
                }));
            }
            int reserved = 0;
            for (final Future<Integer> f : results) {
                reserved += f.get();
            }
            final double secs = (System.nanoTime() - start) / 1e9;
            final int total = threads * attemptsPerThread;
            System.out.printf("[LIVE redis] %d concurrent reserve calls, %d threads: %.2fs, %.0f ops/s, "
                    + "%d reserved, %d rejected%n", total, threads, secs, total / secs, reserved, total - reserved);

            final var bal = store.getBalance(acct, "USD");
            assertEquals(deposit / holdAmount, reserved, "exactly floor(funds / hold) reservations may win");
            assertEquals(reserved * (long) holdAmount, bal.locked());
            assertEquals(deposit, bal.available() + bal.locked(), "no money created or destroyed");
            assertTrue(bal.available() >= 0 && bal.available() < holdAmount);
        } finally {
            pool.shutdownNow();
        }
    }
}

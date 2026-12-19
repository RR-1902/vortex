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
    private static final long RUN = System.currentTimeMillis() % 1_000_000L * 1_000L;

    @BeforeAll
    static void connect() {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        store = new RedisBalanceHoldStore("redis://127.0.0.1:6379");
    }

    @AfterAll
    static void close() {
        if (store != null) {
            store.close();
        }
    }

    @Test
    void holdIsReservedConsumedByTradeAndRemainderReleased() {
        final long acct = RUN + 1, order = RUN + 1;
        store.creditAvailable(acct, "USD", 1_000L);

        assertEquals(ReserveStatus.RESERVED, store.reserve(order, acct, "USD", 1_000L).status());
        assertEquals(ReserveStatus.DUPLICATE_IDEMPOTENT, store.reserve(order, acct, "USD", 1_000L).status());
        assertEquals(new BalanceHoldStore.Balance(0L, 1_000L), store.getBalance(acct, "USD"));

        assertEquals(400L, store.consume(order, 400L).consumedAmount()); // a trade spent 400
        assertEquals(new BalanceHoldStore.Balance(0L, 600L), store.getBalance(acct, "USD"));

        assertEquals(600L, store.release(order, 0L).releasedAmount());    // cancel: rest comes back
        assertEquals(new BalanceHoldStore.Balance(600L, 0L), store.getBalance(acct, "USD"));
        assertEquals(0L, store.release(order, 0L).releasedAmount(), "second release must be a no-op");
    }

    @Test
    void largeAmountsStayExactToTheLastUnit() {
        // 1 BTC at $50,000.00 in cents x satoshis is ~5e14 units: past where Lua's tostring() switches to
        // scientific notation and drops digits.
        final long acct = RUN + 3, order = RUN + 3;
        final long funds = 987_654_321_987_654L;
        final long hold = 123_456_789_012_345L;
        store.creditAvailable(acct, "USD", funds);
        assertEquals(ReserveStatus.RESERVED, store.reserve(order, acct, "USD", hold).status());
        assertEquals(new BalanceHoldStore.Balance(funds - hold, hold), store.getBalance(acct, "USD"));
        assertEquals(1L, store.consume(order, 1L).consumedAmount());
        assertEquals(hold - 1L, store.release(order, 0L).releasedAmount());
        assertEquals(new BalanceHoldStore.Balance(funds - 1L, 0L), store.getBalance(acct, "USD"));
    }

    @Test
    void concurrentReservesNeverSpendMoreThanTheAccountHas() throws Exception {
        final long acct = RUN + 2;
        final int threads = 32, attemptsPerThread = 500, holdAmount = 7;
        final long funds = 10_000L; // enough for 1,428 holds of 7; 16,000 attempts race for them
        store.creditAvailable(acct, "USD", funds);

        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        final List<Future<Integer>> results = new ArrayList<>();
        final long start = System.nanoTime();
        try {
            for (int t = 0; t < threads; t++) {
                final int thread = t;
                results.add(pool.submit(() -> {
                    int won = 0;
                    for (int i = 0; i < attemptsPerThread; i++) {
                        final long order = RUN + 1_000_000L + (long) thread * attemptsPerThread + i;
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
            assertEquals(funds / holdAmount, reserved, "exactly floor(funds / hold) reservations may win");
            assertEquals(reserved * (long) holdAmount, bal.locked());
            assertEquals(funds, bal.available() + bal.locked(), "no money created or destroyed");
            assertTrue(bal.available() >= 0 && bal.available() < holdAmount);
        } finally {
            pool.shutdownNow();
        }
    }
}

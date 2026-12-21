package com.vortex.app.service;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;

/**
 * Start-up and shut-down plumbing shared by the service mains.
 *
 * <p><b>Connecting.</b> Services start in any order, usually before their dependencies accept connections, so
 * every first connection goes through {@link #connect}: it retries with exponential backoff and gives up after
 * a time budget (two minutes by default). Giving up ends the process with a non-zero status; the supervisor
 * then starts it again, so a dependency that is down for longer is still survived, just more noisily.
 *
 * <p><b>Stopping.</b> {@link #onShutdown} runs the service's stop action when the JVM is asked to stop
 * (SIGTERM) and then waits for the main thread to finish flushing and closing. A main that decides to exit
 * by itself (its loop failed) calls {@link #exit}, which never returns.
 */
public final class Startup {
    public static final Duration DEFAULT_CONNECT_BUDGET = Duration.ofMinutes(2);
    private static final Logger LOG = System.getLogger(Startup.class.getName());
    private static final long FIRST_DELAY_MILLIS = 500L;
    private static final long MAX_DELAY_MILLIS = 10_000L;

    /** Seconds a resolved host name is cached by the JVM (a service's peers may come back at another address). */
    static final String DNS_CACHE_SECONDS = "5";

    static {
        // Must be set before the first lookup to take effect; the image also passes -Dsun.net.inetaddr.ttl, which
        // the JVM reads at the same point, in case anything resolved a name before this class was loaded.
        java.security.Security.setProperty("networkaddress.cache.ttl", DNS_CACHE_SECONDS);
        java.security.Security.setProperty("networkaddress.cache.negative.ttl", "1");
    }

    private final CountDownLatch mainFinished = new CountDownLatch(1);
    private volatile boolean stopping;

    /** Thrown when a dependency could not be reached within the budget; the cause is the last failure. */
    public static final class DependencyUnavailableException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public DependencyUnavailableException(final String message, final Throwable cause) {
            super(message, cause);
        }
    }

    public static <T> T connect(final String what, final Callable<T> attempt) {
        return connect(what, DEFAULT_CONNECT_BUDGET, attempt, Startup::sleep);
    }

    /**
     * Runs {@code attempt} until it returns, waiting 0.5 s, 1 s, 2 s ... (capped at 10 s) between failures.
     *
     * @param sleeper receives each wait in milliseconds (a test passes a fake clock)
     * @throws DependencyUnavailableException once the next wait would pass {@code budget}
     */
    static <T> T connect(final String what, final Duration budget, final Callable<T> attempt,
                         final LongConsumer sleeper) {
        long waited = 0L;
        long delay = FIRST_DELAY_MILLIS;
        int attempts = 0;
        while (true) {
            attempts++;
            try {
                final T value = attempt.call();
                if (attempts > 1) {
                    LOG.log(Level.INFO, "{0}: connected after {1} attempts", what, attempts);
                }
                return value;
            } catch (final Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                    throw new DependencyUnavailableException(what + ": interrupted while connecting", e);
                }
                if (waited + delay > budget.toMillis()) {
                    throw new DependencyUnavailableException(what + ": still failing after " + attempts
                            + " attempts over " + (waited / 1000L) + " s; giving up. Last error: " + e, e);
                }
                LOG.log(Level.WARNING, "{0}: attempt {1} failed ({2}); retrying in {3} ms",
                        what, attempts, rootMessage(e), delay);
                sleeper.accept(delay);
                waited += delay;
                delay = Math.min(MAX_DELAY_MILLIS, delay * 2L);
            }
        }
    }

    private static String rootMessage(final Throwable t) {
        Throwable root = t;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root == t ? String.valueOf(t) : t + " <- " + root;
    }

    private static void sleep(final long millis) {
        try {
            Thread.sleep(millis);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting to reconnect", e);
        }
    }

    /**
     * Registers {@code stop} to run on SIGTERM / SIGINT. After it, the hook waits up to {@code grace} for the
     * main thread to call {@link #finished()} (or {@link #exit}), so buffers are flushed and offsets committed
     * before the JVM goes away.
     */
    public void onShutdown(final String service, final Duration grace, final Runnable stop) {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            stopping = true;
            if (mainFinished.getCount() == 0L) {
                return; // the main thread is exiting by itself and has already cleaned up
            }
            LOG.log(Level.INFO, "{0}: stop requested; finishing in-flight work", service);
            try {
                stop.run();
            } catch (final RuntimeException e) {
                LOG.log(Level.WARNING, service + ": stop action failed", e);
            }
            try {
                if (!mainFinished.await(grace.toMillis(), TimeUnit.MILLISECONDS)) {
                    LOG.log(Level.WARNING, "{0}: did not finish within {1} s; exiting anyway", service,
                            grace.toSeconds());
                }
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, service + "-shutdown"));
    }

    /** True once a stop was requested from outside: a loop that returns now ended on purpose. */
    public boolean stopping() {
        return stopping;
    }

    /** The main thread calls this after it has closed everything. */
    public void finished() {
        mainFinished.countDown();
    }

    /**
     * Ends the process with {@code status} after the caller has cleaned up. Safe to call while a shutdown is
     * already in progress (it then just returns, because {@code System.exit} would block inside a hook).
     */
    public void exit(final int status) {
        mainFinished.countDown();
        if (!stopping) {
            System.exit(status);
        }
    }

    /**
     * Last resort for fail-stop: if the process is still alive {@code after} from now (a close() that hangs on
     * a dead broker, a stuck non-daemon thread), halt it with {@code status} so the supervisor can restart it.
     */
    public static void haltIfStillAlive(final Duration after, final int status) {
        final Thread t = new Thread(() -> {
            try {
                Thread.sleep(after.toMillis());
            } catch (final InterruptedException e) {
                return;
            }
            Runtime.getRuntime().halt(status);
        }, "vortex-exit-watchdog");
        t.setDaemon(true);
        t.start();
    }
}

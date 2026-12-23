package com.vortex.app.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.vortex.contracts.config.Env;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Chaos finding F1: the load generator forgot orders when the gateway failed under it, and ended a run without
 * its JSON when the gateway was down at the end. These tests drive it against a fake gateway that can lose
 * answers: before or after executing a request, or answer 503 after executing it, as the real one can.
 */
class LoadGeneratorMainTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private FakeGateway gateway;

    @AfterEach
    void stop() {
        if (gateway != null) {
            gateway.close();
        }
    }

    /** What the fake does with one request. */
    enum Fault {
        NONE,
        /** Close the connection without doing anything: the request never arrived. */
        DROP_BEFORE,
        /** Execute the request, then close the connection: the client never learns that it happened. */
        DROP_AFTER,
        /** Execute the request, then answer 503 (the gateway's "outcome unknown, retry with the same key"). */
        EXECUTE_THEN_503
    }

    /**
     * An in-memory gateway with the real one's idempotency: a key always means the request it was first used
     * for (a different body under it is 422), and a repeat returns the first answer.
     */
    static final class FakeGateway implements AutoCloseable {
        record Order(long id, long account, String side, long price, long qty) {
        }

        final HttpServer server;
        final Map<Long, Order> open = new ConcurrentHashMap<>();
        final Map<String, String> bodyOfKey = new ConcurrentHashMap<>();
        final Map<String, Long> orderOfKey = new ConcurrentHashMap<>();
        final Map<String, AtomicInteger> attemptsOfKey = new ConcurrentHashMap<>();
        final List<Long> accounts = java.util.Collections.synchronizedList(new ArrayList<>());
        final AtomicLong nextOrder = new AtomicLong(100);
        final AtomicLong nextAccount = new AtomicLong(1_000);
        final AtomicInteger mismatchedRetries = new AtomicInteger();
        final AtomicInteger faultsInjected = new AtomicInteger();
        /** Decides per request; the argument is "POST /v1/orders", "DELETE /v1/orders", "GET /v1/balances", ... */
        volatile java.util.function.Function<String, Fault> faults = route -> Fault.NONE;
        /** Until this {@code System.nanoTime()}, settlement's /metrics cannot be read. */
        volatile long settlementMetricsDownUntil = Long.MIN_VALUE;
        static final long USD = 100_000_000L;
        static final long BTC = 1_000L;

        FakeGateway() throws IOException {
            server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.setExecutor(Executors.newFixedThreadPool(16));
            server.createContext("/", this::handle);
            server.start();
        }

        String url() {
            return "http://127.0.0.1:" + server.getAddress().getPort();
        }

        private void handle(final HttpExchange ex) throws IOException {
            final String path = ex.getRequestURI().getPath();
            final String method = ex.getRequestMethod();
            final String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            final String route = method + " " + (path.startsWith("/v1/orders/") ? "/v1/orders" : path);
            if (path.equals("/settlement/metrics") && System.nanoTime() < settlementMetricsDownUntil) {
                ex.close(); // a settlement that is restarting: its metrics cannot be read
                return;
            }
            if (path.startsWith("/metrics") || path.equals("/settlement/metrics")) {
                reply(ex, 200, "vortex_matching_input_lag 0\nvortex_settlement_consumer_lag 0\n"
                        + "vortex_risk_sync_consumer_lag 0\n");
                return;
            }
            if (path.equals("/settlement/reconciliation")) {
                reply(ex, 200, "{\"passes\":3,\"riskLedgerMismatch\":[],\"ledgerDrift\":[]}");
                return;
            }
            if (route.equals("POST /v1/orders")) { // every attempt that reached the gateway, answered or not
                attemptsOfKey.computeIfAbsent(ex.getRequestHeaders().getFirst("Idempotency-Key"),
                        k -> new AtomicInteger()).incrementAndGet();
            }
            final Fault fault = faults.apply(route);
            if (fault != Fault.NONE) {
                faultsInjected.incrementAndGet();
            }
            if (fault == Fault.DROP_BEFORE) {
                ex.close();
                return;
            }
            final int status;
            final String answer;
            switch (route) {
                case "GET /v1/symbols" -> {
                    status = 200;
                    answer = "[{\"symbol\":\"BTC-USD\",\"baseAsset\":\"BTC\",\"quoteAsset\":\"USD\"}]";
                }
                case "POST /v1/demo/session" -> {
                    final long id = nextAccount.incrementAndGet();
                    accounts.add(id);
                    status = 200;
                    answer = "{\"accountId\":" + id + ",\"token\":\"tok-" + id + "\",\"balances\":[{\"asset\":\"USD\","
                            + "\"available\":" + USD + "},{\"asset\":\"BTC\",\"available\":" + BTC + "}]}";
                }
                case "POST /v1/orders" -> {
                    final String key = ex.getRequestHeaders().getFirst("Idempotency-Key");
                    final String first = bodyOfKey.putIfAbsent(key, body);
                    if (first != null && !first.equals(body)) {
                        mismatchedRetries.incrementAndGet();
                        status = 422;
                        answer = "{\"error\":\"IDEMPOTENCY_KEY_REUSED\"}";
                    } else {
                        final long id = orderOfKey.computeIfAbsent(key, k -> {
                            final long o = nextOrder.incrementAndGet();
                            open.put(o, new Order(o, account(ex), field(body, "side"), num(body, "price"),
                                    num(body, "quantity")));
                            return o;
                        });
                        status = 202;
                        answer = "{\"orderId\":" + id + ",\"status\":\"ACCEPTED\"}";
                    }
                }
                case "DELETE /v1/orders" -> {
                    final long id = Long.parseLong(path.substring("/v1/orders/".length()));
                    final Order o = open.get(id);
                    if (o != null && o.account() == account(ex)) {
                        open.remove(id);
                    }
                    status = 202;
                    answer = "{\"orderId\":" + id + ",\"status\":\"ACCEPTED\"}";
                }
                case "GET /v1/balances" -> {
                    final long acct = account(ex);
                    long usdLocked = 0;
                    long btcLocked = 0;
                    for (final Order o : open.values()) {
                        if (o.account() == acct) {
                            if ("BUY".equals(o.side())) {
                                usdLocked += o.price() * o.qty();
                            } else {
                                btcLocked += o.qty();
                            }
                        }
                    }
                    status = 200;
                    answer = "[{\"asset\":\"USD\",\"available\":" + (USD - usdLocked) + ",\"locked\":" + usdLocked
                            + "},{\"asset\":\"BTC\",\"available\":" + (BTC - btcLocked) + ",\"locked\":" + btcLocked + "}]";
                }
                default -> {
                    status = 404;
                    answer = "{\"error\":\"NOT_FOUND\"}";
                }
            }
            if (fault == Fault.DROP_AFTER) {
                ex.close();
                return;
            }
            if (fault == Fault.EXECUTE_THEN_503) {
                reply(ex, 503, "{\"error\":\"ORDER_LOG_UNAVAILABLE\"}");
                return;
            }
            reply(ex, status, answer);
        }

        private static long account(final HttpExchange ex) {
            final String auth = ex.getRequestHeaders().getFirst("Authorization");
            return auth == null ? -1 : Long.parseLong(auth.substring("Bearer tok-".length()));
        }

        private static String field(final String json, final String name) {
            final Matcher m = Pattern.compile("\"" + name + "\":\"([^\"]*)\"").matcher(json);
            return m.find() ? m.group(1) : null;
        }

        private static long num(final String json, final String name) {
            final Matcher m = Pattern.compile("\"" + name + "\":(\\d+)").matcher(json);
            return m.find() ? Long.parseLong(m.group(1)) : 0L;
        }

        private static void reply(final HttpExchange ex, final int status, final String body) throws IOException {
            final byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(status, bytes.length);
            ex.getResponseBody().write(bytes);
            ex.close();
        }

        @Override
        public void close() {
            server.stop(0);
            ((java.util.concurrent.ExecutorService) server.getExecutor()).shutdownNow();
        }
    }

    private LoadGeneratorMain generator(final Map<String, String> overrides) {
        final Map<String, String> env = new HashMap<>(Map.of(
                "VORTEX_LOAD_GATEWAY_URL", gateway.url(),
                "VORTEX_LOAD_MATCHING_METRICS_URL", gateway.url() + "/metrics/matching",
                "VORTEX_LOAD_SETTLEMENT_URL", gateway.url() + "/settlement",
                "VORTEX_LOAD_RISK_SYNC_METRICS_URL", gateway.url() + "/metrics/risk",
                "VORTEX_LOAD_ACCOUNTS", "3",
                "VORTEX_LOAD_CONNECTIONS", "3",
                "VORTEX_LOAD_RATE", "150",
                "VORTEX_LOAD_WARMUP_SECONDS", "0",
                "VORTEX_LOAD_DURATION_SECONDS", "2",
                "VORTEX_LOAD_DRAIN_TIMEOUT_SECONDS", "8"));
        env.put("VORTEX_LOAD_MAX_OPEN_ORDERS", "6");
        env.putAll(overrides);
        return new LoadGeneratorMain(LoadGeneratorMain.Config.from(Env.of(env)));
    }

    @Test
    void anOrderWhoseAnswerWasLostIsSentAgainWithTheSameKeyAndBodyUntilItsOutcomeIsKnown() throws Exception {
        gateway = new FakeGateway();
        final LoadGeneratorMain lg = generator(Map.of());
        lg.setUp();
        final LoadGeneratorMain.Account account = lg.accounts().get(0);
        final AtomicInteger orderRequests = new AtomicInteger();
        // The first three attempts: executed but no answer; executed and 503; never arrived. Then normal.
        gateway.faults = route -> {
            if (!route.equals("POST /v1/orders")) {
                return Fault.NONE;
            }
            return switch (orderRequests.incrementAndGet()) {
                case 1 -> Fault.DROP_AFTER;
                case 2 -> Fault.EXECUTE_THEN_503;
                case 3 -> Fault.DROP_BEFORE;
                default -> Fault.NONE;
            };
        };

        final LoadGeneratorMain.Outcome first = lg.placeOrder(account, ThreadLocalRandom.current(), 99);
        assertTrue(first.unknown(false), "no answer: the outcome is unknown, " + first);
        assertEquals(1, lg.unresolvedCount(), "and the order is not forgotten");
        assertEquals(1, gateway.open.size(), "the gateway did execute it");

        assertEquals(0, lg.resolveUnresolved(System.nanoTime() + 10_000_000_000L));
        assertEquals(1, gateway.attemptsOfKey.size(), "every attempt used the one key");
        assertEquals(4, gateway.attemptsOfKey.values().iterator().next().get(), "four attempts, the last answered");
        assertEquals(0, gateway.mismatchedRetries.get(), "and the same body");
        assertEquals(List.copyOf(gateway.open.keySet()), List.copyOf(account.open),
                "the order the gateway holds is on the account's open list, once");
        assertEquals(1L, account.openCount.get());
    }

    @Test
    void aCancelWhoseCallFailsKeepsItsOrderOpenUntilACancelIsAnswered() throws Exception {
        gateway = new FakeGateway();
        final LoadGeneratorMain lg = generator(Map.of());
        lg.setUp();
        final LoadGeneratorMain.Account account = lg.accounts().get(0);
        assertTrue(lg.placeOrder(account, ThreadLocalRandom.current(), 99).accepted());
        final long orderId = account.open.peekFirst();

        gateway.faults = route -> route.equals("DELETE /v1/orders") ? Fault.DROP_BEFORE : Fault.NONE;
        final LoadGeneratorMain.Outcome failed = lg.cancelOldest(account);
        assertTrue(failed.unknown(true), failed.toString());
        assertEquals(List.of(orderId), List.copyOf(account.open), "a failed cancel must not forget the order");
        assertEquals(1L, account.openCount.get());

        gateway.faults = route -> route.equals("DELETE /v1/orders") ? Fault.EXECUTE_THEN_503 : Fault.NONE;
        lg.cancelOldest(account);
        assertEquals(List.of(orderId), List.copyOf(account.open), "a 503 is not a cancel either");

        gateway.faults = route -> Fault.NONE;
        assertTrue(lg.cancelOldest(account).accepted());
        assertTrue(account.open.isEmpty());
        assertTrue(gateway.open.isEmpty());
    }

    /**
     * On a busy machine a cancel takes long, and cancelling the accounts one after another ran into the deadline: the
     * run was reported as failed although no money was wrong. 3 accounts x 3 orders x 400 ms is 3.6 s in turn and
     * 1.2 s when the accounts are cancelled side by side.
     */
    @Test
    void theFinalCancelsOfDifferentAccountsDoNotWaitForEachOther() throws Exception {
        gateway = new FakeGateway();
        final LoadGeneratorMain lg = generator(Map.of());
        lg.setUp();
        for (final LoadGeneratorMain.Account account : lg.accounts()) {
            for (int i = 0; i < 3; i++) {
                assertTrue(lg.placeOrder(account, ThreadLocalRandom.current(), 99).accepted());
            }
        }
        assertEquals(9, gateway.open.size());
        gateway.faults = route -> {
            if (route.equals("DELETE /v1/orders")) {
                try {
                    Thread.sleep(400L);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return Fault.NONE;
        };

        assertEquals(List.of(), lg.cancelEverythingOpen(System.nanoTime() + 2_800_000_000L));
        assertTrue(gateway.open.isEmpty());
    }

    /**
     * A whole run through a gateway that loses about one answer in five, and is down altogether for the first
     * two seconds after the load stops (when the final retries and cancels begin). Every order the gateway
     * accepted must end cancelled, and the run must pass and print its JSON.
     */
    @Test
    void aRunThroughAFlakyGatewayCancelsEveryOrderItPlacedAndPrintsItsJson() throws Exception {
        gateway = new FakeGateway();
        final LoadGeneratorMain lg = generator(Map.of());
        final AtomicInteger n = new AtomicInteger();
        final long[] downFrom = {Long.MAX_VALUE};
        gateway.faults = route -> {
            if (!route.startsWith("POST /v1/orders") && !route.startsWith("DELETE")
                    && !route.startsWith("GET /v1/balances")) {
                return Fault.NONE;
            }
            final long now = System.nanoTime();
            if (downFrom[0] == Long.MAX_VALUE && route.startsWith("POST /v1/orders")) {
                downFrom[0] = now + 2_000_000_000L; // the load lasts 2 s from about here
            }
            if (now >= downFrom[0] && now < downFrom[0] + 2_000_000_000L) {
                return Fault.DROP_BEFORE;
            }
            return switch (n.incrementAndGet() % 10) {
                case 1 -> Fault.DROP_AFTER;
                case 4 -> Fault.EXECUTE_THEN_503;
                case 7 -> Fault.DROP_BEFORE;
                default -> Fault.NONE;
            };
        };
        final ByteArrayOutputStream stdout = new ByteArrayOutputStream();
        final int status = lg.run(new PrintStream(stdout, true, StandardCharsets.UTF_8));
        final JsonNode out = JSON.readTree(stdout.toString(StandardCharsets.UTF_8));

        assertTrue(gateway.faultsInjected.get() > 20, "the gateway must really have failed: " + gateway.faultsInjected);
        assertEquals(0, gateway.mismatchedRetries.get(), "a retry always repeats its body");
        assertEquals(java.util.Set.of(), gateway.open.keySet(),
                "every order the gateway accepted was cancelled; left open: " + gateway.open.values());
        assertEquals("PASS", out.path("result").asText(), out.toString());
        assertEquals(0, status);
        final List<Long> ids = new ArrayList<>();
        out.path("accountIds").forEach(id -> ids.add(id.asLong()));
        assertEquals(gateway.accounts, ids, "the JSON names the accounts");
        assertEquals(0, out.path("invariants").path("ordersWithUnknownOutcome").asInt(-1));
        System.out.printf("[F1] flaky gateway: %d faults injected, %d orders placed, all cancelled; errors %s%n",
                gateway.faultsInjected.get(), gateway.orderOfKey.size(), out.path("errors"));
    }

    /**
     * Chaos run of ADR 0020, s2_kill_settlement: settlement was restarting when the load ended, its lag could not be
     * read, and the generator declared the run drained from the other two lags, then compared Redis with a ledger
     * that was still catching up. A configured lag that cannot be read is not zero.
     */
    @Test
    void aLagThatCannotBeReadIsNotDrained() throws Exception {
        gateway = new FakeGateway();
        final LoadGeneratorMain lg = generator(Map.of());
        final long[] firstOrder = {Long.MAX_VALUE};
        gateway.faults = route -> {
            if (route.equals("POST /v1/orders") && firstOrder[0] == Long.MAX_VALUE) {
                firstOrder[0] = System.nanoTime();
                // the load lasts 2 s from about here; settlement's metrics stay unreadable 2.5 s beyond it
                gateway.settlementMetricsDownUntil = firstOrder[0] + 4_500_000_000L;
            }
            return Fault.NONE;
        };
        gateway.settlementMetricsDownUntil = Long.MAX_VALUE; // and from the start until the first order
        final ByteArrayOutputStream stdout = new ByteArrayOutputStream();
        lg.run(new PrintStream(stdout, true, StandardCharsets.UTF_8));
        final JsonNode drain = JSON.readTree(stdout.toString(StandardCharsets.UTF_8)).path("drain");
        assertTrue(drain.path("drained").asBoolean(), drain.toString());
        assertTrue(drain.path("millisFromLoadEndToZeroLag").asLong() >= 1_500L,
                "drained only once settlement's lag could be read again: " + drain);
    }

    /** The gateway is gone for good when the load stops: the run fails, but says so in its JSON. */
    @Test
    void aGatewayThatIsGoneAtTheEndStillGetsTheJsonWithTheAccountIds() throws Exception {
        gateway = new FakeGateway();
        final LoadGeneratorMain lg = generator(Map.of("VORTEX_LOAD_DRAIN_TIMEOUT_SECONDS", "2"));
        final long[] downFrom = {Long.MAX_VALUE};
        gateway.faults = route -> {
            final long now = System.nanoTime();
            if (downFrom[0] == Long.MAX_VALUE && route.startsWith("POST /v1/orders")) {
                downFrom[0] = now + 2_000_000_000L;
            }
            return now >= downFrom[0] && !route.equals("GET /v1/symbols") ? Fault.DROP_BEFORE : Fault.NONE;
        };
        final ByteArrayOutputStream stdout = new ByteArrayOutputStream();
        final int status = lg.run(new PrintStream(stdout, true, StandardCharsets.UTF_8));
        final JsonNode out = JSON.readTree(stdout.toString(StandardCharsets.UTF_8));

        assertEquals(1, status, "a failed run, not a crash (exit 2)");
        assertEquals("FAIL", out.path("result").asText());
        final List<Long> ids = new ArrayList<>();
        out.path("accountIds").forEach(id -> ids.add(id.asLong()));
        assertEquals(gateway.accounts, ids);
        assertTrue(out.path("invariants").path("violations").toString().contains("not cancelled before the deadline")
                || out.path("invariants").path("violations").toString().contains("could not read the balances"),
                out.toString());
    }
}

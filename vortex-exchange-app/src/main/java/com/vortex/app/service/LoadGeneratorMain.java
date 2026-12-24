package com.vortex.app.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.vortex.contracts.config.Env;
import com.vortex.gateway.JwtVerifier;
import org.HdrHistogram.Histogram;

import java.io.PrintStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * End-to-end load generator: drives the running stack only through its public surfaces (the gateway's HTTP
 * API and the services' {@code /metrics}), then checks that the money still adds up.
 *
 * <ol>
 *   <li><b>Accounts.</b> Creates {@code VORTEX_LOAD_ACCOUNTS} funded accounts: through
 *       {@code POST /v1/demo/session}, or, when {@code VORTEX_ADMIN_TOKEN} and {@code VORTEX_JWT_SECRET} are
 *       set, through {@code POST /v1/admin/deposits} with tokens it signs itself.</li>
 *   <li><b>Load.</b> {@code VORTEX_LOAD_CONNECTIONS} workers (one HTTP/1.1 connection each) send a mix of
 *       limit orders around {@code VORTEX_LOAD_MID_PRICE}: passive ones that rest, crossing ones that trade,
 *       and cancels. With {@code VORTEX_LOAD_RATE} &gt; 0 the workers pace themselves to that total rate;
 *       with 0 each sends its next request as soon as the last one is answered. Each account keeps at most
 *       {@code VORTEX_LOAD_MAX_OPEN_ORDERS} orders open (the oldest is cancelled first), so the book and the
 *       funds on hold stay bounded however long the run is. Measurements start after the warm-up.</li>
 *   <li><b>Drain.</b> Reads how far the engine, settlement and risk sync are behind the log when the load
 *       stops, cancels every order it still has open, and times how long the three lags take to reach zero.</li>
 *   <li><b>Invariants.</b> For every account: nothing is left locked; the Redis balance (through the gateway)
 *       equals the PostgreSQL ledger (read directly, when {@code VORTEX_DB_URL} / {@code VORTEX_DB_PASSWORD}
 *       are set); no account is listed by the settlement service's reconciliation; and the accounts together
 *       hold exactly what was deposited.</li>
 * </ol>
 * Prints one JSON object on stdout (logs go to stderr) and exits 0 only if every invariant held. The JSON is
 * printed however the run ends, with the ids of every account it created ({@code accountIds}), so an outside
 * check can always find them; a run that could not finish says where it stopped ({@code aborted}) and exits 1
 * (2 if it never got as far as creating an account).
 *
 * <p><b>No order is forgotten when the gateway fails</b> (chaos finding F1). A request whose outcome is unknown
 * (no answer, or a 5xx) may still have been executed, so it is never treated as "not placed": the order is sent
 * again with the <em>same</em> Idempotency-Key and the same body, by the next free worker and once more before
 * the final cancels, until the answer is 202 (its order id is then tracked like any other) or a definite
 * refusal. A cancel whose call fails keeps its order on the open list. The final retries, the final cancels and
 * the balance reads retry transient failures until {@code VORTEX_LOAD_DRAIN_TIMEOUT_SECONDS} (each), and what is
 * still unknown or uncancelled then is reported as a violation, not as a crash.
 *
 * <p>Latency is reported twice: {@code latencyMs} from the moment a request was sent, and, at a fixed rate,
 * {@code latencyFromScheduleMs} from the moment it was <em>due</em>, which includes time spent queued behind a
 * slow request (the figure that does not hide coordinated omission).
 *
 * <p>The conservation check assumes nobody else trades the symbol during the run and that the book was empty
 * of other accounts' orders; set {@code VORTEX_LOAD_ASSERT_CONSERVATION=false} when that is not true.
 */
public final class LoadGeneratorMain {
    private static final Logger LOG = System.getLogger(LoadGeneratorMain.class.getName());
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Duration HTTP_TIMEOUT = Duration.ofSeconds(15);

    private final Config cfg;
    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5)).build();
    private final List<Account> accounts = new ArrayList<>();
    private final Map<String, LongAdder> errors = new ConcurrentHashMap<>();
    private final LongAdder accepted = new LongAdder();
    private final LongAdder cancelsAccepted = new LongAdder();
    private final LongAdder requests = new LongAdder();
    private final AtomicLong keySequence = new AtomicLong();
    /** Orders whose outcome is not known yet (no answer, or 5xx): retried with their own key and body. */
    private final ConcurrentLinkedQueue<PendingOrder> unresolved = new ConcurrentLinkedQueue<>();
    private final String runId = Long.toString(System.currentTimeMillis(), 36);
    private volatile boolean measuring;
    private String symbol;
    private String baseAsset;
    private String quoteAsset;

    record Config(String gateway, String matchingMetrics, String settlement, String riskSyncMetrics, int accounts,
                  int connections, int rate, int warmupSeconds, int durationSeconds, String symbol, long midPrice,
                  int spreadTicks, int maxQty, int cancelPercent, int crossPercent, int maxOpenOrders,
                  int drainTimeoutSeconds, boolean assertConservation, String adminToken, byte[] jwtSecret,
                  Map<String, Long> adminFunds, String dbUrl, String dbUser, String dbPassword) {
        static Config from(final Env env) {
            final String adminToken = env.get("VORTEX_ADMIN_TOKEN", null);
            final String secret = env.get("VORTEX_JWT_SECRET", null);
            final int cancel = percent(env, "VORTEX_LOAD_CANCEL_PERCENT", 15);
            final int cross = percent(env, "VORTEX_LOAD_CROSS_PERCENT", 30);
            if (cancel + cross > 100) {
                throw new IllegalStateException("VORTEX_LOAD_CANCEL_PERCENT + VORTEX_LOAD_CROSS_PERCENT must be <= 100");
            }
            final int rate = env.getInt("VORTEX_LOAD_RATE", 200);
            if (rate < 0) {
                throw new IllegalStateException("VORTEX_LOAD_RATE must be >= 0 (0 = closed loop), got: " + rate);
            }
            final int warmup = env.getInt("VORTEX_LOAD_WARMUP_SECONDS", 5);
            if (warmup < 0) {
                throw new IllegalStateException("VORTEX_LOAD_WARMUP_SECONDS must be >= 0, got: " + warmup);
            }
            final Map<String, Long> funds = new LinkedHashMap<>();
            for (final String entry : env.get("VORTEX_LOAD_FUNDS", "").split(",")) {
                if (!entry.isBlank()) {
                    final String[] kv = entry.trim().split(":");
                    try {
                        funds.put(kv[0], Long.parseLong(kv[1]));
                    } catch (final RuntimeException e) {
                        throw new IllegalStateException("VORTEX_LOAD_FUNDS entries must be ASSET:amount, got: " + entry);
                    }
                }
            }
            return new Config(
                    trimSlash(env.get("VORTEX_LOAD_GATEWAY_URL", "http://localhost:8080")),
                    env.get("VORTEX_LOAD_MATCHING_METRICS_URL", null),
                    trimSlash(env.get("VORTEX_LOAD_SETTLEMENT_URL", null)),
                    env.get("VORTEX_LOAD_RISK_SYNC_METRICS_URL", null),
                    ServiceConfig.positiveInt(env, "VORTEX_LOAD_ACCOUNTS", 20),
                    ServiceConfig.positiveInt(env, "VORTEX_LOAD_CONNECTIONS", 8),
                    rate, warmup,
                    ServiceConfig.positiveInt(env, "VORTEX_LOAD_DURATION_SECONDS", 30),
                    env.get("VORTEX_LOAD_SYMBOL", null),
                    ServiceConfig.positiveLong(env, "VORTEX_LOAD_MID_PRICE", 10_000L),
                    ServiceConfig.positiveInt(env, "VORTEX_LOAD_SPREAD_TICKS", 50),
                    ServiceConfig.positiveInt(env, "VORTEX_LOAD_MAX_QTY", 5),
                    cancel, cross,
                    ServiceConfig.positiveInt(env, "VORTEX_LOAD_MAX_OPEN_ORDERS", 40),
                    ServiceConfig.positiveInt(env, "VORTEX_LOAD_DRAIN_TIMEOUT_SECONDS", 120),
                    env.getBoolean("VORTEX_LOAD_ASSERT_CONSERVATION", true),
                    adminToken,
                    adminToken != null && secret != null ? secret.getBytes(StandardCharsets.UTF_8) : null,
                    funds,
                    env.get("VORTEX_DB_URL", null), env.get("VORTEX_DB_USER", "vortex"),
                    env.get("VORTEX_DB_PASSWORD", null));
        }

        private static int percent(final Env env, final String name, final int fallback) {
            final int v = env.getInt(name, fallback);
            if (v < 0 || v > 100) {
                throw new IllegalStateException(name + " must be between 0 and 100, got: " + v);
            }
            return v;
        }

        private static String trimSlash(final String url) {
            return url != null && url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
        }

        boolean adminMode() {
            return adminToken != null && jwtSecret != null;
        }

        boolean ledgerCheck() {
            return dbUrl != null && dbPassword != null;
        }
    }

    /** One funded account and the orders it still has open (oldest first). */
    static final class Account {
        final long id;
        final String bearer;
        final Map<String, Long> deposited;
        final ConcurrentLinkedDeque<Long> open = new ConcurrentLinkedDeque<>();
        final AtomicLong openCount = new AtomicLong();

        Account(final long id, final String token, final Map<String, Long> deposited) {
            this.id = id;
            this.bearer = "Bearer " + token;
            this.deposited = deposited;
        }
    }

    private record Response(int status, JsonNode body) {
        String errorCode() {
            return body != null && body.hasNonNull("error") ? body.get("error").asText() : "HTTP_" + status;
        }
    }

    /** A new order exactly as it was first sent: retrying it means sending these again, byte for byte. */
    record PendingOrder(Account account, String key, String body) {
    }

    /**
     * What one request achieved. {@code status} is the HTTP status, or 0 when no answer arrived. An outcome is
     * <em>unknown</em> when the request may or may not have been executed: no answer, a 5xx (the gateway's 503s
     * all say "retry with the same key"), or a 429 for a retry (the rate limiter refuses before it looks at the
     * key, so it says nothing about what the key already holds).
     */
    record Outcome(int status, String code) {
        static final Outcome ACCEPTED = new Outcome(202, "");

        static Outcome network(final Exception e) {
            return new Outcome(0, "NETWORK");
        }

        boolean accepted() {
            return status == 202;
        }

        boolean unknown(final boolean retry) {
            return status == 0 || status >= 500 || (retry && status == 429);
        }
    }

    LoadGeneratorMain(final Config cfg) {
        this.cfg = cfg;
    }

    public static void main(final String[] args) {
        int status;
        try {
            status = new LoadGeneratorMain(Config.from(Env.system())).run(System.out);
        } catch (final Throwable t) {
            // Only a configuration error gets here: run() itself always prints its JSON.
            LOG.log(Level.ERROR, "load generator failed", t);
            final ObjectNode out = JSON.createObjectNode();
            out.putArray("accountIds");
            out.put("aborted", "configuration: " + t.getMessage());
            out.put("result", "FAIL");
            System.out.println(out);
            status = 2;
        }
        System.out.flush();
        System.exit(status);
    }

    /**
     * The whole run. Prints exactly one JSON object on {@code stdout} however it ends: 0 if every invariant held,
     * 1 if one did not or the run could not finish, 2 if it could not even create its accounts.
     */
    int run(final PrintStream stdout) {
        final ObjectNode out = JSON.createObjectNode();
        int status;
        try {
            status = runPhases(out);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            out.put("aborted", "interrupted");
            out.put("result", "FAIL");
            status = 1;
        } catch (final Exception e) {
            LOG.log(Level.ERROR, "load generator stopped before it finished", e);
            out.put("aborted", e.toString());
            out.put("result", "FAIL");
            status = accounts.isEmpty() ? 2 : 1;
        }
        final ArrayNode ids = out.putArray("accountIds");
        accounts.forEach(a -> ids.add(a.id));
        try {
            stdout.println(JSON.writeValueAsString(out));
        } catch (final Exception e) {
            stdout.println("{\"result\":\"FAIL\",\"aborted\":\"could not write the result\"}");
            status = Math.max(status, 1);
        }
        stdout.flush();
        return status;
    }

    private int runPhases(final ObjectNode out) throws Exception {
        resolveSymbol();
        createAccounts();
        LOG.log(Level.INFO, "{0} accounts ready on {1}; {2} connections, target rate {3}/s, warm-up {4} s, "
                        + "measuring {5} s", accounts.size(), symbol, cfg.connections(),
                cfg.rate() == 0 ? "closed loop" : String.valueOf(cfg.rate()), cfg.warmupSeconds(),
                cfg.durationSeconds());

        final List<Histogram> sent = new ArrayList<>();
        final List<Histogram> scheduled = new ArrayList<>();
        final AtomicBoolean stop = new AtomicBoolean();
        final List<Thread> workers = new ArrayList<>();
        for (int i = 0; i < cfg.connections(); i++) {
            final Histogram a = new Histogram(TimeUnit.SECONDS.toNanos(60), 3);
            final Histogram b = new Histogram(TimeUnit.SECONDS.toNanos(60), 3);
            sent.add(a);
            scheduled.add(b);
            workers.add(Thread.ofPlatform().name("load-" + i).start(() -> work(stop, a, b)));
        }
        Thread.sleep(cfg.warmupSeconds() * 1_000L);
        final long acceptedBefore = accepted.sum();
        final long cancelsBefore = cancelsAccepted.sum();
        final long requestsBefore = requests.sum();
        errors.clear();
        measuring = true;
        final long t0 = System.nanoTime();
        Thread.sleep(cfg.durationSeconds() * 1_000L);
        measuring = false;
        final double seconds = (System.nanoTime() - t0) / 1e9;
        final long acceptedOrders = accepted.sum() - acceptedBefore;
        final long acceptedCancels = cancelsAccepted.sum() - cancelsBefore;
        final long sentRequests = requests.sum() - requestsBefore;
        final Map<String, Long> errorCounts = new TreeMap<>();
        errors.forEach((k, v) -> errorCounts.put(k, v.sum()));
        stop.set(true);
        for (final Thread w : workers) {
            w.join(30_000L);
        }
        final long loadEnd = System.nanoTime();

        // How far behind is everything at the moment the load stops?
        final ObjectNode lagAtEnd = lags();
        final long finalTimeout = TimeUnit.SECONDS.toNanos(cfg.drainTimeoutSeconds());
        // First learn the outcome of every order whose answer never came: each may be open.
        final int stillUnknown = resolveUnresolved(System.nanoTime() + finalTimeout);
        final List<String> notCancelled = cancelEverythingOpen(System.nanoTime() + finalTimeout);
        final long cancelsDone = System.nanoTime();
        final ObjectNode drain = drain(loadEnd);
        drain.put("finalCancelsMillis", (cancelsDone - loadEnd) / 1_000_000L);

        out.put("symbol", symbol);
        out.put("accounts", accounts.size());
        out.put("accountMode", cfg.adminMode() ? "admin deposits" : "demo sessions");
        out.put("connections", cfg.connections());
        out.put("targetRatePerSecond", cfg.rate());
        out.put("warmupSeconds", cfg.warmupSeconds());
        out.put("measuredSeconds", round(seconds));
        out.put("requests", sentRequests);
        out.put("acceptedOrders", acceptedOrders);
        out.put("acceptedCancels", acceptedCancels);
        out.put("acceptedOrdersPerSecond", round(acceptedOrders / seconds));
        out.put("requestsPerSecond", round(sentRequests / seconds));
        out.set("latencyMs", latency(sent));
        if (cfg.rate() > 0) {
            out.set("latencyFromScheduleMs", latency(scheduled));
        }
        final ObjectNode errs = out.putObject("errors");
        errorCounts.forEach(errs::put);
        out.set("lagAtLoadEnd", lagAtEnd);
        out.set("drain", drain);
        final ObjectNode invariants = invariants(drain.path("drained").asBoolean(false), stillUnknown, notCancelled);
        out.set("invariants", invariants);
        final boolean ok = invariants.path("allHeld").asBoolean(false);
        out.put("result", ok ? "PASS" : "FAIL");
        return ok ? 0 : 1;
    }

    // ---- setup -------------------------------------------------------------------------------------------

    /** Symbol and accounts: everything before the load starts. */
    void setUp() throws Exception {
        resolveSymbol();
        createAccounts();
    }

    List<Account> accounts() {
        return accounts;
    }

    int unresolvedCount() {
        return unresolved.size();
    }

    private void resolveSymbol() throws Exception {
        final Response r = awaitGateway();
        JsonNode chosen = null;
        for (final JsonNode s : r.body()) {
            if (cfg.symbol() == null || cfg.symbol().equals(s.path("symbol").asText())) {
                chosen = s;
                break;
            }
        }
        if (chosen == null) {
            throw new IllegalStateException("VORTEX_LOAD_SYMBOL " + cfg.symbol() + " is not served by the gateway");
        }
        symbol = chosen.path("symbol").asText();
        baseAsset = chosen.path("baseAsset").asText();
        quoteAsset = chosen.path("quoteAsset").asText();
    }

    /** The gateway may still be starting: ask for the symbols until it answers (up to a minute). */
    private Response awaitGateway() throws Exception {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (true) {
            try {
                final Response r = call("GET", "/v1/symbols", null);
                if (r.status() == 200 && r.body() != null && r.body().isArray() && !r.body().isEmpty()) {
                    return r;
                }
            } catch (final Exception e) {
                // not up yet
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("the gateway at " + cfg.gateway() + " did not answer GET /v1/symbols");
            }
            Thread.sleep(1_000L);
        }
    }

    private void createAccounts() throws Exception {
        if (cfg.adminMode()) {
            createAccountsThroughAdminDeposits();
            return;
        }
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (accounts.size() < cfg.accounts()) {
            final Response r;
            try {
                r = call("POST", "/v1/demo/session", "");
            } catch (final InterruptedException e) {
                throw e;
            } catch (final Exception e) {
                // A session whose answer was lost is an account this run never uses: harmless, and not counted.
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("POST /v1/demo/session kept failing: " + e, e);
                }
                Thread.sleep(1_000L);
                continue;
            }
            if (r.status() == 429) {
                LOG.log(Level.INFO, "demo session rate limit reached after {0} accounts; waiting", accounts.size());
                Thread.sleep(5_000L);
                continue;
            }
            if (r.status() != 200) {
                throw new IllegalStateException("POST /v1/demo/session answered " + r.status() + " " + r.errorCode()
                        + " (is VORTEX_DEMO_MODE on? otherwise set VORTEX_ADMIN_TOKEN and VORTEX_JWT_SECRET)");
            }
            final Map<String, Long> deposited = new LinkedHashMap<>();
            for (final JsonNode b : r.body().path("balances")) {
                deposited.put(b.path("asset").asText(), b.path("available").asLong());
            }
            accounts.add(new Account(r.body().path("accountId").asLong(), r.body().path("token").asText(), deposited));
        }
    }

    private void createAccountsThroughAdminDeposits() throws Exception {
        if (cfg.adminFunds().isEmpty()) {
            throw new IllegalStateException("VORTEX_LOAD_FUNDS (e.g. USD:100000000,BTC:1000) is required with "
                    + "VORTEX_ADMIN_TOKEN");
        }
        final JwtVerifier jwt = new JwtVerifier(cfg.jwtSecret());
        final long base = 6_000_000_000L + (System.currentTimeMillis() / 1000L % 1_000_000L) * 1_000L;
        final Instant expires = Instant.now().plusSeconds(cfg.warmupSeconds() + cfg.durationSeconds() + 3_600L);
        for (int i = 0; i < cfg.accounts(); i++) {
            final long id = base + i;
            for (final Map.Entry<String, Long> f : cfg.adminFunds().entrySet()) {
                final String body = "{\"eventId\":\"load-" + id + "-" + f.getKey() + "\",\"accountId\":" + id
                        + ",\"asset\":\"" + f.getKey() + "\",\"amount\":" + f.getValue() + "}";
                final HttpResponse<String> resp = http.send(HttpRequest.newBuilder(
                                URI.create(cfg.gateway() + "/v1/admin/deposits")).timeout(HTTP_TIMEOUT)
                        .header("X-Admin-Token", cfg.adminToken()).header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() != 202) {
                    throw new IllegalStateException("admin deposit answered " + resp.statusCode());
                }
            }
            accounts.add(new Account(id, jwt.issueToken(id, expires), new LinkedHashMap<>(cfg.adminFunds())));
        }
        // Deposits become spendable when the settlement service has committed them and credited the risk store.
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        for (final Account a : accounts) {
            while (true) {
                final Map<String, long[]> b = balances(a, deadline);
                if (a.deposited.entrySet().stream().allMatch(e -> b.containsKey(e.getKey())
                        && b.get(e.getKey())[0] >= e.getValue())) {
                    break;
                }
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("deposits for account " + a.id + " did not arrive within 60 s");
                }
                Thread.sleep(100L);
            }
        }
    }

    // ---- load --------------------------------------------------------------------------------------------

    private void work(final AtomicBoolean stop, final Histogram fromSend, final Histogram fromSchedule) {
        final ThreadLocalRandom rnd = ThreadLocalRandom.current();
        final long intervalNanos = cfg.rate() == 0 ? 0L
                : (long) (1e9 * cfg.connections() / cfg.rate());
        long due = System.nanoTime();
        while (!stop.get()) {
            if (intervalNanos > 0L) {
                final long wait = due - System.nanoTime();
                if (wait > 0L) {
                    try {
                        TimeUnit.NANOSECONDS.sleep(wait);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            } else {
                due = System.nanoTime();
            }
            final long sentAt = System.nanoTime();
            final boolean record = measuring;
            Outcome outcome;
            try {
                // An order whose answer never came goes first: it may be open, and only its own key can tell.
                final PendingOrder retry = unresolved.poll();
                if (retry != null) {
                    outcome = attempt(retry, true);
                } else {
                    final Account account = accounts.get(rnd.nextInt(accounts.size()));
                    final int kind = rnd.nextInt(100);
                    final boolean cancel = account.openCount.get() >= cfg.maxOpenOrders()
                            || (kind < cfg.cancelPercent() && !account.open.isEmpty());
                    outcome = cancel ? cancelOldest(account) : placeOrder(account, rnd, kind);
                }
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            final long done = System.nanoTime();
            if (record && outcome != null) {
                requests.increment();
                fromSend.recordValue(Math.min(fromSend.getHighestTrackableValue(), done - sentAt));
                fromSchedule.recordValue(Math.min(fromSchedule.getHighestTrackableValue(), Math.max(0L, done - due)));
                if (!outcome.accepted()) {
                    errors.computeIfAbsent(outcome.code(), k -> new LongAdder()).increment();
                }
            }
            if (outcome != null && outcome.unknown(true) && intervalNanos == 0L) {
                // closed loop against a failing gateway: do not spin
                try {
                    Thread.sleep(50L);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            due += intervalNanos;
        }
    }

    /** Places a new order (a fresh key); an unknown outcome is kept for {@link #attempt} to retry. */
    Outcome placeOrder(final Account account, final ThreadLocalRandom rnd, final int kind)
            throws InterruptedException {
        final boolean buy = rnd.nextBoolean();
        final boolean crossing = kind >= cfg.cancelPercent() && kind < cfg.cancelPercent() + cfg.crossPercent();
        final long offset = rnd.nextInt(cfg.spreadTicks()) + 1L;
        // Passive: buy below the mid, sell above it. Crossing: the other way round, so it meets resting orders.
        final long price = Math.max(1L, cfg.midPrice() + ((buy == crossing) ? offset : -offset));
        final String body = "{\"symbol\":\"" + symbol + "\",\"side\":\"" + (buy ? "BUY" : "SELL")
                + "\",\"orderType\":\"LIMIT\",\"timeInForce\":\"GTC\",\"stpMode\":\"CANCEL_RESTING\",\"price\":" + price
                + ",\"quantity\":" + (rnd.nextInt(cfg.maxQty()) + 1) + "}";
        return attempt(new PendingOrder(account, nextKey(), body), false);
    }

    /**
     * Sends {@code order} (again, if {@code retry}) with its own key and body. 202: its order id joins the open
     * list. Unknown outcome: back on the queue of unresolved orders. Anything else is a definite refusal: no
     * order exists for that key.
     */
    Outcome attempt(final PendingOrder order, final boolean retry) throws InterruptedException {
        final Response r;
        try {
            r = call("POST", "/v1/orders", order.body(), "Authorization", order.account().bearer,
                    "Idempotency-Key", order.key());
        } catch (final InterruptedException e) {
            unresolved.add(order);
            throw e;
        } catch (final Exception e) {
            unresolved.add(order);
            return Outcome.network(e);
        }
        final long orderId = r.status() == 202 && r.body() != null ? r.body().path("orderId").asLong() : 0L;
        if (r.status() == 202 && orderId > 0L) {
            accepted.increment();
            order.account().open.addLast(orderId);
            order.account().openCount.incrementAndGet();
            return Outcome.ACCEPTED;
        }
        final Outcome outcome = new Outcome(r.status() == 202 ? 0 : r.status(), r.status() == 202
                ? "ACCEPTED_WITHOUT_ORDER_ID" : r.errorCode());
        if (outcome.unknown(retry)) {
            unresolved.add(order);
        }
        return outcome;
    }

    /**
     * Cancels the account's oldest open order; {@code null} if another worker took it first. The id leaves the
     * open list only when the cancel is answered 202: after a failed call or any other answer it is put back at
     * the front (a cancel of an order that has meanwhile finished is harmless, so sending one again is safe).
     */
    Outcome cancelOldest(final Account account) throws InterruptedException {
        final Long orderId = account.open.pollFirst();
        if (orderId == null) {
            return null;
        }
        account.openCount.decrementAndGet();
        final Response r;
        try {
            r = call("DELETE", "/v1/orders/" + orderId + "?symbol=" + symbol, null,
                    "Authorization", account.bearer, "Idempotency-Key", nextKey());
        } catch (final InterruptedException e) {
            keepOpen(account, orderId);
            throw e;
        } catch (final Exception e) {
            keepOpen(account, orderId);
            return Outcome.network(e);
        }
        if (r.status() == 202) {
            cancelsAccepted.increment();
            return Outcome.ACCEPTED;
        }
        keepOpen(account, orderId); // not cancelled: keep it for the final sweep
        return new Outcome(r.status(), r.errorCode());
    }

    private static void keepOpen(final Account account, final long orderId) {
        account.open.addFirst(orderId);
        account.openCount.incrementAndGet();
    }

    /**
     * Retries every order whose outcome is unknown until each is accepted or definitely refused, or the deadline
     * passes. Returns how many are still unknown.
     */
    int resolveUnresolved(final long deadlineNanos) throws InterruptedException {
        long pause = 50L;
        while (!unresolved.isEmpty() && System.nanoTime() < deadlineNanos) {
            final int round = unresolved.size();
            boolean progress = false;
            for (int i = 0; i < round; i++) {
                final PendingOrder order = unresolved.poll();
                if (order == null) {
                    break;
                }
                progress |= !attempt(order, true).unknown(true);
            }
            if (!progress && !unresolved.isEmpty()) {
                Thread.sleep(pause);
                pause = Math.min(1_000L, pause * 2L);
            } else {
                pause = 50L;
            }
        }
        if (!unresolved.isEmpty()) {
            LOG.log(Level.WARNING, "{0} orders still have an unknown outcome at the deadline", unresolved.size());
        }
        return unresolved.size();
    }

    /**
     * Cancels every order still on an open list. A cancel that fails on the network, with a 5xx or with 429 is
     * tried again (with a growing pause) until the deadline; a cancel refused with any other status takes the
     * order off the list and is reported. Returns one line per order that is not known to be cancelled.
     */
    List<String> cancelEverythingOpen(final long deadlineNanos) throws InterruptedException {
        // One account per worker, as many workers as the load had connections. One after another, a few thousand open
        // orders on a busy machine outlast any deadline, and a run whose money is right is reported as failed.
        final List<List<String>> problems = java.util.Collections.synchronizedList(new ArrayList<>());
        final Iterator<Account> todo = accounts.iterator();
        final List<Thread> workers = new ArrayList<>();
        for (int i = 0; i < Math.min(cfg.connections(), accounts.size()); i++) {
            workers.add(Thread.ofVirtual().name("cancel-" + i).start(() -> {
                while (true) {
                    final Account account;
                    synchronized (todo) {
                        if (!todo.hasNext()) {
                            return;
                        }
                        account = todo.next();
                    }
                    try {
                        problems.add(cancelEverythingOpen(account, deadlineNanos));
                    } catch (final InterruptedException e) {
                        return;
                    } catch (final RuntimeException e) {
                        problems.add(List.of("account " + account.id + ": cancelling its open orders failed: " + e));
                    }
                }
            }));
        }
        for (final Thread worker : workers) {
            worker.join();
        }
        return problems.stream().flatMap(List::stream).toList();
    }

    private List<String> cancelEverythingOpen(final Account account, final long deadlineNanos)
            throws InterruptedException {
        final List<String> problems = new ArrayList<>();
        long pause = 50L;
        while (!account.open.isEmpty() && System.nanoTime() < deadlineNanos) {
            final Long next = account.open.peekFirst();
            final Outcome outcome = cancelOldest(account);
            if (outcome == null || outcome.accepted()) {
                pause = 50L;
                continue;
            }
            if (outcome.unknown(true)) {
                Thread.sleep(pause);
                pause = Math.min(1_000L, pause * 2L);
                continue;
            }
            // A definite refusal: retrying the same cancel would get the same answer.
            if (next != null && account.open.remove(next)) {
                account.openCount.decrementAndGet();
            }
            problems.add("order " + next + " of account " + account.id + ": cancel refused " + outcome.status()
                    + " " + outcome.code());
        }
        for (final Long left : account.open) {
            problems.add("order " + left + " of account " + account.id + ": not cancelled before the deadline");
        }
        return problems;
    }

    private String nextKey() {
        return "load-" + runId + "-" + keySequence.incrementAndGet();
    }

    // ---- drain and invariants ----------------------------------------------------------------------------

    private ObjectNode lags() {
        final ObjectNode n = JSON.createObjectNode();
        n.put("engineInputLag", metric(cfg.matchingMetrics(), "vortex_matching_input_lag"));
        n.put("settlementLag", metric(cfg.settlement() == null ? null : cfg.settlement() + "/metrics",
                "vortex_settlement_consumer_lag"));
        n.put("riskSyncLag", metric(cfg.riskSyncMetrics(), "vortex_risk_sync_consumer_lag"));
        return n;
    }

    /**
     * Polls the three lags until all are zero on two consecutive reads, or the timeout. A lag whose URL is
     * configured but cannot be read (the service is restarting, its metrics are not up yet) is not zero: drained
     * means every configured service said 0. Only a lag with no URL configured is left out.
     */
    private ObjectNode drain(final long loadEndNanos) throws InterruptedException {
        final ObjectNode n = JSON.createObjectNode();
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(cfg.drainTimeoutSeconds());
        final java.util.Set<String> configured = new java.util.HashSet<>();
        if (cfg.matchingMetrics() != null) {
            configured.add("engineInputLag");
        }
        if (cfg.settlement() != null) {
            configured.add("settlementLag");
        }
        if (cfg.riskSyncMetrics() != null) {
            configured.add("riskSyncLag");
        }
        int zeroReads = 0;
        ObjectNode last = lags();
        while (System.nanoTime() < deadline) {
            last = lags();
            boolean zero = true;
            boolean any = !configured.isEmpty();
            for (final var e : last.properties()) {
                if (e.getValue().isNull()) {
                    zero &= !configured.contains(e.getKey()); // configured but unreadable: not drained yet
                } else {
                    zero &= e.getValue().asDouble() == 0d;
                }
            }
            if (!any) {
                n.put("drained", false);
                n.put("note", "no service metrics URL is configured or reachable, so drain could not be observed");
                return n;
            }
            zeroReads = zero ? zeroReads + 1 : 0;
            if (zeroReads >= 2) {
                n.put("drained", true);
                n.put("millisFromLoadEndToZeroLag", (System.nanoTime() - loadEndNanos) / 1_000_000L);
                return n;
            }
            Thread.sleep(250L);
        }
        n.put("drained", false);
        n.set("lagAtTimeout", last);
        return n;
    }

    private ObjectNode invariants(final boolean drained, final int stillUnknown, final List<String> notCancelled)
            throws InterruptedException {
        final ObjectNode n = JSON.createObjectNode();
        final ArrayNode violations = JSON.createArrayNode();
        if (!drained) {
            violations.add("the services did not drain to zero lag within " + cfg.drainTimeoutSeconds() + " s");
        }
        n.put("ordersWithUnknownOutcome", stillUnknown);
        if (stillUnknown > 0) {
            violations.add(stillUnknown + " orders still had an unknown outcome after retrying them with their "
                    + "Idempotency-Key until the deadline; any of them may be open");
        }
        n.put("ordersNotCancelled", notCancelled.size());
        notCancelled.stream().limit(20).forEach(violations::add);

        // The last events may still be between "offset committed" and "visible": give the stores a moment.
        List<String> balanceProblems = List.of();
        final Map<String, Long> totals = new TreeMap<>();
        boolean balancesRead = true;
        for (int attempt = 0; attempt < 40; attempt++) {
            try {
                balanceProblems = balanceProblems(totals);
            } catch (final InterruptedException e) {
                throw e;
            } catch (final Exception e) {
                balancesRead = false;
                violations.add("could not read the balances: " + e.getMessage());
                break;
            }
            if (balanceProblems.isEmpty()) {
                break;
            }
            Thread.sleep(500L);
        }
        balanceProblems.stream().limit(20).forEach(violations::add);
        n.put("balancesRead", balancesRead);
        n.put("accountsChecked", accounts.size());
        n.put("nothingLeftLocked", balancesRead && balanceProblems.stream().noneMatch(p -> p.contains("locked")));
        if (cfg.ledgerCheck()) {
            n.put("riskStoreEqualsLedger", balanceProblems.stream().noneMatch(p -> p.contains("ledger")));
        } else {
            n.put("riskStoreEqualsLedger", "skipped: VORTEX_DB_URL / VORTEX_DB_PASSWORD not set");
        }

        final Map<String, Long> deposited = new TreeMap<>();
        accounts.forEach(a -> a.deposited.forEach((asset, amount) -> deposited.merge(asset, amount, Long::sum)));
        final boolean conserved = balancesRead && deposited.equals(totals);
        final ObjectNode funds = n.putObject("funds");
        funds.set("deposited", JSON.valueToTree(deposited));
        funds.set("heldNow", JSON.valueToTree(totals));
        funds.put("conserved", conserved);
        if (!conserved && cfg.assertConservation()) {
            violations.add("funds not conserved across the load accounts: deposited " + deposited + ", now " + totals);
        }

        if (cfg.settlement() != null) {
            try {
                final JsonNode rec = JSON.readTree(get(cfg.settlement() + "/reconciliation"));
                int ours = 0;
                for (final JsonNode m : rec.path("riskLedgerMismatch")) {
                    final long id = m.path("accountId").asLong();
                    if (accounts.stream().anyMatch(a -> a.id == id)) {
                        ours++;
                        violations.add("reconciliation reports a risk/ledger mismatch: " + m);
                    }
                }
                for (final JsonNode d : rec.path("ledgerDrift")) {
                    final String text = d.path("account").asText();
                    if (accounts.stream().anyMatch(a -> text.startsWith("Account " + a.id + " "))) {
                        ours++;
                        violations.add("reconciliation reports ledger drift: " + d);
                    }
                }
                final ObjectNode r = n.putObject("reconciliation");
                r.put("passes", rec.path("passes").asLong());
                r.put("findingsForLoadAccounts", ours);
                r.put("ledgerDriftAccountsOverall", rec.path("ledgerDrift").size());
                r.put("riskLedgerMismatchAccountsOverall", rec.path("riskLedgerMismatch").size());
            } catch (final Exception e) {
                violations.add("could not read the settlement service's /reconciliation: " + e);
            }
        } else {
            n.put("reconciliation", "skipped: VORTEX_LOAD_SETTLEMENT_URL not set");
        }
        n.set("violations", violations);
        n.put("allHeld", violations.isEmpty());
        return n;
    }

    /** One pass over every account; fills {@code totals} with the sum of available + locked per asset. */
    private List<String> balanceProblems(final Map<String, Long> totals) throws Exception {
        totals.clear();
        final List<String> problems = new ArrayList<>();
        try (Connection db = cfg.ledgerCheck()
                ? DriverManager.getConnection(cfg.dbUrl(), cfg.dbUser(), cfg.dbPassword()) : null) {
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(cfg.drainTimeoutSeconds());
            for (final Account a : accounts) {
                final Map<String, long[]> risk = balances(a, deadline);
                for (final Map.Entry<String, long[]> e : risk.entrySet()) {
                    final long available = e.getValue()[0];
                    final long locked = e.getValue()[1];
                    totals.merge(e.getKey(), available + locked, Long::sum);
                    if (locked != 0L) {
                        problems.add("account " + a.id + " " + e.getKey() + ": " + locked + " still locked");
                    }
                    if (db != null) {
                        final long[] ledger = ledgerBalance(db, a.id, e.getKey());
                        if (ledger[0] != available || ledger[1] != locked) {
                            problems.add("account " + a.id + " " + e.getKey() + ": risk store " + available + "/"
                                    + locked + " differs from ledger " + ledger[0] + "/" + ledger[1]);
                        }
                    }
                }
            }
        }
        return problems;
    }

    /** The account's balances; a failed call or a non-200 answer is retried until {@code deadlineNanos}. */
    private Map<String, long[]> balances(final Account a, final long deadlineNanos) throws Exception {
        long pause = 100L;
        String last;
        while (true) {
            try {
                final Response r = call("GET", "/v1/balances", null, "Authorization", a.bearer);
                if (r.status() == 200 && r.body() != null && r.body().isArray()) {
                    final Map<String, long[]> out = new LinkedHashMap<>();
                    for (final JsonNode b : r.body()) {
                        out.put(b.path("asset").asText(),
                                new long[]{b.path("available").asLong(), b.path("locked").asLong()});
                    }
                    return out;
                }
                last = r.status() + " " + r.errorCode();
            } catch (final InterruptedException e) {
                throw e;
            } catch (final Exception e) {
                last = e.toString();
            }
            if (System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(pause) > deadlineNanos) {
                throw new IllegalStateException("GET /v1/balances for account " + a.id + " kept failing until the "
                        + "deadline; last: " + last);
            }
            Thread.sleep(pause);
            pause = Math.min(1_000L, pause * 2L);
        }
    }

    private static long[] ledgerBalance(final Connection db, final long accountId, final String asset)
            throws Exception {
        try (PreparedStatement ps = db.prepareStatement(
                "SELECT available, locked FROM accounts WHERE account_id = ? AND asset = ?")) {
            ps.setLong(1, accountId);
            ps.setString(2, asset);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? new long[]{rs.getLong(1), rs.getLong(2)} : new long[]{0L, 0L};
            }
        }
    }

    // ---- http --------------------------------------------------------------------------------------------

    private Response call(final String method, final String path, final String body, final String... headers)
            throws Exception {
        final HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(cfg.gateway() + path)).timeout(HTTP_TIMEOUT)
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body));
        if (body != null) {
            b.header("Content-Type", "application/json");
        }
        for (int i = 0; i < headers.length; i += 2) {
            b.header(headers[i], headers[i + 1]);
        }
        final HttpResponse<String> resp = http.send(b.build(), HttpResponse.BodyHandlers.ofString());
        JsonNode json = null;
        try {
            json = resp.body() == null || resp.body().isEmpty() ? null : JSON.readTree(resp.body());
        } catch (final Exception e) {
            // not JSON: the status code is all we have
        }
        return new Response(resp.statusCode(), json);
    }

    private String get(final String url) throws Exception {
        final HttpResponse<String> resp = http.send(HttpRequest.newBuilder(URI.create(url)).timeout(HTTP_TIMEOUT)
                .build(), HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() != 200) {
            throw new IllegalStateException(url + " answered " + resp.statusCode());
        }
        return resp.body();
    }

    /** Sum of every sample of {@code name} at {@code url}; {@code null} if it cannot be read. */
    private Double metric(final String url, final String name) {
        if (url == null) {
            return null;
        }
        try {
            return sumMetric(get(url), name);
        } catch (final Exception e) {
            return null;
        }
    }

    /** Sums the samples of one metric in a Prometheus text body; {@code null} if absent or not a number. */
    static Double sumMetric(final String text, final String name) {
        Double sum = null;
        for (final String line : text.split("\n")) {
            if (line.startsWith(name) && line.length() > name.length()
                    && (line.charAt(name.length()) == ' ' || line.charAt(name.length()) == '{')) {
                final double v;
                try {
                    v = Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1));
                } catch (final NumberFormatException e) {
                    return null;
                }
                if (Double.isNaN(v)) {
                    return null;
                }
                sum = (sum == null ? 0d : sum) + v;
            }
        }
        return sum;
    }

    private static ObjectNode latency(final List<Histogram> parts) {
        final Histogram all = new Histogram(TimeUnit.SECONDS.toNanos(60), 3);
        parts.forEach(all::add);
        final ObjectNode n = JSON.createObjectNode();
        n.put("count", all.getTotalCount());
        n.put("p50", round(all.getValueAtPercentile(50) / 1e6));
        n.put("p95", round(all.getValueAtPercentile(95) / 1e6));
        n.put("p99", round(all.getValueAtPercentile(99) / 1e6));
        n.put("max", round(all.getMaxValue() / 1e6));
        return n;
    }

    private static double round(final double v) {
        return Math.round(v * 100d) / 100d;
    }
}

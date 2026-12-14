package dev.distlimiter.bench;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import dev.distlimiter.core.RateLimitConfig;
import dev.distlimiter.core.Clock;
import dev.distlimiter.core.RateLimiter;
import dev.distlimiter.core.TokenSource;
import dev.distlimiter.core.l1.L1CachedRateLimiter;
import dev.distlimiter.core.l1.L1Config;
import dev.distlimiter.core.algo.FixedWindowLimiter;
import dev.distlimiter.core.algo.LeakyBucketLimiter;
import dev.distlimiter.core.algo.SlidingWindowCounterLimiter;
import dev.distlimiter.core.algo.SlidingWindowLogLimiter;
import dev.distlimiter.core.algo.TokenBucketLimiter;
import dev.distlimiter.core.resilience.FailPolicy;
import dev.distlimiter.core.resilience.ResilienceConfig;
import dev.distlimiter.core.resilience.ResilientRateLimiter;
import dev.distlimiter.core.shard.ConsistentHashRing;
import dev.distlimiter.redis.NaiveFixedWindowLimiter;
import dev.distlimiter.redis.NonAtomicTokenBucketLimiter;
import dev.distlimiter.redis.RedisCounted;
import dev.distlimiter.redis.RedisTokenBucketLimiter;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Usage: BenchMain --scenario S2|S3|S4|S5 [--runs 5] [--out results] [--redis host:port] [options]
 *
 * <pre>
 * S2/S3 (concurrent single key, closed loop):  --clients 500 --duration 10 --limit 1000 --burst 1000
 * S4 (steady open loop, many keys):            --rate 5000 --duration 20 --warmup 5 --keys 1000 --seed 1
 * S5 (open-loop step load, finds the knee):    --rates 2000,5000,10000,... --step-duration 8 --step-warmup 2
 * S6 (open loop, one hot key, L1 cache vs none): --rate 5000 --hot-fraction 0.8 --limit 10000 --l1-batch 100 --l1-ttl-ms 50
 * S8 (key movement on resharding, no Redis use): --nodes 4,8,16 --vnodes 16,64,256,1024 --keys 200000 --seed 1
 * S9 (SIGKILL Redis under load) / S10 (200 ms Redis latency via a fault proxy), open loop, scripted fault:
 *     --rate 5000 --keys 1000 --limit 2 --burst 2 --warmup 3 --baseline 8 --fault 8 --recovery 12 --bucket-ms 250
 *     --breaker-threshold 5 --open-s 5 --slow-ms 100 --socket-timeout-ms 300 --latency-ms 200
 *     algorithms: raw_lua (no protection), resilient_fail_open, resilient_fail_closed, resilient_local_fallback
 * any scenario:                              --label NAME (result file/scenario name, e.g. S6b for a variant)
 * S4/S5/S6 common:                             --slo-p99-ms 5 --max-error-rate 0.001 --algorithms a,b
 * </pre>
 * Writes one JSON file per run and algorithm (schema: PRD 7.2.1 plus algorithm/pass fields).
 */
public final class BenchMain {

    static final String LUA = "lua_token_bucket";
    static final String NON_ATOMIC = "non_atomic_get_set";
    static final String NAIVE_FIXED = "naive_incr_fixed_window";
    static final String L1_LUA = "l1_lua_token_bucket";

    static final String TOPO_SINGLE = "single_redis";
    static final String TOPO_RING = "client_ring_3_redis";
    static final String TOPO_CLUSTER = "redis_cluster_3_masters";
    static final String HTTP_PLAIN = "http_no_filter";
    static final String HTTP_FILTER_LOCAL = "http_filter_in_process_limiter";
    static final String HTTP_FILTER_REDIS = "http_filter_redis_limiter";
    static final String RAW_LUA = "raw_lua";
    static final String FAIL_OPEN = "resilient_fail_open";
    static final String FAIL_CLOSED = "resilient_fail_closed";
    static final String LOCAL_FALLBACK = "resilient_local_fallback";

    private static final double WINDOW_SECONDS = 1.0;
    private static final double LUA_MAX_EPSILON = 0.01;       // S2/S3 pass criterion for the Lua limiter
    private static final double BASELINE_MIN_EPSILON = 0.05;  // S3: the race must be reproduced
    private static final double MIN_ACHIEVED_FRACTION = 0.99; // open loop: generator must hold the offered rate
    /** Latency scenarios use a limit that never rejects, so every request does the full limiter work. */
    private static final long OPEN_LOOP_LIMIT = 1_000_000;

    private final Map<String, String> a;
    private final JedisPool pool;
    private final Map<String, Object> env;
    private final String sha = Environment.gitSha();
    private final Path out;
    private final ObjectMapper mapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    private BenchMain(Map<String, String> args, JedisPool pool, Map<String, Object> env) {
        this.a = args;
        this.pool = pool;
        this.env = env;
        this.out = Path.of(args.getOrDefault("out", "results"));
    }

    public static void main(String[] argv) throws Exception {
        Map<String, String> a = parse(argv);
        String[] hp = a.getOrDefault("redis", "127.0.0.1:6379").split(":");
        int poolSize = Math.max(Integer.parseInt(a.getOrDefault("clients", "500")), 512) + 8;
        JedisPoolConfig pc = new JedisPoolConfig();
        pc.setMaxTotal(poolSize);
        pc.setMaxIdle(poolSize);
        pc.setMinIdle(64);
        pc.setMaxWait(Duration.ofSeconds(30));
        try (JedisPool pool = new JedisPool(pc, hp[0], Integer.parseInt(hp[1]), 5000)) {
            Map<String, Object> env;
            try (Jedis j = pool.getResource()) {
                env = Environment.capture(j);
            }
            boolean ok = new BenchMain(a, pool, env).run(a.getOrDefault("scenario", "S2"));
            System.exit(ok ? 0 : 1);
        }
    }

    private boolean run(String scenario) throws Exception {
        Files.createDirectories(out);
        String label = a.getOrDefault("label", scenario); // names the result files and the scenario field
        return switch (scenario) {
            case "S1" -> boundaryBurst(label);
            case "S11" -> hotReload(label);
            case "S13" -> topology(label, algos(TOPO_SINGLE + "," + TOPO_RING + "," + TOPO_CLUSTER));
            case "S14" -> serviceOverhead(label, algos(HTTP_PLAIN + "," + HTTP_FILTER_LOCAL + "," + HTTP_FILTER_REDIS));
            case "M2" -> falseRejects(label);
            case "M14" -> memoryPerKey(label);
            case "S2" -> closedLoopSingleKey(label, algos(LUA + "," + L1_LUA));
            case "S3" -> closedLoopSingleKey(label, algos(NON_ATOMIC + "," + LUA));
            case "S4" -> steady(label, algos(LUA + "," + NAIVE_FIXED + "," + NON_ATOMIC));
            case "S5" -> stepLoad(label, algos(LUA));
            case "S6" -> hotKey(label, algos(LUA + "," + L1_LUA));
            case "S8" -> reshard(label);
            case "S9", "S10" -> chaos(label, scenario.equals("S9"),
                    algos(RAW_LUA + "," + FAIL_OPEN + "," + FAIL_CLOSED + "," + LOCAL_FALLBACK));
            default -> throw new IllegalArgumentException("unsupported scenario " + scenario + " (S2..S6, S8, S9, S10)");
        };
    }

    private List<String> algos(String defaults) {
        return Arrays.asList(a.getOrDefault("algorithms", defaults).split(","));
    }

    /** A limiter under test plus what the harness needs to read from it afterwards. */
    private record Built(RateLimiter limiter, RedisCounted redisCalls, Supplier<Map<String, Object>> extra) {}

    private Built build(String algo, RateLimitConfig cfg) {
        String prefix = "bench:" + UUID.randomUUID() + ":";
        return switch (algo) {
            case LUA -> {
                var r = new RedisTokenBucketLimiter(pool, cfg, prefix);
                yield new Built(r, r, Map::of);
            }
            case L1_LUA -> {
                var r = new RedisTokenBucketLimiter(pool, cfg, prefix);
                // Count the hot key's decisions and its store calls separately, so the hot key's own hit ratio can be
                // reported next to the overall one (cold-key traffic can never be served from a reserve).
                AtomicLong hotDecisions = new AtomicLong();
                AtomicLong hotSourceCalls = new AtomicLong();
                TokenSource counting = (key, min, max) -> {
                    if (key.equals("hot")) hotSourceCalls.incrementAndGet();
                    return r.acquire(key, min, max);
                };
                var l1 = new L1CachedRateLimiter(counting, L1Config.of(Integer.parseInt(a.getOrDefault("l1-batch", "100")),
                        Duration.ofMillis(Long.parseLong(a.getOrDefault("l1-ttl-ms", "50")))), Clock.system());
                RateLimiter outer = (key, permits) -> {
                    if (key.equals("hot")) hotDecisions.incrementAndGet();
                    return l1.tryAcquire(key, permits);
                };
                yield new Built(outer, r, () -> {
                    var s = l1.stats();
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("M7_l1_hit_ratio", s.hitRatio());
                    long hd = hotDecisions.get();
                    if (hd > 0) m.put("hot_key_hit_ratio", 1.0 - (double) hotSourceCalls.get() / hd);
                    m.put("l1_permits_fetched", s.permitsFetched());
                    m.put("l1_permits_expired", s.permitsExpired());
                    return m;
                });
            }
            case NON_ATOMIC -> {
                var r = new NonAtomicTokenBucketLimiter(pool, cfg, prefix);
                yield new Built(r, r, Map::of);
            }
            case NAIVE_FIXED -> {
                var r = new NaiveFixedWindowLimiter(pool, cfg, prefix);
                yield new Built(r, r, Map::of);
            }
            default -> throw new IllegalArgumentException("unknown algorithm " + algo);
        };
    }

    // ---- S2 / S3 ----

    private boolean closedLoopSingleKey(String scenario, List<String> algorithms) throws Exception {
        int runs = Integer.parseInt(a.getOrDefault("runs", "5"));
        int clients = Integer.parseInt(a.getOrDefault("clients", "500"));
        double duration = Double.parseDouble(a.getOrDefault("duration", "10"));
        long limit = Long.parseLong(a.getOrDefault("limit", "1000"));
        long burst = Long.parseLong(a.getOrDefault("burst", Long.toString(limit)));
        boolean allPass = true;
        for (String algo : algorithms) {
            for (int run = 1; run <= runs; run++) {
                RateLimitConfig cfg = new RateLimitConfig(limit, Duration.ofMillis((long) (WINDOW_SECONDS * 1000)), burst);
                Built built = build(algo, cfg);
                built.limiter().tryAcquire("warm"); // load script / warm connection on a different key
                var r = ConcurrentKeyScenario.run(built.limiter(), built.redisCalls(), built.extra(), "hot", clients,
                        duration, limit, WINDOW_SECONDS, burst);
                boolean atomic = algo.equals(LUA) || algo.equals(L1_LUA);
                boolean pass = atomic ? r.overAdmission() <= LUA_MAX_EPSILON : r.overAdmission() > BASELINE_MIN_EPSILON;
                allPass &= pass;
                Map<String, Object> config = baseConfig(algo, limit, burst);
                config.put("clients", clients);
                config.put("duration_s", duration);
                config.put("warmup_s", 0);
                config.put("loop", "closed");
                write(scenario, algo, run, config, r.metrics(), pass, null);
                System.out.printf("%s %-24s run %d/%d  admitted=%d ideal=%.0f eps=%+.2f%%  %s%n",
                        scenario, algo, run, runs, r.admitted(), r.ideal(), r.overAdmission() * 100, pass ? "PASS" : "FAIL");
            }
        }
        return allPass;
    }

    // ---- S4 ----

    private boolean steady(String scenario, List<String> algorithms) throws Exception {
        int runs = Integer.parseInt(a.getOrDefault("runs", "5"));
        double rate = Double.parseDouble(a.getOrDefault("rate", "5000"));
        double duration = Double.parseDouble(a.getOrDefault("duration", "20"));
        double warmup = Double.parseDouble(a.getOrDefault("warmup", "5"));
        int keys = Integer.parseInt(a.getOrDefault("keys", "1000"));
        long seed = Long.parseLong(a.getOrDefault("seed", "1"));
        double slo = Double.parseDouble(a.getOrDefault("slo-p99-ms", "5"));
        double maxErr = Double.parseDouble(a.getOrDefault("max-error-rate", "0.001"));
        boolean allPass = true;
        for (String algo : algorithms) {
            for (int run = 1; run <= runs; run++) {
                Built built = build(algo, openLoopLimiterConfig());
                built.limiter().tryAcquire("warm");
                var r = OpenLoopRunner.run(built.limiter(), new OpenLoopRunner.Config(rate, duration, warmup, keys, seed + run),
                        built.redisCalls(), built.extra());
                boolean pass = meets(r, rate, slo, maxErr);
                allPass &= pass;
                Map<String, Object> config = openLoopConfig(algo, rate, duration, warmup, keys, seed + run, slo, maxErr);
                write(scenario, algo, run, config, r.metrics(), pass, null);
                System.out.printf("%s %-24s run %d/%d  rate=%.0f achieved=%.0f p50=%.2f p99=%.2f p99.9=%.2f ms err=%.3f%%  %s%n",
                        scenario, algo, run, runs, rate, r.achievedRps(), (double) r.metrics().get("M4_p50_ms"),
                        r.p99Ms(), (double) r.metrics().get("M4_p999_ms"), r.errorRate() * 100, pass ? "PASS" : "FAIL");
            }
        }
        return allPass;
    }

    // ---- S6 ----

    /** Open loop with a hot key: where an L1 cache should cut Redis calls (M6) and keep most decisions local (M7). */
    private boolean hotKey(String scenario, List<String> algorithms) throws Exception {
        int runs = Integer.parseInt(a.getOrDefault("runs", "5"));
        double rate = Double.parseDouble(a.getOrDefault("rate", "5000"));
        double duration = Double.parseDouble(a.getOrDefault("duration", "20"));
        double warmup = Double.parseDouble(a.getOrDefault("warmup", "5"));
        int keys = Integer.parseInt(a.getOrDefault("keys", "1000"));
        double hotFraction = Double.parseDouble(a.getOrDefault("hot-fraction", "0.8"));
        long limit = Long.parseLong(a.getOrDefault("limit", "10000"));
        long seed = Long.parseLong(a.getOrDefault("seed", "1"));
        double slo = Double.parseDouble(a.getOrDefault("slo-p99-ms", "5"));
        double maxErr = Double.parseDouble(a.getOrDefault("max-error-rate", "0.001"));
        boolean allPass = true;
        for (String algo : algorithms) {
            for (int run = 1; run <= runs; run++) {
                RateLimitConfig cfg = new RateLimitConfig(limit, Duration.ofMillis((long) (WINDOW_SECONDS * 1000)), limit);
                Built built = build(algo, cfg);
                built.limiter().tryAcquire("warm");
                var r = OpenLoopRunner.run(built.limiter(),
                        new OpenLoopRunner.Config(rate, duration, warmup, keys, seed + run, hotFraction),
                        built.redisCalls(), built.extra());
                double calls = (double) r.metrics().get("M6_redis_calls_per_req");
                boolean cached = algo.equals(L1_LUA);
                double hit = cached ? (double) r.metrics().get("M7_l1_hit_ratio") : 0;
                double hotHit = cached ? (double) r.metrics().getOrDefault("hot_key_hit_ratio", 0.0) : 0;
                // PRD S6 (L1 hit > 80%) is judged on the hot key's own hit ratio: the (1 - hotFraction) share of cold
                // keys cannot be served from a reserve, so the overall ratio is capped at hotFraction. The uncached
                // implementation is the baseline and only has to meet the latency SLO.
                boolean pass = meets(r, rate, slo, maxErr) && (!cached || hotHit > 0.80);
                allPass &= pass;
                Map<String, Object> config = openLoopConfig(algo, rate, duration, warmup, keys, seed + run, slo, maxErr);
                config.put("limit", limit);
                config.put("burst", limit);
                config.put("hot_fraction", hotFraction);
                if (cached) {
                    config.put("l1_batch", Integer.parseInt(a.getOrDefault("l1-batch", "100")));
                    config.put("l1_ttl_ms", Long.parseLong(a.getOrDefault("l1-ttl-ms", "50")));
                }
                write(scenario, algo, run, config, r.metrics(), pass, null);
                System.out.printf("%s %-24s run %d/%d  p50=%.2f p99=%.2f ms  redis calls/req=%.3f%s  err=%.3f%%  %s%n",
                        scenario, algo, run, runs, (double) r.metrics().get("M4_p50_ms"), r.p99Ms(), calls,
                        cached ? String.format("  L1 hit=%.1f%% (hot key %.1f%%)", hit * 100, hotHit * 100) : "",
                        r.errorRate() * 100, pass ? "PASS" : "FAIL");
            }
        }
        return allPass;
    }

    // ---- S9 / S10 ----

    /**
     * A scripted fault under open-loop load. S9 SIGKILLs a Redis server and restarts it on the same port; S10 adds
     * latency between the client and a healthy Redis through an in-repo TCP proxy. {@code raw_lua} (no breaker) is the
     * unprotected baseline: the pass criterion for it is that the problem is reproduced. The resilient variants wrap
     * the same Lua limiter in the circuit breaker with a fail policy; their pass criteria follow the policy's contract.
     */
    private boolean chaos(String scenario, boolean kill, List<String> algorithms) throws Exception {
        int runs = Integer.parseInt(a.getOrDefault("runs", "5"));
        double rate = Double.parseDouble(a.getOrDefault("rate", "5000"));
        int keys = Integer.parseInt(a.getOrDefault("keys", "1000"));
        long limit = Long.parseLong(a.getOrDefault("limit", "2"));
        long burst = Long.parseLong(a.getOrDefault("burst", Long.toString(limit)));
        double warmup = Double.parseDouble(a.getOrDefault("warmup", "3"));
        double baseline = Double.parseDouble(a.getOrDefault("baseline", "8"));
        double fault = Double.parseDouble(a.getOrDefault("fault", "8"));
        double recovery = Double.parseDouble(a.getOrDefault("recovery", "12"));
        long bucketMs = Long.parseLong(a.getOrDefault("bucket-ms", "250"));
        int threshold = Integer.parseInt(a.getOrDefault("breaker-threshold", "5"));
        double openS = Double.parseDouble(a.getOrDefault("open-s", "5"));
        long slowMs = Long.parseLong(a.getOrDefault("slow-ms", "100"));
        int socketTimeoutMs = Integer.parseInt(a.getOrDefault("socket-timeout-ms", "300"));
        long latencyMs = Long.parseLong(a.getOrDefault("latency-ms", "200"));
        long seed = Long.parseLong(a.getOrDefault("seed", "1"));
        RateLimitConfig cfg = new RateLimitConfig(limit, Duration.ofMillis((long) (WINDOW_SECONDS * 1000)), burst);
        boolean allPass = true;
        for (String algo : algorithms) {
            for (int run = 1; run <= runs; run++) {
                try (RedisProcess redis = new RedisProcess()) {
                    redis.start();
                    FaultProxy proxy = kill ? null : new FaultProxy("127.0.0.1", redis.port());
                    JedisPoolConfig pc = new JedisPoolConfig();
                    pc.setMaxTotal(512);
                    pc.setMaxIdle(512);
                    pc.setMinIdle(32);
                    pc.setMaxWait(Duration.ofMillis(500));
                    // After a crash every idle pooled connection is dead; without validation each breaker probe would
                    // spend one of them and fail, stretching recovery by one open period per stale connection.
                    pc.setTestOnBorrow(kill);
                    int port = kill ? redis.port() : proxy.port();
                    try (JedisPool chaosPool = new JedisPool(pc, "127.0.0.1", port, socketTimeoutMs)) {
                        String prefix = "chaos:" + UUID.randomUUID() + ":";
                        var lua = new RedisTokenBucketLimiter(chaosPool, cfg, prefix);
                        ResilientRateLimiter resilient = null;
                        RateLimiter limiter = lua;
                        if (!algo.equals(RAW_LUA)) {
                            FailPolicy policy = switch (algo) {
                                case FAIL_OPEN -> FailPolicy.FAIL_OPEN;
                                case FAIL_CLOSED -> FailPolicy.FAIL_CLOSED;
                                case LOCAL_FALLBACK -> FailPolicy.LOCAL_FALLBACK;
                                default -> throw new IllegalArgumentException("unknown algorithm " + algo);
                            };
                            ResilienceConfig rc = new ResilienceConfig(policy, threshold, Duration.ofMillis((long) (openS * 1000)),
                                    kill ? null : Duration.ofMillis(slowMs));
                            RateLimiter local = policy == FailPolicy.LOCAL_FALLBACK ? new TokenBucketLimiter(cfg, Clock.system()) : null;
                            resilient = new ResilientRateLimiter(lua, rc, Clock.system(), local);
                            limiter = resilient;
                        }
                        final ResilientRateLimiter breaker = resilient;
                        limiter.tryAcquire("warm");
                        RateLimiter shadow = new TokenBucketLimiter(cfg, Clock.system());
                        ChaosRunner.Fault f = kill
                                ? new ChaosRunner.Fault() {
                                    public void inject() throws Exception { redis.kill(); }

                                    public void remove() throws Exception { redis.start(); }
                                }
                                : new ChaosRunner.Fault() {
                                    public void inject() { proxy.setLatencyMillis(latencyMs); }

                                    public void remove() { proxy.clearFaults(); }
                                };
                        Map<String, Object> m = ChaosRunner.run(limiter, shadow, f,
                                () -> breaker == null ? "CLOSED" : breaker.state().name(),
                                new ChaosRunner.Config(rate, keys, seed + run, warmup, baseline, fault, recovery, bucketMs));
                        if (breaker != null) {
                            var st = breaker.stats();
                            m.put("breaker_times_opened", st.timesOpened());
                        }
                        boolean pass = chaosPass(algo, kill, m, limit, burst, keys, fault, openS, latencyMs);
                        allPass &= pass;
                        Map<String, Object> config = baseConfig(algo, limit, burst);
                        config.put("loop", "open");
                        config.put("fault", kill ? "sigkill_redis_then_restart" : "latency_ms=" + latencyMs);
                        config.put("rate", rate);
                        config.put("keys", keys);
                        config.put("seed", seed + run);
                        config.put("warmup_s", warmup);
                        config.put("baseline_s", baseline);
                        config.put("fault_s", fault);
                        config.put("recovery_s", recovery);
                        config.put("bucket_ms", bucketMs);
                        config.put("socket_timeout_ms", socketTimeoutMs);
                        if (!algo.equals(RAW_LUA)) {
                            config.put("breaker_threshold", threshold);
                            config.put("breaker_open_s", openS);
                            if (!kill) config.put("slow_call_ms", slowMs);
                        }
                        write(scenario, algo, run, config, m, pass, null);
                        System.out.printf("%s %-26s run %d/%d  avail=%.4f allowed=%.3f over=%d falseRej=%d p50=%.2f p99=%.1f ms  open_after=%d ms  MTTR=%d ms  base misdec=%.4f  %s%n",
                                scenario, algo, run, runs, (double) m.get("M11_availability_fault"),
                                (double) m.get("allowed_rate_fault"), (long) m.get("M13_over_admissions_fault"),
                                (long) m.get("M13_false_rejects_fault"), (double) m.get("M4_p50_ms_fault"),
                                (double) m.get("M4_p99_ms_fault"), (long) m.get("breaker_open_after_ms"),
                                (long) m.get("M12_mttr_ms"), (double) m.get("misdecision_rate_baseline"), pass ? "PASS" : "FAIL");
                    } finally {
                        if (proxy != null) proxy.close();
                    }
                }
            }
        }
        return allPass;
    }

    private static boolean chaosPass(String algo, boolean kill, Map<String, Object> m, long limit, long burst, int keys,
                                     double faultS, double openS, long latencyMs) {
        double avail = (double) m.get("M11_availability_fault");
        double allowedRate = (double) m.get("allowed_rate_fault");
        long allowed = (long) m.get("allowed_fault");
        long mttr = (long) m.get("M12_mttr_ms");
        if (algo.equals(RAW_LUA)) {
            // No protection: the outage must be visible, as failed requests (S9) or as latency near the injected delay (S10).
            return kill ? avail < 0.5 : (double) m.get("M4_p99_ms_fault") >= 0.9 * latencyMs;
        }
        boolean recovered = mttr >= 0 && mttr <= (long) (openS * 1000) + 2000;
        boolean opened = (long) m.get("breaker_open_after_ms") >= 0 && (long) m.get("breaker_open_after_ms") <= 2000;
        // A latency fault is only noticed once slow calls complete, so requests dispatched in that detection window
        // (about one injected latency's worth of traffic) still get the store's real decision: allow some slack there.
        double slack = kill ? 0.01 : 0.05;
        boolean policyHolds = switch (algo) {
            case FAIL_OPEN -> avail >= 0.99 && allowedRate >= 1 - slack;
            case FAIL_CLOSED -> avail >= 0.99 && allowedRate <= slack;
            // Each key may spend its burst, then refills at `limit`/s: the local limiter bounds what the fleet admits.
            case LOCAL_FALLBACK -> avail >= 0.99 && allowed <= 1.1 * (keys * (double) burst + limit * (double) keys * faultS);
            default -> false;
        };
        // During a latency fault most requests must be answered without waiting on the store (breaker open).
        boolean fast = kill || (double) m.get("M4_p50_ms_fault") < 5.0;
        return policyHolds && recovered && opened && fast;
    }

    // ---- S1 ----

    private boolean boundaryBurst(String scenario) throws Exception {
        long limit = Long.parseLong(a.getOrDefault("limit", "100"));
        long windowNanos = 1_000_000_000L;
        int windows = Integer.parseInt(a.getOrDefault("windows", "20"));
        long smallBurst = Math.max(1, limit / 10);
        // name -> (factory, maximum M3 to pass, minimum M3 to pass). The fixed window is the baseline: the bug must show.
        record Variant(String name, java.util.function.Function<Clock, RateLimiter> factory, double max, double min) {}
        RateLimitConfig full = new RateLimitConfig(limit, Duration.ofNanos(windowNanos), limit);
        RateLimitConfig small = new RateLimitConfig(limit, Duration.ofNanos(windowNanos), smallBurst);
        List<Variant> variants = List.of(
                new Variant("fixed_window", c -> new FixedWindowLimiter(full, c), 2.05, 1.8),
                new Variant("sliding_log", c -> new SlidingWindowLogLimiter(full, c), 1.1, 0),
                // An approximation (it assumes the previous window was spread evenly), so it can exceed the limit across a
                // boundary. Reported with the empirically observed bound of these schedules, not a proven one.
                new Variant("sliding_counter", c -> new SlidingWindowCounterLimiter(full, c), 1.55, 0),
                new Variant("token_bucket_burst_eq_limit", c -> new TokenBucketLimiter(full, c), 2.05, 0), // informational
                new Variant("token_bucket_burst_tenth", c -> new TokenBucketLimiter(small, c), 1.1, 0),
                new Variant("leaky_bucket_burst_eq_limit", c -> new LeakyBucketLimiter(full, c), 2.05, 0), // informational
                new Variant("leaky_bucket_burst_tenth", c -> new LeakyBucketLimiter(small, c), 1.1, 0));
        boolean allPass = true;
        for (Variant v : variants) {
            var r = BoundaryBurstScenario.run(v.factory(), limit, windowNanos, windows);
            boolean pass = r.ratio() <= v.max() && r.ratio() >= v.min();
            allPass &= pass;
            Map<String, Object> config = new LinkedHashMap<>();
            config.put("algorithm", v.name());
            config.put("limit", limit);
            config.put("window_s", 1.0);
            config.put("burst", v.name().endsWith("_tenth") ? smallBurst : limit);
            config.put("windows", windows);
            config.put("loop", "deterministic");
            config.put("max_ratio_to_pass", v.max());
            config.put("min_ratio_to_pass", v.min());
            write(scenario, v.name(), 1, config, r.metrics(), pass, null);
            System.out.printf("%s %-30s M3=%.3f (boundary %.3f, refill %.3f, saturated %.3f)  %s%n", scenario, v.name(), r.ratio(),
                    r.boundaryRatio(), r.refillRatio(), r.saturatedRatio(), pass ? "PASS" : "FAIL");
        }
        return allPass;
    }

    // ---- S13 ----

    /**
     * S13: the same Lua token bucket on one Redis, on three Redis instances behind the client-side consistent-hash ring,
     * and on a 3-master Redis Cluster. Open-loop load over many keys (limit never rejects). Reports latency and how the
     * Redis work is spread over the nodes (max/mean of EVALSHA calls per node: 1.0 is perfectly even).
     */
    private boolean topology(String scenario, List<String> algorithms) throws Exception {
        int runs = Integer.parseInt(a.getOrDefault("runs", "5"));
        double rate = Double.parseDouble(a.getOrDefault("rate", "5000"));
        double duration = Double.parseDouble(a.getOrDefault("duration", "20"));
        double warmup = Double.parseDouble(a.getOrDefault("warmup", "5"));
        int keys = Integer.parseInt(a.getOrDefault("keys", "1000"));
        long seed = Long.parseLong(a.getOrDefault("seed", "1"));
        double slo = Double.parseDouble(a.getOrDefault("slo-p99-ms", "5"));
        double maxErr = Double.parseDouble(a.getOrDefault("max-error-rate", "0.001"));
        boolean allPass = true;
        for (String algo : algorithms) {
            for (int run = 1; run <= runs; run++) {
                List<RedisProcess> procs = new ArrayList<>();
                ClusterProcess cluster = null;
                List<JedisPool> pools = new ArrayList<>();
                redis.clients.jedis.JedisCluster jc = null;
                try {
                    RateLimitConfig cfg = openLoopLimiterConfig();
                    String prefix = "topo:" + UUID.randomUUID() + ":";
                    RateLimiter limiter;
                    List<Integer> nodePorts = new ArrayList<>();
                    switch (algo) {
                        case TOPO_SINGLE, TOPO_RING -> {
                            int n = algo.equals(TOPO_SINGLE) ? 1 : 3;
                            var ring = new dev.distlimiter.core.shard.ShardedTokenSource(ConsistentHashRing.DEFAULT_VNODES);
                            RateLimiter only = null;
                            for (int i = 0; i < n; i++) {
                                RedisProcess rp = new RedisProcess();
                                rp.start();
                                procs.add(rp);
                                nodePorts.add(rp.port());
                                JedisPool p = new JedisPool(bigPool(), "127.0.0.1", rp.port(), 5000);
                                pools.add(p);
                                var l = new RedisTokenBucketLimiter(p, cfg, prefix);
                                if (n == 1) only = l;
                                else ring.addShard("node" + i, l);
                            }
                            limiter = n == 1 ? only : ring;
                        }
                        case TOPO_CLUSTER -> {
                            cluster = new ClusterProcess(3);
                            nodePorts.addAll(cluster.ports());
                            var nodes = new java.util.HashSet<redis.clients.jedis.HostAndPort>();
                            nodes.add(new redis.clients.jedis.HostAndPort("127.0.0.1", cluster.ports().get(0)));
                            var poolCfg = new org.apache.commons.pool2.impl.GenericObjectPoolConfig<redis.clients.jedis.Connection>();
                            poolCfg.setMaxTotal(512);
                            poolCfg.setMaxIdle(512);
                            poolCfg.setMinIdle(32);
                            poolCfg.setMaxWait(Duration.ofSeconds(30));
                            jc = new redis.clients.jedis.JedisCluster(nodes,
                                    redis.clients.jedis.DefaultJedisClientConfig.builder().socketTimeoutMillis(5000).build(), 5, poolCfg);
                            limiter = new dev.distlimiter.redis.ClusterTokenBucketLimiter(jc, cfg, prefix);
                        }
                        default -> throw new IllegalArgumentException("unknown algorithm " + algo);
                    }
                    for (int i = 0; i < 300; i++) limiter.tryAcquire("warm" + i); // loads the script on every node
                    long[] before = evalCalls(nodePorts);
                    RedisCounted counter = limiter instanceof RedisCounted rc ? rc : null;
                    var r = OpenLoopRunner.run(limiter, new OpenLoopRunner.Config(rate, duration, warmup, keys, seed + run), counter, Map::of);
                    long[] after = evalCalls(nodePorts);
                    double sum = 0, max = 0;
                    for (int i = 0; i < after.length; i++) {
                        double d = after[i] - before[i];
                        sum += d;
                        max = Math.max(max, d);
                    }
                    Map<String, Object> metrics = new LinkedHashMap<>(r.metrics());
                    metrics.put("node_load_max_over_mean", sum == 0 ? 0 : max / (sum / after.length));
                    metrics.put("nodes", nodePorts.size());
                    boolean pass = meets(r, rate, slo, maxErr);
                    allPass &= pass;
                    Map<String, Object> config = openLoopConfig(algo, rate, duration, warmup, keys, seed + run, slo, maxErr);
                    config.put("nodes", nodePorts.size());
                    write(scenario, algo, run, config, metrics, pass, null);
                    System.out.printf("%s %-26s run %d/%d  rate=%.0f achieved=%.0f p50=%.3f p99=%.2f p99.9=%.2f ms err=%.3f%% node load max/mean=%.2f  %s%n",
                            scenario, algo, run, runs, rate, r.achievedRps(), (double) r.metrics().get("M4_p50_ms"), r.p99Ms(),
                            (double) r.metrics().get("M4_p999_ms"), r.errorRate() * 100,
                            (double) metrics.get("node_load_max_over_mean"), pass ? "PASS" : "FAIL");
                } finally {
                    if (jc != null) jc.close();
                    for (JedisPool p : pools) p.close();
                    for (RedisProcess rp : procs) rp.close();
                    if (cluster != null) cluster.close();
                }
            }
        }
        return allPass;
    }

    private static JedisPoolConfig bigPool() {
        JedisPoolConfig pc = new JedisPoolConfig();
        pc.setMaxTotal(520);
        pc.setMaxIdle(520);
        pc.setMinIdle(32);
        pc.setMaxWait(Duration.ofSeconds(30));
        return pc;
    }

    /** EVALSHA + EVAL calls served by each node so far (from INFO commandstats). */
    private static long[] evalCalls(List<Integer> ports) {
        long[] out = new long[ports.size()];
        for (int i = 0; i < out.length; i++) {
            try (Jedis j = new Jedis("127.0.0.1", ports.get(i))) {
                for (String line : j.info("commandstats").split("\\r?\\n")) {
                    if (line.startsWith("cmdstat_evalsha:") || line.startsWith("cmdstat_eval:")) {
                        out[i] += Long.parseLong(line.substring(line.indexOf("calls=") + 6, line.indexOf(',')));
                    }
                }
            }
        }
        return out;
    }

    // ---- S14 ----

    /**
     * S14: what the Spring filter adds to an HTTP request. The same one-endpoint service runs with no filter, with the
     * filter over an in-process limiter, and with the filter over the Redis limiter; open-loop HTTP load over a real
     * socket (latency from intended send time), limit high enough that nothing is rejected, so every request pays the
     * full decision cost. The difference to {@code http_no_filter} is the cost of the service layer.
     */
    private boolean serviceOverhead(String scenario, List<String> algorithms) throws Exception {
        int runs = Integer.parseInt(a.getOrDefault("runs", "5"));
        double rate = Double.parseDouble(a.getOrDefault("rate", "2000"));
        double duration = Double.parseDouble(a.getOrDefault("duration", "20"));
        double warmup = Double.parseDouble(a.getOrDefault("warmup", "5"));
        int keys = Integer.parseInt(a.getOrDefault("keys", "200"));
        long seed = Long.parseLong(a.getOrDefault("seed", "1"));
        double slo = Double.parseDouble(a.getOrDefault("slo-p99-ms", "20"));
        String[] hp = a.getOrDefault("redis", "127.0.0.1:6379").split(":");
        boolean allPass = true;
        for (String algo : algorithms) {
            for (int run = 1; run <= runs; run++) {
                List<String> props = new ArrayList<>(List.of("distlimiter.limit=1000000", "distlimiter.window=1s"));
                switch (algo) {
                    case HTTP_PLAIN -> props.add("distlimiter.enabled=false");
                    case HTTP_FILTER_LOCAL -> props.add("distlimiter.enabled=true");
                    case HTTP_FILTER_REDIS -> props.addAll(List.of("distlimiter.store.host=" + hp[0], "distlimiter.store.port=" + hp[1],
                            "distlimiter.store.timeout=1s", "distlimiter.store.max-connections=256"));
                    default -> throw new IllegalArgumentException("unknown algorithm " + algo);
                }
                try (var ctx = ServiceApp.start(props.toArray(new String[0]))) {
                    java.net.http.HttpClient client = java.net.http.HttpClient.newBuilder()
                            .version(java.net.http.HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(2)).build();
                    String base = "http://127.0.0.1:" + ServiceApp.port(ctx) + "/hello";
                    RateLimiter http = (key, permits) -> {
                        try {
                            var resp = client.send(java.net.http.HttpRequest.newBuilder(java.net.URI.create(base))
                                    .header("X-API-Key", key).GET().build(), java.net.http.HttpResponse.BodyHandlers.discarding());
                            if (resp.statusCode() == 200) return dev.distlimiter.core.Decision.allow(0);
                            if (resp.statusCode() == 429) return dev.distlimiter.core.Decision.deny(1);
                            throw new IllegalStateException("HTTP " + resp.statusCode());
                        } catch (java.io.IOException e) {
                            throw new IllegalStateException(e);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(e);
                        }
                    };
                    for (int i = 0; i < 200; i++) http.tryAcquire("warm" + i); // connections, JIT, class loading
                    var r = OpenLoopRunner.run(http, new OpenLoopRunner.Config(rate, duration, warmup, keys, seed + run), null, Map::of);
                    // Validity check: with the filter on, every request must have been decided (and none denied).
                    Map<String, Object> metrics = new LinkedHashMap<>(r.metrics());
                    boolean filtered = !algo.equals(HTTP_PLAIN);
                    boolean valid = true;
                    if (filtered) {
                        var fm = ctx.getBean(dev.distlimiter.spring.RateLimitMetrics.class);
                        metrics.put("filter_decisions", fm.allowed() + fm.denied());
                        metrics.put("filter_denied", fm.denied());
                        valid = fm.allowed() + fm.denied() >= ((Number) r.metrics().get("measured_requests")).longValue() && fm.denied() == 0;
                    }
                    boolean pass = valid && meets(r, rate, slo, 0.001);
                    allPass &= pass;
                    Map<String, Object> config = baseConfig(algo, 1_000_000, 1_000_000);
                    config.put("loop", "open_http");
                    config.put("rate", rate);
                    config.put("duration_s", duration);
                    config.put("warmup_s", warmup);
                    config.put("keys", keys);
                    config.put("seed", seed + run);
                    config.put("slo_p99_ms", slo);
                    write(scenario, algo, run, config, metrics, pass, null);
                    System.out.printf("%s %-32s run %d/%d  achieved=%.0f p50=%.3f p99=%.2f p99.9=%.2f ms err=%.3f%%  %s%n", scenario, algo,
                            run, runs, r.achievedRps(), (double) r.metrics().get("M4_p50_ms"), r.p99Ms(),
                            (double) r.metrics().get("M4_p999_ms"), r.errorRate() * 100, pass ? "PASS" : "FAIL");
                }
            }
        }
        return allPass;
    }

    // ---- M2 ----

    /**
     * M2: requests rejected although the rule says they should be allowed. One client paces requests on a single
     * connection at 90% of the limit, so nothing races and nothing queues: every request is expected to be allowed, and
     * every rejection is a false reject. Two keys are used in turn so the check is not tied to one bucket.
     */
    private boolean falseRejects(String scenario) throws Exception {
        int runs = Integer.parseInt(a.getOrDefault("runs", "5"));
        long limit = Long.parseLong(a.getOrDefault("limit", "100"));
        long burst = Long.parseLong(a.getOrDefault("burst", "10"));
        double seconds = Double.parseDouble(a.getOrDefault("duration", "20"));
        double fraction = Double.parseDouble(a.getOrDefault("load-fraction", "0.9"));
        boolean allPass = true;
        for (int run = 1; run <= runs; run++) {
            RateLimitConfig cfg = new RateLimitConfig(limit, Duration.ofSeconds(1), burst);
            var lua = new RedisTokenBucketLimiter(pool, cfg, "m2:" + UUID.randomUUID() + ":");
            lua.tryAcquire("warm");
            long gap = (long) (1e9 / (limit * fraction * 2)); // two keys share the rate, each gets fraction * limit
            long deadline = System.nanoTime() + (long) (seconds * 1e9);
            long next = System.nanoTime();
            long total = 0, rejected = 0;
            for (long i = 0; System.nanoTime() < deadline; i++) {
                next += gap;
                long wait;
                while ((wait = next - System.nanoTime()) > 0) java.util.concurrent.locks.LockSupport.parkNanos(wait);
                total++;
                if (!lua.tryAcquire(i % 2 == 0 ? "a" : "b").allowed()) rejected++;
            }
            double rate = total == 0 ? 0 : (double) rejected / total;
            boolean pass = rate <= 0.005; // PRD M2 target
            allPass &= pass;
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("M2_false_reject_rate", rate);
            m.put("requests", total);
            m.put("false_rejects", rejected);
            Map<String, Object> config = baseConfig(LUA, limit, burst);
            config.put("loop", "paced_single_client");
            config.put("load_fraction", fraction);
            config.put("duration_s", seconds);
            write(scenario, LUA, run, config, m, pass, null);
            System.out.printf("%s %s run %d/%d  requests=%d false rejects=%d (%.4f%%)  %s%n", scenario, LUA, run, runs, total,
                    rejected, rate * 100, pass ? "PASS" : "FAIL");
        }
        return allPass;
    }

    // ---- M14 ----

    /** M14: bytes of Redis memory per bucket key, by MEMORY USAGE and by the change in used_memory. */
    private boolean memoryPerKey(String scenario) throws Exception {
        int runs = Integer.parseInt(a.getOrDefault("runs", "5"));
        int keys = Integer.parseInt(a.getOrDefault("keys", "100000"));
        double budget = Double.parseDouble(a.getOrDefault("budget-bytes", "100"));
        boolean allPass = true;
        for (String algo : List.of(LUA, NAIVE_FIXED)) {
            for (int run = 1; run <= runs; run++) {
                RateLimitConfig cfg = new RateLimitConfig(1000, Duration.ofSeconds(1), 1000);
                String prefix = "m:"; // short on purpose: MEMORY USAGE counts the key name, and real keys are short too
                RateLimiter limiter = algo.equals(LUA) ? new RedisTokenBucketLimiter(pool, cfg, prefix)
                        : new NaiveFixedWindowLimiter(pool, cfg, prefix);
                limiter.tryAcquire("warm");
                try (Jedis j = pool.getResource()) {
                    long before = usedMemory(j);
                    for (int i = 0; i < keys; i++) limiter.tryAcquire("u" + i);
                    long after = usedMemory(j);
                    long sum = 0;
                    int sampled = 0;
                    String cursor = redis.clients.jedis.params.ScanParams.SCAN_POINTER_START;
                    var sp = new redis.clients.jedis.params.ScanParams().match(prefix + "*").count(1000);
                    do {
                        var res = j.scan(cursor, sp);
                        for (String k : res.getResult()) {
                            Long bytes = j.memoryUsage(k);
                            if (bytes != null && sampled < 2000) {
                                sum += bytes;
                                sampled++;
                            }
                        }
                        cursor = res.getCursor();
                    } while (!"0".equals(cursor) && sampled < 2000);
                    if (sampled == 0) throw new IllegalStateException("no keys found under " + prefix);
                    double perKeyUsage = (double) sum / sampled;
                    double perKeyDelta = (double) (after - before) / keys;
                    boolean pass = algo.equals(LUA) ? perKeyUsage <= budget : true; // the baseline is for comparison only
                    allPass &= pass;
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("M14_bytes_per_key_memory_usage", perKeyUsage);
                    m.put("M14_bytes_per_key_used_memory_delta", perKeyDelta);
                    Map<String, Object> config = baseConfig(algo, 1000, 1000);
                    config.put("loop", "none");
                    config.put("keys", keys);
                    config.put("key_name_bytes_avg", (prefix + "u" + (keys / 2)).length());
                    config.put("budget_bytes", budget);
                    write(scenario, algo, run, config, m, pass, null);
                    System.out.printf("%s %-24s run %d/%d  MEMORY USAGE %.1f B/key, used_memory delta %.1f B/key  %s%n",
                            scenario, algo, run, runs, perKeyUsage, perKeyDelta, pass ? "PASS" : "FAIL");
                    String c2 = redis.clients.jedis.params.ScanParams.SCAN_POINTER_START;
                    do {
                        var res = j.scan(c2, new redis.clients.jedis.params.ScanParams().match(prefix + "*").count(5000));
                        if (!res.getResult().isEmpty()) j.del(res.getResult().toArray(new String[0]));
                        c2 = res.getCursor();
                    } while (!"0".equals(c2));
                }
            }
        }
        return allPass;
    }

    private static long usedMemory(Jedis j) {
        for (String line : j.info("memory").split("\\r?\\n")) {
            if (line.startsWith("used_memory:")) return Long.parseLong(line.substring("used_memory:".length()).trim());
        }
        throw new IllegalStateException("used_memory not reported");
    }

    // ---- S11 ----

    /**
     * S11: the rule is changed under load. The fault script raises the limit with {@code reconfigure}; nothing is
     * restarted. Pass: no request fails in any phase (zero dropped), and the share of requests allowed moves from the old
     * rule's value to the new rule's.
     */
    private boolean hotReload(String scenario) throws Exception {
        int runs = Integer.parseInt(a.getOrDefault("runs", "5"));
        double rate = Double.parseDouble(a.getOrDefault("rate", "5000"));
        int keys = Integer.parseInt(a.getOrDefault("keys", "1000"));
        long oldLimit = Long.parseLong(a.getOrDefault("limit", "2"));
        long newLimit = Long.parseLong(a.getOrDefault("new-limit", "4"));
        double perKeyRate = rate / keys;
        boolean allPass = true;
        for (int run = 1; run <= runs; run++) {
            RateLimitConfig oldCfg = new RateLimitConfig(oldLimit, Duration.ofSeconds(1), oldLimit);
            RateLimitConfig newCfg = new RateLimitConfig(newLimit, Duration.ofSeconds(1), newLimit);
            var lua = new RedisTokenBucketLimiter(pool, oldCfg, "s11:" + UUID.randomUUID() + ":");
            lua.tryAcquire("warm");
            ChaosRunner.Fault reload = new ChaosRunner.Fault() {
                public void inject() { lua.reconfigure(newCfg); }

                public void remove() { /* the new rule stays */ }
            };
            // The shadow limiter keeps the old rule, so misdecision counts here are the rule change itself, not errors.
            Map<String, Object> m = ChaosRunner.run(lua, new dev.distlimiter.core.algo.TokenBucketLimiter(oldCfg, Clock.system()),
                    reload, () -> "CLOSED", new ChaosRunner.Config(rate, keys, 100 + run, 3, 6, 6, 4, 250));
            double before = (double) m.get("allowed_rate_baseline");
            double after = (double) m.get("allowed_rate_fault");
            double expectedBefore = Math.min(1.0, oldLimit / perKeyRate);
            double expectedAfter = Math.min(1.0, newLimit / perKeyRate);
            boolean zeroDropped = (double) m.get("error_rate_baseline") == 0 && (double) m.get("M11_availability_fault") == 1.0
                    && (double) m.get("error_rate_recovery") == 0;
            boolean followed = Math.abs(before - expectedBefore) < 0.1 && Math.abs(after - expectedAfter) < 0.1;
            boolean pass = zeroDropped && followed;
            allPass &= pass;
            m.put("expected_allowed_rate_before", expectedBefore);
            m.put("expected_allowed_rate_after", expectedAfter);
            Map<String, Object> config = baseConfig(LUA, oldLimit, oldLimit);
            config.put("new_limit", newLimit);
            config.put("loop", "open");
            config.put("rate", rate);
            config.put("keys", keys);
            write(scenario, LUA, run, config, m, pass, null);
            System.out.printf("%s run %d/%d  allowed before=%.3f (expected %.3f) after=%.3f (expected %.3f)  errors base/fault/recovery=%.4f/%.4f/%.4f  %s%n",
                    scenario, run, runs, before, expectedBefore, after, expectedAfter, (double) m.get("error_rate_baseline"),
                    1.0 - (double) m.get("M11_availability_fault"), (double) m.get("error_rate_recovery"), pass ? "PASS" : "FAIL");
        }
        return allPass;
    }

    // ---- S8 ----

    /** The vnode count recommended as the default; only this configuration (and the baseline) gates the exit code. */
    private static final int GATE_VNODES = ConsistentHashRing.DEFAULT_VNODES;
    private static final double MAX_RELATIVE_ERROR = 0.10; // PRD M10: within 10% of ideal

    private boolean reshard(String scenario) throws Exception {
        int runs = Integer.parseInt(a.getOrDefault("runs", "5"));
        int keys = Integer.parseInt(a.getOrDefault("keys", "200000"));
        long seed = Long.parseLong(a.getOrDefault("seed", "1"));
        int[] nodeCounts = Arrays.stream(a.getOrDefault("nodes", "4,8,16").split(",")).mapToInt(Integer::parseInt).toArray();
        int[] vnodeCounts = Arrays.stream(a.getOrDefault("vnodes", "16,64,256,1024").split(",")).mapToInt(Integer::parseInt).toArray();
        boolean allPass = true;
        for (int nodes : nodeCounts) {
            List<int[]> variants = new ArrayList<>();
            variants.add(new int[]{0}); // 0 = modulo baseline
            for (int v : vnodeCounts) variants.add(new int[]{v});
            for (int[] variant : variants) {
                int vnodes = variant[0];
                boolean consistent = vnodes > 0;
                String algo = consistent ? "consistent_hash_n" + nodes + "_v" + vnodes : "modulo_hash_n" + nodes;
                for (int run = 1; run <= runs; run++) {
                    var r = ReshardScenario.run(consistent, nodes, Math.max(vnodes, 1), keys, seed, run);
                    double errAdd = (double) r.metrics().get("M10_relative_error_add");
                    double errRemove = (double) r.metrics().get("M10_relative_error_remove");
                    boolean pass = consistent
                            ? Math.abs(errAdd) <= MAX_RELATIVE_ERROR && Math.abs(errRemove) <= MAX_RELATIVE_ERROR
                            : (double) r.metrics().get("M10_key_movement_add") > 2 * (double) r.metrics().get("M10_ideal_add");
                    if (!consistent || vnodes == GATE_VNODES) allPass &= pass;
                    Map<String, Object> config = new LinkedHashMap<>();
                    config.put("algorithm", algo);
                    config.put("nodes", nodes);
                    config.put("vnodes", consistent ? vnodes : 0);
                    config.put("keys", keys);
                    config.put("seed", seed);
                    config.put("loop", "none");
                    config.put("max_relative_error", MAX_RELATIVE_ERROR);
                    write(scenario, algo, run, config, r.metrics(), pass, null);
                    if (run == runs) {
                        System.out.printf("%s %-26s add: moved=%.2f%% (ideal %.2f%%, err %+.1f%%)  remove: moved=%.2f%% (err %+.1f%%)  max/mean=%.2f  %s%n",
                                scenario, algo, 100 * (double) r.metrics().get("M10_key_movement_add"),
                                100 * (double) r.metrics().get("M10_ideal_add"), 100 * errAdd,
                                100 * (double) r.metrics().get("M10_key_movement_remove"), 100 * errRemove,
                                (double) r.metrics().get("balance_max_over_mean"), pass ? "PASS" : "n/a-or-FAIL");
                    }
                }
            }
        }
        return allPass;
    }

    // ---- S5 ----

    private boolean stepLoad(String scenario, List<String> algorithms) throws Exception {
        int runs = Integer.parseInt(a.getOrDefault("runs", "5"));
        double[] rates = Arrays.stream(a.getOrDefault("rates", "2000,5000,10000,15000,20000,30000,40000,60000").split(","))
                .mapToDouble(Double::parseDouble).toArray();
        double stepDuration = Double.parseDouble(a.getOrDefault("step-duration", "8"));
        double stepWarmup = Double.parseDouble(a.getOrDefault("step-warmup", "2"));
        int keys = Integer.parseInt(a.getOrDefault("keys", "1000"));
        long seed = Long.parseLong(a.getOrDefault("seed", "1"));
        double slo = Double.parseDouble(a.getOrDefault("slo-p99-ms", "5"));
        double maxErr = Double.parseDouble(a.getOrDefault("max-error-rate", "0.001"));
        boolean allPass = true;
        for (String algo : algorithms) {
            for (int run = 1; run <= runs; run++) {
                List<Map<String, Object>> steps = new ArrayList<>();
                double knee = 0;
                boolean broke = false;
                for (double rate : rates) {
                    Built built = build(algo, openLoopLimiterConfig()); // fresh keys and counters per step
                    built.limiter().tryAcquire("warm");
                    var r = OpenLoopRunner.run(built.limiter(), new OpenLoopRunner.Config(rate, stepDuration, stepWarmup, keys, seed + run),
                            built.redisCalls(), built.extra());
                    boolean ok = meets(r, rate, slo, maxErr);
                    Map<String, Object> step = new LinkedHashMap<>(r.metrics());
                    step.put("meets_slo", ok);
                    steps.add(step);
                    System.out.printf("%s %-24s run %d/%d  offered=%.0f achieved=%.0f p99=%.2f ms err=%.3f%%  %s%n",
                            scenario, algo, run, runs, rate, r.achievedRps(), r.p99Ms(), r.errorRate() * 100,
                            ok ? "ok" : "SLO BROKEN");
                    if (!ok) {
                        broke = true;
                        break;
                    }
                    knee = rate;
                }
                Map<String, Object> metrics = new LinkedHashMap<>();
                metrics.put("M5_throughput_rps", knee);
                metrics.put("knee_found", broke);
                boolean pass = knee > 0;
                allPass &= pass;
                Map<String, Object> config = openLoopConfig(algo, 0, stepDuration, stepWarmup, keys, seed + run, slo, maxErr);
                config.remove("rate");
                config.put("rates", rates);
                config.put("step_duration_s", stepDuration);
                config.put("step_warmup_s", stepWarmup);
                config.remove("duration_s");
                config.remove("warmup_s");
                write(scenario, algo, run, config, metrics, pass, steps);
                System.out.printf("%s %-24s run %d/%d  knee=%.0f rps%s%n", scenario, algo, run, runs, knee,
                        broke ? "" : " (SLO never broken: knee is a lower bound, raise --rates)");
            }
        }
        return allPass;
    }

    // ---- helpers ----

    private static boolean meets(OpenLoopRunner.Result r, double rate, double sloMs, double maxErr) {
        return r.p99Ms() < sloMs && r.errorRate() <= maxErr && r.achievedRps() >= MIN_ACHIEVED_FRACTION * rate;
    }

    private static RateLimitConfig openLoopLimiterConfig() {
        return new RateLimitConfig(OPEN_LOOP_LIMIT, Duration.ofSeconds(1), OPEN_LOOP_LIMIT);
    }

    private Map<String, Object> baseConfig(String algo, long limit, long burst) {
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("algorithm", algo);
        config.put("limit", limit);
        config.put("burst", burst);
        config.put("window_s", WINDOW_SECONDS);
        return config;
    }

    private Map<String, Object> openLoopConfig(String algo, double rate, double duration, double warmup, int keys,
                                               long seed, double slo, double maxErr) {
        Map<String, Object> config = baseConfig(algo, OPEN_LOOP_LIMIT, OPEN_LOOP_LIMIT);
        config.put("loop", "open");
        config.put("rate", rate);
        config.put("duration_s", duration);
        config.put("warmup_s", warmup);
        config.put("keys", keys);
        config.put("seed", seed);
        config.put("slo_p99_ms", slo);
        config.put("max_error_rate", maxErr);
        return config;
    }

    private void write(String scenario, String algo, int run, Map<String, Object> config, Map<String, Object> metrics,
                       boolean pass, List<Map<String, Object>> steps) throws Exception {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("scenario", scenario);
        result.put("git_sha", sha);
        result.put("timestamp", Instant.now().toString());
        result.put("env", env);
        result.put("config", config);
        result.put("metrics", metrics);
        if (steps != null) result.put("steps", steps);
        result.put("pass", pass);
        result.put("run", run);
        mapper.writeValue(out.resolve(scenario + "_" + algo + "_run" + run + ".json").toFile(), result);
    }

    private static Map<String, String> parse(String[] argv) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < argv.length; i++) {
            if (!argv[i].startsWith("--") || i + 1 >= argv.length)
                throw new IllegalArgumentException("bad argument: " + argv[i]);
            m.put(argv[i].substring(2), argv[++i]);
        }
        return m;
    }
}

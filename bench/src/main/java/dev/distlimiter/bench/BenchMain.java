package dev.distlimiter.bench;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import dev.distlimiter.core.RateLimitConfig;
import dev.distlimiter.core.Clock;
import dev.distlimiter.core.RateLimiter;
import dev.distlimiter.core.TokenSource;
import dev.distlimiter.core.l1.L1CachedRateLimiter;
import dev.distlimiter.core.l1.L1Config;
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
            case "S2" -> closedLoopSingleKey(label, algos(LUA + "," + L1_LUA));
            case "S3" -> closedLoopSingleKey(label, algos(NON_ATOMIC + "," + LUA));
            case "S4" -> steady(label, algos(LUA + "," + NAIVE_FIXED + "," + NON_ATOMIC));
            case "S5" -> stepLoad(label, algos(LUA));
            case "S6" -> hotKey(label, algos(LUA + "," + L1_LUA));
            case "S8" -> reshard(label);
            default -> throw new IllegalArgumentException("unsupported scenario " + scenario + " (S2, S3, S4, S5, S6, S8)");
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

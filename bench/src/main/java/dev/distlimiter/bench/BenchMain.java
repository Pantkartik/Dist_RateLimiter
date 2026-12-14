package dev.distlimiter.bench;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import dev.distlimiter.core.RateLimitConfig;
import dev.distlimiter.core.RateLimiter;
import dev.distlimiter.redis.NonAtomicTokenBucketLimiter;
import dev.distlimiter.redis.RedisTokenBucketLimiter;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Usage: BenchMain --scenario S2|S3 [--runs 5] [--out results] [--redis host:port]
 *                  [--clients 500] [--duration 10] [--limit 1000] [--burst 1000]
 * Writes one JSON file per run and algorithm (schema: PRD 7.2.1 plus algorithm/pass fields).
 */
public final class BenchMain {

    private static final double WINDOW_SECONDS = 1.0;
    private static final double LUA_MAX_EPSILON = 0.01;       // S2/S3 pass criterion for the Lua limiter
    private static final double BASELINE_MIN_EPSILON = 0.05;  // S3: the race must be reproduced

    public static void main(String[] argv) throws Exception {
        Map<String, String> a = parse(argv);
        String scenario = a.getOrDefault("scenario", "S2");
        int runs = Integer.parseInt(a.getOrDefault("runs", "5"));
        int clients = Integer.parseInt(a.getOrDefault("clients", "500"));
        double duration = Double.parseDouble(a.getOrDefault("duration", "10"));
        long limit = Long.parseLong(a.getOrDefault("limit", "1000"));
        long burst = Long.parseLong(a.getOrDefault("burst", Long.toString(limit)));
        Path out = Path.of(a.getOrDefault("out", "results"));
        String[] hp = a.getOrDefault("redis", "127.0.0.1:6379").split(":");

        List<String> algorithms = switch (scenario) {
            case "S2" -> List.of("lua_token_bucket");
            case "S3" -> List.of("non_atomic_get_set", "lua_token_bucket");
            default -> throw new IllegalArgumentException("unsupported scenario " + scenario + " (S2, S3)");
        };

        JedisPoolConfig pc = new JedisPoolConfig();
        pc.setMaxTotal(clients + 8);
        pc.setMaxIdle(clients + 8);
        pc.setMinIdle(Math.min(clients, 64));
        pc.setMaxWait(Duration.ofSeconds(30));
        try (JedisPool pool = new JedisPool(pc, hp[0], Integer.parseInt(hp[1]), 5000)) {
            Map<String, Object> env;
            try (Jedis j = pool.getResource()) {
                env = Environment.capture(j);
            }
            String sha = Environment.gitSha();
            Files.createDirectories(out);
            ObjectMapper mapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
            boolean allPass = true;

            for (String algo : algorithms) {
                for (int run = 1; run <= runs; run++) {
                    String prefix = "bench:" + UUID.randomUUID() + ":";
                    RateLimitConfig cfg = new RateLimitConfig(limit, Duration.ofMillis((long) (WINDOW_SECONDS * 1000)), burst);
                    RateLimiter limiter = switch (algo) {
                        case "lua_token_bucket" -> new RedisTokenBucketLimiter(pool, cfg, prefix);
                        default -> new NonAtomicTokenBucketLimiter(pool, cfg, prefix);
                    };
                    limiter.tryAcquire("warm"); // load script / warm connection on a different key
                    var r = ConcurrentKeyScenario.run(limiter, "hot", clients, duration, limit, WINDOW_SECONDS, burst);

                    boolean pass = algo.equals("lua_token_bucket")
                            ? r.overAdmission() <= LUA_MAX_EPSILON
                            : r.overAdmission() > BASELINE_MIN_EPSILON;
                    allPass &= pass;

                    Map<String, Object> config = new LinkedHashMap<>();
                    config.put("algorithm", algo);
                    config.put("limit", limit);
                    config.put("burst", burst);
                    config.put("window_s", WINDOW_SECONDS);
                    config.put("clients", clients);
                    config.put("duration_s", duration);
                    config.put("warmup_s", 0);
                    config.put("loop", "closed");
                    Map<String, Object> result = new LinkedHashMap<>();
                    result.put("scenario", scenario);
                    result.put("git_sha", sha);
                    result.put("timestamp", Instant.now().toString());
                    result.put("env", env);
                    result.put("config", config);
                    result.put("metrics", r.metrics());
                    result.put("pass", pass);
                    result.put("run", run);

                    Path file = out.resolve(scenario + "_" + algo + "_run" + run + ".json");
                    mapper.writeValue(file.toFile(), result);
                    System.out.printf("%s %-20s run %d/%d  admitted=%d ideal=%.0f eps=%+.2f%%  %s%n",
                            scenario, algo, run, runs, r.admitted(), r.ideal(), r.overAdmission() * 100,
                            pass ? "PASS" : "FAIL");
                }
            }
            System.exit(allPass ? 0 : 1);
        }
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

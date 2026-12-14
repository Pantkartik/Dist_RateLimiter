package dev.distlimiter.redis;

import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimitConfig;
import dev.distlimiter.core.RateLimiter;
import dev.distlimiter.core.TokenSource;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.exceptions.JedisNoScriptException;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Token bucket whose read-modify-write runs inside a single Redis Lua script, so concurrent
 * clients on any number of limiter nodes cannot lose updates. One Redis round trip per decision.
 */
public final class RedisTokenBucketLimiter implements RateLimiter, TokenSource, RedisCounted {

    private static final String SCRIPT = loadScript();

    static String script() {
        return SCRIPT;
    }

    private final JedisPool pool;
    private volatile RateLimitConfig config;
    private final String keyPrefix;
    private volatile List<String> staticArgs;
    private final AtomicLong calls = new AtomicLong();
    private volatile String sha;

    public RedisTokenBucketLimiter(JedisPool pool, RateLimitConfig config, String keyPrefix) {
        this.pool = Objects.requireNonNull(pool, "pool");
        this.config = Objects.requireNonNull(config, "config");
        this.keyPrefix = Objects.requireNonNull(keyPrefix, "keyPrefix");
        this.staticArgs = argsOf(config);
    }

    private static List<String> argsOf(RateLimitConfig config) {
        return List.of(
                Long.toString(config.limit()),
                Long.toString(config.window().toNanos() / 1000L),
                Long.toString(config.burst()));
    }

    /**
     * Changes the limit and burst for subsequent calls, without dropping or restarting anything. Buckets already in
     * Redis keep their tokens: a lower burst trims a fuller bucket on its next use, a higher one lets it refill further.
     * The window must stay the same, because stored tokens are scaled by it.
     */
    public void reconfigure(RateLimitConfig next) {
        Objects.requireNonNull(next, "next");
        if (!next.window().equals(config.window())) {
            throw new IllegalArgumentException("the window cannot change while buckets exist: stored tokens are scaled by it");
        }
        this.staticArgs = argsOf(next);
        this.config = next;
    }

    @Override
    public Decision tryAcquire(String key, int permits) {
        Grant g = acquire(key, permits, permits);
        return g.isGranted() ? Decision.allow(g.remaining()) : Decision.deny(g.retryAfterMs());
    }

    /** One round trip: takes between {@code minPermits} and {@code maxPermits}, or nothing. */
    @Override
    public Grant acquire(String key, int minPermits, int maxPermits) {
        if (key == null) throw new IllegalArgumentException("key must not be null");
        if (minPermits <= 0) throw new IllegalArgumentException("permits must be > 0");
        if (maxPermits < minPermits) throw new IllegalArgumentException("maxPermits must be >= minPermits");
        List<String> keys = List.of(keyPrefix + key);
        List<String> fixed = staticArgs; // one consistent snapshot even if reconfigure() runs concurrently
        List<String> args = List.of(fixed.get(0), fixed.get(1), fixed.get(2),
                Integer.toString(minPermits), Integer.toString(maxPermits));
        try (Jedis jedis = pool.getResource()) {
            calls.incrementAndGet();
            Object res;
            try {
                if (sha == null) sha = jedis.scriptLoad(SCRIPT);
                res = jedis.evalsha(sha, keys, args);
            } catch (JedisNoScriptException e) { // Redis restarted or SCRIPT FLUSH
                sha = jedis.scriptLoad(SCRIPT);
                res = jedis.evalsha(sha, keys, args);
            }
            @SuppressWarnings("unchecked")
            List<Long> r = (List<Long>) res;
            return r.get(0) > 0 ? Grant.of(r.get(0).intValue(), r.get(1)) : Grant.none(r.get(2));
        }
    }

    @Override
    public long redisCalls() {
        return calls.get();
    }

    public RateLimitConfig config() {
        return config;
    }

    private static String loadScript() {
        try (InputStream in = RedisTokenBucketLimiter.class.getResourceAsStream("/lua/token_bucket.lua")) {
            if (in == null) throw new IllegalStateException("token_bucket.lua missing from classpath");
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}

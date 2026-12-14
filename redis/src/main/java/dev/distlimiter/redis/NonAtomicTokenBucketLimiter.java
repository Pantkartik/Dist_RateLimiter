package dev.distlimiter.redis;

import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimitConfig;
import dev.distlimiter.core.RateLimiter;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * BASELINE, intentionally buggy (PRD baseline 2): the same token bucket math as the Lua version, but
 * as GET, compute in the client, then SET. Two clients that GET the same state both spend the same
 * tokens, so the limit is over-admitted under concurrency. Uses the client clock, as a naive
 * implementation would. Do not use outside benchmarks.
 */
public final class NonAtomicTokenBucketLimiter implements RateLimiter, RedisCounted {

    private final JedisPool pool;
    private final RateLimitConfig config;
    private final String keyPrefix;
    private final AtomicLong calls = new AtomicLong();

    public NonAtomicTokenBucketLimiter(JedisPool pool, RateLimitConfig config, String keyPrefix) {
        this.pool = Objects.requireNonNull(pool, "pool");
        this.config = Objects.requireNonNull(config, "config");
        this.keyPrefix = Objects.requireNonNull(keyPrefix, "keyPrefix");
    }

    @Override
    public Decision tryAcquire(String key, int permits) {
        if (key == null) throw new IllegalArgumentException("key must not be null");
        if (permits <= 0) throw new IllegalArgumentException("permits must be > 0");
        String redisKey = keyPrefix + key;
        long windowUs = config.window().toNanos() / 1000L;
        long cap = config.burst() * windowUs;
        long cost = permits * windowUs;
        long now = System.currentTimeMillis() * 1000L;

        try (Jedis jedis = pool.getResource()) {
            calls.incrementAndGet();
            String v = jedis.get(redisKey);                       // 1. read
            long scaled = cap;
            long last = now;
            if (v != null) {
                String[] p = v.split(":");
                scaled = Long.parseLong(p[0]);
                last = Long.parseLong(p[1]);
            }
            long elapsed = Math.max(0, now - last);
            scaled = Math.min(cap, scaled + elapsed * config.limit()); // 2. compute
            boolean allowed = permits <= config.burst() && cost <= scaled;
            if (allowed) scaled -= cost;
            calls.incrementAndGet();
            jedis.set(redisKey, scaled + ":" + Math.max(last, now)); // 3. write (races with other clients)
            if (allowed) return Decision.allow(scaled / windowUs);
            long missing = Math.max(1, cost - scaled);
            return Decision.deny(Math.max(1, missing / config.limit() / 1000));
        }
    }

    @Override
    public long redisCalls() {
        return calls.get();
    }
}

package dev.distlimiter.redis;

import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimitConfig;
import dev.distlimiter.core.RateLimiter;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * BASELINE (PRD baseline 1): the common "INCR then EXPIRE" fixed window. INCR is atomic, but the
 * window is anchored at the first request and is a plain fixed window, so a client can send
 * 2x limit around a window edge. If the process dies between INCR and PEXPIRE the key never
 * expires. Do not use outside benchmarks.
 */
public final class NaiveFixedWindowLimiter implements RateLimiter, RedisCounted {

    private final JedisPool pool;
    private final RateLimitConfig config;
    private final String keyPrefix;
    private final AtomicLong calls = new AtomicLong();

    public NaiveFixedWindowLimiter(JedisPool pool, RateLimitConfig config, String keyPrefix) {
        this.pool = Objects.requireNonNull(pool, "pool");
        this.config = Objects.requireNonNull(config, "config");
        this.keyPrefix = Objects.requireNonNull(keyPrefix, "keyPrefix");
    }

    @Override
    public Decision tryAcquire(String key, int permits) {
        if (key == null) throw new IllegalArgumentException("key must not be null");
        if (permits <= 0) throw new IllegalArgumentException("permits must be > 0");
        String redisKey = keyPrefix + key;
        try (Jedis jedis = pool.getResource()) {
            calls.incrementAndGet();
            long count = jedis.incrBy(redisKey, permits);
            if (count == permits) {
                calls.incrementAndGet();
                jedis.pexpire(redisKey, config.window().toMillis());
            }
            if (count <= config.limit()) return Decision.allow(config.limit() - count);
            calls.incrementAndGet();
            long ttl = jedis.pttl(redisKey);
            return Decision.deny(ttl > 0 ? ttl : config.window().toMillis());
        }
    }

    @Override
    public long redisCalls() {
        return calls.get();
    }
}

package dev.distlimiter.core.algo;

import dev.distlimiter.core.Clock;
import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimitConfig;
import dev.distlimiter.core.RateLimiter;

import java.util.concurrent.ConcurrentHashMap;

/**
 * Per-key state held in a concurrent map; each state object is guarded by its own
 * monitor, so contention is limited to requests for the same key.
 * <p>
 * Limitation: state is never evicted, so memory grows with the number of distinct keys. This
 * in-process limiter is unsuitable for unbounded key spaces until TTL eviction is added
 * (planned alongside the Redis-backed mode, where keys carry a TTL).
 */
abstract class AbstractKeyedLimiter<S> implements RateLimiter {

    protected final RateLimitConfig config;
    protected final Clock clock;
    private final ConcurrentHashMap<String, S> states = new ConcurrentHashMap<>();

    protected AbstractKeyedLimiter(RateLimitConfig config, Clock clock) {
        this.config = java.util.Objects.requireNonNull(config, "config");
        this.clock = java.util.Objects.requireNonNull(clock, "clock");
    }

    protected abstract S newState(long nowNanos);

    protected abstract Decision decide(S state, long nowNanos, int permits);

    @Override
    public final Decision tryAcquire(String key, int permits) {
        if (key == null) throw new IllegalArgumentException("key must not be null");
        if (permits <= 0) throw new IllegalArgumentException("permits must be > 0");
        long now = clock.nanoTime();
        S state = states.computeIfAbsent(key, k -> newState(now));
        synchronized (state) {
            return decide(state, now, permits);
        }
    }

    /** Number of keys currently tracked (for memory-per-key analysis). */
    public int trackedKeys() {
        return states.size();
    }

    protected static long nanosToMillisCeil(long nanos) {
        return (nanos + 999_999L) / 1_000_000L;
    }
}

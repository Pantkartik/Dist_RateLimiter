package dev.distlimiter.core;

/** A rate limiter that decides per key. Implementations must be thread-safe. */
public interface RateLimiter {

    /** Attempt to consume {@code permits} for {@code key}. */
    Decision tryAcquire(String key, int permits);

    default Decision tryAcquire(String key) {
        return tryAcquire(key, 1);
    }
}

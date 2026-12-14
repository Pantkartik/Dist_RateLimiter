package dev.distlimiter.core;

import java.time.Duration;

/**
 * Rule parameters shared by all algorithms.
 *
 * @param limit  permitted requests per {@code window} (steady-state rate)
 * @param window length of the window the limit refers to
 * @param burst  maximum instantaneous burst (bucket capacity); ignored by window algorithms
 */
public record RateLimitConfig(long limit, Duration window, long burst) {

    public RateLimitConfig {
        if (limit <= 0) throw new IllegalArgumentException("limit must be > 0");
        if (window == null || window.isZero() || window.isNegative())
            throw new IllegalArgumentException("window must be positive");
        try {
            window.toNanos();
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException("window too large", e);
        }
        if (burst <= 0) throw new IllegalArgumentException("burst must be > 0");
    }

    public static RateLimitConfig of(long limit, Duration window) {
        return new RateLimitConfig(limit, window, limit);
    }

    public long windowNanos() {
        return window.toNanos();
    }
}

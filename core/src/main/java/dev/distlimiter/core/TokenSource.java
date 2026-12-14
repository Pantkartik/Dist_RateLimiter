package dev.distlimiter.core;

/**
 * A shared store of permits that can hand out more than one permit at a time, so a node can keep a local
 * reserve (see {@code L1CachedRateLimiter}). Implementations must be thread-safe.
 */
public interface TokenSource {

    /**
     * @param granted      permits handed over, either 0 (nothing consumed) or between {@code minPermits} and
     *                     {@code maxPermits}
     * @param remaining    approximate permits left in the store afterwards
     * @param retryAfterMs when nothing was granted, a lower bound on how long until {@code minPermits} exist
     */
    record Grant(int granted, long remaining, long retryAfterMs) {
        public static Grant of(int granted, long remaining) {
            return new Grant(granted, Math.max(0, remaining), 0);
        }

        public static Grant none(long retryAfterMs) {
            return new Grant(0, 0, Math.max(1, retryAfterMs));
        }

        public boolean isGranted() {
            return granted > 0;
        }
    }

    /**
     * Take between {@code minPermits} and {@code maxPermits} permits, as many as are available up to the max,
     * or nothing if fewer than {@code minPermits} are available.
     */
    Grant acquire(String key, int minPermits, int maxPermits);
}

package dev.distlimiter.core.l1;

import java.time.Duration;

/**
 * @param batchSize   permits to fetch per refill for a hot key (never less than the request needs)
 * @param reserveTtl  a local reserve older than this is discarded, so permits are not hidden from other nodes
 *                    for long; the discarded permits are lost (they were taken from the shared store)
 * @param hotMisses   misses within one {@code reserveTtl} after which a key counts as hot and gets batches;
 *                    cold keys fetch exactly what they need, so one-off requests do not strand permits
 * @param maxKeys     upper bound on tracked keys; beyond it new keys bypass the cache (always correct, just slower)
 */
public record L1Config(int batchSize, Duration reserveTtl, int hotMisses, int maxKeys) {

    public L1Config {
        if (batchSize <= 0) throw new IllegalArgumentException("batchSize must be > 0");
        if (reserveTtl == null || reserveTtl.isZero() || reserveTtl.isNegative())
            throw new IllegalArgumentException("reserveTtl must be positive");
        if (hotMisses <= 0) throw new IllegalArgumentException("hotMisses must be > 0");
        if (maxKeys <= 0) throw new IllegalArgumentException("maxKeys must be > 0");
    }

    public static L1Config of(int batchSize, Duration reserveTtl) {
        return new L1Config(batchSize, reserveTtl, 2, 100_000);
    }
}

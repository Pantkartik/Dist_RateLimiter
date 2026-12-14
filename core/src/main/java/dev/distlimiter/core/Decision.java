package dev.distlimiter.core;

/**
 * Outcome of a rate-limit check.
 *
 * @param allowed      whether the request may proceed
 * @param remaining    approximate permits left after this decision
 * @param retryAfterMs 0 when allowed; otherwise a lower bound on how long to wait
 */
public record Decision(boolean allowed, long remaining, long retryAfterMs) {

    public static Decision allow(long remaining) {
        return new Decision(true, Math.max(0, remaining), 0);
    }

    public static Decision deny(long retryAfterMs) {
        return new Decision(false, 0, Math.max(1, retryAfterMs));
    }
}

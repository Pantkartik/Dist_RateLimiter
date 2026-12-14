package dev.distlimiter.core.algo;

import dev.distlimiter.core.Clock;
import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimitConfig;

/**
 * Leaky bucket as a meter: the level rises by the permits admitted and drains at
 * {@code limit / window}; requests that would overflow {@code burst} are rejected.
 * <p>
 * Note: in this meter form the admit/deny decisions are mathematically equivalent to a token
 * bucket (level = burst - tokens). The two differ only in the queue (shaping) variant, which
 * delays requests instead of rejecting them and is out of scope for a decision-only limiter.
 * It is kept as a separate class so the algorithm set matches FR-1 and so tests can pin the
 * equivalence. O(1) time and space. Uses the same exact integer scaling as the token bucket.
 */
public final class LeakyBucketLimiter extends AbstractKeyedLimiter<LeakyBucketLimiter.State> {

    static final class State {
        long scaledLevel;
        long lastNanos;
    }

    private final long unit;
    private final long capacity;

    public LeakyBucketLimiter(RateLimitConfig config, Clock clock) {
        super(config, clock);
        this.unit = config.windowNanos();
        this.capacity = Math.multiplyExact(config.burst(), unit);
    }

    @Override
    protected State newState(long now) {
        State s = new State();
        s.lastNanos = now;
        return s;
    }

    @Override
    protected Decision decide(State s, long now, int permits) {
        long elapsed = Math.max(0, now - s.lastNanos);
        s.lastNanos = Math.max(s.lastNanos, now);
        long elapsedNeeded = s.scaledLevel / config.limit() + 1;
        s.scaledLevel = Math.max(0, s.scaledLevel - Math.min(elapsed, elapsedNeeded) * config.limit());

        if (permits > config.burst()) {
            return Decision.deny(nanosToMillisCeil(config.windowNanos()));
        }
        long cost = (long) permits * unit;
        if (s.scaledLevel + cost <= capacity) {
            s.scaledLevel += cost;
            return Decision.allow((capacity - s.scaledLevel) / unit);
        }
        long overflow = s.scaledLevel + cost - capacity;
        long waitNanos = (overflow + config.limit() - 1) / config.limit();
        return Decision.deny(nanosToMillisCeil(waitNanos));
    }
}

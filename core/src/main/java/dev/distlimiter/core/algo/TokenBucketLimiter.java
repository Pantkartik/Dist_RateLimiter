package dev.distlimiter.core.algo;

import dev.distlimiter.core.Clock;
import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimitConfig;

/**
 * Token bucket: capacity {@code burst}, refilled at {@code limit / window}.
 * Admitted over any interval T is at most {@code burst + rate * T}. O(1) time and space.
 * <p>
 * Tokens are stored in integer units of 1/windowNanos token, so refill ({@code elapsedNanos * limit})
 * is exact. A floating-point version loses a fraction of a token per refill and wrongly rejects
 * requests that should be admitted (false rejects, metric M2).
 */
public final class TokenBucketLimiter extends AbstractKeyedLimiter<TokenBucketLimiter.State> {

    static final class State {
        long scaledTokens;
        long lastNanos;
    }

    private final long unit;     // windowNanos: scaled units per token
    private final long capacity; // burst * unit

    public TokenBucketLimiter(RateLimitConfig config, Clock clock) {
        super(config, clock);
        this.unit = config.windowNanos();
        this.capacity = Math.multiplyExact(config.burst(), unit);
    }

    @Override
    protected State newState(long now) {
        State s = new State();
        s.scaledTokens = capacity;
        s.lastNanos = now;
        return s;
    }

    @Override
    protected Decision decide(State s, long now, int permits) {
        long elapsed = Math.max(0, now - s.lastNanos); // guards against clock going backwards
        s.lastNanos = Math.max(s.lastNanos, now);
        long room = capacity - s.scaledTokens;
        // Cap elapsed so elapsed * limit cannot overflow once the bucket would be full anyway.
        long elapsedNeeded = room / config.limit() + 1;
        s.scaledTokens = Math.min(capacity, s.scaledTokens + Math.min(elapsed, elapsedNeeded) * config.limit());

        long cost = (long) permits * unit;
        if (permits > config.burst()) {
            return Decision.deny(nanosToMillisCeil(config.windowNanos())); // can never succeed
        }
        if (cost <= s.scaledTokens) {
            s.scaledTokens -= cost;
            return Decision.allow(s.scaledTokens / unit);
        }
        long missing = cost - s.scaledTokens;
        long waitNanos = (missing + config.limit() - 1) / config.limit();
        return Decision.deny(nanosToMillisCeil(waitNanos));
    }
}

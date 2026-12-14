package dev.distlimiter.core.algo;

import dev.distlimiter.core.Clock;
import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimitConfig;

/**
 * Sliding window counter: weighted blend of the previous and current fixed windows.
 * O(1) time and space per key, approximate (assumes uniform arrivals in the previous window).
 */
public final class SlidingWindowCounterLimiter extends AbstractKeyedLimiter<SlidingWindowCounterLimiter.State> {

    static final class State {
        long windowIndex;
        long prev;
        long curr;
    }

    public SlidingWindowCounterLimiter(RateLimitConfig config, Clock clock) {
        super(config, clock);
    }

    @Override
    protected State newState(long now) {
        State s = new State();
        s.windowIndex = Math.floorDiv(now, config.windowNanos());
        return s;
    }

    @Override
    protected Decision decide(State s, long now, int permits) {
        if (permits > config.limit()) {
            return Decision.deny(nanosToMillisCeil(config.windowNanos())); // can never succeed
        }
        long w = config.windowNanos();
        long idx = Math.floorDiv(now, w);
        if (idx != s.windowIndex) {
            s.prev = (idx == s.windowIndex + 1) ? s.curr : 0;
            s.curr = 0;
            s.windowIndex = idx;
        }
        double elapsedFrac = (double) (now - idx * w) / w;
        double estimate = s.prev * (1.0 - elapsedFrac) + s.curr;
        if (estimate + permits <= config.limit()) {
            s.curr += permits;
            return Decision.allow((long) Math.floor(config.limit() - estimate - permits));
        }
        // Conservative hint: the next window boundary, where the estimate starts to drop.
        long windowEnd = (idx + 1) * w;
        return Decision.deny(nanosToMillisCeil(windowEnd - now));
    }
}

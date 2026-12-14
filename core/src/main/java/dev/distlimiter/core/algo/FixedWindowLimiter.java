package dev.distlimiter.core.algo;

import dev.distlimiter.core.Clock;
import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimitConfig;

/**
 * Fixed window counter. O(1) time, O(1) space per key.
 * Known weakness: up to 2x limit can be admitted across a window boundary.
 */
public final class FixedWindowLimiter extends AbstractKeyedLimiter<FixedWindowLimiter.State> {

    static final class State {
        long windowIndex;
        long count;
    }

    public FixedWindowLimiter(RateLimitConfig config, Clock clock) {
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
            s.windowIndex = idx;
            s.count = 0;
        }
        if (s.count + permits <= config.limit()) {
            s.count += permits;
            return Decision.allow(config.limit() - s.count);
        }
        long windowEnd = (idx + 1) * w;
        return Decision.deny(nanosToMillisCeil(windowEnd - now));
    }
}

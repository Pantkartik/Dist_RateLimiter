package dev.distlimiter.core.algo;

import dev.distlimiter.core.Clock;
import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimitConfig;

import java.util.ArrayDeque;

/**
 * Sliding window log: exact, never admits more than {@code limit} in any window-sized
 * interval. O(1) amortised time, O(limit) space per key.
 */
public final class SlidingWindowLogLimiter extends AbstractKeyedLimiter<SlidingWindowLogLimiter.State> {

    record Entry(long time, int permits) {}

    static final class State {
        final ArrayDeque<Entry> entries = new ArrayDeque<>();
        long total;
    }

    public SlidingWindowLogLimiter(RateLimitConfig config, Clock clock) {
        super(config, clock);
    }

    @Override
    protected State newState(long now) {
        return new State();
    }

    @Override
    protected Decision decide(State s, long now, int permits) {
        if (permits > config.limit()) {
            return Decision.deny(nanosToMillisCeil(config.windowNanos())); // can never succeed
        }
        long w = config.windowNanos();
        while (!s.entries.isEmpty() && now - s.entries.peekFirst().time() >= w) {
            s.total -= s.entries.pollFirst().permits();
        }
        if (s.total + permits <= config.limit()) {
            s.entries.addLast(new Entry(now, permits));
            s.total += permits;
            return Decision.allow(config.limit() - s.total);
        }
        // Wait until enough of the oldest entries expire to fit the request.
        long need = s.total + permits - config.limit();
        long freed = 0;
        long expiry = now + w;
        for (Entry e : s.entries) {
            if (freed >= need) break;
            freed += e.permits();
            expiry = e.time() + w;
        }
        return Decision.deny(nanosToMillisCeil(expiry - now));
    }
}

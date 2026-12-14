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

    static final class State {
        // One entry per admitted permit batch: [timestamp, permits] packed as two parallel deques.
        final ArrayDeque<Long> times = new ArrayDeque<>();
        final ArrayDeque<Integer> sizes = new ArrayDeque<>();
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
        long w = config.windowNanos();
        while (!s.times.isEmpty() && now - s.times.peekFirst() >= w) {
            s.times.pollFirst();
            s.total -= s.sizes.pollFirst();
        }
        if (s.total + permits <= config.limit()) {
            s.times.addLast(now);
            s.sizes.addLast(permits);
            s.total += permits;
            return Decision.allow(config.limit() - s.total);
        }
        // Wait until enough of the oldest entries expire to fit the request.
        long need = s.total + permits - config.limit();
        long freed = 0;
        var tIt = s.times.iterator();
        var sIt = s.sizes.iterator();
        long expiry = now + w;
        while (tIt.hasNext() && freed < need) {
            long t = tIt.next();
            freed += sIt.next();
            expiry = t + w;
        }
        return Decision.deny(nanosToMillisCeil(expiry - now));
    }
}

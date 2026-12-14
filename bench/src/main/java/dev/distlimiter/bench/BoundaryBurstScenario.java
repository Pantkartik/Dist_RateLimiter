package dev.distlimiter.bench;

import dev.distlimiter.core.Clock;
import dev.distlimiter.core.RateLimiter;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * S1 / M3: the largest number of requests a limiter admits inside any interval of one window, divided by the limit.
 * 1.0 is what the rule promises; a fixed window can admit up to 2.0 across a window boundary.
 *
 * <p>Deterministic: the limiter runs on a manual clock and three adversarial arrival schedules are replayed.
 * <ul>
 *   <li><b>boundary</b>: L requests just before each window boundary and L just after it.</li>
 *   <li><b>saturated</b>: demand of 3L per window, evenly spread, so the limiter is always empty. The most a bucket can
 *       admit in any window is then its capacity plus one window's refill.</li>
 *   <li><b>refill</b>: a burst of L, then another burst one window minus 1 ms later (the bucket has refilled almost
 *       completely), repeated. This is the worst case for a token bucket whose capacity equals the limit.</li>
 * </ul>
 * The reported ratio is the largest of the three. No Redis and no wall-clock time are involved.
 */
final class BoundaryBurstScenario {

    private BoundaryBurstScenario() {}

    record Result(double ratio, double boundaryRatio, double refillRatio, double saturatedRatio, long admittedBoundary, long admittedRefill) {
        Map<String, Object> metrics() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("M3_burst_ratio", ratio);
            m.put("M3_burst_ratio_boundary", boundaryRatio);
            m.put("M3_burst_ratio_refill", refillRatio);
            m.put("M3_burst_ratio_saturated", saturatedRatio);
            m.put("admitted_boundary", admittedBoundary);
            m.put("admitted_refill", admittedRefill);
            return m;
        }
    }

    static Result run(Function<Clock, RateLimiter> factory, long limit, long windowNanos, int windows) {
        long[] b = replay(factory, limit, windowNanos, boundarySchedule(limit, windowNanos, windows));
        long[] r = replay(factory, limit, windowNanos, refillSchedule(limit, windowNanos, windows));
        double rb = maxInAnyWindow(b, windowNanos) / (double) limit;
        double rr = maxInAnyWindow(r, windowNanos) / (double) limit;
        double rs = maxInAnyWindow(replay(factory, limit, windowNanos, saturatedSchedule(limit, windowNanos, windows)), windowNanos) / (double) limit;
        return new Result(Math.max(rs, Math.max(rb, rr)), rb, rr, rs, b.length, r.length);
    }

    /** Request times (ns, ascending) of one schedule. */
    private static long[] boundarySchedule(long limit, long w, int windows) {
        List<Long> t = new ArrayList<>();
        long start = 10 * w; // an aligned start well after zero
        for (int k = 1; k <= windows; k++) {
            long boundary = start + k * w;
            for (long i = 0; i < limit; i++) t.add(boundary - 1_000_000L + i * 1_000L);  // 1 ms before
            for (long i = 0; i < limit; i++) t.add(boundary + 1_000_000L + i * 1_000L);   // 1 ms after
        }
        return t.stream().mapToLong(Long::longValue).toArray();
    }

    private static long[] saturatedSchedule(long limit, long w, int windows) {
        long start = 10 * w; // aligned, so a fixed window starts its first window with the demand
        long n = 3 * limit * windows;
        long[] t = new long[(int) n];
        for (int i = 0; i < n; i++) t[i] = start + i * (w / (3 * limit));
        return t;
    }

    private static long[] refillSchedule(long limit, long w, int windows) {
        List<Long> t = new ArrayList<>();
        long start = 10 * w + w / 2; // deliberately not aligned to a window boundary
        for (int k = 0; k <= windows; k++) {
            long burst = start + k * (w - 1_000_000L);
            for (long i = 0; i < limit; i++) t.add(burst + i * 1_000L);
        }
        return t.stream().mapToLong(Long::longValue).toArray();
    }

    /** @return the times at which requests were admitted */
    private static long[] replay(Function<Clock, RateLimiter> factory, long limit, long w, long[] times) {
        long[] now = {0};
        RateLimiter limiter = factory.apply(() -> now[0]);
        // Prime the limiter long before the schedule so a bucket starts full and idle, as it would after quiet time.
        List<Long> admitted = new ArrayList<>();
        for (long t : times) {
            now[0] = t;
            if (limiter.tryAcquire("k").allowed()) admitted.add(t);
        }
        return admitted.stream().mapToLong(Long::longValue).toArray();
    }

    /** Largest count of admitted times inside any half-open interval [t, t + window). Two-pointer over sorted times. */
    static int maxInAnyWindow(long[] admitted, long window) {
        int best = 0, lo = 0;
        for (int hi = 0; hi < admitted.length; hi++) {
            while (admitted[hi] - admitted[lo] >= window) lo++;
            best = Math.max(best, hi - lo + 1);
        }
        return best;
    }
}

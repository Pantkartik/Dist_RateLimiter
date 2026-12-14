package dev.distlimiter.core.algo;

import dev.distlimiter.core.RateLimitConfig;
import dev.distlimiter.core.RateLimiter;
import net.jqwik.api.*;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Invariants over arbitrary request sequences (arbitrary gaps, including zero-gap bursts).
 * Each property runs 1000 cases (PRD section 6.1).
 */
class AlgorithmPropertyTest {

    private static final long MS = 1_000_000L;

    record Req(int gapMs, int permits) {}

    @Provide
    Arbitrary<List<Req>> sequences() {
        Arbitrary<Req> req = Combinators.combine(
                Arbitraries.integers().between(0, 400),
                Arbitraries.integers().between(1, 3)).as(Req::new);
        return req.list().ofMinSize(1).ofMaxSize(300);
    }

    /** Replays the sequence and returns (timestamp, permits) of each admitted request. */
    private static List<long[]> replay(RateLimiter l, ManualClock c, List<Req> seq) {
        List<long[]> admitted = new ArrayList<>();
        for (Req r : seq) {
            c.advanceMillis(r.gapMs());
            if (l.tryAcquire("k", r.permits()).allowed())
                admitted.add(new long[]{c.nanoTime(), r.permits()});
        }
        return admitted;
    }

    private static long sum(List<long[]> a) {
        return a.stream().mapToLong(x -> x[1]).sum();
    }

    @Property(tries = 1000)
    void slidingLogNeverExceedsLimitInAnyWindow(@ForAll("sequences") List<Req> seq,
                                                @ForAll @IntRange(min = 1, max = 20) int limit) {
        long windowNanos = 1000 * MS;
        var c = new ManualClock();
        var l = new SlidingWindowLogLimiter(RateLimitConfig.of(limit, Duration.ofSeconds(1)), c);
        List<long[]> adm = replay(l, c, seq);
        for (int i = 0; i < adm.size(); i++) {
            long total = 0;
            for (int j = i; j < adm.size() && adm.get(j)[0] - adm.get(i)[0] < windowNanos; j++) total += adm.get(j)[1];
            assertTrue(total <= limit, "window starting at admitted #" + i + " held " + total);
        }
    }

    @Property(tries = 1000)
    void fixedWindowNeverExceedsLimitPerWindow(@ForAll("sequences") List<Req> seq,
                                               @ForAll @IntRange(min = 1, max = 20) int limit) {
        long windowNanos = 1000 * MS;
        var c = new ManualClock();
        var l = new FixedWindowLimiter(RateLimitConfig.of(limit, Duration.ofSeconds(1)), c);
        var perWindow = new java.util.HashMap<Long, Long>();
        for (long[] a : replay(l, c, seq)) perWindow.merge(a[0] / windowNanos, a[1], Long::sum);
        perWindow.values().forEach(v -> assertTrue(v <= limit, "window held " + v));
    }

    @Property(tries = 1000)
    void fixedWindowCanAdmitUpToTwiceLimitButNeverMoreInAnyWindowSizedInterval(
            @ForAll("sequences") List<Req> seq, @ForAll @IntRange(min = 1, max = 20) int limit) {
        long windowNanos = 1000 * MS;
        var c = new ManualClock();
        var l = new FixedWindowLimiter(RateLimitConfig.of(limit, Duration.ofSeconds(1)), c);
        List<long[]> adm = replay(l, c, seq);
        for (int i = 0; i < adm.size(); i++) {
            long total = 0;
            for (int j = i; j < adm.size() && adm.get(j)[0] - adm.get(i)[0] < windowNanos; j++) total += adm.get(j)[1];
            assertTrue(total <= 2L * limit, "interval held " + total);
        }
    }

    @Property(tries = 1000)
    void slidingCounterIsBoundedByTwiceLimitInAnyWindow(@ForAll("sequences") List<Req> seq,
                                                        @ForAll @IntRange(min = 1, max = 20) int limit) {
        long windowNanos = 1000 * MS;
        var c = new ManualClock();
        var l = new SlidingWindowCounterLimiter(RateLimitConfig.of(limit, Duration.ofSeconds(1)), c);
        List<long[]> adm = replay(l, c, seq);
        for (int i = 0; i < adm.size(); i++) {
            long total = 0;
            for (int j = i; j < adm.size() && adm.get(j)[0] - adm.get(i)[0] < windowNanos; j++) total += adm.get(j)[1];
            assertTrue(total <= 2L * limit, "interval held " + total);
        }
    }

    private static final BiFunction<RateLimitConfig, ManualClock, RateLimiter> TB = TokenBucketLimiter::new;
    private static final BiFunction<RateLimitConfig, ManualClock, RateLimiter> LB = LeakyBucketLimiter::new;

    private static void assertBucketBound(BiFunction<RateLimitConfig, ManualClock, RateLimiter> f,
                                          List<Req> seq, int limit, int burst) {
        var c = new ManualClock();
        var l = f.apply(new RateLimitConfig(limit, Duration.ofSeconds(1), burst), c);
        long start = c.nanoTime();
        List<long[]> adm = replay(l, c, seq);
        double t = (c.nanoTime() - start) / 1e9;
        double ideal = burst + limit * t; // M1 ideal for a token bucket
        assertTrue(sum(adm) <= ideal + 1e-6, "admitted " + sum(adm) + " > ideal " + ideal);
    }

    @Property(tries = 1000)
    void tokenBucketAdmittedNeverExceedsBurstPlusRateTimesT(@ForAll("sequences") List<Req> seq,
                                                           @ForAll @IntRange(min = 1, max = 50) int limit,
                                                           @ForAll @IntRange(min = 3, max = 50) int burst) {
        assertBucketBound(TB, seq, limit, burst);
    }

    @Property(tries = 1000)
    void leakyBucketAdmittedNeverExceedsBurstPlusRateTimesT(@ForAll("sequences") List<Req> seq,
                                                           @ForAll @IntRange(min = 1, max = 50) int limit,
                                                           @ForAll @IntRange(min = 3, max = 50) int burst) {
        assertBucketBound(LB, seq, limit, burst);
    }

    @Property(tries = 1000)
    void rejectedRequestsDoNotConsumeCapacity(@ForAll @IntRange(min = 1, max = 30) int limit,
                                              @ForAll @IntRange(min = 1, max = 500) int extraAttempts) {
        // After a flood of rejections, exactly the refilled amount is available again.
        var c = new ManualClock();
        var l = new TokenBucketLimiter(new RateLimitConfig(limit, Duration.ofSeconds(1), limit), c);
        for (int i = 0; i < limit + extraAttempts; i++) l.tryAcquire("k");
        c.advance(Duration.ofSeconds(1));
        int ok = 0;
        for (int i = 0; i < limit * 2; i++) if (l.tryAcquire("k").allowed()) ok++;
        org.junit.jupiter.api.Assertions.assertEquals(limit, ok);
    }
}

package dev.distlimiter.core.algo;

import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimitConfig;
import dev.distlimiter.core.RateLimiter;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class AlgorithmUnitTest {

    private static final Duration SEC = Duration.ofSeconds(1);

    private static int drain(RateLimiter l, String key, int attempts) {
        int ok = 0;
        for (int i = 0; i < attempts; i++) if (l.tryAcquire(key).allowed()) ok++;
        return ok;
    }

    // ---- Fixed window ----

    @Test
    void fixedWindowAdmitsLimitThenRejects() {
        var c = new ManualClock(1_000_000_000L);
        var l = new FixedWindowLimiter(RateLimitConfig.of(5, SEC), c);
        assertEquals(5, drain(l, "k", 10));
        Decision d = l.tryAcquire("k");
        assertFalse(d.allowed());
        assertTrue(d.retryAfterMs() >= 1 && d.retryAfterMs() <= 1000);
    }

    @Test
    void fixedWindowResetsNextWindow() {
        var c = new ManualClock();
        var l = new FixedWindowLimiter(RateLimitConfig.of(3, SEC), c);
        assertEquals(3, drain(l, "k", 5));
        c.advance(SEC);
        assertEquals(3, drain(l, "k", 5));
    }

    @Test
    void fixedWindowBoundaryBurstIsTwiceLimit() {
        // Documents the known weakness that sliding/token-bucket variants fix (metric M3).
        var c = new ManualClock();
        var l = new FixedWindowLimiter(RateLimitConfig.of(10, SEC), c);
        c.advanceMillis(999);
        int a = drain(l, "k", 20);
        c.advanceMillis(2);
        int b = drain(l, "k", 20);
        assertEquals(20, a + b);
    }

    // ---- Sliding window log ----

    @Test
    void slidingLogIsExactAcrossBoundary() {
        var c = new ManualClock();
        var l = new SlidingWindowLogLimiter(RateLimitConfig.of(10, SEC), c);
        c.advanceMillis(999);
        assertEquals(10, drain(l, "k", 20));
        c.advanceMillis(2);
        assertEquals(0, drain(l, "k", 20), "old entries are still inside the window");
        c.advanceMillis(1000);
        assertEquals(10, drain(l, "k", 20));
    }

    @Test
    void slidingLogRetryAfterPointsToOldestExpiry() {
        var c = new ManualClock();
        var l = new SlidingWindowLogLimiter(RateLimitConfig.of(2, SEC), c);
        l.tryAcquire("k");
        c.advanceMillis(300);
        l.tryAcquire("k");
        c.advanceMillis(100);
        Decision d = l.tryAcquire("k");
        assertFalse(d.allowed());
        assertEquals(600, d.retryAfterMs());
    }

    @Test
    void slidingLogMultiPermitRetryAfterCoversEnoughEntries() {
        var c = new ManualClock();
        var l = new SlidingWindowLogLimiter(RateLimitConfig.of(3, SEC), c);
        l.tryAcquire("k");
        c.advanceMillis(100);
        l.tryAcquire("k");
        c.advanceMillis(100);
        l.tryAcquire("k");
        Decision d = l.tryAcquire("k", 2); // needs two oldest entries to expire
        assertFalse(d.allowed());
        assertEquals(900, d.retryAfterMs()); // oldest two entries (t=0, t=100) expire at 1000/1100 ms; now=200
    }

    // ---- Sliding window counter ----

    @Test
    void slidingCounterSmoothsBoundaryBurst() {
        var c = new ManualClock();
        var l = new SlidingWindowCounterLimiter(RateLimitConfig.of(10, SEC), c);
        c.advanceMillis(999);
        assertEquals(10, drain(l, "k", 20));
        c.advanceMillis(2); // new window, but previous window still weighs ~100%
        int second = drain(l, "k", 20);
        assertTrue(second <= 1, "weighted estimate must throttle the burst, got " + second);
    }

    @Test
    void slidingCounterForgetsAfterIdleWindows() {
        var c = new ManualClock();
        var l = new SlidingWindowCounterLimiter(RateLimitConfig.of(4, SEC), c);
        assertEquals(4, drain(l, "k", 10));
        c.advance(Duration.ofSeconds(5));
        assertEquals(4, drain(l, "k", 10));
    }

    // ---- Token bucket ----

    @Test
    void tokenBucketAllowsBurstThenRefills() {
        var c = new ManualClock();
        var l = new TokenBucketLimiter(new RateLimitConfig(10, SEC, 5), c);
        assertEquals(5, drain(l, "k", 10));
        c.advanceMillis(200); // 10/s * 0.2s = 2 tokens
        assertEquals(2, drain(l, "k", 10));
    }

    @Test
    void tokenBucketRefillIsCappedAtBurst() {
        var c = new ManualClock();
        var l = new TokenBucketLimiter(new RateLimitConfig(10, SEC, 5), c);
        drain(l, "k", 5);
        c.advance(Duration.ofMinutes(10));
        assertEquals(5, drain(l, "k", 100));
    }

    @Test
    void tokenBucketRetryAfterMatchesRefillTime() {
        var c = new ManualClock();
        var l = new TokenBucketLimiter(new RateLimitConfig(10, SEC, 1), c);
        assertTrue(l.tryAcquire("k").allowed());
        Decision d = l.tryAcquire("k");
        assertFalse(d.allowed());
        assertEquals(100, d.retryAfterMs());
    }

    @Test
    void tokenBucketSurvivesClockGoingBackwards() {
        var c = new ManualClock(10_000_000_000L);
        var l = new TokenBucketLimiter(new RateLimitConfig(10, SEC, 3), c);
        assertEquals(3, drain(l, "k", 5));
        c.set(1_000_000_000L); // clock jump back must not mint tokens
        assertEquals(0, drain(l, "k", 5));
    }

    @Test
    void tokenBucketRejectsRequestLargerThanBurstForever() {
        var c = new ManualClock();
        var l = new TokenBucketLimiter(new RateLimitConfig(10, SEC, 3), c);
        c.advance(Duration.ofMinutes(1));
        assertFalse(l.tryAcquire("k", 4).allowed());
    }

    // ---- Leaky bucket ----

    @Test
    void leakyBucketFillsThenDrains() {
        var c = new ManualClock();
        var l = new LeakyBucketLimiter(new RateLimitConfig(10, SEC, 5), c);
        assertEquals(5, drain(l, "k", 10));
        c.advanceMillis(300);
        assertEquals(3, drain(l, "k", 10));
    }

    @Test
    void leakyBucketRetryAfterAndOversizedRequest() {
        var c = new ManualClock();
        var l = new LeakyBucketLimiter(new RateLimitConfig(10, SEC, 1), c);
        assertTrue(l.tryAcquire("k").allowed());
        assertEquals(100, l.tryAcquire("k").retryAfterMs());
        assertFalse(l.tryAcquire("k", 2).allowed());
    }

    @Test
    void leakyBucketMeterMatchesTokenBucketDecisions() {
        var cfg = new RateLimitConfig(7, SEC, 4);
        var c1 = new ManualClock();
        var c2 = new ManualClock();
        var tb = new TokenBucketLimiter(cfg, c1);
        var lb = new LeakyBucketLimiter(cfg, c2);
        java.util.Random r = new java.util.Random(42);
        for (int i = 0; i < 2000; i++) {
            long step = r.nextInt(300);
            c1.advanceMillis(step);
            c2.advanceMillis(step);
            assertEquals(tb.tryAcquire("k").allowed(), lb.tryAcquire("k").allowed(), "step " + i);
        }
    }

    // ---- Cross-cutting ----

    @Test
    void keysAreIndependent() {
        var c = new ManualClock();
        var l = new TokenBucketLimiter(new RateLimitConfig(1, SEC, 1), c);
        assertTrue(l.tryAcquire("a").allowed());
        assertFalse(l.tryAcquire("a").allowed());
        assertTrue(l.tryAcquire("b").allowed());
        assertEquals(2, l.trackedKeys());
    }

    @Test
    void invalidArgumentsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> new RateLimitConfig(0, SEC, 1));
        assertThrows(IllegalArgumentException.class, () -> new RateLimitConfig(1, Duration.ZERO, 1));
        assertThrows(IllegalArgumentException.class, () -> new RateLimitConfig(1, SEC, 0));
        assertThrows(IllegalArgumentException.class, () -> new RateLimitConfig(1, Duration.ofSeconds(Long.MAX_VALUE), 1));
        var l = new FixedWindowLimiter(RateLimitConfig.of(1, SEC), new ManualClock());
        assertThrows(IllegalArgumentException.class, () -> l.tryAcquire("k", 0));
        assertThrows(IllegalArgumentException.class, () -> l.tryAcquire(null, 1));
        assertThrows(NullPointerException.class, () -> new FixedWindowLimiter(null, new ManualClock()));
        assertThrows(NullPointerException.class, () -> new FixedWindowLimiter(RateLimitConfig.of(1, SEC), null));
    }

    @Test
    void windowAlgorithmsRejectRequestsLargerThanLimit() {
        var cfg = RateLimitConfig.of(3, SEC);
        for (RateLimiter l : new RateLimiter[]{new FixedWindowLimiter(cfg, new ManualClock()),
                new SlidingWindowLogLimiter(cfg, new ManualClock()),
                new SlidingWindowCounterLimiter(cfg, new ManualClock())}) {
            assertFalse(l.tryAcquire("k", 4).allowed());
            assertTrue(l.tryAcquire("k", 3).allowed(), "oversized denial must not consume capacity");
        }
    }

    @Test
    void concurrentSingleKeyNeverExceedsLimit() throws Exception {
        // Frozen clock => exactly `burst` permits exist; any lost update would admit more.
        var l = new TokenBucketLimiter(new RateLimitConfig(1000, SEC, 1000), new ManualClock());
        AtomicInteger admitted = new AtomicInteger();
        try (ExecutorService ex = Executors.newFixedThreadPool(64)) {
            var futures = IntStream.range(0, 20_000)
                    .mapToObj(i -> ex.submit(() -> {
                        if (l.tryAcquire("hot").allowed()) admitted.incrementAndGet();
                    })).toList();
            for (var f : futures) f.get();
        }
        assertEquals(1000, admitted.get());
    }
}

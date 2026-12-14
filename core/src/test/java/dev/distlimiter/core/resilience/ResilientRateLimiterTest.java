package dev.distlimiter.core.resilience;

import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimiter;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class ResilientRateLimiterTest {

    private static final Duration OPEN = Duration.ofSeconds(30);

    /** A delegate that can be switched between healthy and failing, and counts calls. */
    private static final class Switchable implements RateLimiter {
        final AtomicBoolean down = new AtomicBoolean();
        final AtomicInteger calls = new AtomicInteger();

        @Override
        public Decision tryAcquire(String key, int permits) {
            calls.incrementAndGet();
            if (down.get()) throw new IllegalStateException("redis down");
            return Decision.allow(7);
        }
    }

    private static ResilientRateLimiter limiter(RateLimiter d, FailPolicy p, int threshold, TestClock c) {
        return new ResilientRateLimiter(d, new ResilienceConfig(p, threshold, OPEN, null), c);
    }

    @Test
    void healthyDelegatePassesThroughUntouched() {
        var d = new Switchable();
        var l = limiter(d, FailPolicy.FAIL_CLOSED, 3, new TestClock());
        Decision r = l.tryAcquire("k");
        assertTrue(r.allowed());
        assertEquals(7, r.remaining());
        assertEquals(CircuitBreaker.State.CLOSED, l.state());
        assertEquals(0, l.stats().fallbackAllowed() + l.stats().fallbackDenied());
    }

    @Test
    void failOpenAllowsWhileDownAndFailClosedDenies() {
        for (FailPolicy p : new FailPolicy[]{FailPolicy.FAIL_OPEN, FailPolicy.FAIL_CLOSED}) {
            var d = new Switchable();
            d.down.set(true);
            var l = limiter(d, p, 3, new TestClock());
            for (int i = 0; i < 10; i++) {
                assertEquals(p == FailPolicy.FAIL_OPEN, l.tryAcquire("k").allowed(), p + " call " + i);
            }
        }
    }

    @Test
    void opensAfterThresholdAndStopsCallingTheDelegate() {
        var d = new Switchable();
        d.down.set(true);
        var l = limiter(d, FailPolicy.FAIL_OPEN, 3, new TestClock());
        for (int i = 0; i < 100; i++) l.tryAcquire("k");
        assertEquals(3, d.calls.get(), "delegate must not be called once the breaker is open");
        assertEquals(CircuitBreaker.State.OPEN, l.state());
        var s = l.stats();
        assertEquals(3, s.delegateFailures());
        assertEquals(97, s.shortCircuited());
        assertEquals(100, s.fallbackAllowed());
        assertEquals(1, s.timesOpened());
    }

    @Test
    void successResetsTheConsecutiveFailureCount() {
        var d = new Switchable();
        var l = limiter(d, FailPolicy.FAIL_OPEN, 3, new TestClock());
        for (int round = 0; round < 5; round++) {
            d.down.set(true);
            l.tryAcquire("k");
            l.tryAcquire("k"); // 2 failures, below the threshold of 3
            d.down.set(false);
            l.tryAcquire("k"); // success resets the streak
        }
        assertEquals(CircuitBreaker.State.CLOSED, l.state());
    }

    @Test
    void failClosedDenialCarriesRemainingOpenTimeAsRetryAfter() {
        var d = new Switchable();
        d.down.set(true);
        var c = new TestClock();
        var l = limiter(d, FailPolicy.FAIL_CLOSED, 1, c);
        l.tryAcquire("k"); // opens
        c.advance(Duration.ofSeconds(10));
        Decision r = l.tryAcquire("k");
        assertFalse(r.allowed());
        assertEquals(20_000, r.retryAfterMs());
    }

    @Test
    void probeAfterOpenDurationClosesTheBreakerOnSuccess() {
        var d = new Switchable();
        d.down.set(true);
        var c = new TestClock();
        var l = limiter(d, FailPolicy.FAIL_OPEN, 2, c);
        l.tryAcquire("k");
        l.tryAcquire("k");
        assertEquals(CircuitBreaker.State.OPEN, l.state());

        c.advance(OPEN.minusMillis(1));
        l.tryAcquire("k");
        assertEquals(2, d.calls.get(), "still open one millisecond early");

        d.down.set(false); // Redis recovers
        c.advance(Duration.ofMillis(1));
        Decision r = l.tryAcquire("k"); // probe
        assertTrue(r.allowed());
        assertEquals(7, r.remaining(), "probe returns the real decision");
        assertEquals(CircuitBreaker.State.CLOSED, l.state());
        assertEquals(3, d.calls.get());
    }

    @Test
    void failedProbeReopensForAFullDuration() {
        var d = new Switchable();
        d.down.set(true);
        var c = new TestClock();
        var l = limiter(d, FailPolicy.FAIL_OPEN, 1, c);
        l.tryAcquire("k");
        c.advance(OPEN);
        l.tryAcquire("k"); // probe fails
        assertEquals(CircuitBreaker.State.OPEN, l.state());
        assertEquals(2, l.stats().timesOpened());
        int before = d.calls.get();
        c.advance(OPEN.minusSeconds(1));
        l.tryAcquire("k");
        assertEquals(before, d.calls.get(), "a failed probe restarts the full open period");
        c.advance(Duration.ofSeconds(1));
        l.tryAcquire("k");
        assertEquals(before + 1, d.calls.get());
    }

    @Test
    void onlyOneProbeIsAllowedWhileHalfOpen() throws Exception {
        var c = new TestClock();
        CountDownLatch probeStarted = new CountDownLatch(1);
        CountDownLatch finishProbe = new CountDownLatch(1);
        AtomicInteger delegateCalls = new AtomicInteger();
        AtomicBoolean fail = new AtomicBoolean(true);
        RateLimiter slowProbe = (key, permits) -> {
            int n = delegateCalls.incrementAndGet();
            if (fail.get()) throw new IllegalStateException("down");
            if (n > 1) {
                probeStarted.countDown();
                try {
                    finishProbe.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return Decision.allow(1);
        };
        var l = limiter(slowProbe, FailPolicy.FAIL_CLOSED, 1, c);
        l.tryAcquire("k"); // fails, opens
        fail.set(false);
        c.advance(OPEN);

        try (ExecutorService ex = Executors.newFixedThreadPool(2)) {
            Future<Decision> probe = ex.submit(() -> l.tryAcquire("k"));
            probeStarted.await();
            assertEquals(CircuitBreaker.State.HALF_OPEN, l.state());
            Decision other = l.tryAcquire("k"); // while the probe is in flight
            assertFalse(other.allowed(), "non-probe callers get the fallback");
            assertEquals(2, delegateCalls.get(), "no second probe");
            finishProbe.countDown();
            assertTrue(probe.get().allowed());
        }
        assertEquals(CircuitBreaker.State.CLOSED, l.state());
    }

    @Test
    void slowCallsCountAsFailuresButKeepTheirDecision() {
        var c = new TestClock();
        RateLimiter slow = (key, permits) -> {
            c.advance(Duration.ofMillis(300));
            return Decision.allow(5);
        };
        var l = new ResilientRateLimiter(slow,
                new ResilienceConfig(FailPolicy.FAIL_CLOSED, 2, OPEN, Duration.ofMillis(200)), c);
        assertTrue(l.tryAcquire("k").allowed(), "the slow call's own decision is still honoured");
        assertTrue(l.tryAcquire("k").allowed());
        assertEquals(CircuitBreaker.State.OPEN, l.state());
        assertFalse(l.tryAcquire("k").allowed(), "now short-circuited to fail-closed");
        assertEquals(2, l.stats().slowCalls());
    }

    @Test
    void callerArgumentErrorsAreNotStoreFailures() {
        var d = new Switchable();
        var l = limiter(d, FailPolicy.FAIL_OPEN, 1, new TestClock());
        assertThrows(IllegalArgumentException.class, () -> l.tryAcquire(null, 1));
        assertThrows(IllegalArgumentException.class, () -> l.tryAcquire("k", 0));
        assertEquals(CircuitBreaker.State.CLOSED, l.state());
        assertEquals(0, d.calls.get());
    }

    @Test
    void delegateArgumentErrorDoesNotTripBreakerOrLeakTheProbe() {
        var c = new TestClock();
        AtomicInteger mode = new AtomicInteger(0); // 0 fail, 1 IAE, 2 ok
        RateLimiter d = (key, permits) -> {
            return switch (mode.get()) {
                case 0 -> throw new IllegalStateException("down");
                case 1 -> throw new IllegalArgumentException("bad");
                default -> Decision.allow(1);
            };
        };
        var l = limiter(d, FailPolicy.FAIL_OPEN, 1, c);
        l.tryAcquire("k"); // opens
        c.advance(OPEN);
        mode.set(1);
        assertThrows(IllegalArgumentException.class, () -> l.tryAcquire("k")); // probe gets IAE, permit released
        mode.set(2);
        assertTrue(l.tryAcquire("k").allowed()); // next caller can probe and close
        assertEquals(CircuitBreaker.State.CLOSED, l.state());
    }

    @Test
    void concurrentCallersOnlyReachTheDownDelegateUpToThresholdPlusInFlight() throws Exception {
        var d = new Switchable();
        d.down.set(true);
        int threads = 32;
        var l = limiter(d, FailPolicy.FAIL_OPEN, 5, new TestClock());
        try (ExecutorService ex = Executors.newFixedThreadPool(threads)) {
            var fs = IntStream.range(0, threads).mapToObj(t -> ex.submit(() -> {
                for (int i = 0; i < 1000; i++) assertTrue(l.tryAcquire("k").allowed());
            })).toList();
            for (var f : fs) f.get();
        }
        assertTrue(d.calls.get() <= 5 + threads, "delegate calls: " + d.calls.get());
        assertEquals(32_000, l.stats().fallbackAllowed());
        assertEquals(CircuitBreaker.State.OPEN, l.state());
    }

    @Test
    void localFallbackEnforcesTheRuleInProcessWhileTheStoreIsDown() {
        var d = new Switchable();
        d.down.set(true);
        var c = new TestClock();
        // Local rule: burst of 3, then 1 token per second.
        var local = new dev.distlimiter.core.algo.TokenBucketLimiter(
                new dev.distlimiter.core.RateLimitConfig(1, Duration.ofSeconds(1), 3), c::nanoTime);
        var l = new ResilientRateLimiter(
                (dev.distlimiter.core.TokenSource) (k, min, max) -> d.tryAcquire(k, min).allowed()
                        ? dev.distlimiter.core.TokenSource.Grant.of(min, 1)
                        : dev.distlimiter.core.TokenSource.Grant.none(1),
                new ResilienceConfig(FailPolicy.LOCAL_FALLBACK, 2, OPEN, null), c, local);
        int allowed = 0;
        for (int i = 0; i < 100; i++) if (l.tryAcquire("k").allowed()) allowed++;
        assertEquals(3, allowed, "bounded by the local bucket, unlike FAIL_OPEN which would admit 100");
        c.advance(Duration.ofSeconds(2));
        int more = 0;
        for (int i = 0; i < 100; i++) if (l.tryAcquire("k").allowed()) more++;
        assertEquals(2, more, "local bucket refills at its own rate");
        var s = l.stats();
        assertEquals(5, s.fallbackAllowed());
        assertEquals(195, s.fallbackDenied());
    }

    @Test
    void fallbackLimiterIsRequiredForLocalFallbackOnly() {
        var d = new Switchable();
        var c = new TestClock();
        assertThrows(IllegalArgumentException.class, () -> new ResilientRateLimiter(d,
                new ResilienceConfig(FailPolicy.LOCAL_FALLBACK, 1, OPEN, null), c));
        assertThrows(IllegalArgumentException.class, () -> new ResilientRateLimiter(
                (dev.distlimiter.core.TokenSource) (k, min, max) -> dev.distlimiter.core.TokenSource.Grant.of(min, 0),
                new ResilienceConfig(FailPolicy.FAIL_OPEN, 1, OPEN, null), c, d));
    }

    @Test
    void failOpenFallbackGrantsOnlyTheMinimumNeverABatch() {
        var c = new TestClock();
        var l = new ResilientRateLimiter((dev.distlimiter.core.TokenSource) (k, min, max) -> {
            throw new IllegalStateException("down");
        }, new ResilienceConfig(FailPolicy.FAIL_OPEN, 1, OPEN, null), c, null);
        var g = l.acquire("k", 2, 50);
        assertEquals(2, g.granted());
    }

    @Test
    void invalidConfigIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> new ResilienceConfig(FailPolicy.FAIL_OPEN, 0, OPEN, null));
        assertThrows(IllegalArgumentException.class,
                () -> new ResilienceConfig(FailPolicy.FAIL_OPEN, 1, Duration.ZERO, null));
        assertThrows(IllegalArgumentException.class,
                () -> new ResilienceConfig(FailPolicy.FAIL_OPEN, 1, OPEN, Duration.ZERO));
        assertThrows(NullPointerException.class, () -> new ResilienceConfig(null, 1, OPEN, null));
        assertEquals(30, ResilienceConfig.defaults(FailPolicy.FAIL_OPEN).openDuration().toSeconds());
    }
}

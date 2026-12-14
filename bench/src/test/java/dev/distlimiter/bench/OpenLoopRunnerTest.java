package dev.distlimiter.bench;

import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimiter;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class OpenLoopRunnerTest {

    /** Instant limiter. */
    private static final RateLimiter FAST = (key, permits) -> Decision.allow(1);

    @Test
    void holdsTheOfferedRateAndReportsFastLatencyForAFastLimiter() throws Exception {
        var r = OpenLoopRunner.run(FAST, new OpenLoopRunner.Config(2000, 2, 0.5, 10, 1));
        assertEquals(4000, r.measured());
        assertEquals(0, r.errors());
        assertEquals(2000, r.achievedRps(), 2000 * 0.05, "achieved " + r.achievedRps());
        assertTrue(r.p99Ms() < 50, "p99=" + r.p99Ms());
    }

    private static RateLimiter stallingFor(long stallStart, long stallEnd) {
        return (key, permits) -> {
            long now = System.nanoTime();
            if (now >= stallStart && now < stallEnd) {
                try {
                    Thread.sleep((stallEnd - now) / 1_000_000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return Decision.allow(1);
        };
    }

    /**
     * A server stall must be charged to every request that should have been sent during it.
     * Offered 200 rps for 3 s with a 400 ms stall in the middle: about 80 requests (13%) were due during the
     * stall, so the open-loop p99 must be hundreds of ms. A closed-loop client with one request in flight
     * records a single slow sample against the same limiter and reports a tiny p99 (coordinated omission).
     */
    @Test
    void stallIsChargedToAllRequestsDueDuringItUnlikeAClosedLoop() throws Exception {
        long t0 = System.nanoTime();
        var openLoop = OpenLoopRunner.run(stallingFor(t0 + 1_500_000_000L, t0 + 1_900_000_000L),
                new OpenLoopRunner.Config(200, 3, 0, 5, 1));
        assertTrue(openLoop.p99Ms() > 150, "open-loop p99 should expose the stall, got " + openLoop.p99Ms() + " ms");
        assertEquals(0, openLoop.errors());

        // Same stall, closed loop: one client sending every ~5 ms, timing only each call.
        long c0 = System.nanoTime();
        RateLimiter limiter = stallingFor(c0 + 1_500_000_000L, c0 + 1_900_000_000L);
        var latenciesMs = new java.util.ArrayList<Double>();
        while (System.nanoTime() < c0 + 3_000_000_000L) {
            long t = System.nanoTime();
            limiter.tryAcquire("k");
            latenciesMs.add((System.nanoTime() - t) / 1e6);
            Thread.sleep(5);
        }
        java.util.Collections.sort(latenciesMs);
        double closedP99 = latenciesMs.get((int) (latenciesMs.size() * 0.99) - 1);
        assertTrue(closedP99 < 100, "closed-loop p99 hides the stall, got " + closedP99 + " ms");
    }

    @Test
    void exceptionsAreCountedAsErrors() throws Exception {
        AtomicInteger n = new AtomicInteger();
        RateLimiter flaky = (key, permits) -> {
            if (n.incrementAndGet() % 10 == 0) throw new IllegalStateException("boom");
            return Decision.allow(1);
        };
        var r = OpenLoopRunner.run(flaky, new OpenLoopRunner.Config(1000, 1, 0, 5, 1));
        assertEquals(0.1, r.errorRate(), 0.02);
    }

    @Test
    void sameSeedGivesSameKeySequence() throws Exception {
        var a = new java.util.ArrayList<String>();
        var b = new java.util.ArrayList<String>();
        RateLimiter ra = (k, p) -> { synchronized (a) { a.add(k); } return Decision.allow(1); };
        RateLimiter rb = (k, p) -> { synchronized (b) { b.add(k); } return Decision.allow(1); };
        OpenLoopRunner.run(ra, new OpenLoopRunner.Config(500, 1, 0, 50, 42));
        OpenLoopRunner.run(rb, new OpenLoopRunner.Config(500, 1, 0, 50, 42));
        assertEquals(a.stream().sorted().toList(), b.stream().sorted().toList());
    }

    @Test
    void invalidConfigRejected() {
        assertThrows(IllegalArgumentException.class, () -> new OpenLoopRunner.Config(0, 1, 0, 1, 1));
        assertThrows(IllegalArgumentException.class, () -> new OpenLoopRunner.Config(1, 0, 0, 1, 1));
    }
}

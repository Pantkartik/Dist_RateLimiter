package dev.distlimiter.core.l1;

import dev.distlimiter.core.Clock;
import dev.distlimiter.core.Decision;
import dev.distlimiter.core.TokenSource;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class L1CachedRateLimiterTest {

    private static final class FakeClock implements Clock {
        final AtomicLong now = new AtomicLong(1_000_000_000L);
        @Override public long nanoTime() { return now.get(); }
        void advanceMillis(long ms) { now.addAndGet(ms * 1_000_000L); }
    }

    /** A finite shared pool: grants min(max, pool) if at least min is available, like the Redis script. */
    private static final class Pool implements TokenSource {
        final AtomicLong pool;
        final AtomicInteger calls = new AtomicInteger();
        final long retryAfterMs;

        Pool(long tokens, long retryAfterMs) { this.pool = new AtomicLong(tokens); this.retryAfterMs = retryAfterMs; }

        @Override
        public synchronized Grant acquire(String key, int min, int max) {
            calls.incrementAndGet();
            long avail = pool.get();
            if (avail < min) return Grant.none(retryAfterMs);
            int g = (int) Math.min(max, avail);
            pool.addAndGet(-g);
            return Grant.of(g, avail - g);
        }
    }

    private static L1Config cfg(int batch, long ttlMs) {
        return L1Config.of(batch, Duration.ofMillis(ttlMs));
    }

    @Test
    void hotKeyIsServedMostlyFromMemory() {
        var pool = new Pool(1_000_000, 100);
        var l1 = new L1CachedRateLimiter(pool, cfg(50, 1000), new FakeClock());
        for (int i = 0; i < 1000; i++) assertTrue(l1.tryAcquire("hot").allowed());
        var s = l1.stats();
        assertEquals(1000, s.decisions());
        assertTrue(s.sourceCallsPerDecision() < 0.05, "calls/decision " + s.sourceCallsPerDecision());
        assertTrue(s.hitRatio() > 0.95, "hit ratio " + s.hitRatio());
    }

    @Test
    void coldKeysFetchExactlyWhatTheyNeedAndStrandNothing() {
        var pool = new Pool(1000, 100);
        var l1 = new L1CachedRateLimiter(pool, cfg(50, 1000), new FakeClock());
        for (int i = 0; i < 100; i++) assertTrue(l1.tryAcquire("cold-" + i).allowed()); // one request per key
        assertEquals(1000 - 100, pool.pool.get(), "no batches were fetched for cold keys");
        assertEquals(0, l1.stats().permitsExpired());
    }

    @Test
    void neverAdmitsMoreThanTheSharedStoreGranted() {
        var pool = new Pool(137, 100);
        var l1 = new L1CachedRateLimiter(pool, cfg(20, 10_000), new FakeClock());
        int admitted = 0;
        for (int i = 0; i < 1000; i++) if (l1.tryAcquire("k").allowed()) admitted++;
        assertEquals(137, admitted, "every pooled permit is eventually used, none is invented");
        assertEquals(0, pool.pool.get());
    }

    @Test
    void multiPermitRequestsAreServedFromTheReserve() {
        var pool = new Pool(1000, 100);
        var l1 = new L1CachedRateLimiter(pool, cfg(50, 10_000), new FakeClock());
        l1.tryAcquire("k");
        l1.tryAcquire("k"); // hot now: fetches a batch of 50
        int before = pool.calls.get();
        for (int i = 0; i < 10; i++) assertTrue(l1.tryAcquire("k", 4).allowed()); // 40 permits from the reserve
        assertEquals(before, pool.calls.get());
    }

    @Test
    void reserveExpiresAndIsCountedAsLost() {
        var clock = new FakeClock();
        var pool = new Pool(1000, 100);
        var l1 = new L1CachedRateLimiter(pool, cfg(50, 100), clock);
        l1.tryAcquire("k");
        l1.tryAcquire("k"); // fetches 50, uses 1, 49 left in reserve
        clock.advanceMillis(101);
        int before = pool.calls.get();
        assertTrue(l1.tryAcquire("k").allowed()); // reserve expired: back to the store
        assertEquals(before + 1, pool.calls.get());
        assertEquals(49, l1.stats().permitsExpired());
    }

    @Test
    void storeDenialIsRememberedSoRejectedTrafficStaysOffTheStore() {
        var clock = new FakeClock();
        var pool = new Pool(0, 500);
        var l1 = new L1CachedRateLimiter(pool, cfg(10, 1000), clock);
        Decision first = l1.tryAcquire("k");
        assertFalse(first.allowed());
        assertEquals(500, first.retryAfterMs());
        for (int i = 0; i < 100; i++) assertFalse(l1.tryAcquire("k").allowed());
        assertEquals(1, pool.calls.get(), "100 rejections were served locally");
        assertEquals(100, l1.stats().localDenials());

        clock.advanceMillis(499);
        assertFalse(l1.tryAcquire("k").allowed());
        assertEquals(1, pool.calls.get(), "still inside the store's retry-after");
        clock.advanceMillis(1);
        pool.pool.set(5);
        assertTrue(l1.tryAcquire("k").allowed(), "after retry-after the store is asked again");
        assertEquals(2, pool.calls.get());
    }

    @Test
    void localDenialDoesNotBlockSmallerRequests() {
        var clock = new FakeClock();
        var pool = new Pool(3, 500);
        var l1 = new L1CachedRateLimiter(pool, cfg(10, 1000), clock);
        assertFalse(l1.tryAcquire("k", 5).allowed());       // store has 3 < 5; remembered
        assertTrue(l1.tryAcquire("k", 2).allowed());          // smaller request is not covered by that denial
        assertEquals(2, pool.calls.get());
        assertFalse(l1.tryAcquire("k", 6).allowed());         // reserve (1) too small, store empty: denied, remembered
        assertEquals(3, pool.calls.get());
        assertFalse(l1.tryAcquire("k", 6).allowed());         // at least as large: served locally
        assertFalse(l1.tryAcquire("k", 7).allowed());
        assertEquals(3, pool.calls.get());
    }

    @Test
    void storeFailuresPropagateAndLeaveTheCacheUsable() {
        var fail = new java.util.concurrent.atomic.AtomicBoolean(true);
        var pool = new Pool(100, 100);
        TokenSource flaky = (k, min, max) -> {
            if (fail.get()) throw new IllegalStateException("down");
            return pool.acquire(k, min, max);
        };
        var l1 = new L1CachedRateLimiter(flaky, cfg(10, 1000), new FakeClock());
        assertThrows(IllegalStateException.class, () -> l1.tryAcquire("k"));
        fail.set(false);
        assertTrue(l1.tryAcquire("k").allowed());
    }

    @Test
    void keyCapIsEnforcedByEvictingIdleKeysThenBypassing() {
        var clock = new FakeClock();
        var pool = new Pool(1000, 100);
        var l1 = new L1CachedRateLimiter(pool, new L1Config(10, Duration.ofSeconds(1), 2, 3), clock);

        // Idle one-off keys hold no reserve, so they are evicted to make room: no bypass needed.
        for (int i = 0; i < 50; i++) assertTrue(l1.tryAcquire("cold-" + i).allowed());
        assertTrue(l1.stats().trackedKeys() <= 3, "tracked " + l1.stats().trackedKeys());
        assertEquals(0, l1.stats().bypassed());
        assertEquals(950, pool.pool.get());

        // Three hot keys with live reserves fill the cap; a fourth key is served uncached.
        for (String k : new String[]{"a", "b", "c"}) {
            l1.tryAcquire(k);
            l1.tryAcquire(k); // hot: batch fetched, reserve live
        }
        long before = pool.pool.get();
        assertTrue(l1.tryAcquire("d").allowed());
        assertEquals(1, l1.stats().bypassed());
        assertEquals(before - 1, pool.pool.get(), "a bypassed request spends exactly one permit");
        assertTrue(l1.stats().trackedKeys() <= 3);

        // Once the reserves expire the slots free up again.
        clock.advanceMillis(2000);
        assertTrue(l1.tryAcquire("e").allowed());
        assertEquals(1, l1.stats().bypassed());
    }

    @Test
    void concurrentCallersShareOneFetchAndNeverExceedThePool() throws Exception {
        var pool = new Pool(5000, 1000);
        var l1 = new L1CachedRateLimiter(pool, cfg(100, 60_000), new FakeClock());
        AtomicInteger admitted = new AtomicInteger();
        try (ExecutorService ex = Executors.newFixedThreadPool(32)) {
            var fs = IntStream.range(0, 32).mapToObj(t -> ex.submit(() -> {
                for (int i = 0; i < 1000; i++) if (l1.tryAcquire("hot").allowed()) admitted.incrementAndGet();
            })).toList();
            for (var f : fs) f.get();
        }
        assertEquals(5000, admitted.get(), "exactly the pool: nothing invented, nothing stranded");
        assertTrue(pool.calls.get() < 120, "source calls " + pool.calls.get() + " for 32000 decisions");
    }

    @Test
    void invalidArgumentsAndConfigAreRejected() {
        var l1 = new L1CachedRateLimiter(new Pool(1, 1), cfg(1, 1), new FakeClock());
        assertThrows(IllegalArgumentException.class, () -> l1.tryAcquire(null, 1));
        assertThrows(IllegalArgumentException.class, () -> l1.tryAcquire("k", 0));
        assertThrows(IllegalArgumentException.class, () -> L1Config.of(0, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> L1Config.of(1, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> new L1Config(1, Duration.ofSeconds(1), 0, 1));
        assertThrows(IllegalArgumentException.class, () -> new L1Config(1, Duration.ofSeconds(1), 1, 0));
    }
}

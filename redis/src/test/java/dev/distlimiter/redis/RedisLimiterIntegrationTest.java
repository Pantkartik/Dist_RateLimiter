package dev.distlimiter.redis;

import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimitConfig;
import dev.distlimiter.core.l1.L1CachedRateLimiter;
import dev.distlimiter.core.l1.L1Config;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class RedisLimiterIntegrationTest {

    private JedisPool pool;
    private String prefix;

    @BeforeEach
    void setUp() {
        pool = RedisTestServer.pool();
        assumeTrue(pool != null, "no Redis available (set DISTLIMITER_REDIS or install redis-server)");
        prefix = "t:" + UUID.randomUUID() + ":";
    }

    private RedisTokenBucketLimiter lua(long limit, long burst) {
        return new RedisTokenBucketLimiter(pool, new RateLimitConfig(limit, Duration.ofSeconds(1), burst), prefix);
    }

    @Test
    void burstIsAdmittedThenRejected() {
        var l = lua(1, 5); // slow refill: 1 token per second
        int ok = 0;
        for (int i = 0; i < 8; i++) if (l.tryAcquire("k").allowed()) ok++;
        assertEquals(5, ok);
        Decision d = l.tryAcquire("k");
        assertFalse(d.allowed());
        assertTrue(d.retryAfterMs() > 0 && d.retryAfterMs() <= 1000, "retryAfter=" + d.retryAfterMs());
    }

    @Test
    void reconfigureChangesTheRuleForExistingBucketsWithoutResettingThem() {
        var l = lua(1, 5);
        for (int i = 0; i < 5; i++) assertTrue(l.tryAcquire("k").allowed());
        assertFalse(l.tryAcquire("k").allowed(), "bucket drained under the old rule");

        l.reconfigure(new RateLimitConfig(1, Duration.ofSeconds(1), 50)); // bigger burst: not refilled instantly
        assertFalse(l.tryAcquire("k").allowed(), "existing bucket keeps its (empty) tokens");
        assertTrue(l.tryAcquire("fresh").allowed());
        int fresh = 1;
        for (int i = 0; i < 100; i++) if (l.tryAcquire("fresh").allowed()) fresh++;
        assertEquals(50, fresh, "a new bucket follows the new burst");

        l.reconfigure(new RateLimitConfig(1, Duration.ofSeconds(1), 3)); // smaller burst trims a fuller bucket
        int trimmed = 0;
        for (int i = 0; i < 100; i++) if (l.tryAcquire("fresh2").allowed()) trimmed++;
        assertEquals(3, trimmed);
    }

    @Test
    void reconfigureRejectsAWindowChange() {
        var l = lua(1, 5);
        assertThrows(IllegalArgumentException.class, () -> l.reconfigure(new RateLimitConfig(1, Duration.ofSeconds(2), 5)));
        assertThrows(NullPointerException.class, () -> l.reconfigure(null));
    }

    @Test
    void refillsOverRealTime() throws Exception {
        var l = lua(20, 2); // 20 tokens/s => 1 token per 50 ms
        assertTrue(l.tryAcquire("k").allowed());
        assertTrue(l.tryAcquire("k").allowed());
        assertFalse(l.tryAcquire("k").allowed());
        Thread.sleep(180);
        assertTrue(l.tryAcquire("k").allowed(), "at least one token should have refilled");
    }

    @Test
    void keysAreIndependentAndPrefixed() {
        var l = lua(1, 1);
        assertTrue(l.tryAcquire("a").allowed());
        assertFalse(l.tryAcquire("a").allowed());
        assertTrue(l.tryAcquire("b").allowed());
        try (Jedis j = pool.getResource()) {
            assertTrue(j.exists(prefix + "a"));
        }
    }

    @Test
    void multiPermitAndOversizedRequests() {
        var l = lua(1, 5);
        assertTrue(l.tryAcquire("k", 3).allowed());
        assertFalse(l.tryAcquire("k", 3).allowed());
        assertTrue(l.tryAcquire("k", 2).allowed());
        assertFalse(l.tryAcquire("other", 6).allowed(), "permits > burst can never succeed");
    }

    @Test
    void acquireTakesUpToMaxButNeverLessThanMin() {
        var l = lua(1, 10); // burst 10, refill negligible during the test
        var g = l.acquire("k", 2, 6);
        assertEquals(6, g.granted(), "plenty available: the max is granted");
        g = l.acquire("k", 2, 6);
        assertEquals(4, g.granted(), "only 4 left: grant what is there, at least min");
        assertEquals(0, g.remaining());
        g = l.acquire("k", 2, 6);
        assertEquals(0, g.granted());
        assertTrue(g.retryAfterMs() > 0);
    }

    @Test
    void acquireWithTooFewAvailableTakesNothing() {
        var l = lua(1, 10);
        assertEquals(9, l.acquire("k", 9, 9).granted());
        var g = l.acquire("k", 3, 5); // 1 left < min 3
        assertEquals(0, g.granted());
        assertEquals(1, l.acquire("k", 1, 1).granted(), "the denied call consumed nothing");
    }

    @Test
    void acquireMaxIsClampedToBurst() {
        var l = lua(1, 5);
        assertEquals(5, l.acquire("k", 1, 1000).granted());
    }

    @Test
    void bucketKeyGetsTtlSoIdleKeysExpire() {
        var l = lua(10, 10); // full in 1 s => ttl about 2 s
        l.tryAcquire("k");
        try (Jedis j = pool.getResource()) {
            long ttl = j.pttl(prefix + "k");
            assertTrue(ttl > 0 && ttl <= 2100, "ttl=" + ttl);
        }
    }

    @Test
    void oneRedisCallPerDecision() {
        var l = lua(10, 10);
        for (int i = 0; i < 25; i++) l.tryAcquire("k");
        assertEquals(25, l.redisCalls());
    }

    @Test
    void recoversWhenScriptCacheIsFlushed() {
        var l = lua(10, 10);
        assertTrue(l.tryAcquire("k").allowed());
        try (Jedis j = pool.getResource()) {
            j.scriptFlush();
        }
        assertTrue(l.tryAcquire("k").allowed());
    }

    @Test
    void concurrentClientsDoNotOverAdmit() throws Exception {
        // Many threads hammer one key. Admitted may not exceed burst + rate * elapsed (M1 ideal).
        long burst = 200, rate = 100;
        var l = lua(rate, burst);
        AtomicInteger admitted = new AtomicInteger();
        long start = System.nanoTime();
        try (ExecutorService ex = Executors.newFixedThreadPool(64)) {
            var fs = IntStream.range(0, 64).mapToObj(i -> ex.submit(() -> {
                for (int n = 0; n < 100; n++) if (l.tryAcquire("hot").allowed()) admitted.incrementAndGet();
            })).toList();
            for (var f : fs) f.get();
        }
        double seconds = (System.nanoTime() - start) / 1e9;
        double ideal = burst + rate * seconds;
        assertTrue(admitted.get() <= Math.ceil(ideal) + 1, "admitted " + admitted + " > ideal " + ideal);
        assertTrue(admitted.get() >= burst, "burst must be admitted");
    }

    @Test
    void l1CacheOverRedisStaysWithinTheIdealAndCutsRedisCalls() throws Exception {
        long burst = 200, rate = 100;
        var redis = lua(rate, burst);
        var l1 = new L1CachedRateLimiter(redis, L1Config.of(10, Duration.ofMillis(200)),
                dev.distlimiter.core.Clock.system());
        AtomicInteger admitted = new AtomicInteger();
        long start = System.nanoTime();
        try (ExecutorService ex = Executors.newFixedThreadPool(64)) {
            var fs = IntStream.range(0, 64).mapToObj(i -> ex.submit(() -> {
                for (int n = 0; n < 200; n++) if (l1.tryAcquire("hot").allowed()) admitted.incrementAndGet();
            })).toList();
            for (var f : fs) f.get();
        }
        double seconds = (System.nanoTime() - start) / 1e9;
        double ideal = burst + rate * seconds;
        assertTrue(admitted.get() <= Math.ceil(ideal) + 1, "cache admitted " + admitted + " > ideal " + ideal);
        assertTrue(admitted.get() >= burst * 0.5, "cache must not strand most of the burst, admitted " + admitted);
        var s = l1.stats();
        assertTrue(s.hitRatio() > 0.5, "hit ratio " + s.hitRatio());
        assertTrue(redis.redisCalls() < s.decisions() / 2, redis.redisCalls() + " redis calls for " + s.decisions());
    }

    @Test
    void naiveFixedWindowCountsAndExpires() throws Exception {
        var l = new NaiveFixedWindowLimiter(pool, new RateLimitConfig(3, Duration.ofMillis(300), 3), prefix);
        int ok = 0;
        for (int i = 0; i < 6; i++) if (l.tryAcquire("k").allowed()) ok++;
        assertEquals(3, ok);
        Thread.sleep(350);
        assertTrue(l.tryAcquire("k").allowed());
    }

    @Test
    void nonAtomicBaselineIsCorrectWhenSequential() {
        // The baseline is only wrong under concurrency; sequentially it must behave like a bucket.
        var l = new NonAtomicTokenBucketLimiter(pool, new RateLimitConfig(1, Duration.ofSeconds(1), 4), prefix);
        int ok = 0;
        for (int i = 0; i < 8; i++) if (l.tryAcquire("k").allowed()) ok++;
        assertEquals(4, ok);
    }
}

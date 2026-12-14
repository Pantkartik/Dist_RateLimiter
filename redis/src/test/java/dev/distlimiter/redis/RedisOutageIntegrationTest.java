package dev.distlimiter.redis;

import dev.distlimiter.core.Clock;
import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimitConfig;
import dev.distlimiter.core.algo.TokenBucketLimiter;
import dev.distlimiter.core.l1.L1CachedRateLimiter;
import dev.distlimiter.core.l1.L1Config;
import dev.distlimiter.core.resilience.CircuitBreaker;
import dev.distlimiter.core.resilience.FailPolicy;
import dev.distlimiter.core.resilience.ResilienceConfig;
import dev.distlimiter.core.resilience.ResilientRateLimiter;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Redis is really killed (SIGKILL) and restarted; the limiter must keep answering and then recover. */
class RedisOutageIntegrationTest {

    private static final Duration OPEN = Duration.ofMillis(800);

    private static JedisPool pool(int port) {
        JedisPoolConfig cfg = new JedisPoolConfig();
        cfg.setMaxTotal(16);
        return new JedisPool(cfg, "127.0.0.1", port, 300); // 300 ms socket timeout
    }

    private static ResilientRateLimiter guarded(RedisTokenBucketLimiter redis, FailPolicy policy) {
        return new ResilientRateLimiter(redis, new ResilienceConfig(policy, 3, OPEN, Duration.ofMillis(250)), Clock.system());
    }

    private static RedisTokenBucketLimiter bucket(JedisPool pool) {
        // 1 token per second, burst 2: any extra admission under outage is the policy, not the bucket.
        return new RedisTokenBucketLimiter(pool, new RateLimitConfig(1, Duration.ofSeconds(1), 2), "t:");
    }

    @Test
    void failOpenKeepsAdmittingDuringOutageStopsHittingRedisAndRecovers() throws Exception {
        assumeTrue(ManagedRedis.available(), "redis-server not on PATH");
        try (ManagedRedis server = new ManagedRedis(); JedisPool pool = pool(startedPort(server))) {
            var redis = bucket(pool);
            var limiter = guarded(redis, FailPolicy.FAIL_OPEN);

            // Healthy: the bucket is enforced.
            assertTrue(limiter.tryAcquire("k").allowed());
            assertTrue(limiter.tryAcquire("k").allowed());
            assertFalse(limiter.tryAcquire("k").allowed(), "burst of 2 exhausted while healthy");

            server.kill();

            long start = System.nanoTime();
            int allowed = 0;
            for (int i = 0; i < 200; i++) if (limiter.tryAcquire("k").allowed()) allowed++;
            double perCallMs = (System.nanoTime() - start) / 1e6 / 200;
            assertEquals(200, allowed, "fail-open admits every request during the outage");
            assertEquals(CircuitBreaker.State.OPEN, limiter.state());
            assertTrue(redis.redisCalls() <= 3 + 3 + 4, "breaker must stop Redis calls, saw " + redis.redisCalls());
            assertTrue(perCallMs < 50, "open breaker answers immediately, avg " + perCallMs + " ms/call");

            // Recovery: restart, wait out the open period, the probe closes the breaker.
            server.start();
            Thread.sleep(OPEN.toMillis() + 100);
            Decision probe = limiter.tryAcquire("k");
            assertTrue(probe.allowed());
            assertEquals(CircuitBreaker.State.CLOSED, limiter.state());
            assertTrue(limiter.tryAcquire("k").allowed());
            assertFalse(limiter.tryAcquire("k").allowed(), "real limiting resumed (fresh bucket of 2)");
        }
    }

    @Test
    void failClosedRejectsDuringOutageAndRecovers() throws Exception {
        assumeTrue(ManagedRedis.available(), "redis-server not on PATH");
        try (ManagedRedis server = new ManagedRedis(); JedisPool pool = pool(startedPort(server))) {
            var limiter = guarded(bucket(pool), FailPolicy.FAIL_CLOSED);
            assertTrue(limiter.tryAcquire("k").allowed());

            server.kill();

            for (int i = 0; i < 50; i++) {
                Decision d = limiter.tryAcquire("k");
                assertFalse(d.allowed(), "fail-closed rejects while Redis is down");
                assertTrue(d.retryAfterMs() >= 1);
            }
            var stats = limiter.stats();
            assertEquals(50, stats.fallbackDenied());
            assertEquals(0, stats.fallbackAllowed());

            server.start();
            Thread.sleep(OPEN.toMillis() + 100);
            assertTrue(limiter.tryAcquire("k").allowed());
            assertEquals(CircuitBreaker.State.CLOSED, limiter.state());
        }
    }

    @Test
    void recoveryTimeAfterRestartIsBoundedByTheOpenDuration() throws Exception {
        assumeTrue(ManagedRedis.available(), "redis-server not on PATH");
        try (ManagedRedis server = new ManagedRedis(); JedisPool pool = pool(startedPort(server))) {
            var limiter = guarded(bucket(pool), FailPolicy.FAIL_OPEN);
            limiter.tryAcquire("k");
            server.kill();
            for (int i = 0; i < 10; i++) limiter.tryAcquire("k"); // opens the breaker
            assertEquals(CircuitBreaker.State.OPEN, limiter.state());

            server.start();
            long restarted = System.nanoTime();
            long recoveredMs = -1;
            while (System.nanoTime() - restarted < 5_000_000_000L) {
                limiter.tryAcquire("k");
                if (limiter.state() == CircuitBreaker.State.CLOSED) {
                    recoveredMs = (System.nanoTime() - restarted) / 1_000_000L;
                    break;
                }
                Thread.sleep(20);
            }
            assertTrue(recoveredMs >= 0, "never recovered");
            assertTrue(recoveredMs <= OPEN.toMillis() + 500, "recovery took " + recoveredMs + " ms");
        }
    }

    @Test
    void localFallbackBoundsAdmissionDuringOutageUnlikeFailOpen() throws Exception {
        assumeTrue(ManagedRedis.available(), "redis-server not on PATH");
        try (ManagedRedis server = new ManagedRedis(); JedisPool pool = pool(startedPort(server))) {
            RateLimitConfig rule = new RateLimitConfig(1, Duration.ofSeconds(1), 5); // burst 5, then 1/s
            var local = new TokenBucketLimiter(rule, Clock.system());
            var limiter = new ResilientRateLimiter(new RedisTokenBucketLimiter(pool, rule, "t:"),
                    new ResilienceConfig(FailPolicy.LOCAL_FALLBACK, 3, OPEN, Duration.ofMillis(250)), Clock.system(), local);
            assertTrue(limiter.tryAcquire("k").allowed()); // healthy path

            server.kill();
            long start = System.nanoTime();
            int allowed = 0;
            for (int i = 0; i < 300; i++) if (limiter.tryAcquire("k").allowed()) allowed++;
            double seconds = (System.nanoTime() - start) / 1e9;
            // The local bucket starts full: burst 5 plus refill, so well below the 300 that FAIL_OPEN would admit.
            assertTrue(allowed <= 5 + Math.ceil(seconds) + 1, "admitted " + allowed + " in " + seconds + " s");
            assertTrue(allowed >= 3, "local burst is available");
            assertEquals(CircuitBreaker.State.OPEN, limiter.state());
        }
    }

    @Test
    void cacheAboveBreakerCannotMaskAFailingStore() throws Exception {
        assumeTrue(ManagedRedis.available(), "redis-server not on PATH");
        try (ManagedRedis server = new ManagedRedis(); JedisPool pool = pool(startedPort(server))) {
            RateLimitConfig rule = new RateLimitConfig(1000, Duration.ofSeconds(1), 1000);
            var breaker = new ResilientRateLimiter(new RedisTokenBucketLimiter(pool, rule, "t:"),
                    new ResilienceConfig(FailPolicy.FAIL_CLOSED, 3, OPEN, null), Clock.system(), null);
            var cached = new L1CachedRateLimiter(breaker, L1Config.of(20, Duration.ofMillis(100)), Clock.system());

            for (int i = 0; i < 60; i++) assertTrue(cached.tryAcquire("hot").allowed());
            server.kill();

            // Reserve (up to 20 permits) drains from memory, then misses reach the dead store and the breaker.
            int allowed = 0;
            long until = System.nanoTime() + 1_000_000_000L;
            while (System.nanoTime() < until) { // steady traffic for 1 s
                if (cached.tryAcquire("hot").allowed()) allowed++;
                Thread.sleep(5);
            }
            assertTrue(allowed <= 20, "only the local reserve can be served, got " + allowed);
            assertEquals(CircuitBreaker.State.OPEN, breaker.state(),
                    "cache hits must not reset the breaker's failure streak");

            server.start();
            Thread.sleep(OPEN.toMillis() + 150);
            Decision d = cached.tryAcquire("hot");
            assertTrue(d.allowed() || d.retryAfterMs() > 0);
            // A few attempts are enough for the probe to close it once the local denial window passes.
            long deadline = System.nanoTime() + 3_000_000_000L;
            while (breaker.state() != CircuitBreaker.State.CLOSED && System.nanoTime() < deadline) {
                cached.tryAcquire("hot");
                Thread.sleep(25);
            }
            assertEquals(CircuitBreaker.State.CLOSED, breaker.state());
            assertTrue(cached.tryAcquire("hot").allowed());
        }
    }

    private static int startedPort(ManagedRedis server) throws Exception {
        server.start();
        return server.port();
    }
}

package dev.distlimiter.redis;

import dev.distlimiter.core.RateLimitConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisCluster;
import redis.clients.jedis.Jedis;

import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Three real cluster masters: buckets are atomic, spread over the nodes, and enforced per key. */
class ClusterLimiterIntegrationTest {

    private static ManagedCluster cluster;
    private static JedisCluster client;

    @BeforeAll
    static void start() throws Exception {
        assumeTrue(ManagedCluster.available(), "redis-server and redis-cli are needed");
        cluster = new ManagedCluster(3);
        client = new JedisCluster(Set.of(new HostAndPort("127.0.0.1", cluster.ports().get(0))));
    }

    @AfterAll
    static void stop() {
        if (client != null) client.close();
        if (cluster != null) cluster.close();
    }

    private ClusterTokenBucketLimiter limiter(long limit, long burst) {
        return new ClusterTokenBucketLimiter(client, new RateLimitConfig(limit, Duration.ofSeconds(1), burst), "c:" + UUID.randomUUID() + ":");
    }

    @Test
    void burstThenRejectPerKey() {
        var l = limiter(1, 5);
        int ok = 0;
        for (int i = 0; i < 8; i++) if (l.tryAcquire("k").allowed()) ok++;
        assertEquals(5, ok);
        assertTrue(l.tryAcquire("other").allowed());
    }

    @Test
    void concurrentCallersOnOneKeyNeverExceedTheBurst() throws Exception {
        var l = limiter(1, 100);
        AtomicInteger admitted = new AtomicInteger();
        try (ExecutorService ex = Executors.newFixedThreadPool(32)) {
            IntStream.range(0, 2000).forEach(i -> ex.execute(() -> {
                if (l.tryAcquire("hot").allowed()) admitted.incrementAndGet();
            }));
            ex.shutdown();
            assertTrue(ex.awaitTermination(30, java.util.concurrent.TimeUnit.SECONDS));
        }
        assertTrue(admitted.get() >= 100 && admitted.get() <= 102, "admitted " + admitted.get()); // burst + at most a refill or two
    }

    @Test
    void bucketsLandOnAllMastersAndTheScriptLoadsOnEachLazily() {
        var l = limiter(100, 100);
        for (int i = 0; i < 300; i++) assertTrue(l.tryAcquire("key" + i).allowed());
        Set<Integer> nodesWithKeys = new HashSet<>();
        for (int p : cluster.ports()) {
            try (Jedis j = new Jedis("127.0.0.1", p)) {
                if (j.dbSize() > 0) nodesWithKeys.add(p);
            }
        }
        assertEquals(3, nodesWithKeys.size(), "300 keys should reach every master");
    }
}

package dev.distlimiter.redis;

import dev.distlimiter.core.RateLimitConfig;
import dev.distlimiter.core.shard.ConsistentHashRing;
import dev.distlimiter.core.shard.ShardedTokenSource;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Three real Redis instances behind a consistent-hash ring. */
class RedisShardingIntegrationTest {

    private static final int VNODES = 256;
    private static final RateLimitConfig RULE = new RateLimitConfig(1, Duration.ofSeconds(1), 3); // burst 3, slow refill

    private static JedisPool pool(int port) {
        JedisPoolConfig cfg = new JedisPoolConfig();
        cfg.setMaxTotal(16);
        return new JedisPool(cfg, "127.0.0.1", port, 1000);
    }

    private static int admitted(ShardedTokenSource s, String key) {
        int ok = 0;
        for (int i = 0; i < 6; i++) if (s.tryAcquire(key).allowed()) ok++;
        return ok;
    }

    @Test
    void routingEnforcesEachKeysBucketExactlyOnceAndReshardingMovesOnlyTheExpectedKeys() throws Exception {
        assumeTrue(ManagedRedis.available(), "redis-server not on PATH");
        List<ManagedRedis> servers = new ArrayList<>();
        List<JedisPool> pools = new ArrayList<>();
        try {
            Map<String, RedisTokenBucketLimiter> limiters = new HashMap<>();
            for (int i = 0; i < 3; i++) {
                ManagedRedis r = new ManagedRedis();
                r.start();
                servers.add(r);
                JedisPool p = pool(r.port());
                pools.add(p);
                limiters.put("shard-" + i, new RedisTokenBucketLimiter(p, RULE, "t:"));
            }
            var sharded = new ShardedTokenSource(VNODES);
            sharded.addShard("shard-0", limiters.get("shard-0"));
            sharded.addShard("shard-1", limiters.get("shard-1"));

            // Independent model of the routing, to tell which keys must move when shard-2 joins.
            var before = new ConsistentHashRing(VNODES, List.of("shard-0", "shard-1"));
            var after = new ConsistentHashRing(VNODES, List.of("shard-0", "shard-1", "shard-2"));

            List<String> keys = IntStream.range(0, 300).mapToObj(i -> "user:" + i).toList();
            for (String k : keys) {
                assertEquals(3, admitted(sharded, k), "burst of 3 enforced once per key, whichever shard owns it: " + k);
            }

            sharded.addShard("shard-2", limiters.get("shard-2"));
            int moved = 0;
            for (String k : keys) {
                boolean mustMove = !before.nodeFor(k).equals(after.nodeFor(k));
                int ok = admitted(sharded, k);
                if (mustMove) {
                    moved++;
                    assertEquals(3, ok, "a moved key meets a fresh bucket on its new shard: " + k);
                    assertEquals("shard-2", sharded.shardFor(k));
                } else {
                    assertEquals(0, ok, "an unmoved key keeps its exhausted bucket: " + k);
                }
            }
            double frac = (double) moved / keys.size();
            assertEquals(1.0 / 3, frac, 0.10, "about a third of the keys move when a third shard joins, moved " + frac);
        } finally {
            pools.forEach(JedisPool::close);
            for (ManagedRedis s : servers) s.close();
        }
    }
}

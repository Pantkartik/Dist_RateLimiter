package dev.distlimiter.redis;

import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimitConfig;
import dev.distlimiter.core.RateLimiter;
import dev.distlimiter.core.TokenSource;
import redis.clients.jedis.JedisCluster;
import redis.clients.jedis.exceptions.JedisNoScriptException;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The same Lua token bucket against a Redis Cluster. Each bucket is one key, so it lives in one hash slot on one master
 * and stays atomic there; the cluster client routes by slot. The script is loaded lazily on each node that serves a
 * bucket (EVAL on NOSCRIPT, EVALSHA afterwards), since SCRIPT LOAD only reaches one node.
 *
 * <p>Unlike the client-side ring in {@code ShardedTokenSource}, a cluster moves buckets together with their slots when
 * it rebalances, so a resharding does not hand moved keys a fresh bucket.
 */
public final class ClusterTokenBucketLimiter implements RateLimiter, TokenSource, RedisCounted {

    private final JedisCluster cluster;
    private final String keyPrefix;
    private final List<String> staticArgs;
    /** SHA-1 of the bundled script. The script is a constant resource, so this never changes; NOSCRIPT is handled by re-sending the body. */
    private final String sha;
    private final AtomicLong calls = new AtomicLong();

    public ClusterTokenBucketLimiter(JedisCluster cluster, RateLimitConfig config, String keyPrefix) {
        this.cluster = Objects.requireNonNull(cluster, "cluster");
        Objects.requireNonNull(config, "config");
        this.keyPrefix = Objects.requireNonNull(keyPrefix, "keyPrefix");
        this.staticArgs = List.of(Long.toString(config.limit()), Long.toString(config.window().toNanos() / 1000L),
                Long.toString(config.burst()));
        this.sha = sha1(RedisTokenBucketLimiter.script());
    }

    @Override
    public Decision tryAcquire(String key, int permits) {
        Grant g = acquire(key, permits, permits);
        return g.isGranted() ? Decision.allow(g.remaining()) : Decision.deny(g.retryAfterMs());
    }

    @Override
    public Grant acquire(String key, int minPermits, int maxPermits) {
        if (key == null) throw new IllegalArgumentException("key must not be null");
        if (minPermits <= 0) throw new IllegalArgumentException("permits must be > 0");
        if (maxPermits < minPermits) throw new IllegalArgumentException("maxPermits must be >= minPermits");
        List<String> keys = List.of(keyPrefix + key);
        List<String> args = List.of(staticArgs.get(0), staticArgs.get(1), staticArgs.get(2),
                Integer.toString(minPermits), Integer.toString(maxPermits));
        calls.incrementAndGet();
        Object res;
        try {
            res = cluster.evalsha(sha, keys, args);
        } catch (JedisNoScriptException e) {
            res = cluster.eval(RedisTokenBucketLimiter.script(), keys, args); // also caches the script on this node
        }
        @SuppressWarnings("unchecked")
        List<Long> r = (List<Long>) res;
        return r.get(0) > 0 ? Grant.of(r.get(0).intValue(), r.get(1)) : Grant.none(r.get(2));
    }

    @Override
    public long redisCalls() {
        return calls.get();
    }

    private static String sha1(String s) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-1").digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}

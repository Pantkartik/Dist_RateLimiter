package dev.distlimiter.core.shard;

import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimiter;
import dev.distlimiter.core.TokenSource;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Routes each key to one shard (for example one Redis instance) through a {@link ConsistentHashRing}. A key's whole
 * bucket lives on one shard, so decisions stay atomic there.
 *
 * <p>Resharding does not migrate state. A key that moves to another shard meets an empty (full) bucket there, so
 * for roughly {@code 1/N} of the keys the limit is briefly relaxed by up to one burst; the old shard's entry simply
 * expires through its TTL. That is the price of not copying buckets between shards.
 *
 * <p>Wrap each shard's source in a {@code ResilientRateLimiter} to get a breaker and fail policy per shard.
 */
public final class ShardedTokenSource implements TokenSource, RateLimiter {

    private final ConsistentHashRing ring;
    private final Map<String, TokenSource> shards = new ConcurrentHashMap<>();

    public ShardedTokenSource(int vnodes) {
        this.ring = new ConsistentHashRing(vnodes);
    }

    public synchronized void addShard(String id, TokenSource source) {
        Objects.requireNonNull(source, "source");
        shards.put(id, source);   // register before the ring can route to it
        ring.addNode(id);
    }

    public synchronized void removeShard(String id) {
        ring.removeNode(id);      // stop routing first, then forget the source
        shards.remove(id);
    }

    public String shardFor(String key) {
        return ring.nodeFor(key);
    }

    public int shardCount() {
        return ring.size();
    }

    @Override
    public Grant acquire(String key, int minPermits, int maxPermits) {
        if (key == null) throw new IllegalArgumentException("key must not be null");
        // A concurrent removal can retire the shard between lookup and use; retry once against the new ring.
        for (int attempt = 0; ; attempt++) {
            TokenSource s = shards.get(ring.nodeFor(key));
            if (s != null) return s.acquire(key, minPermits, maxPermits);
            if (attempt >= 2) throw new IllegalStateException("no shard available for key");
        }
    }

    @Override
    public Decision tryAcquire(String key, int permits) {
        Grant g = acquire(key, permits, permits);
        return g.isGranted() ? Decision.allow(g.remaining()) : Decision.deny(g.retryAfterMs());
    }
}

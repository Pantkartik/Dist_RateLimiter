package dev.distlimiter.core.shard;

import dev.distlimiter.core.TokenSource;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class ShardedTokenSourceTest {

    private static final class CountingShard implements TokenSource {
        final AtomicInteger calls = new AtomicInteger();

        @Override
        public Grant acquire(String key, int min, int max) {
            calls.incrementAndGet();
            return Grant.of(min, 1);
        }
    }

    @Test
    void everyKeyAlwaysGoesToTheSameShardAndAllShardsGetTraffic() {
        var sharded = new ShardedTokenSource(128);
        Map<String, CountingShard> shards = new HashMap<>();
        for (int i = 0; i < 4; i++) {
            var s = new CountingShard();
            shards.put("s" + i, s);
            sharded.addShard("s" + i, s);
        }
        for (int round = 0; round < 3; round++) {
            for (int k = 0; k < 4000; k++) sharded.tryAcquire("key-" + k);
        }
        assertEquals(12_000, shards.values().stream().mapToInt(s -> s.calls.get()).sum());
        shards.values().forEach(s -> assertTrue(s.calls.get() > 0));
        // Same key, same shard, every time.
        String owner = sharded.shardFor("key-7");
        for (int i = 0; i < 10; i++) assertEquals(owner, sharded.shardFor("key-7"));
    }

    @Test
    void removedShardReceivesNothingAndItsKeysFailOverToTheRest() {
        var sharded = new ShardedTokenSource(64);
        var a = new CountingShard();
        var b = new CountingShard();
        sharded.addShard("a", a);
        sharded.addShard("b", b);
        sharded.removeShard("a");
        int before = a.calls.get();
        IntStream.range(0, 500).forEach(i -> assertTrue(sharded.tryAcquire("k" + i).allowed()));
        assertEquals(before, a.calls.get());
        assertEquals(500, b.calls.get());
        assertEquals(1, sharded.shardCount());
    }

    @Test
    void emptyShardSetFailsLoudlyAndNullKeyIsRejected() {
        var sharded = new ShardedTokenSource(8);
        assertThrows(IllegalStateException.class, () -> sharded.tryAcquire("k"));
        sharded.addShard("a", new CountingShard());
        assertThrows(IllegalArgumentException.class, () -> sharded.tryAcquire(null));
        assertThrows(NullPointerException.class, () -> sharded.addShard("b", null));
    }
}

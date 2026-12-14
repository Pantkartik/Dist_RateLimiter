package dev.distlimiter.core.shard;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

/**
 * BASELINE (PRD baseline 3): {@code hash(key) mod N} over the sorted node list. Perfectly even, but adding or removing
 * a node changes the divisor, so about {@code N/(N+1)} of all keys move. Exists to be compared with
 * {@link ConsistentHashRing} in the key-movement benchmark; do not use it for routing.
 */
public final class ModuloSharder {

    private final List<String> nodes;

    public ModuloSharder(Iterable<String> nodes) {
        TreeSet<String> sorted = new TreeSet<>();
        nodes.forEach(sorted::add);
        if (sorted.isEmpty()) throw new IllegalArgumentException("at least one node required");
        this.nodes = new ArrayList<>(sorted);
    }

    public String nodeFor(String key) {
        return nodes.get((int) Math.floorMod(Murmur3.hash64(key), (long) nodes.size()));
    }

    public int size() {
        return nodes.size();
    }
}

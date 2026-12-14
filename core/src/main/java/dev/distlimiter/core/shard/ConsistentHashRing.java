package dev.distlimiter.core.shard;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Consistent-hash ring with virtual nodes (FR-8), implemented from scratch.
 *
 * <p>Each node owns {@code vnodes} points on a 64-bit ring (the hash of {@code nodeId + "#" + i}); a key belongs to
 * the first point at or after its hash, wrapping around. Adding a node takes keys only from the nodes that precede
 * its points, and removing one hands its keys only to its successors, so on a change roughly {@code 1/N} of the keys
 * move (a modulo scheme moves about {@code N/(N+1)}). More virtual nodes even out each node's share: the relative
 * spread of a node's load shrinks roughly as {@code 1/sqrt(vnodes)}.
 *
 * <p>Lookups binary-search an immutable sorted array ({@code O(log(N*vnodes))}, no locks); membership changes rebuild
 * it ({@code O(N*vnodes*log)}), which is fine because they are rare. The mapping depends only on the set of node
 * ids, not on the order they were added, so independent limiter nodes that agree on membership agree on routing.
 */
public final class ConsistentHashRing {

    /**
     * Virtual nodes per node recommended by the S8 benchmark: a node's share has a relative spread of about
     * {@code 1/sqrt(vnodes)}, so 256 misses the +-10% key-movement target in some runs while 1024 meets it in all.
     * The ring is still tiny (16 nodes = 16,384 points).
     */
    public static final int DEFAULT_VNODES = 1024;

    private static final class Snapshot {
        final long[] points;
        final String[] owners;     // owners[i] owns points[i]
        final Set<String> nodes;

        Snapshot(long[] points, String[] owners, Set<String> nodes) {
            this.points = points;
            this.owners = owners;
            this.nodes = nodes;
        }
    }

    private final int vnodes;
    private volatile Snapshot snapshot = new Snapshot(new long[0], new String[0], Set.of());

    public ConsistentHashRing() {
        this(DEFAULT_VNODES);
    }

    public ConsistentHashRing(int vnodes) {
        if (vnodes <= 0) throw new IllegalArgumentException("vnodes must be > 0");
        this.vnodes = vnodes;
    }

    public ConsistentHashRing(int vnodes, Iterable<String> nodes) {
        this(vnodes);
        Set<String> all = new TreeSet<>();
        nodes.forEach(all::add);
        snapshot = build(all);
    }

    public synchronized boolean addNode(String nodeId) {
        if (nodeId == null || nodeId.isEmpty()) throw new IllegalArgumentException("nodeId must not be empty");
        if (snapshot.nodes.contains(nodeId)) return false;
        Set<String> all = new TreeSet<>(snapshot.nodes);
        all.add(nodeId);
        snapshot = build(all);
        return true;
    }

    public synchronized boolean removeNode(String nodeId) {
        if (!snapshot.nodes.contains(nodeId)) return false;
        Set<String> all = new TreeSet<>(snapshot.nodes);
        all.remove(nodeId);
        snapshot = build(all);
        return true;
    }

    public Set<String> nodes() {
        return snapshot.nodes;
    }

    public int size() {
        return snapshot.nodes.size();
    }

    /** The node owning {@code key}; throws if the ring is empty. */
    public String nodeFor(String key) {
        Snapshot s = snapshot;
        if (s.points.length == 0) throw new IllegalStateException("ring has no nodes");
        return s.owners[indexFor(s, Murmur3.hash64(key))];
    }

    /**
     * The first {@code count} distinct nodes clockwise from the key's position (primary first). Useful for failover
     * and replication; returns fewer if the ring has fewer nodes.
     */
    public List<String> nodesFor(String key, int count) {
        Snapshot s = snapshot;
        if (s.points.length == 0) throw new IllegalStateException("ring has no nodes");
        Set<String> out = new LinkedHashSet<>();
        int start = indexFor(s, Murmur3.hash64(key));
        int want = Math.min(count, s.nodes.size());
        for (int i = 0; i < s.points.length && out.size() < want; i++) {
            out.add(s.owners[(start + i) % s.points.length]);
        }
        return new ArrayList<>(out);
    }

    private static int indexFor(Snapshot s, long hash) {
        int i = Arrays.binarySearch(s.points, hash);
        if (i < 0) i = -i - 1;                 // first point greater than the hash
        return i == s.points.length ? 0 : i;   // wrap around
    }

    private Snapshot build(Set<String> nodes) {
        int n = nodes.size() * vnodes;
        long[] raw = new long[n];
        String[] rawOwner = new String[n];
        int k = 0;
        for (String node : nodes) {
            for (int v = 0; v < vnodes; v++) {
                raw[k] = Murmur3.hash64(node + "#" + v);
                rawOwner[k] = node;
                k++;
            }
        }
        // Sort points; break exact hash ties by node id so the result never depends on insertion order.
        Integer[] order = new Integer[n];
        for (int i = 0; i < n; i++) order[i] = i;
        Arrays.sort(order, (a, b) -> {
            int c = Long.compare(raw[a], raw[b]);
            return c != 0 ? c : rawOwner[a].compareTo(rawOwner[b]);
        });
        long[] points = new long[n];
        String[] owners = new String[n];
        for (int i = 0; i < n; i++) {
            points[i] = raw[order[i]];
            owners[i] = rawOwner[order[i]];
        }
        return new Snapshot(points, owners, Collections.unmodifiableSet(new LinkedHashSet<>(nodes)));
    }
}

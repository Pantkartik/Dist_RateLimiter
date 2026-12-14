package dev.distlimiter.core.shard;

import net.jqwik.api.*;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class ConsistentHashRingTest {

    private static List<String> nodes(int n) {
        return IntStream.range(0, n).mapToObj(i -> "limiter-" + i).toList();
    }

    private static List<String> keys(int n) {
        return IntStream.range(0, n).mapToObj(i -> "user:" + i).toList();
    }

    @Test
    void routingDependsOnMembershipNotInsertionOrder() {
        var a = new ConsistentHashRing(64);
        var b = new ConsistentHashRing(64);
        List<String> ns = new ArrayList<>(nodes(6));
        ns.forEach(a::addNode);
        Collections.reverse(ns);
        ns.forEach(b::addNode);
        var c = new ConsistentHashRing(64, nodes(6));
        for (String k : keys(5000)) {
            assertEquals(a.nodeFor(k), b.nodeFor(k));
            assertEquals(a.nodeFor(k), c.nodeFor(k));
        }
    }

    @Test
    void everyNodeGetsKeysAndLoadIsReasonablyEven() {
        var ring = new ConsistentHashRing(256, nodes(8));
        Map<String, Integer> load = new HashMap<>();
        for (String k : keys(200_000)) load.merge(ring.nodeFor(k), 1, Integer::sum);
        assertEquals(8, load.size());
        double mean = 200_000 / 8.0;
        double max = Collections.max(load.values());
        assertTrue(max / mean < 1.25, "max/mean = " + max / mean);
    }

    @Test
    void addingANodeMovesAboutOneOverNPlusOneOfTheKeysAndOnlyToTheNewNode() {
        int n = 8;
        var ring = new ConsistentHashRing(256, nodes(n));
        List<String> ks = keys(200_000);
        Map<String, String> before = new HashMap<>();
        ks.forEach(k -> before.put(k, ring.nodeFor(k)));

        ring.addNode("limiter-new");
        int moved = 0;
        for (String k : ks) {
            String now = ring.nodeFor(k);
            if (!now.equals(before.get(k))) {
                moved++;
                assertEquals("limiter-new", now, "a key may only move to the node that joined");
            }
        }
        double ideal = 1.0 / (n + 1);
        double frac = (double) moved / ks.size();
        assertEquals(ideal, frac, ideal * 0.10, "moved " + frac + ", ideal " + ideal);
    }

    @Test
    void removingANodeMovesOnlyItsKeys() {
        int n = 8;
        var ring = new ConsistentHashRing(256, nodes(n));
        List<String> ks = keys(200_000);
        Map<String, String> before = new HashMap<>();
        ks.forEach(k -> before.put(k, ring.nodeFor(k)));

        ring.removeNode("limiter-3");
        int moved = 0;
        for (String k : ks) {
            String now = ring.nodeFor(k);
            if (!now.equals(before.get(k))) {
                moved++;
                assertEquals("limiter-3", before.get(k), "only the removed node's keys may move");
            }
            assertNotEquals("limiter-3", now);
        }
        double ideal = 1.0 / n;
        double frac = (double) moved / ks.size();
        assertEquals(ideal, frac, ideal * 0.10, "moved " + frac + ", ideal " + ideal);
    }

    @Test
    void moduloHashingMovesFarMoreKeysThanTheRing() {
        List<String> ks = keys(100_000);
        var before = new ModuloSharder(nodes(8));
        var after = new ModuloSharder(nodes(9));
        long moved = ks.stream().filter(k -> !before.nodeFor(k).equals(after.nodeFor(k))).count();
        double frac = (double) moved / ks.size();
        assertTrue(frac > 0.75, "modulo should move about 8/9 of keys, moved " + frac);
    }

    @Test
    void nodesForReturnsDistinctNodesPrimaryFirst() {
        var ring = new ConsistentHashRing(64, nodes(5));
        for (String k : keys(500)) {
            List<String> three = ring.nodesFor(k, 3);
            assertEquals(3, three.size());
            assertEquals(3, Set.copyOf(three).size());
            assertEquals(ring.nodeFor(k), three.get(0));
        }
        assertEquals(5, ring.nodesFor("k", 50).size(), "capped at the number of nodes");
    }

    @Test
    void membershipChangesAreIdempotentAndEmptyRingFailsLoudly() {
        var ring = new ConsistentHashRing(8);
        assertThrows(IllegalStateException.class, () -> ring.nodeFor("k"));
        assertTrue(ring.addNode("a"));
        assertFalse(ring.addNode("a"));
        assertFalse(ring.removeNode("zzz"));
        assertEquals("a", ring.nodeFor("anything"));
        assertTrue(ring.removeNode("a"));
        assertThrows(IllegalStateException.class, () -> ring.nodeFor("k"));
        assertThrows(IllegalArgumentException.class, () -> ring.addNode(""));
        assertThrows(IllegalArgumentException.class, () -> new ConsistentHashRing(0));
    }

    @Test
    void lookupsDuringMembershipChangesAlwaysReturnAMember() throws Exception {
        var ring = new ConsistentHashRing(32, nodes(4));
        var stop = new java.util.concurrent.atomic.AtomicBoolean();
        var bad = new java.util.concurrent.atomic.AtomicInteger();
        Thread reader = new Thread(() -> {
            int i = 0;
            while (!stop.get()) {
                String n = ring.nodeFor("k" + i++);
                if (!n.startsWith("limiter-")) bad.incrementAndGet();
            }
        });
        reader.start();
        for (int i = 0; i < 200; i++) {
            ring.addNode("limiter-x" + (i % 3));
            ring.removeNode("limiter-x" + ((i + 1) % 3));
        }
        stop.set(true);
        reader.join();
        assertEquals(0, bad.get());
    }

    // ---- properties: minimal disruption for arbitrary memberships ----

    @Property(tries = 200)
    void addingANodeOnlyMovesKeysToIt(@ForAll @IntRange(min = 1, max = 12) int n,
                                      @ForAll @IntRange(min = 4, max = 64) int vnodes) {
        var ring = new ConsistentHashRing(vnodes, nodes(n));
        List<String> ks = keys(2000);
        List<String> before = ks.stream().map(ring::nodeFor).toList();
        ring.addNode("joiner");
        for (int i = 0; i < ks.size(); i++) {
            String now = ring.nodeFor(ks.get(i));
            assertTrue(now.equals(before.get(i)) || now.equals("joiner"));
        }
    }

    @Property(tries = 200)
    void removingANodeOnlyMovesItsOwnKeys(@ForAll @IntRange(min = 2, max = 12) int n,
                                          @ForAll @IntRange(min = 4, max = 64) int vnodes,
                                          @ForAll @IntRange(min = 0, max = 11) int victimIdx) {
        String victim = "limiter-" + (victimIdx % n);
        var ring = new ConsistentHashRing(vnodes, nodes(n));
        List<String> ks = keys(2000);
        List<String> before = ks.stream().map(ring::nodeFor).toList();
        ring.removeNode(victim);
        for (int i = 0; i < ks.size(); i++) {
            String now = ring.nodeFor(ks.get(i));
            if (!before.get(i).equals(victim)) assertEquals(before.get(i), now);
            else assertNotEquals(victim, now);
        }
    }
}

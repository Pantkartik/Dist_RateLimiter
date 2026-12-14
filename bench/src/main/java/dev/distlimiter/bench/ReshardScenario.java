package dev.distlimiter.bench;

import dev.distlimiter.core.shard.ConsistentHashRing;
import dev.distlimiter.core.shard.ModuloSharder;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Function;

/**
 * S8: key movement on resharding (metric M10), consistent hashing against modulo hashing.
 *
 * <p>For N nodes, count the fraction of keys that change owner when one node joins (ideal 1/(N+1)) and when one
 * leaves (ideal 1/N), and the load imbalance of the N-node layout. Pure computation: it measures the placement
 * function, so no Redis is involved (state migration costs are discussed in the docs, not measured here).
 * Node names and the key sample are derived from the run number, so repeated runs vary both.
 */
final class ReshardScenario {

    record Result(Map<String, Object> metrics) {}

    static Result run(boolean consistent, int nodes, int vnodes, int keys, long seed, int run) {
        String prefix = "r" + run + "-limiter-";
        List<String> base = new ArrayList<>();
        for (int i = 0; i < nodes; i++) base.add(prefix + i);
        String joiner = prefix + "new";
        String leaver = base.get(nodes / 2);
        List<String> afterAdd = new ArrayList<>(base);
        afterAdd.add(joiner);
        List<String> afterRemove = new ArrayList<>(base);
        afterRemove.remove(leaver);

        Function<List<String>, Function<String, String>> router = members -> {
            if (consistent) {
                var ring = new ConsistentHashRing(vnodes, members);
                return ring::nodeFor;
            }
            var mod = new ModuloSharder(members);
            return mod::nodeFor;
        };
        var before = router.apply(base);
        var added = router.apply(afterAdd);
        var removed = router.apply(afterRemove);

        Random rnd = new Random(seed * 1_000_003L + run);
        Map<String, Integer> load = new HashMap<>();
        long movedAdd = 0, movedRemove = 0;
        for (int i = 0; i < keys; i++) {
            String key = "key:" + Long.toHexString(rnd.nextLong());
            String owner = before.apply(key);
            load.merge(owner, 1, Integer::sum);
            if (!added.apply(key).equals(owner)) movedAdd++;
            if (!removed.apply(key).equals(owner)) movedRemove++;
        }

        double idealAdd = 1.0 / (nodes + 1);
        double idealRemove = 1.0 / nodes;
        double fracAdd = (double) movedAdd / keys;
        double fracRemove = (double) movedRemove / keys;
        double mean = (double) keys / nodes;
        double max = 0, sumSq = 0;
        for (int i = 0; i < nodes; i++) {
            double l = load.getOrDefault(base.get(i), 0);
            max = Math.max(max, l);
            sumSq += (l - mean) * (l - mean);
        }
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("M10_key_movement_add", fracAdd);
        m.put("M10_ideal_add", idealAdd);
        m.put("M10_relative_error_add", (fracAdd - idealAdd) / idealAdd);
        m.put("M10_key_movement_remove", fracRemove);
        m.put("M10_ideal_remove", idealRemove);
        m.put("M10_relative_error_remove", (fracRemove - idealRemove) / idealRemove);
        m.put("balance_max_over_mean", max / mean);
        m.put("balance_cv", Math.sqrt(sumSq / nodes) / mean);
        return new Result(m);
    }
}

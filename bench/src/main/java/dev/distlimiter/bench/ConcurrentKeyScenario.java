package dev.distlimiter.bench;

import dev.distlimiter.core.RateLimiter;
import dev.distlimiter.redis.RedisCounted;
import org.HdrHistogram.Histogram;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

/**
 * S2 / S3 core: N closed-loop clients hammer ONE key for a fixed duration.
 * <ul>
 *   <li>M1 over-admission = (admitted - ideal) / ideal, ideal = burst + rate x T (token bucket).</li>
 *   <li>T is the measured wall time from just before the first request to after the last response.</li>
 * </ul>
 * Latencies are recorded for information only: a closed loop suffers coordinated omission, so
 * M4 claims must come from the open-loop (constant arrival rate) scenarios, not from here.
 */
final class ConcurrentKeyScenario {

    record Result(long attempts, long admitted, double seconds, double ideal, double overAdmission,
                  Map<String, Object> metrics) {}

    static Result run(RateLimiter limiter, String key, int clients, double durationSeconds,
                      long limit, double windowSeconds, long burst) throws InterruptedException {
        return run(limiter, limiter instanceof RedisCounted rc ? rc : null, java.util.Map::of, key, clients,
                durationSeconds, limit, windowSeconds, burst);
    }

    static Result run(RateLimiter limiter, RedisCounted redisCalls,
                      java.util.function.Supplier<Map<String, Object>> extra, String key, int clients,
                      double durationSeconds, long limit, double windowSeconds, long burst) throws InterruptedException {
        AtomicLong admitted = new AtomicLong();
        AtomicLong attempts = new AtomicLong();
        List<Histogram> hists = new ArrayList<>();
        CountDownLatch ready = new CountDownLatch(clients);
        CountDownLatch go = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(clients);
        long durationNanos = (long) (durationSeconds * 1e9);
        long[] startEnd = new long[2];

        for (int i = 0; i < clients; i++) {
            Histogram h = new Histogram(3_600_000_000L, 3);
            hists.add(h);
            Thread.ofPlatform().name("client-" + i).start(() -> {
                ready.countDown();
                try {
                    go.await();
                    long deadline = startEnd[0] + durationNanos;
                    while (System.nanoTime() < deadline) {
                        long t0 = System.nanoTime();
                        boolean ok = limiter.tryAcquire(key).allowed();
                        h.recordValue((System.nanoTime() - t0) / 1000L); // microseconds
                        attempts.incrementAndGet();
                        if (ok) admitted.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }
        ready.await();
        startEnd[0] = System.nanoTime();
        go.countDown();
        done.await();
        startEnd[1] = System.nanoTime();

        double seconds = (startEnd[1] - startEnd[0]) / 1e9;
        double rate = limit / windowSeconds;
        double ideal = burst + rate * seconds;
        double eps = (admitted.get() - ideal) / ideal;

        Histogram all = new Histogram(3_600_000_000L, 3);
        hists.forEach(all::add);
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("M1_over_admission", eps);
        m.put("admitted", admitted.get());
        m.put("ideal_admitted", ideal);
        m.put("attempts", attempts.get());
        m.put("measured_seconds", seconds);
        m.put("closed_loop_latency_p50_ms", all.getValueAtPercentile(50) / 1000.0);
        m.put("closed_loop_latency_p99_ms", all.getValueAtPercentile(99) / 1000.0);
        if (redisCalls != null) {
            m.put("M6_redis_calls_per_req", (double) redisCalls.redisCalls() / attempts.get());
        }
        m.putAll(extra.get());
        return new Result(attempts.get(), admitted.get(), seconds, ideal, eps, m);
    }
}

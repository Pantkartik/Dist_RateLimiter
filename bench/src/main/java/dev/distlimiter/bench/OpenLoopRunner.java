package dev.distlimiter.bench;

import dev.distlimiter.core.RateLimiter;
import dev.distlimiter.redis.RedisCounted;
import org.HdrHistogram.AtomicHistogram;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * Open-loop (constant arrival rate) load generator, the model PRD 5.6 requires for latency claims.
 *
 * <p>Request i has an <em>intended</em> send time {@code start + i / rate}, fixed in advance and independent
 * of how fast earlier requests complete. Latency is {@code completion - intended}, so when the system
 * stalls, every request that should have been sent during the stall is charged the wait it would have
 * seen (this is what avoids coordinated omission). A closed loop instead stops sending while stalled
 * and records one slow sample.
 *
 * <p>Requests after the first {@code warmupSeconds} are measured; earlier ones still run and are discarded.
 */
final class OpenLoopRunner {

    record Config(double rate, double durationSeconds, double warmupSeconds, int keys, long seed) {
        Config {
            if (rate <= 0 || durationSeconds <= 0 || warmupSeconds < 0 || keys <= 0)
                throw new IllegalArgumentException("invalid open-loop config");
        }
    }

    record Result(long measured, long errors, double achievedRps, Map<String, Object> metrics) {
        double p99Ms() {
            return (double) metrics.get("M4_p99_ms");
        }

        double errorRate() {
            return (double) metrics.get("error_rate");
        }
    }

    private static final long MAX_US = 600_000_000L; // 10 minutes in microseconds

    static Result run(RateLimiter limiter, Config cfg) throws InterruptedException {
        long total = (long) Math.ceil((cfg.warmupSeconds() + cfg.durationSeconds()) * cfg.rate());
        long warmupCount = (long) Math.ceil(cfg.warmupSeconds() * cfg.rate());
        double nanosPerRequest = 1e9 / cfg.rate();
        Random rnd = new Random(cfg.seed());

        AtomicHistogram latency = new AtomicHistogram(MAX_US, 3);
        AtomicHistogram lag = new AtomicHistogram(MAX_US, 3);
        AtomicLong errors = new AtomicLong();
        AtomicLong measuredDone = new AtomicLong();
        AtomicLong lastDone = new AtomicLong();

        long start = System.nanoTime() + 50_000_000L; // let the dispatcher spin up
        long measureStart = start + (long) (warmupCount * nanosPerRequest);

        ExecutorService ex = Executors.newVirtualThreadPerTaskExecutor();
        for (long i = 0; i < total; i++) {
            long intended = start + (long) (i * nanosPerRequest);
            long now;
            while ((now = System.nanoTime()) < intended) {
                long wait = intended - now;
                if (wait > 200_000L) LockSupport.parkNanos(wait - 100_000L);
                else Thread.onSpinWait();
            }
            boolean measured = i >= warmupCount;
            if (measured) lag.recordValue(Math.min(MAX_US, (System.nanoTime() - intended) / 1000L));
            String key = "k" + rnd.nextInt(cfg.keys());
            ex.execute(() -> {
                boolean failed = false;
                try {
                    limiter.tryAcquire(key);
                } catch (RuntimeException e) {
                    failed = true;
                }
                long done = System.nanoTime();
                if (measured) {
                    latency.recordValue(Math.min(MAX_US, Math.max(0, (done - intended) / 1000L)));
                    if (failed) errors.incrementAndGet();
                    measuredDone.incrementAndGet();
                    lastDone.accumulateAndGet(done, Math::max);
                }
            });
        }
        ex.shutdown();
        boolean finished = ex.awaitTermination(60, TimeUnit.SECONDS);

        long measuredCount = total - warmupCount;
        long unfinished = measuredCount - measuredDone.get(); // timed out: count as errors
        long totalErrors = errors.get() + (finished ? 0 : unfinished);
        double window = Math.max(1e-9, (Math.max(lastDone.get(), measureStart) - measureStart) / 1e9);
        double achieved = measuredDone.get() / window;

        Map<String, Object> m = new LinkedHashMap<>();
        m.put("offered_rps", cfg.rate());
        m.put("achieved_rps", achieved);
        m.put("measured_requests", measuredCount);
        m.put("error_rate", measuredCount == 0 ? 0.0 : (double) totalErrors / measuredCount);
        m.put("M4_p50_ms", latency.getValueAtPercentile(50) / 1000.0);
        m.put("M4_p95_ms", latency.getValueAtPercentile(95) / 1000.0);
        m.put("M4_p99_ms", latency.getValueAtPercentile(99) / 1000.0);
        m.put("M4_p999_ms", latency.getValueAtPercentile(99.9) / 1000.0);
        m.put("M4_max_ms", latency.getMaxValue() / 1000.0);
        m.put("dispatch_lag_p99_ms", lag.getValueAtPercentile(99) / 1000.0);
        if (limiter instanceof RedisCounted rc) {
            m.put("M6_redis_calls_per_req", (double) rc.redisCalls() / (total + 0.0));
        }
        return new Result(measuredCount, totalErrors, achieved, m);
    }
}

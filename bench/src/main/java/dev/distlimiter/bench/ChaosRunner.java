package dev.distlimiter.bench;

import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimiter;
import org.HdrHistogram.AtomicHistogram;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

/**
 * Open-loop load with a scripted fault (S9 / S10): warmup, a baseline phase, a fault phase, then a recovery phase.
 * Latency is measured from each request's intended send time (see {@link OpenLoopRunner}).
 *
 * <p>Every request is also decided by an in-process {@code shadow} limiter with the same rule that never fails; where
 * the real answer differs from the shadow's, it is counted as a misdecision (M13): an over-admission if the real
 * limiter allowed what the shadow denied, a false reject for the opposite. The baseline phase's mismatch rate is the
 * noise floor of that comparison.
 *
 * <p>Phases are assigned at dispatch time. Fault removal is complete when {@link Fault#remove()} returns (for a
 * killed Redis: when the restarted server accepts connections), and the recovery clock starts then.
 */
final class ChaosRunner {

    interface Fault {
        void inject() throws Exception;

        void remove() throws Exception;
    }

    record Config(double rate, int keys, long seed, double warmupSeconds, double baselineSeconds, double faultSeconds,
                  double recoverySeconds, long bucketMillis) {}

    private static final int BASELINE = 0, FAULT = 1, RECOVERY = 2;
    private static final long MAX_US = 120_000_000L;

    private static final class Phase {
        final AtomicLong total = new AtomicLong(), errors = new AtomicLong(), allowed = new AtomicLong();
        final AtomicLong overAdmit = new AtomicLong(), falseReject = new AtomicLong();
        final AtomicHistogram latency = new AtomicHistogram(MAX_US, 2);
    }

    private static final class Bucket {
        final AtomicLong total = new AtomicLong(), errors = new AtomicLong();
        final AtomicHistogram latency = new AtomicHistogram(MAX_US, 2);
    }

    /** @param state breaker state name sampled during the run, e.g. "CLOSED"; a limiter without a breaker reports "CLOSED" */
    static Map<String, Object> run(RateLimiter limiter, RateLimiter shadow, Fault fault, Supplier<String> state, Config cfg)
            throws Exception {
        long nanosPer = (long) (1e9 / cfg.rate());
        long warmupCount = (long) Math.ceil(cfg.warmupSeconds() * cfg.rate());
        long bucketNanos = cfg.bucketMillis() * 1_000_000L;
        Phase[] phases = {new Phase(), new Phase(), new Phase()};
        ConcurrentHashMap<Long, Bucket> buckets = new ConcurrentHashMap<>();
        List<long[]> stateSamples = java.util.Collections.synchronizedList(new ArrayList<>()); // {nanos, isClosed}

        long start = System.nanoTime() + 50_000_000L;
        long measureStart = start + (long) (cfg.warmupSeconds() * 1e9);
        long injectPlanned = measureStart + (long) (cfg.baselineSeconds() * 1e9);
        long removePlanned = injectPlanned + (long) (cfg.faultSeconds() * 1e9);
        long recoveryNanos = (long) (cfg.recoverySeconds() * 1e9);

        long[] times = new long[2]; // [injectedAt, removedAt]
        int[] phase = {BASELINE};
        Throwable[] scriptError = new Throwable[1];
        java.util.concurrent.atomic.AtomicBoolean stop = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.concurrent.atomic.AtomicBoolean running = new java.util.concurrent.atomic.AtomicBoolean(true);

        Thread sampler = Thread.ofPlatform().daemon().name("state-sampler").start(() -> {
            while (running.get()) {
                stateSamples.add(new long[]{System.nanoTime(), "CLOSED".equals(state.get()) ? 1 : 0});
                LockSupport.parkNanos(20_000_000L);
            }
        });
        Thread script = Thread.ofPlatform().daemon().name("fault-script").start(() -> {
            try {
                sleepUntil(injectPlanned);
                synchronized (phase) { phase[0] = FAULT; }
                times[0] = System.nanoTime();
                fault.inject();
                sleepUntil(removePlanned);
                fault.remove();
                times[1] = System.nanoTime();
                synchronized (phase) { phase[0] = RECOVERY; }
            } catch (Throwable t) {
                scriptError[0] = t;
                stop.set(true);
            }
        });

        Random rnd = new Random(cfg.seed());
        // Platform threads, not virtual: Jedis's connection code holds monitors during socket I/O, which pins virtual
        // threads to the few carrier threads, and a slow store would then throttle the load generator itself.
        ExecutorService ex = Executors.newCachedThreadPool(Thread.ofPlatform().daemon().name("chaos-req-", 0).factory());
        long hardStop = removePlanned + recoveryNanos + 120_000_000_000L; // safety cap if removal never completes
        for (long i = 0; !stop.get(); i++) {
            long intended = start + (long) (i * (double) nanosPer);
            long removedAt = times[1];
            if (removedAt != 0 && intended - removedAt > recoveryNanos) break;
            if (intended > hardStop) break;
            long now;
            while ((now = System.nanoTime()) < intended) {
                long wait = intended - now;
                if (wait > 200_000L) LockSupport.parkNanos(wait - 100_000L);
                else Thread.onSpinWait();
            }
            if (i < warmupCount) {
                String key = "k" + rnd.nextInt(cfg.keys());
                ex.execute(() -> {
                    shadow.tryAcquire(key); // keep the shadow's per-key state in step with the real limiter's
                    safe(limiter, key);
                });
                continue;
            }
            int ph;
            synchronized (phase) { ph = phase[0]; }
            String key = "k" + rnd.nextInt(cfg.keys());
            Phase p = phases[ph];
            Bucket b = buckets.computeIfAbsent((intended - measureStart) / bucketNanos, x -> new Bucket());
            ex.execute(() -> {
                boolean wantAllow = shadow.tryAcquire(key).allowed();
                Decision d = null;
                boolean failed = false;
                try {
                    d = limiter.tryAcquire(key);
                } catch (RuntimeException e) {
                    failed = true;
                }
                long us = Math.min(MAX_US, Math.max(0, (System.nanoTime() - intended) / 1000L));
                p.total.incrementAndGet();
                b.total.incrementAndGet();
                p.latency.recordValue(us);
                b.latency.recordValue(us);
                if (failed) {
                    p.errors.incrementAndGet();
                    b.errors.incrementAndGet();
                } else if (d.allowed()) {
                    p.allowed.incrementAndGet();
                    if (!wantAllow) p.overAdmit.incrementAndGet();
                } else if (wantAllow) {
                    p.falseReject.incrementAndGet();
                }
            });
        }
        ex.shutdown();
        ex.awaitTermination(120, TimeUnit.SECONDS);
        script.join(60_000);
        running.set(false);
        sampler.join(1000);
        if (scriptError[0] != null) throw new IllegalStateException("fault script failed", scriptError[0]);

        return analyse(phases, buckets, stateSamples, measureStart, times[0], times[1], bucketNanos, cfg);
    }

    private static void safe(RateLimiter l, String key) {
        try {
            l.tryAcquire(key);
        } catch (RuntimeException ignored) {
        }
    }

    private static void sleepUntil(long nanoTime) {
        long wait;
        while ((wait = nanoTime - System.nanoTime()) > 0) LockSupport.parkNanos(Math.min(wait, 50_000_000L));
    }

    private static Map<String, Object> analyse(Phase[] phases, ConcurrentHashMap<Long, Bucket> buckets, List<long[]> samples,
                                               long measureStart, long injectedAt, long removedAt, long bucketNanos, Config cfg) {
        Map<String, Object> m = new LinkedHashMap<>();
        Phase base = phases[BASELINE], f = phases[FAULT], rec = phases[RECOVERY];
        m.put("offered_rps", cfg.rate());
        m.put("fault_duration_s", (removedAt - injectedAt) / 1e9);

        m.put("M4_p50_ms_baseline", base.latency.getValueAtPercentile(50) / 1000.0);
        m.put("M4_p99_ms_baseline", base.latency.getValueAtPercentile(99) / 1000.0);
        m.put("error_rate_baseline", rate(base.errors.get(), base.total.get()));
        m.put("misdecision_rate_baseline", rate(base.overAdmit.get() + base.falseReject.get(), base.total.get()));

        m.put("allowed_rate_baseline", rate(base.allowed.get(), base.total.get()));
        m.put("requests_fault", f.total.get());
        m.put("M11_availability_fault", f.total.get() == 0 ? 0.0 : 1.0 - rate(f.errors.get(), f.total.get()));
        m.put("allowed_rate_fault", rate(f.allowed.get(), f.total.get()));
        m.put("allowed_fault", f.allowed.get());
        m.put("M13_over_admissions_fault", f.overAdmit.get());
        m.put("M13_false_rejects_fault", f.falseReject.get());
        m.put("M13_misdecision_rate_fault", rate(f.overAdmit.get() + f.falseReject.get(), f.total.get()));
        m.put("M4_p50_ms_fault", f.latency.getValueAtPercentile(50) / 1000.0);
        m.put("M4_p99_ms_fault", f.latency.getValueAtPercentile(99) / 1000.0);
        m.put("M4_p999_ms_fault", f.latency.getValueAtPercentile(99.9) / 1000.0);

        m.put("M4_p99_ms_recovery", rec.latency.getValueAtPercentile(99) / 1000.0);
        m.put("error_rate_recovery", rate(rec.errors.get(), rec.total.get()));
        m.put("misdecision_rate_recovery", rate(rec.overAdmit.get() + rec.falseReject.get(), rec.total.get()));

        // Time from the breaker leaving CLOSED after the fault began.
        long openedAfter = -1;
        for (long[] s : samples) {
            if (s[0] >= injectedAt && s[1] == 0) {
                openedAfter = (s[0] - injectedAt) / 1_000_000L;
                break;
            }
        }
        m.put("breaker_open_after_ms", openedAfter);

        // M12: first moment after removal when two consecutive buckets are healthy and the store serves decisions again.
        double threshold = Math.max(2 * base.latency.getValueAtPercentile(99) / 1000.0, base.latency.getValueAtPercentile(99) / 1000.0 + 1.0);
        long firstBucket = Math.max(0, (removedAt - measureStart + bucketNanos - 1) / bucketNanos);
        long lastBucket = buckets.keySet().stream().mapToLong(Long::longValue).max().orElse(-1);
        long mttrMs = -1;
        for (long b = firstBucket; b < lastBucket; b++) {
            if (healthy(buckets.get(b), threshold, samples, measureStart + (b + 1) * bucketNanos)
                    && healthy(buckets.get(b + 1), threshold, samples, measureStart + (b + 2) * bucketNanos)) {
                mttrMs = Math.max(0, (measureStart + b * bucketNanos - removedAt) / 1_000_000L);
                break;
            }
        }
        m.put("M12_mttr_ms", mttrMs);
        m.put("recovery_p99_threshold_ms", threshold);
        return m;
    }

    private static boolean healthy(Bucket b, double thresholdMs, List<long[]> samples, long bucketEnd) {
        if (b == null || b.total.get() == 0) return false;
        if (rate(b.errors.get(), b.total.get()) > 0.001) return false;
        if (b.latency.getValueAtPercentile(99) / 1000.0 > thresholdMs) return false;
        long[] last = null;
        synchronized (samples) {
            for (long[] s : samples) {
                if (s[0] > bucketEnd) break;
                last = s;
            }
        }
        return last == null || last[1] == 1; // the breaker (if any) is closed: decisions come from the store again
    }

    private static double rate(long part, long total) {
        return total == 0 ? 0.0 : (double) part / total;
    }
}

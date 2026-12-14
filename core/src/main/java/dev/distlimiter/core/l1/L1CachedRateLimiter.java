package dev.distlimiter.core.l1;

import dev.distlimiter.core.Clock;
import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimiter;
import dev.distlimiter.core.TokenSource;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Local (L1) permit reserve in front of a shared {@link TokenSource} (FR-7). A hot key fetches permits in
 * batches and serves most requests from memory, so the shared store sees far fewer calls (metric M6) and most
 * decisions never leave the process (metric M7).
 *
 * <h3>Correctness</h3>
 * Every locally admitted request spends a permit that was first taken from the shared store, so the cluster never
 * admits more than the store allowed: the cache cannot over-admit. What it can do is under-admit: permits sitting
 * in one node's reserve are invisible to other nodes, and a reserve older than {@code reserveTtl} is discarded.
 * That loss is bounded by {@code batchSize} permits per key per node per {@code reserveTtl}. Keep
 * {@code batchSize} well below the rule's burst, or one node can hoard a whole bucket.
 *
 * <h3>Behaviour</h3>
 * <ul>
 *   <li>Cold keys (fewer than {@code hotMisses} misses in a TTL) fetch exactly what the request needs.</li>
 *   <li>Concurrent misses for one key queue on that key's lock, so one fetch serves them all (no thundering herd);
 *       the key's lock is held during the store call, so a slow store slows that key's callers, never other keys
 *       (the sweep that enforces {@code maxKeys} only try-locks, so it never waits on a store call).</li>
 *   <li>When the store says "not before X ms", requests for that many permits or more are rejected locally until X,
 *       which is correct (permits only reappear by refill) and keeps rejected hot-key traffic off the store.</li>
 *   <li>Store failures propagate to the caller unchanged; put the breaker below the cache
 *       (a {@code ResilientRateLimiter} as the source), not above it, so hits cannot hide a failing store.</li>
 * </ul>
 */
public final class L1CachedRateLimiter implements RateLimiter {

    /** Counters. M7 = (hits + localDenials) / decisions; M6 = sourceCalls / decisions. */
    public record Stats(long decisions, long hits, long localDenials, long sourceCalls, long permitsFetched,
                        long permitsExpired, long bypassed, int trackedKeys) {
        public double hitRatio() {
            return decisions == 0 ? 0 : (double) (hits + localDenials) / decisions;
        }

        public double sourceCallsPerDecision() {
            return decisions == 0 ? 0 : (double) sourceCalls / decisions;
        }
    }

    private static final class State {
        final ReentrantLock lock = new ReentrantLock();
        long reserve;
        long reserveExpiresAt;
        int recentMisses;
        long lastMissAt;
        long denyUntil;          // reject locally until then...
        int denyPermits;         // ...requests asking for at least this many
        boolean initialised;
    }

    private final TokenSource source;
    private final L1Config config;
    private final Clock clock;
    private final long ttlNanos;
    private final ConcurrentHashMap<String, State> states = new ConcurrentHashMap<>();

    private final AtomicLong decisions = new AtomicLong();
    private final AtomicLong hits = new AtomicLong();
    private final AtomicLong localDenials = new AtomicLong();
    private final AtomicLong sourceCalls = new AtomicLong();
    private final AtomicLong permitsFetched = new AtomicLong();
    private final AtomicLong permitsExpired = new AtomicLong();
    private final AtomicLong bypassed = new AtomicLong();

    public L1CachedRateLimiter(TokenSource source, L1Config config, Clock clock) {
        this.source = Objects.requireNonNull(source, "source");
        this.config = Objects.requireNonNull(config, "config");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.ttlNanos = config.reserveTtl().toNanos();
    }

    @Override
    public Decision tryAcquire(String key, int permits) {
        if (key == null) throw new IllegalArgumentException("key must not be null");
        if (permits <= 0) throw new IllegalArgumentException("permits must be > 0");
        decisions.incrementAndGet();

        State s = states.get(key);
        if (s == null) {
            if (states.size() >= config.maxKeys()) {
                sweep();
                if (states.size() >= config.maxKeys()) { // still full: do not cache this key
                    bypassed.incrementAndGet();
                    return direct(key, permits);
                }
            }
            s = states.computeIfAbsent(key, k -> new State());
        }

        s.lock.lock();
        try {
            long now = clock.nanoTime();
            expireReserve(s, now);

            if (s.reserve >= permits) {
                s.reserve -= permits;
                hits.incrementAndGet();
                return Decision.allow(s.reserve);
            }
            if (now - s.denyUntil < 0 && permits >= s.denyPermits) {
                localDenials.incrementAndGet();
                return Decision.deny(nanosToMillisCeil(s.denyUntil - now));
            }

            // Miss: go to the shared store.
            if (now - s.lastMissAt > ttlNanos) s.recentMisses = 0;
            s.lastMissAt = now;
            s.recentMisses++;
            int want = s.recentMisses >= config.hotMisses() ? Math.max(config.batchSize(), permits) : permits;

            sourceCalls.incrementAndGet();
            TokenSource.Grant g = source.acquire(key, permits, want);
            if (g.granted() >= permits) {
                permitsFetched.addAndGet(g.granted());
                s.reserve += g.granted() - permits;
                s.reserveExpiresAt = now + ttlNanos;
                s.denyUntil = 0;
                return Decision.allow(s.reserve);
            }
            long retryNanos = Math.max(1, g.retryAfterMs()) * 1_000_000L;
            s.denyUntil = now + retryNanos;
            s.denyPermits = permits;
            return Decision.deny(g.retryAfterMs());
        } finally {
            s.lock.unlock();
        }
    }

    private Decision direct(String key, int permits) {
        sourceCalls.incrementAndGet();
        TokenSource.Grant g = source.acquire(key, permits, permits);
        return g.granted() >= permits ? Decision.allow(g.remaining()) : Decision.deny(g.retryAfterMs());
    }

    private void expireReserve(State s, long now) {
        if (s.reserve > 0 && now - s.reserveExpiresAt >= 0) {
            permitsExpired.addAndGet(s.reserve);
            s.reserve = 0;
        }
    }

    /** Drop keys with no live reserve and no active local denial. Rare: only when the key cap is reached. */
    private void sweep() {
        long now = clock.nanoTime();
        states.entrySet().removeIf(e -> {
            State s = e.getValue();
            if (!s.lock.tryLock()) return false; // in use (possibly mid store call): keep it, never block the sweep
            try {
                boolean reserveLive = s.reserve > 0 && now - s.reserveExpiresAt < 0;
                boolean denying = now - s.denyUntil < 0;
                if (s.reserve > 0 && !reserveLive) permitsExpired.addAndGet(s.reserve);
                return !reserveLive && !denying;
            } finally {
                s.lock.unlock();
            }
        });
    }

    public Stats stats() {
        return new Stats(decisions.get(), hits.get(), localDenials.get(), sourceCalls.get(), permitsFetched.get(),
                permitsExpired.get(), bypassed.get(), states.size());
    }

    private static long nanosToMillisCeil(long nanos) {
        return (nanos + 999_999L) / 1_000_000L;
    }
}

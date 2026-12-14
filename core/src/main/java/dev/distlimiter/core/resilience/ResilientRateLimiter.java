package dev.distlimiter.core.resilience;

import dev.distlimiter.core.Clock;
import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimiter;
import dev.distlimiter.core.TokenSource;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Wraps a store whose answers can fail (for example because Redis is down) with a circuit breaker and a
 * per-rule {@link FailPolicy}. While the breaker is open the store is not called at all, so callers do not
 * pay connection timeouts and the failing store is not hammered; the policy answers immediately.
 *
 * <p>It is both a {@link RateLimiter} and a {@link TokenSource}, so it can sit under an L1 cache: the cache
 * then only reaches the breaker on misses, which keeps cache hits from masking a failing store.
 *
 * <p>Fallback answers are not store answers: they are counted separately in {@link Stats} (metric M13).
 * Under FAIL_OPEN and FAIL_CLOSED, {@code remaining} is 0 and carries no meaning; a fallback grants exactly the
 * minimum asked for, never a batch.
 */
public final class ResilientRateLimiter implements RateLimiter, TokenSource {

    /** Point-in-time counters. */
    public record Stats(CircuitBreaker.State state, long timesOpened, long delegateCalls, long delegateFailures,
                        long slowCalls, long shortCircuited, long fallbackAllowed, long fallbackDenied) {}

    private final TokenSource source;
    private final ResilienceConfig config;
    private final RateLimiter localFallback;
    private final CircuitBreaker breaker;
    private final Clock clock;
    private final long slowNanos;

    private final AtomicLong delegateCalls = new AtomicLong();
    private final AtomicLong delegateFailures = new AtomicLong();
    private final AtomicLong slowCalls = new AtomicLong();
    private final AtomicLong shortCircuited = new AtomicLong();
    private final AtomicLong fallbackAllowed = new AtomicLong();
    private final AtomicLong fallbackDenied = new AtomicLong();

    /** Wrap a plain limiter (one permit group per call). {@code LOCAL_FALLBACK} needs the other constructor. */
    public ResilientRateLimiter(RateLimiter delegate, ResilienceConfig config, Clock clock) {
        this(asSource(Objects.requireNonNull(delegate, "delegate")), config, clock, null);
    }

    /** @param localFallback required iff the policy is {@link FailPolicy#LOCAL_FALLBACK} */
    public ResilientRateLimiter(TokenSource source, ResilienceConfig config, Clock clock, RateLimiter localFallback) {
        this.source = Objects.requireNonNull(source, "source");
        this.config = Objects.requireNonNull(config, "config");
        this.clock = Objects.requireNonNull(clock, "clock");
        if ((config.policy() == FailPolicy.LOCAL_FALLBACK) != (localFallback != null)) {
            throw new IllegalArgumentException("a local fallback limiter is required for, and only for, LOCAL_FALLBACK");
        }
        this.localFallback = localFallback;
        this.breaker = new CircuitBreaker(config.failureThreshold(), config.openDuration(), clock);
        this.slowNanos = config.slowCallLimit() == null ? Long.MAX_VALUE : config.slowCallLimit().toNanos();
    }

    @Override
    public Decision tryAcquire(String key, int permits) {
        Grant g = acquire(key, permits, permits);
        return g.isGranted() ? Decision.allow(g.remaining()) : Decision.deny(g.retryAfterMs());
    }

    @Override
    public Grant acquire(String key, int minPermits, int maxPermits) {
        // Validate here so a caller bug is never mistaken for a store failure.
        if (key == null) throw new IllegalArgumentException("key must not be null");
        if (minPermits <= 0) throw new IllegalArgumentException("permits must be > 0");
        if (maxPermits < minPermits) throw new IllegalArgumentException("maxPermits must be >= minPermits");

        CircuitBreaker.Permit permit = breaker.tryPermit();
        if (permit == CircuitBreaker.Permit.DENIED) {
            shortCircuited.incrementAndGet();
            return fallback(key, minPermits);
        }
        delegateCalls.incrementAndGet();
        long t0 = clock.nanoTime();
        Grant g;
        try {
            g = source.acquire(key, minPermits, maxPermits);
        } catch (IllegalArgumentException e) {
            breaker.release(permit); // the store rejected the arguments; not a store failure
            throw e;
        } catch (RuntimeException e) {
            delegateFailures.incrementAndGet();
            breaker.onFailure(permit);
            return fallback(key, minPermits);
        }
        if (clock.nanoTime() - t0 > slowNanos) {
            slowCalls.incrementAndGet();
            breaker.onFailure(permit); // too slow to trust, but the answer itself is valid
        } else {
            breaker.onSuccess(permit);
        }
        return g;
    }

    private Grant fallback(String key, int minPermits) {
        switch (config.policy()) {
            case FAIL_OPEN:
                fallbackAllowed.incrementAndGet();
                return Grant.of(minPermits, 0);
            case LOCAL_FALLBACK:
                Decision d = localFallback.tryAcquire(key, minPermits);
                if (d.allowed()) {
                    fallbackAllowed.incrementAndGet();
                    return Grant.of(minPermits, d.remaining());
                }
                fallbackDenied.incrementAndGet();
                return Grant.none(d.retryAfterMs());
            default: // FAIL_CLOSED
                fallbackDenied.incrementAndGet();
                long waitMs = breaker.nanosUntilProbe() / 1_000_000L;
                // Open: wait for the probe. Not open (a single failure while closed, or half-open with a probe in
                // flight): there is no fixed wait, so suggest a short retry rather than a whole open period.
                return Grant.none(waitMs > 0 ? waitMs : Math.min(100, config.openDuration().toMillis()));
        }
    }

    public CircuitBreaker.State state() {
        return breaker.state();
    }

    public Stats stats() {
        return new Stats(breaker.state(), breaker.timesOpened(), delegateCalls.get(), delegateFailures.get(),
                slowCalls.get(), shortCircuited.get(), fallbackAllowed.get(), fallbackDenied.get());
    }

    private static TokenSource asSource(RateLimiter limiter) {
        return (key, min, max) -> {
            Decision d = limiter.tryAcquire(key, min);
            return d.allowed() ? Grant.of(min, d.remaining()) : Grant.none(d.retryAfterMs());
        };
    }
}

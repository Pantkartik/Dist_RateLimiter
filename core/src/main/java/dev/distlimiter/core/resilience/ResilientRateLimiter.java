package dev.distlimiter.core.resilience;

import dev.distlimiter.core.Clock;
import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimiter;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Wraps a limiter whose decisions can fail (for example because Redis is down) with a circuit breaker and a
 * per-rule {@link FailPolicy}. While the breaker is open the delegate is not called at all, so callers do not
 * pay connection timeouts and the failing store is not hammered; the policy answers immediately.
 *
 * <p>Fallback decisions are not real limiter decisions: {@code remaining} is 0 and carries no meaning. They
 * are counted separately in {@link Stats} so misdecisions during a fault can be reported (metric M13).
 */
public final class ResilientRateLimiter implements RateLimiter {

    /** Point-in-time counters. */
    public record Stats(CircuitBreaker.State state, long timesOpened, long delegateCalls, long delegateFailures,
                        long slowCalls, long shortCircuited, long fallbackAllowed, long fallbackDenied) {}

    private final RateLimiter delegate;
    private final ResilienceConfig config;
    private final CircuitBreaker breaker;
    private final Clock clock;
    private final long slowNanos;

    private final AtomicLong delegateCalls = new AtomicLong();
    private final AtomicLong delegateFailures = new AtomicLong();
    private final AtomicLong slowCalls = new AtomicLong();
    private final AtomicLong shortCircuited = new AtomicLong();
    private final AtomicLong fallbackAllowed = new AtomicLong();
    private final AtomicLong fallbackDenied = new AtomicLong();

    public ResilientRateLimiter(RateLimiter delegate, ResilienceConfig config, Clock clock) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.config = Objects.requireNonNull(config, "config");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.breaker = new CircuitBreaker(config.failureThreshold(), config.openDuration(), clock);
        this.slowNanos = config.slowCallLimit() == null ? Long.MAX_VALUE : config.slowCallLimit().toNanos();
    }

    @Override
    public Decision tryAcquire(String key, int permits) {
        // Validate here so a caller bug is never mistaken for a store failure.
        if (key == null) throw new IllegalArgumentException("key must not be null");
        if (permits <= 0) throw new IllegalArgumentException("permits must be > 0");

        CircuitBreaker.Permit permit = breaker.tryPermit();
        if (permit == CircuitBreaker.Permit.DENIED) {
            shortCircuited.incrementAndGet();
            return fallback();
        }
        delegateCalls.incrementAndGet();
        long t0 = clock.nanoTime();
        Decision d;
        try {
            d = delegate.tryAcquire(key, permits);
        } catch (IllegalArgumentException e) {
            breaker.release(permit); // the delegate rejected the arguments; not a store failure
            throw e;
        } catch (RuntimeException e) {
            delegateFailures.incrementAndGet();
            breaker.onFailure(permit);
            return fallback();
        }
        if (clock.nanoTime() - t0 > slowNanos) {
            slowCalls.incrementAndGet();
            breaker.onFailure(permit); // too slow to trust, but the decision itself is valid
        } else {
            breaker.onSuccess(permit);
        }
        return d;
    }

    private Decision fallback() {
        if (config.policy() == FailPolicy.FAIL_OPEN) {
            fallbackAllowed.incrementAndGet();
            return Decision.allow(0);
        }
        fallbackDenied.incrementAndGet();
        long waitMs = breaker.nanosUntilProbe() / 1_000_000L;
        // Half-open with a probe in flight has no fixed wait; suggest a short retry.
        return Decision.deny(waitMs > 0 ? waitMs : Math.min(1000, config.openDuration().toMillis()));
    }

    public CircuitBreaker.State state() {
        return breaker.state();
    }

    public Stats stats() {
        return new Stats(breaker.state(), breaker.timesOpened(), delegateCalls.get(), delegateFailures.get(),
                slowCalls.get(), shortCircuited.get(), fallbackAllowed.get(), fallbackDenied.get());
    }
}

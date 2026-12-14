package dev.distlimiter.core.resilience;

import dev.distlimiter.core.Clock;

import java.util.Objects;

/**
 * Consecutive-failure circuit breaker with a single half-open probe.
 *
 * <pre>
 * CLOSED  --(failureThreshold consecutive failures)--> OPEN
 * OPEN    --(openDuration elapsed, next caller)------> HALF_OPEN (that caller is the only probe)
 * HALF_OPEN --probe succeeds--> CLOSED     --probe fails--> OPEN (full openDuration again)
 * </pre>
 * Calls that started before a transition never change the state they did not start in: only the probe can
 * close the breaker, and only calls issued while CLOSED count towards opening it. The CLOSED success path is
 * a volatile read plus a counter reset; state changes are rare and synchronized.
 */
public final class CircuitBreaker {

    public enum State { CLOSED, OPEN, HALF_OPEN }

    /** Result of asking to make a call. Pass it back to {@link #onSuccess}, {@link #onFailure} or {@link #release}. */
    public enum Permit { DENIED, NORMAL, PROBE }

    private final int failureThreshold;
    private final long openNanos;
    private final Clock clock;

    private volatile State state = State.CLOSED;
    private volatile int consecutiveFailures; // written under the monitor, read lock-free on the CLOSED path
    private long openUntilNanos;       // guarded by this
    private boolean probeInFlight;     // guarded by this
    private long timesOpened;          // guarded by this

    public CircuitBreaker(int failureThreshold, java.time.Duration openDuration, Clock clock) {
        if (failureThreshold <= 0) throw new IllegalArgumentException("failureThreshold must be > 0");
        Objects.requireNonNull(openDuration, "openDuration");
        if (openDuration.isZero() || openDuration.isNegative())
            throw new IllegalArgumentException("openDuration must be positive");
        this.failureThreshold = failureThreshold;
        this.openNanos = openDuration.toNanos();
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public Permit tryPermit() {
        if (state == State.CLOSED) return Permit.NORMAL;
        synchronized (this) {
            switch (state) {
                case CLOSED:
                    return Permit.NORMAL;
                case OPEN:
                    if (clock.nanoTime() - openUntilNanos >= 0) {
                        state = State.HALF_OPEN;
                        probeInFlight = true;
                        return Permit.PROBE;
                    }
                    return Permit.DENIED;
                default: // HALF_OPEN
                    if (!probeInFlight) {
                        probeInFlight = true;
                        return Permit.PROBE;
                    }
                    return Permit.DENIED;
            }
        }
    }

    public void onSuccess(Permit permit) {
        if (permit == Permit.NORMAL) {
            if (state == State.CLOSED && consecutiveFailures != 0) {
                synchronized (this) {
                    if (state == State.CLOSED) consecutiveFailures = 0;
                }
            }
        } else if (permit == Permit.PROBE) {
            synchronized (this) {
                probeInFlight = false;
                state = State.CLOSED;
                consecutiveFailures = 0;
            }
        }
    }

    public void onFailure(Permit permit) {
        if (permit == Permit.DENIED) return;
        synchronized (this) {
            if (permit == Permit.PROBE) {
                probeInFlight = false;
                open();
            } else if (state == State.CLOSED && ++consecutiveFailures >= failureThreshold) {
                open();
            }
        }
    }

    /** Give back a permit without recording an outcome (e.g. the caller's own argument error). */
    public void release(Permit permit) {
        if (permit == Permit.PROBE) {
            synchronized (this) {
                probeInFlight = false;
                // Stay HALF_OPEN: the next caller becomes the probe.
            }
        }
    }

    public State state() {
        return state;
    }

    /** Nanoseconds until a probe is allowed; 0 unless OPEN. */
    public synchronized long nanosUntilProbe() {
        return state == State.OPEN ? Math.max(0, openUntilNanos - clock.nanoTime()) : 0;
    }

    public synchronized long timesOpened() {
        return timesOpened;
    }

    private void open() { // caller holds the monitor
        state = State.OPEN;
        openUntilNanos = clock.nanoTime() + openNanos;
        consecutiveFailures = 0;
        timesOpened++;
    }
}

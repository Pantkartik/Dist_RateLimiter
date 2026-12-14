package dev.distlimiter.core.algo;

import dev.distlimiter.core.Clock;

import java.time.Duration;

final class ManualClock implements Clock {
    private long now;

    ManualClock(long startNanos) { this.now = startNanos; }

    ManualClock() { this(0); }

    @Override public long nanoTime() { return now; }

    void advance(Duration d) { now += d.toNanos(); }

    void advanceMillis(long ms) { now += ms * 1_000_000L; }

    void set(long nanos) { now = nanos; }
}

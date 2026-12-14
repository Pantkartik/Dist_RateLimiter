package dev.distlimiter.core.resilience;

import dev.distlimiter.core.Clock;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

final class TestClock implements Clock {
    private final AtomicLong now = new AtomicLong(1_000_000_000L);

    @Override public long nanoTime() { return now.get(); }

    void advance(Duration d) { now.addAndGet(d.toNanos()); }
}

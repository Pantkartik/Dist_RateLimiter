package dev.distlimiter.core;

/** Monotonic time source in nanoseconds. Injectable so tests can control time. */
@FunctionalInterface
public interface Clock {
    long nanoTime();

    static Clock system() {
        return System::nanoTime;
    }
}

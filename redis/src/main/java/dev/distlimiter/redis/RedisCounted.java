package dev.distlimiter.redis;

/** Implemented by Redis-backed limiters that count round trips (metric M6: redis calls per decision). */
public interface RedisCounted {
    long redisCalls();
}

# DistLimiter

A distributed rate limiter in Java 21, built metrics-first: every claim should be reproducible
from a command. See `docs/ALGORITHMS.md` for the algorithms and complexity.

## Status

Milestone 1 (core algorithms): done. Redis Lua mode, baselines, benchmark harness, middleware,
sharding, chaos tests and AWS deployment are not started.

## Build and test

Requires JDK 21 and Gradle 8.

```
make test
```

This runs unit and property tests (jqwik) and enforces 80% line coverage on the algorithm package.

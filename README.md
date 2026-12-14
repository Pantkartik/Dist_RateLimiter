# DistLimiter

A distributed rate limiter in Java 21, built metrics-first: every claim should be reproducible
from a command. See `docs/ALGORITHMS.md` for the algorithms and complexity.

## Status

- Milestone 1: core in-process algorithms (done).
- Milestone 2: Redis Lua token bucket, two baselines, benchmark harness for S2 and S3 (done).
- Milestone 3: open-loop (constant arrival rate) latency scenarios S4 and S5, so M4/M5 numbers are free of
  coordinated omission (done).
- Milestone 4: circuit breaker with per-rule fail-open / fail-closed policy, tested against a real Redis that is
  killed and restarted (done).
- Milestone 5: L1 permit cache with prefetch, `LOCAL_FALLBACK` policy, hot-key scenario S6 (done).
- Milestone 6: consistent-hash ring with virtual nodes, sharded routing, key-movement benchmark S8 (done).
- Milestone 7: chaos scenarios S9 (SIGKILL Redis under load) and S10 (200 ms Redis latency) measuring availability,
  misdecisions and time to recover for each fail policy (done).
- Not started: middleware, metrics endpoint, CI benchmark gate, AWS deployment.

## Build, test, benchmark

Requires JDK 21, Gradle 8, Python 3 and `redis-server` on PATH.

```
make test                     # unit, property, Redis integration and outage tests, plus analysis tests
make bench SCENARIO=S3        # 5 runs x 10 s, raw JSON into results/
make bench-all                # S2 to S6, S9, S10 (about 1 hour); S8 runs in seconds: make bench SCENARIO=S8
make report                   # results/*.json -> docs/BENCHMARKS.md (median, 95% bootstrap CI)
```

Integration tests and `make bench` start a throwaway `redis-server`. Set `DISTLIMITER_REDIS=host:port`
(tests) or `REDIS=host:port` (bench) to use an existing instance. Docker/Testcontainers is not used yet;
the PRD asks for it, and it can replace the local-process fixture without changing the tests.

## Layout

```
core/    algorithms and the RateLimiter interface
redis/   Lua token bucket + baselines (naive INCR/EXPIRE, non-atomic GET/SET)
bench/   scenario runner (Java) and analysis (Python, bench/analyze)
results/ raw per-run JSON, committed
docs/    ALGORITHMS.md, BENCHMARKS.md
```

See `docs/ALGORITHMS.md` for the algorithms and `docs/BENCHMARKS.md` for measured results.

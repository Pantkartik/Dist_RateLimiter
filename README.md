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
- Milestone 8: charts from the raw results (`make plots`) and a benchmark regression gate in CI (`make gate-run`,
  `make gate`; see "Regression gate" below).
- Milestone 9: Spring Boot filter and FastAPI middleware with a Prometheus metrics endpoint (`docs/SERVICE.md`).
- Milestone 10: S1 boundary burst (M3), M2 false rejects, M14 memory per key, S11 rule hot-reload via `reconfigure`.
- Milestone 11: `ClusterTokenBucketLimiter`, Redis Cluster comparison S13, service-layer overhead S14.
- Milestone 12: design doc (`docs/DESIGN.md`), ADRs (`docs/adr/`), runnable demo (`make demo`, `docs/DEMO.md`).
- Milestone 13: AWS stack as code (`infra/`, CDK in Java), service image (`Dockerfile`, `app/`), deploy guide (`docs/DEPLOY.md`), cost model (`make cost`). Deployed once to AWS for a functional check, then destroyed.
- Milestone 14: dashboard (`dashboard/`, `make dashboard-demo`, `docs/DASHBOARD.md`) over the existing `/metrics`.
- Not started: AWS deployment, S7 scale-out and S12 clock skew measurements (see docs/ALGORITHMS.md).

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

## Regression gate

CI's `bench-gate` job runs a reduced sample (S3, S4, S6, S8 with 3 runs each, about 4 minutes) and compares the
medians with `bench/baseline.json`, which holds the medians of the committed full runs (`make gate-baseline`
rewrites it; do that only after an intended change and say why). A group fails if any of its runs missed its own
scenario criterion, or a gated metric moved the wrong way beyond its tolerance:

- machine-independent metrics are tight: over-admission of the atomic limiters at most +1 percentage point,
  key movement within 3 points, hot-key hit ratio down at most 3 points, Redis calls per request within 10% + 0.02;
- p99 may rise to 4x the baseline plus 3 ms, because a shared CI runner is slower and noisier than the machine that
  produced the baseline. This catches order-of-magnitude regressions, not 20% ones; a tighter latency gate needs a
  baseline recorded on the CI hardware.
- the deliberately broken baselines (non-atomic, no breaker, modulo hashing) are gated on reproducing their problem.

`bench/analyze/test_gate.py` covers each rule; `make gate` on a copy of the results with a 40x p99 and 35%
over-admission fails with exit 1.

## Layout

```
core/    algorithms and the RateLimiter interface
redis/   Lua token bucket + baselines (naive INCR/EXPIRE, non-atomic GET/SET)
bench/   scenario runner (Java) and analysis (Python, bench/analyze)
results/ raw per-run JSON, committed
docs/    ALGORITHMS.md, BENCHMARKS.md
```

See `docs/ALGORITHMS.md` for the algorithms and `docs/BENCHMARKS.md` for measured results.

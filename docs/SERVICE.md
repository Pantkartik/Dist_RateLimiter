# Service layer

Two ways to put the limiter in front of an HTTP service. Both answer an over-limit request with `429` and a
`Retry-After` header (whole seconds, at least 1), add `X-RateLimit-Remaining` to allowed responses, and export the same
Prometheus metrics, so one dashboard serves both.

## Spring Boot (`spring` module)

Add the module and set properties; the filter, limiter and metrics endpoint are auto-configured.

```properties
distlimiter.limit=100             # tokens per window, per key
distlimiter.window=1s
distlimiter.burst=200             # bucket capacity, default = limit
distlimiter.key-header=X-API-Key  # bucket key; falls back to the TCP peer address
distlimiter.exclude-paths=/health
distlimiter.redis.host=localhost  # unset = each process limits on its own
distlimiter.fail-policy=FAIL_OPEN # FAIL_OPEN | FAIL_CLOSED | LOCAL_FALLBACK, used while Redis is unavailable
distlimiter.breaker-threshold=5
distlimiter.breaker-open=30s
distlimiter.slow-call=100ms       # a slower Redis call counts as a failure
distlimiter.metrics-path=/metrics
```

With `distlimiter.redis.host` set, decisions come from the shared Lua token bucket behind the circuit breaker
(`ResilientRateLimiter`); the pool never waits longer than one store timeout for a connection. Define your own
`RateLimiter`, `KeyResolver` or `RateLimitFilter` bean to replace any part.

## FastAPI / Starlette (`python/distlimiter_fastapi`)

```python
import redis.asyncio as aioredis
from fastapi import FastAPI
from distlimiter_fastapi import RateLimitMiddleware, RedisTokenBucket, ResilientLimiter, FailPolicy

store = RedisTokenBucket(aioredis.Redis(socket_timeout=0.2), limit=100, window_s=1.0, burst=200)
limiter = ResilientLimiter(store, FailPolicy.FAIL_OPEN, threshold=5, open_s=30, slow_call_s=0.1)
app = FastAPI()
app.add_middleware(RateLimitMiddleware, limiter=limiter, exclude_paths=["/health"])
```

It is a plain ASGI middleware. The Redis limiter runs the same Lua script as Java (a test keeps the copies identical),
so Java and Python services can share buckets for the same keys and rule.

## Metrics

`GET /metrics` (Prometheus text format; not rate limited itself):

| Metric | Type | Meaning |
| --- | --- | --- |
| `distlimiter_requests_total{decision}` | counter | allowed / denied decisions |
| `distlimiter_limiter_errors_total{policy}` | counter | the limiter threw and the filter applied fail-open / fail-closed |
| `distlimiter_decision_seconds` | histogram | time spent deciding (0.1 ms to 1 s buckets) |
| `distlimiter_breaker_state` | gauge | 0 closed, 1 half-open, 2 open (when the limiter has a breaker) |
| `distlimiter_breaker_opened_total`, `distlimiter_store_calls_total`, `distlimiter_store_failures_total` | counter | breaker and store activity |

The endpoint is unauthenticated and reveals traffic volume and whether Redis is up; restrict it at the network layer or
set `distlimiter.metrics-enabled=false` (Spring) / `metrics_path=None` (FastAPI) if that matters.

## Decisions and limits

- **Key choice.** The default key is the `X-API-Key` header, else the TCP peer address. `X-Forwarded-For` is not trusted
  (a client can send any value and get a fresh bucket per request); behind a proxy, supply a `KeyResolver` /
  `key_func` that reads the address your trusted proxy sets. An `X-API-Key` header is not authenticated either: any
  caller can invent keys to get fresh buckets, so authenticate first if the limit protects a resource from abusers.
- **Redis failure.** `FAIL_OPEN` favours availability and admits everything while the store is down; `FAIL_CLOSED`
  rejects everything; `LOCAL_FALLBACK` enforces the rule per process. Measured effects: docs/BENCHMARKS.md (S9, S10).
- **Not measured.** The service layer's own overhead (filter and metrics) has no benchmark yet; the tests check
  behaviour, not latency.

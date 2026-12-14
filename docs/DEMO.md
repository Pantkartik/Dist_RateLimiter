# Demo

There is no recorded video: a screen recording cannot be produced in the environment this was built in. This is a
runnable walk-through instead, and its real output.

```
make demo      # needs JDK 21, Gradle and redis-server on PATH; about 15 seconds
```

It starts a real `redis-server` and a Spring Boot service with the rate-limit filter (limit 1/s, burst 3, fail-open,
breaker threshold 2, open for 3 s), then sends requests as it kills and restarts Redis. Output of one run (the port is
random):

```
== Start redis-server on port 43643 and a Spring service with the filter: 1 request/s refill, burst 3, fail-open, circuit breaker opens after 2 failures and probes again after 3 s

== Five requests as key 'alice': the burst of 3 is allowed, then 429 with Retry-After
  alice #1 -> 200  remaining=2 retry-after=-
  alice #2 -> 200  remaining=1 retry-after=-
  alice #3 -> 200  remaining=0 retry-after=-
  alice #4 -> 429  remaining=- retry-after=1
  alice #5 -> 429  remaining=- retry-after=1

== One request as key 'bob': separate bucket, allowed
  bob #1 -> 200  remaining=2 retry-after=-

== SIGKILL redis-server while traffic continues. Requests keep being answered (fail-open), and the breaker opens
  alice #1 -> 200  remaining=0 retry-after=-
  alice #2 -> 200  remaining=0 retry-after=-
  alice #3 -> 200  remaining=0 retry-after=-
  alice #4 -> 200  remaining=0 retry-after=-
  alice #5 -> 200  remaining=0 retry-after=-
  alice #6 -> 200  remaining=0 retry-after=-
  /metrics:
    distlimiter_limiter_errors_total{policy="fail_open"} 0
    distlimiter_limiter_errors_total{policy="fail_closed"} 0
    distlimiter_breaker_state 2
    distlimiter_breaker_opened_total 1

== Restart redis-server (empty), wait for the breaker's probe (3 s), then limits apply again
  alice #1 -> 200  remaining=2 retry-after=-
  alice #2 -> 200  remaining=1 retry-after=-
  alice #3 -> 200  remaining=0 retry-after=-
  alice #4 -> 429  remaining=- retry-after=1
  alice #5 -> 429  remaining=- retry-after=1
  /metrics:
    distlimiter_requests_total{decision="allowed"} 13
    distlimiter_requests_total{decision="denied"} 4
    distlimiter_breaker_state 0
    distlimiter_store_failures_total 2
```

What to notice:

- The burst of 3 is allowed and the next requests get `429` with `Retry-After`; `bob` has his own bucket.
- With Redis killed, requests are still answered (fail-open) and the breaker state is 2 (open). The `remaining=0` on
  those responses carries no meaning: a fail-open answer has no bucket behind it. The error counter shows 0 because the
  breaker, not the filter, absorbed the failures (`distlimiter_store_failures_total 2` at the end).
- After Redis returns empty, the breaker probes after 3 s and closes (state 0). The buckets are new, so `alice`
  gets a fresh burst of 3: state held only in Redis is lost when Redis loses it, which is the cost of the design choice
  in docs/adr/0005-no-persistence.md.

For the FastAPI middleware the equivalent is in `python/tests/test_middleware.py` (a real Redis killed under the
middleware); run it with `make test-python`.

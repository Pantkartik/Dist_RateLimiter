# DistLimiter design

DistLimiter is a distributed rate limiter in Java 21, built so every claim about it can be re-measured from a command.
This document explains what it does, why it is built that way, what the measurements say, and what they do not say.
Numbers are from `docs/BENCHMARKS.md` (raw runs in `results/`, 5 runs each unless stated, one 4-core machine that also
runs the load generator and Redis). They are not production figures.

## 1. Problem and requirements

A service needs to cap how fast each caller (an API key or an address) may use it, across many service instances that
share the cap. The limiter must (a) never let a shared limit be exceeded because two instances raced, (b) add little
latency to each request, (c) keep behaving sensibly when its store is slow or down, and (d) be observable.

Who it is for: teams running several instances of an HTTP service behind a load balancer who need one cap per caller.
Alternatives and why this is different: a per-process limiter needs no store but enforces N times the limit across N
instances; a gateway limiter (for example in a managed API gateway) is simpler to operate but is a fixed rule set you do
not control and cannot test the way this is tested. The project's own value is the measured behaviour under faults and
the baselines, not the novelty of token buckets.

## 2. Architecture

```
HTTP request -> filter / middleware -> RateLimiter -> (L1 cache) -> circuit breaker + fail policy -> store
                      |                                                                               |
                  429 + Retry-After                                       Redis Lua token bucket (one key per caller)
                  /metrics (Prometheus)                                   sharded by a consistent-hash ring, or a Redis Cluster
```

Modules: `core` (algorithms, resilience, L1 cache, ring; no I/O), `redis` (Lua limiter, cluster limiter, baselines),
`spring` (filter, auto-configuration, metrics endpoint), `python/distlimiter_fastapi` (ASGI middleware), `bench`
(scenarios, fault injection, load generators), `docs`, `results`.

## 3. Algorithms (docs/ALGORITHMS.md)

Five in-process algorithms behind one interface: fixed window, sliding log, sliding counter, token bucket, leaky bucket,
all on exact integer arithmetic (an early floating-point token bucket under-refilled and rejected valid requests, which
the property tests caught). The distributed limiter is the token bucket.

Choosing among them is a trade-off, measured by S1: the fixed window can admit 2.00x the limit across a window boundary;
the sliding log never exceeds 1.00x but stores one entry per request; the sliding counter is O(1) but reached 1.49x on
an adversarial schedule; a bucket admits its capacity plus one window of refill, 1.99x with burst = limit and 1.09x with
burst = limit/10. So the burst size, not the algorithm name, sets the worst case.

## 4. Atomicity in Redis

The decision is one Lua script: it reads the bucket, takes the time from Redis `TIME` (so client clocks cannot matter),
refills, takes tokens, and writes back in one atomic step. The alternative, GET then SET from the client, races: with 500
concurrent clients on one key it admitted 3,667% more than the ideal count (S3 median, against -0.05% for the script).
Memory is 88 bytes per key (8-byte key names; two hash fields and a TTL), against about 56 for a bare INCR counter.

## 5. Latency and capacity

Measured open-loop: requests are sent on a fixed schedule and latency is taken from each request's intended send time,
so a slow server cannot hide its queueing (closed-loop clients under-report this, "coordinated omission"). At 5,000
req/s with 1,000 keys the Lua limiter's p99 is 0.62 ms, and the knee where p99 passes 5 ms is 40,000 req/s on this machine.
The naive INCR baseline was not faster (p99 0.56 ms), so the script's atomicity costs nothing measurable here.

## 6. Hot keys and the L1 cache

One caller can send most of the traffic. An L1 cache lets a node take a batch of permits from Redis and spend them
locally for a short time (with prefetch and negative caching). With 80% of traffic on one key, the hot key's L1 hit ratio
is 99.0% and Redis calls per request fall from 1.00 to 0.207; at 95% they fall to 0.059. The PRD's "under 0.2 calls per
request overall" cannot hold at 80% hot because the remaining 20% of traffic is spread over cold keys that cannot be
cached. The cost: permits held in a reserve are invisible to other nodes and are lost if they expire, so the cache can
under-admit but cannot over-admit.

## 7. Failure handling (the part measured hardest)

A circuit breaker (consecutive failures, a single half-open probe, slow-call detection) wraps the store with a per-rule
policy: FAIL_OPEN (allow), FAIL_CLOSED (reject), LOCAL_FALLBACK (limit per process). S9 kills Redis under 5,000 req/s and
S10 adds 200 ms to every reply:

| | S9 answered | S10 answered | S10 p50 | Admission while degraded |
| --- | --- | --- | --- | --- |
| no breaker | 0.07% | 55% | 501 ms | irrelevant, most requests fail or crawl |
| fail-open | 100% | 100% | 0.014 ms | allows everything (24.5k over-admissions in 8 s at a 2/s rule) |
| fail-closed | 100% | 100% | 0.014 ms | rejects everything (15.5k false rejects) |
| local fallback | 100% | 100% | 0.015 ms | about 41%, which is what the rule allows |

Recovery takes 2.0 to 2.2 s here and is set by the breaker's open period (5 s in these runs, not the 30 s default) and
the fault length, not by how fast Redis restarts (about 240 ms). A slow store is only noticed once slow calls complete, so
S10's p99 stays at 450 to 700 ms while the breaker opens; the p50 shows the rest of the window.

Choosing a policy is a product decision: fail-open protects availability and gives up the limit while the store is
down; fail-closed protects the backend and turns a Redis outage into an outage for every caller; local fallback bounds
each process but not the fleet.

## 8. Sharding

Keys are placed on shards by a consistent-hash ring with virtual nodes (own implementation, MurmurHash3 checked against
reference vectors). When a node joins, modulo hashing moves 80% / 89% / 94% of keys for 4 / 8 / 16 nodes; the ring with
1024 virtual nodes moves 19.7% / 10.8% / 5.8%, within 10% of the ideal 1/(N+1) in every run, and 256 virtual nodes did not
always meet that. A moved key meets a fresh bucket on its new shard, so its limit is relaxed once; Redis Cluster
avoids that by migrating state with the slot but needs a cluster-aware client. S13 found no measurable latency
difference between one Redis, the ring over three, and a 3-master cluster at 5,000 and 20,000 req/s on this machine.

## 9. Service layer and observability

The Spring filter and the ASGI middleware return 429 with `Retry-After` and export the same Prometheus metrics. The
filter's own cost is below what this machine can resolve (S14). Decisions that matter: the default key is the API-key
header or the TCP peer, and `X-Forwarded-For` is deliberately not trusted (a client could pick a fresh bucket per
request); the metrics endpoint is unauthenticated and says so.

## 10. Testing and reproducibility

Unit and property tests (jqwik) for every algorithm, integration tests against real redis-server processes (including
killing one, a 3-master cluster and three shards), a deterministic S1 replay, 20 analysis tests and 16 Python tests. The
benchmark gate in CI compares a reduced sample with a committed baseline and fails on regressions (tight for correctness
metrics, loose for latency because CI runners are slower than the machine behind the baseline). Docker, Testcontainers
and Toxiproxy are not available where this was built, so Redis is a local process and the fault injector is a small TCP
proxy in the repository; see docs/adr/0004.

## 11. What is not shown

- No result here is from a production-like network: everything shares one machine, so latency and knee figures are not
  transferable, and topology comparisons say nothing about scaling.
- S7 (scale-out) is not measured, because 1, 2 and 4 limiter nodes on 4 shared cores would measure contention. S12 (clock
  skew) is argued from the script taking time from Redis, and a test guards that, but it was not run with skewed clocks.
- Resharding is measured only as key movement; the cost of the reset buckets is reasoned, not measured under load.
- Cost per million decisions (M15) needs a deployed instance; see docs/DEPLOY.md for what it would take and what is
  estimated (the estimate is labelled as one).
- Nothing here was run against a real network partition, packet loss, or Redis failover with replicas.

## 12. Decisions

Recorded in `docs/adr/`: Lua over client-side GET/SET, open-loop measurement, own consistent hashing, a local fault
proxy instead of Toxiproxy, state not persisted, X-Forwarded-For not trusted.

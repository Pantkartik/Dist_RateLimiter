# Algorithms and complexity

All five implement `RateLimiter` (`tryAcquire(key, permits)` returning `Decision`) and keep
per-key state behind a per-key monitor, so contention is limited to requests for the same key.
Time is injected via `Clock`, which makes every algorithm deterministic under test.

| Algorithm | Time / decision | Space / key | Accuracy | Worst-case admitted in any window-sized interval |
| --- | --- | --- | --- | --- |
| Fixed window | O(1) | O(1): counter + window index | Exact per aligned window | 2 x limit (boundary burst) |
| Sliding window log | O(1) amortised (evicts expired entries) | O(limit) timestamps | Exact | limit |
| Sliding window counter | O(1) | O(1): two counters | Approximate (assumes uniform arrivals in previous window) | < 2 x limit, typically close to limit |
| Token bucket | O(1) | O(1): tokens + timestamp | Exact | burst + rate x T over any interval T |
| Leaky bucket (meter) | O(1) | O(1): level + timestamp | Exact | same as token bucket |

Notes and trade-offs:

- Leaky bucket in meter form makes the same admit/deny decisions as a token bucket
  (`leakyBucketMeterMatchesTokenBucketDecisions` pins this). They differ only in the shaping
  (queueing) variant, which is out of scope here.
- Token and leaky bucket use integer state in units of 1/windowNanos token. A first draft used
  `double` tokens; the property test `rejectedRequestsDoNotConsumeCapacity` caught it
  under-refilling by a fraction of a token and wrongly rejecting a request that should be
  admitted (a false reject, metric M2). Integer scaling makes refill exact.
- Constructing a bucket fails fast (`ArithmeticException`) if `burst x windowNanos` overflows a
  long, e.g. burst above roughly 9 billion for a 1 s window.
- Memory per key (M14) in-process is not measured yet; the table above is theoretical.

## Test invariants (core/src/test)

| Property (1000 cases each) | Algorithm |
| --- | --- |
| admitted <= limit in every aligned window | Fixed window |
| admitted <= 2 x limit in any window-sized interval | Fixed window, sliding counter |
| admitted <= limit in any window-sized interval | Sliding log |
| admitted <= burst + rate x T (the M1 ideal) | Token bucket, leaky bucket |
| rejections consume no capacity | Token bucket |

Plus unit tests for boundary behaviour, refill, burst caps, clock moving backwards, oversized
requests, retry-after values, and a 64-thread single-key concurrency test.

## Redis mode (milestone 2)

`RedisTokenBucketLimiter` runs the token bucket as one Lua script (`redis/src/main/resources/lua/token_bucket.lua`):
read, refill, consume and write happen atomically in Redis, and time comes from Redis `TIME`, so client clock
skew cannot change decisions. It uses the same exact integer scaling as the in-process bucket and sets a TTL so
idle keys expire (time to refill from empty plus one second). Cost: one round trip per decision (M6 = 1.0 until
an L1 cache exists).

Baselines, kept only for comparison and clearly marked in their Javadoc:

| Baseline | Defect it demonstrates |
| --- | --- |
| `NonAtomicTokenBucketLimiter` (GET, compute, SET) | Lost updates: concurrent clients spend the same tokens, so the limit is over-admitted (S3) |
| `NaiveFixedWindowLimiter` (INCR + PEXPIRE) | Boundary bursts up to 2x limit; key never expires if the process dies between the two commands. Not yet benchmarked (S1) |

Trade-offs: Lua serialises all decisions for a Redis shard, so a single hot key is bounded by one Redis core
(the L1 cache in a later milestone addresses this). If Redis is unreachable, `tryAcquire` throws; the per-rule
fail-open/closed policy and circuit breaker (FR-6) are not implemented yet.

## Failure handling (milestone 4)

`ResilientRateLimiter` wraps any `RateLimiter` (typically the Redis one) with a circuit breaker and a per-rule
`FailPolicy`. It is a decorator, so each rule gets its own instance, policy and breaker.

| Behaviour | Detail |
| --- | --- |
| Policy | `FAIL_OPEN` admits when the store cannot answer; `FAIL_CLOSED` rejects with `retryAfterMs` = time until the next probe; `LOCAL_FALLBACK` (milestone 5) decides with an in-process limiter holding the same rule |
| Opening | 5 consecutive failures by default (configurable); a delegate exception counts as a failure |
| Open | the delegate is not called at all, so callers do not wait for timeouts and the store is not hammered |
| Half-open | after `openDuration` (default 30 s) exactly one caller probes; success closes, failure reopens for a full period |
| Slow calls | optional `slowCallLimit`: a call slower than that counts as a failure but its decision is still used |
| Caller bugs | invalid arguments throw `IllegalArgumentException` and never count as store failures |

Fallback decisions are counted separately (`Stats.fallbackAllowed` / `fallbackDenied` / `shortCircuited`), which is
the raw material for the misdecision metric M13.

Trade-offs and limits:

- Fail-open can over-admit by the full offered rate during an outage; `LOCAL_FALLBACK` bounds that to N times the
  limit for N nodes (each node enforces the whole rule alone); fail-closed turns a Redis outage into a full outage for that rule. Which is right depends on the
  rule: login attempts favour closed, a read API favours open.
- Consecutive-failure counting is simple and predictable but reacts slowly to a store that fails, say, 50% of calls;
  a failure-rate window would catch that and is not implemented.
- Under concurrency up to `failureThreshold + in-flight callers` calls can reach a failing store before the breaker
  opens (tested); that is inherent to a non-blocking breaker.
- Recovery time after the store returns is bounded by `openDuration` plus one probe (tested against a real
  killed and restarted Redis, which gives a first data point for M12; the full S9/S10 benchmark runs under load are
  not built yet).
- Slow-call detection runs after the call returns, so it cannot shorten a call; the socket timeout on the Jedis pool
  does that and must be configured (the tests use 300 ms).

## L1 cache and prefetch (milestone 5)

`L1CachedRateLimiter` keeps a local reserve of permits per key in front of a shared `TokenSource` (the Redis Lua
script now grants between a minimum and a maximum number of permits in one round trip). A key that misses twice
within one reserve TTL counts as hot and fetches `batchSize` permits at a time; one-off keys fetch exactly what they
need so nothing is stranded.

| Property | Behaviour |
| --- | --- |
| Over-admission | Impossible from the cache: every locally admitted request spends a permit first taken from the store |
| Under-admission | Possible: a reserve is invisible to other nodes and is discarded after `reserveTtl`. Bounded by `batchSize` per key per node per TTL; keep the batch well below the burst or one node can hoard a bucket |
| Thundering herd | Concurrent misses for one key queue on its lock, so one fetch serves all of them |
| Rejected hot-key traffic | A store denial ("not before X ms") is remembered, so requests for that many permits or more are rejected locally until X, keeping them off the store |
| Memory | At most `maxKeys` tracked keys; idle keys are evicted, and if all are live the new key bypasses the cache |
| Failures | Propagate unchanged. Compose as `L1(ResilientRateLimiter(Redis))`, not the reverse: with the breaker below the cache, cache hits cannot reset the breaker's failure streak and hide a dead store (tested) |

Measured (docs/BENCHMARKS.md, S6, 5 runs, local sandbox): with 80% of traffic on one key the cache serves 99.0% of
the hot key's requests from memory and cuts Redis calls from 1.0 to 0.21 per request; with 95% on the hot key, to
0.06. The overall hit ratio is capped by the share of traffic that is not on a hot key (here 20% spread across 1,000
rarely repeated keys), so the PRD's "hit above 80% and under 0.2 Redis calls per request" holds for the 95% case
but sits exactly at its floor (0.21) for the 80% case. In the closed-loop single-key test (S2) the cached limiter
under-admitted by 0.01%, i.e. it did not over-admit.

## Consistent hashing (milestone 6)

`ConsistentHashRing` (own implementation, MurmurHash3 x64 checked against the reference for every tail length)
places each node at `vnodes` points on a 64-bit ring; a key belongs to the first point at or after its hash.
`ShardedTokenSource` routes each key to one shard (for example one Redis instance) through the ring, so a key's whole
bucket lives on one shard and stays atomic there. `ModuloSharder` (`hash mod N`) is the baseline for comparison.

| Property | Ring | Modulo |
| --- | --- | --- |
| Lookup | binary search over an immutable sorted array, no locks | O(1) |
| Keys moved when a node joins | about 1/(N+1), and only to the new node (property-tested) | about N/(N+1) |
| Keys moved when a node leaves | about 1/N, and only that node's keys (property-tested) | about (N-1)/N |
| Load balance | spread shrinks about 1/sqrt(vnodes) | exact |
| Routing depends on | the set of node ids only, not insertion order | the sorted node list |

Measured (docs/BENCHMARKS.md, S8, 5 runs per row, 200,000 keys, node names and keys change every run):
modulo hashing moves 80% / 89% / 94% of keys when a node joins a 4 / 8 / 16 node layout, against ideals of 20% /
11.1% / 5.9%. The ring with 1024 vnodes moves 19.7% / 10.8% / 5.8%, within 10% of ideal in 5 of 5 runs for every N,
with load max/mean of 1.03 to 1.05. With 256 vnodes the +-10% target failed in some runs (4/5 for N=8 and N=16), and
with 16 to 64 it failed in most, so `ConsistentHashRing.DEFAULT_VNODES` is 1024 (16 nodes = 16,384 points).

Trade-offs and limits:

- Resharding does not migrate bucket state. A key that moves meets a full bucket on its new shard, so for about
  1/N of the keys the limit is relaxed by up to one burst at the moment of the change; the old shard's entry expires by
  TTL. The integration test (three real Redis instances) checks exactly this: moved keys get a fresh bucket, unmoved
  keys keep their exhausted one. Copying buckets, or draining by routing to both rings for one TTL, would avoid it and
  is not built.
- Every limiter node must agree on shard membership; there is no membership protocol here (static or externally
  managed list). Nodes that disagree briefly route the same key to different shards.
- Failover to the next node on the ring (`nodesFor`) exists as a primitive but is not wired in; wrap each shard's
  source in a `ResilientRateLimiter` for a breaker and fail policy per shard.
- Not done: the PRD's comparison against Redis Cluster's own slot sharding.

## Chaos under load (milestone 7)

S9 and S10 drive 5,000 req/s open loop (latency from intended send time) for 8 s of baseline, 8 s of fault and 12 s of
recovery, over 1,000 keys with a tight rule (2 req/s, burst 2) so that a policy's effect on admission is visible. An
in-process token bucket with the same rule decides every request too (the shadow); disagreements are counted as
over-admissions (real allowed, shadow denied) or false rejects (the reverse), and the same rate before the fault is
the noise floor of that comparison (0.03% to 0.09%).

- S9 SIGKILLs the Redis process and restarts it on the same port (it comes back empty). S10 delays Redis replies by
  200 ms through an in-repo TCP proxy.
- `raw_lua` (no breaker) is the unprotected baseline. S9: 0.07% of requests are answered during the outage. S10: p50
  501 ms, 55% of requests answered (socket timeout 300 ms, connection pool exhausted).
- The breaker opens within a few milliseconds of a kill (S9) and about one injected latency after a slowdown (S10),
  because a slow call is only noticed when it finishes. After that, protected variants answer in microseconds
  (p50 0.013 ms) at 100% availability. `FAIL_OPEN` allows everything (24.5k over-admissions in 8 s at this rule),
  `FAIL_CLOSED` rejects everything (15.5k false rejects), `LOCAL_FALLBACK` lands at about 41% allowed, which is
  what the rule itself allows (2 of the 5 requests per second each key receives). Its 4.1k over-admissions and 3.4k
  false rejects against the shadow are not a limit violation: the two buckets hold different state (the local one
  started when the breaker opened, the shadow's has run all along), so they disagree about which requests to admit,
  not about how many.
- Time to recover is set by the breaker's open duration, not by Redis (which is back in about 240 ms, the raw figure).
- Failure modes found while building this: a crashed server leaves every idle pooled connection dead, so each probe
  fails until the pool is flushed (fixed in the benchmark by validating on borrow); and Jedis pins virtual threads
  during socket I/O, so a slow store can throttle a virtual-thread caller itself.

## Remaining metrics (milestone 10)

Measured (docs/BENCHMARKS.md, raw files in `results/`):

- **S1 / M3 boundary burst.** Deterministic replay on a manual clock, three adversarial schedules. The fixed window
  admits 2.0x the limit across a boundary, as the PRD says. The sliding log stays at 1.0. A bucket (token or leaky) can
  admit its capacity plus one window of refill, so with burst = limit it reaches 1.99 and with burst = limit/10 it
  stays at 1.09: the PRD's "token bucket M3 <= 1.1" holds only when the burst is a small fraction of the limit, which
  is a configuration choice, not a property of the algorithm. The sliding counter is an approximation and reached 1.49
  on the refill schedule; that is an observed bound on these schedules, not a proven one.
- **M2 false rejects.** One paced client at 90% of the limit: 0 rejections in 9,000 requests (5 runs). This is the
  no-race case only; false rejects under heavy concurrency show up as under-admission in S2's M1 (about -0.03% to -0.05%).
- **M14 memory per key.** The Lua token bucket uses 88 B per key by MEMORY USAGE with an 8-byte key name (the PRD's
  budget is about 100 B). It is two hash fields and a TTL; longer key names add their length. The naive INCR baseline
  uses 56 B per key. `used_memory` deltas disagree with these (allocator reuse) and are shown only for completeness.
- **S11 rule hot-reload.** `RedisTokenBucketLimiter.reconfigure` swaps the limit and burst under open-loop load:
  zero failed requests in any phase, and the allowed share moves from 38.8% to 74.6% (the new rule would allow about
  80%; burst and arrival randomness account for the gap, within the 10-point tolerance of the pass criterion). Existing
  buckets keep their tokens; a smaller burst trims a fuller bucket on its next use. Changing the window is refused,
  because stored tokens are scaled by it.

Not measured, and why:

- **S12 clock skew.** The Lua script receives no client timestamp (five arguments, time from Redis `TIME`), so skew
  between clients cannot change a decision. `ClockSkewByConstructionTest` fails if that stops being true. It is
  argued from the code, not measured: the sandbox cannot give two JVMs different clocks.
- **S7 scale-out / M9.** Scaling efficiency from 1, 2 and 4 limiter nodes needs hosts that do not share CPU with the
  load generator and with Redis. This sandbox has 4 cores for all of them, so a 4-node run would measure CPU
  contention, not the limiter. The S5 knee (40,000 req/s) is for one client process.

## Redis Cluster comparison and service-layer cost (milestone 11)

**S13: one Redis, a client-side ring over 3 Redis instances, and a 3-master Redis Cluster** (`ClusterTokenBucketLimiter`,
same Lua script; 5 runs each at 5,000 and 20,000 req/s, 1,000 keys). The three topologies are not distinguishable here:
p50 is 0.08 to 0.10 ms everywhere and the p99 confidence intervals overlap at both rates (at 5,000: single 0.70 ms
[0.35, 1.30], ring 0.39 [0.26, 0.59], cluster 0.37 [0.29, 0.58]; at 20,000: 2.3, 2.1 and 1.9 ms). Work is spread evenly by
both the ring and the cluster (EVALSHA calls per node, max/mean 1.02 to 1.03). All the processes share 4 cores, so extra
Redis processes add contention rather than capacity; this says the ring and the cluster cost the same per decision at
rates one Redis already serves, not how they scale.

What differs is behaviour on resharding, which is reasoned about here and not measured:

| | Client-side ring (this repo) | Redis Cluster |
| --- | --- | --- |
| Placement | consistent hash with virtual nodes, in the client | 16,384 hash slots by CRC16, assigned to masters |
| Keys that move when a node joins | about 1/(N+1) (S8) | slots are rebalanced by the operator; about 1/(N+1) of the slots |
| State of moved keys | lost: a moved key meets a fresh bucket (limit relaxed for those keys once) | migrated with the slot (MIGRATE); during migration a request may pay an extra redirect (ASK/MOVED) |
| Client | any Redis client plus the ring | a cluster-aware client with topology refresh |
| Failure handling | circuit breaker per shard (milestone 4); no automatic failover | replicas and failover provided by the cluster; this cluster has none and failover was not tested |

The ring's lost state is a real cost only for buckets that are partly full at the moment of the move; for rate limits it
is usually acceptable (a one-time extra burst per moved key), and it is why the ring needs no migration protocol.

**S14: what the Spring filter adds.** One-endpoint Spring Boot service, real HTTP over loopback at 2,000 req/s open loop,
5 runs per variant. p99 was 1.89 ms [1.28, 2.53] without the filter, 1.43 ms [1.16, 1.90] with the filter over the
in-process limiter and 1.37 ms [0.91, 1.86] over the Redis limiter. The intervals overlap, and the filter variants are
nominally lower, which is noise: the filter's cost is below what this machine can resolve next to HTTP and scheduling
noise. The result is "not measurable here", not "free". Every request in the filtered variants was decided (checked
against the filter's own counter) and none was denied.

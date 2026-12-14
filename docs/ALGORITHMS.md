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

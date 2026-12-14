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

# 0005. Do not persist bucket state

Status: accepted

## Context
Redis can persist data. Persisting rate-limit buckets would add write cost and slow restarts for little value: a bucket refills within one window.

## Decision
Run Redis without persistence for limiter state; a lost bucket is a fresh, full one.

## Consequences
- After a Redis restart each caller briefly gets a full burst (visible in `make demo`).
- Simpler and faster; if bursts after failover matter, use `FAIL_CLOSED` or a smaller burst.

# 0001. Use a Lua script for the shared bucket

Status: accepted

## Context
Several instances decrement the same bucket. A GET then SET from the client races: S3 shows +3,667% over-admission with 500 clients.

## Decision
One Lua script per decision: read, refill using Redis `TIME`, take tokens, write, in a single atomic step.

## Consequences
- Correct under concurrency (S3: -0.05% against the ideal) and immune to client clock skew.
- One round trip per decision; S4 shows it is no slower than a bare INCR counter here.
- Scripts must be loaded per node; the cluster limiter loads lazily (EVAL on NOSCRIPT, then EVALSHA).
- Logic lives in Lua, so it is tested through integration tests against a real Redis, and a copy kept for the Python middleware is checked to be identical by a test.

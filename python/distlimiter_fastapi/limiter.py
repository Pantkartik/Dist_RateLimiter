"""Async rate limiters for the FastAPI middleware.

The Redis limiter runs the same Lua script as the Java implementation (see token_bucket.lua; a test keeps the two
copies identical), so a Java service and a Python service can share buckets. The in-memory limiter and the circuit
breaker are ports of the Java TokenBucketLimiter and ResilientRateLimiter.
"""
from __future__ import annotations

import math
import time
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Awaitable, Callable, Optional, Protocol


@dataclass(frozen=True)
class Decision:
    allowed: bool
    remaining: int = 0
    retry_after_ms: int = 0


class Limiter(Protocol):
    async def acquire(self, key: str) -> Decision: ...


class InMemoryTokenBucket:
    """Per-process token bucket. Tokens are integers in units of 1/window_ns, so refill loses no precision."""

    def __init__(self, limit: int, window_s: float = 1.0, burst: Optional[int] = None,
                 clock_ns: Callable[[], int] = time.monotonic_ns, max_keys: int = 100_000):
        if limit <= 0 or window_s <= 0:
            raise ValueError("limit and window must be positive")
        self.limit, self.window_ns = limit, int(window_s * 1e9)
        self.burst = burst if burst is not None else limit
        self._cap = self.burst * self.window_ns
        self._clock = clock_ns
        self._max_keys = max_keys
        self._state: dict[str, tuple[int, int]] = {}

    async def acquire(self, key: str) -> Decision:
        now = self._clock()
        scaled, last = self._state.get(key, (self._cap, now))
        scaled = min(self._cap, scaled + max(0, now - last) * self.limit)
        if scaled >= self.window_ns:
            scaled -= self.window_ns
            decision = Decision(True, scaled // self.window_ns)
        else:
            decision = Decision(False, 0, max(1, math.ceil((self.window_ns - scaled) / self.limit / 1_000_000)))
        self._state[key] = (scaled, now)
        if len(self._state) > self._max_keys:
            self._evict(now)
        return decision

    def _evict(self, now: int) -> None:
        # Drop buckets that have refilled completely: forgetting them changes no future decision.
        full_after = self._cap // self.limit
        for k in [k for k, (_s, t) in self._state.items() if now - t >= full_after]:
            del self._state[k]


class RedisTokenBucket:
    """Shared token bucket in Redis (one round trip per decision). `client` is a redis.asyncio.Redis."""

    def __init__(self, client, limit: int, window_s: float = 1.0, burst: Optional[int] = None, prefix: str = "distlimiter:"):
        script = (Path(__file__).with_name("token_bucket.lua")).read_text()
        self._script = client.register_script(script)
        self._args = (limit, int(window_s * 1_000_000), burst if burst is not None else limit)
        self._prefix = prefix

    async def acquire(self, key: str) -> Decision:
        granted, remaining, retry_ms = await self._script(keys=[self._prefix + key], args=[*self._args, 1, 1])
        return Decision(granted > 0, int(remaining), int(retry_ms))


class FailPolicy(str, Enum):
    FAIL_OPEN = "fail_open"
    FAIL_CLOSED = "fail_closed"
    LOCAL_FALLBACK = "local_fallback"


class BreakerState(Enum):
    CLOSED = 0
    HALF_OPEN = 1
    OPEN = 2


class ResilientLimiter:
    """Circuit breaker plus a fail policy around another limiter (consecutive failures open it, one probe after
    `open_s`). A call slower than `slow_call_s` counts as a failure but its answer is still used. Single event loop:
    no locks, the state changes between awaits only."""

    def __init__(self, inner: Limiter, policy: FailPolicy = FailPolicy.FAIL_OPEN, threshold: int = 5, open_s: float = 30.0,
                 slow_call_s: Optional[float] = None, fallback: Optional[Limiter] = None,
                 clock: Callable[[], float] = time.monotonic):
        if (policy is FailPolicy.LOCAL_FALLBACK) != (fallback is not None):
            raise ValueError("a fallback limiter is required for, and only for, LOCAL_FALLBACK")
        self.inner, self.policy, self.threshold, self.open_s = inner, policy, threshold, open_s
        self.slow_call_s, self.fallback, self._clock = slow_call_s, fallback, clock
        self.state = BreakerState.CLOSED
        self._failures = 0
        self._open_until = 0.0
        self._probing = False
        self.times_opened = self.store_calls = self.store_failures = 0

    def _open(self) -> None:
        self.state, self._open_until, self._failures, self._probing = BreakerState.OPEN, self._clock() + self.open_s, 0, False
        self.times_opened += 1

    async def acquire(self, key: str) -> Decision:
        probe = False
        if self.state is BreakerState.OPEN and self._clock() >= self._open_until:
            self.state, self._probing = BreakerState.HALF_OPEN, False
        if self.state is BreakerState.OPEN or (self.state is BreakerState.HALF_OPEN and self._probing):
            return await self._fallback(key)
        if self.state is BreakerState.HALF_OPEN:
            probe = self._probing = True
        self.store_calls += 1
        t0 = self._clock()
        try:
            decision = await self.inner.acquire(key)
        except Exception:
            self.store_failures += 1
            self._on_failure(probe)
            return await self._fallback(key)
        if self.slow_call_s is not None and self._clock() - t0 > self.slow_call_s:
            self._on_failure(probe)
        else:
            self._on_success(probe)
        return decision

    def _on_success(self, probe: bool) -> None:
        if probe:
            self.state, self._probing, self._failures = BreakerState.CLOSED, False, 0
        elif self.state is BreakerState.CLOSED:
            self._failures = 0

    def _on_failure(self, probe: bool) -> None:
        if probe:
            self._open()
        elif self.state is BreakerState.CLOSED:
            self._failures += 1
            if self._failures >= self.threshold:
                self._open()

    async def _fallback(self, key: str) -> Decision:
        if self.policy is FailPolicy.FAIL_OPEN:
            return Decision(True)
        if self.policy is FailPolicy.LOCAL_FALLBACK:
            return await self.fallback.acquire(key)
        wait_ms = max(0, int((self._open_until - self._clock()) * 1000)) if self.state is BreakerState.OPEN else 0
        return Decision(False, 0, wait_ms if wait_ms > 0 else min(100, int(self.open_s * 1000)))

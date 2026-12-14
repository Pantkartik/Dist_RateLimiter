import asyncio

import pytest

from distlimiter_fastapi import (BreakerState, Decision, FailPolicy, InMemoryTokenBucket, ResilientLimiter)


class Clock:
    def __init__(self):
        self.t = 0

    def __call__(self):
        return self.t


def run(coro):
    return asyncio.run(coro)


def test_burst_then_deny_then_refill():
    clock = Clock()
    b = InMemoryTokenBucket(limit=2, window_s=1.0, burst=3, clock_ns=clock)

    async def go():
        assert [(await b.acquire("k")).allowed for _ in range(4)] == [True, True, True, False]
        denied = await b.acquire("k")
        assert 1 <= denied.retry_after_ms <= 500
        clock.t += 500_000_000  # half a second at 2/s = one token
        assert (await b.acquire("k")).allowed
        assert not (await b.acquire("k")).allowed

    run(go())


def test_keys_are_independent_and_full_buckets_are_evicted():
    clock = Clock()
    b = InMemoryTokenBucket(limit=1, window_s=1.0, burst=1, clock_ns=clock, max_keys=3)

    async def go():
        assert (await b.acquire("a")).allowed
        assert not (await b.acquire("a")).allowed
        assert (await b.acquire("b")).allowed
        clock.t += 2_000_000_000
        for k in "cde":
            await b.acquire(k)
        assert len(b._state) <= 3  # a and b refilled completely, so they were forgotten
        assert (await b.acquire("a")).allowed

    run(go())


class Flaky:
    def __init__(self):
        self.down = False
        self.delay = 0.0
        self.calls = 0
        self.clock = None

    async def acquire(self, key):
        self.calls += 1
        if self.down:
            raise ConnectionError("store down")
        if self.delay:
            self.clock.t += self.delay
        return Decision(False, 0, 5)


def breaker(policy, inner, clock, **kw):
    fb = InMemoryTokenBucket(limit=1, window_s=1.0, burst=1, clock_ns=lambda: int(clock.t * 1e9)) \
        if policy is FailPolicy.LOCAL_FALLBACK else None
    return ResilientLimiter(inner, policy, threshold=3, open_s=10, clock=clock, fallback=fb, **kw)


def test_opens_after_consecutive_failures_and_stops_calling_the_store():
    clock, inner = Clock(), Flaky()
    inner.down = True
    r = breaker(FailPolicy.FAIL_OPEN, inner, clock)

    async def go():
        for _ in range(3):
            assert (await r.acquire("k")).allowed
        assert r.state is BreakerState.OPEN and r.times_opened == 1
        calls = inner.calls
        for _ in range(50):
            assert (await r.acquire("k")).allowed
        assert inner.calls == calls

    run(go())


def test_fail_closed_denies_with_a_retry_hint():
    clock, inner = Clock(), Flaky()
    inner.down = True
    r = breaker(FailPolicy.FAIL_CLOSED, inner, clock)

    async def go():
        for _ in range(3):
            await r.acquire("k")
        d = await r.acquire("k")
        assert not d.allowed and 0 < d.retry_after_ms <= 10_000

    run(go())


def test_local_fallback_limits_per_process():
    clock, inner = Clock(), Flaky()
    inner.down = True
    r = breaker(FailPolicy.LOCAL_FALLBACK, inner, clock)

    async def go():
        results = [(await r.acquire("k")).allowed for _ in range(6)]
        assert results.count(True) == 1  # burst 1, time frozen

    run(go())


def test_half_open_probe_closes_when_the_store_is_back_and_reopens_when_not():
    clock, inner = Clock(), Flaky()
    inner.down = True
    r = breaker(FailPolicy.FAIL_OPEN, inner, clock)

    async def go():
        for _ in range(3):
            await r.acquire("k")
        clock.t += 10
        await r.acquire("k")  # probe fails
        assert r.state is BreakerState.OPEN and r.times_opened == 2
        clock.t += 10
        inner.down = False
        await r.acquire("k")  # probe succeeds
        assert r.state is BreakerState.CLOSED

    run(go())


def test_slow_call_counts_as_failure_but_its_answer_is_used():
    clock, inner = Clock(), Flaky()
    inner.clock, inner.delay = clock, 0.5
    r = breaker(FailPolicy.FAIL_OPEN, inner, clock, slow_call_s=0.1)

    async def go():
        for _ in range(3):
            d = await r.acquire("k")
            assert not d.allowed  # the store's real (deny) answer, not a fail-open allow
        assert r.state is BreakerState.OPEN

    run(go())


def test_policy_and_fallback_must_agree():
    with pytest.raises(ValueError):
        ResilientLimiter(Flaky(), FailPolicy.LOCAL_FALLBACK)

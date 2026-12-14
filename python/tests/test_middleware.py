import asyncio
import re
from pathlib import Path

import redis.asyncio as aioredis
from fastapi import FastAPI
from fastapi.testclient import TestClient

from distlimiter_fastapi import (Decision, FailPolicy, InMemoryTokenBucket, RateLimitMiddleware, RedisTokenBucket,
                                 ResilientLimiter)


def make_app(limiter, **kw):
    app = FastAPI()

    @app.get("/hello")
    def hello():
        return {"hi": 1}

    @app.get("/health")
    def health():
        return {"ok": 1}

    app.add_middleware(RateLimitMiddleware, limiter=limiter, **kw)
    return app


def frozen_bucket(burst=3):
    return InMemoryTokenBucket(limit=1, window_s=10.0, burst=burst, clock_ns=lambda: 0)


def test_burst_then_429_with_retry_after_and_remaining_header():
    c = TestClient(make_app(frozen_bucket()))
    h = {"X-API-Key": "k"}
    for i in range(3):
        r = c.get("/hello", headers=h)
        assert r.status_code == 200 and r.headers["x-ratelimit-remaining"] == str(2 - i)
    r = c.get("/hello", headers=h)
    assert r.status_code == 429
    assert 1 <= int(r.headers["retry-after"]) <= 10
    assert r.json()["error"] == "rate_limited"


def test_keys_isolated_blank_header_uses_peer_and_forwarded_for_is_ignored():
    c = TestClient(make_app(frozen_bucket()))
    for _ in range(3):
        c.get("/hello", headers={"X-API-Key": "greedy"})
    assert c.get("/hello", headers={"X-API-Key": "greedy"}).status_code == 429
    assert c.get("/hello", headers={"X-API-Key": "polite"}).status_code == 200
    c2 = TestClient(make_app(frozen_bucket()))
    for i in range(3):
        c2.get("/hello", headers={"X-Forwarded-For": f"1.2.3.{i}", "X-API-Key": "  "})
    assert c2.get("/hello", headers={"X-Forwarded-For": "9.9.9.9"}).status_code == 429


def test_excluded_paths_and_metrics_are_never_limited_and_counts_are_exported():
    c = TestClient(make_app(frozen_bucket(burst=1), exclude_paths=["/health"]))
    for _ in range(10):
        assert c.get("/health").status_code == 200
        assert c.get("/metrics").status_code == 200
    c.get("/hello", headers={"X-API-Key": "m"})
    c.get("/hello", headers={"X-API-Key": "m"})
    text = c.get("/metrics").text
    assert 'distlimiter_requests_total{decision="allowed"} 1' in text
    assert 'distlimiter_requests_total{decision="denied"} 1' in text
    assert 'distlimiter_decision_seconds_bucket{le="+Inf"} 2' in text


class Broken:
    async def acquire(self, key):
        raise ConnectionError("down")


def test_limiter_exception_follows_fail_open_flag_and_is_counted():
    c = TestClient(make_app(Broken(), fail_open=True))
    assert c.get("/hello").status_code == 200
    assert 'distlimiter_limiter_errors_total{policy="fail_open"} 1' in c.get("/metrics").text
    c = TestClient(make_app(Broken(), fail_open=False))
    r = c.get("/hello")
    assert r.status_code == 503 and r.headers["retry-after"] == "1"


def test_breaker_state_is_exported_when_wrapped():
    r = ResilientLimiter(Broken(), FailPolicy.FAIL_OPEN, threshold=2, open_s=60)
    c = TestClient(make_app(r))
    for _ in range(4):
        assert c.get("/hello").status_code == 200
    text = c.get("/metrics").text
    assert "distlimiter_breaker_state 2" in text and "distlimiter_breaker_opened_total 1" in text


# ---- Redis ----

def test_lua_script_copy_matches_the_java_resource():
    java = Path(__file__).resolve().parents[2] / "redis/src/main/resources/lua/token_bucket.lua"
    mine = Path(__file__).resolve().parents[1] / "distlimiter_fastapi/token_bucket.lua"
    assert java.read_text() == mine.read_text(), "run: cp redis/src/main/resources/lua/token_bucket.lua python/distlimiter_fastapi/"


def test_two_processes_share_one_bucket_through_redis(redis_server):
    async def go():
        prefix = "t:"
        a = RedisTokenBucket(aioredis.Redis(port=redis_server.port), limit=1, window_s=10.0, burst=3, prefix=prefix)
        b = RedisTokenBucket(aioredis.Redis(port=redis_server.port), limit=1, window_s=10.0, burst=3, prefix=prefix)
        got = [(await x.acquire("shared")).allowed for x in (a, b, a, b, a)]
        assert got == [True, True, True, False, False]
        assert (await a.acquire("other")).allowed

    asyncio.run(go())


def test_redis_killed_under_the_middleware_fails_open_and_opens_the_breaker(redis_server):
    client = aioredis.Redis(port=redis_server.port, socket_timeout=0.3, socket_connect_timeout=0.3)
    store = RedisTokenBucket(client, limit=1, window_s=10.0, burst=2)
    limiter = ResilientLimiter(store, FailPolicy.FAIL_OPEN, threshold=2, open_s=60)
    app = make_app(limiter)
    with TestClient(app) as c:
        h = {"X-API-Key": "shared"}
        assert [c.get("/hello", headers=h).status_code for _ in range(3)] == [200, 200, 429]
        redis_server.kill()
        assert [c.get("/hello", headers=h).status_code for _ in range(5)] == [200] * 5
        text = c.get("/metrics").text
        assert "distlimiter_breaker_state 2" in text and "distlimiter_breaker_opened_total 1" in text

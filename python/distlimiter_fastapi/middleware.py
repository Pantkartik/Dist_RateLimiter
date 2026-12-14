"""Pure ASGI rate-limit middleware (works with FastAPI, Starlette or any ASGI app) and Prometheus metrics."""
from __future__ import annotations

import bisect
import json
import time
from typing import Callable, Iterable, Optional

from .limiter import BreakerState, Limiter, ResilientLimiter

BOUNDS = (0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0)


class Metrics:
    """Same metric names as the Java service, so one dashboard serves both."""

    def __init__(self, limiter: Optional[Limiter] = None):
        self.allowed = self.denied = self.errors_open = self.errors_closed = 0
        self._buckets = [0] * (len(BOUNDS) + 1)
        self._sum = 0.0
        self._limiter = limiter

    def observe(self, seconds: float) -> None:
        self._buckets[bisect.bisect_left(BOUNDS, seconds)] += 1
        self._sum += seconds

    def render(self) -> str:
        out = ["# TYPE distlimiter_requests_total counter",
               f'distlimiter_requests_total{{decision="allowed"}} {self.allowed}',
               f'distlimiter_requests_total{{decision="denied"}} {self.denied}',
               "# TYPE distlimiter_limiter_errors_total counter",
               f'distlimiter_limiter_errors_total{{policy="fail_open"}} {self.errors_open}',
               f'distlimiter_limiter_errors_total{{policy="fail_closed"}} {self.errors_closed}',
               "# TYPE distlimiter_decision_seconds histogram"]
        cum = 0
        for bound, n in zip(BOUNDS, self._buckets):
            cum += n
            out.append(f'distlimiter_decision_seconds_bucket{{le="{bound}"}} {cum}')
        cum += self._buckets[-1]
        out += [f'distlimiter_decision_seconds_bucket{{le="+Inf"}} {cum}',
                f"distlimiter_decision_seconds_sum {self._sum}", f"distlimiter_decision_seconds_count {cum}"]
        lim = self._limiter
        if isinstance(lim, ResilientLimiter):
            out += ["# TYPE distlimiter_breaker_state gauge",
                    f"distlimiter_breaker_state {({BreakerState.CLOSED: 0, BreakerState.HALF_OPEN: 1, BreakerState.OPEN: 2})[lim.state]}",
                    f"distlimiter_breaker_opened_total {lim.times_opened}",
                    f"distlimiter_store_calls_total {lim.store_calls}",
                    f"distlimiter_store_failures_total {lim.store_failures}"]
        return "\n".join(out) + "\n"


def default_key(scope: dict, header: bytes = b"x-api-key") -> str:
    """The API-key header if present, else the TCP peer. X-Forwarded-For is not trusted: it is client-controlled
    unless a trusted proxy overwrites it; behind a proxy pass your own key function."""
    for name, value in scope.get("headers", []):
        if name == header and value.strip():
            return "key:" + value.decode("latin-1").strip()
    client = scope.get("client")
    return "ip:" + (client[0] if client else "unknown")


class RateLimitMiddleware:
    def __init__(self, app, limiter: Limiter, key_func: Callable[[dict], Optional[str]] = default_key,
                 exclude_paths: Iterable[str] = (), metrics_path: Optional[str] = "/metrics",
                 fail_open: bool = True, metrics: Optional[Metrics] = None):
        self.app, self.limiter, self.key_func = app, limiter, key_func
        self.exclude = set(exclude_paths) | ({metrics_path} if metrics_path else set())
        self.metrics_path, self.fail_open = metrics_path, fail_open
        self.metrics = metrics or Metrics(limiter)

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        path = scope["path"]
        if self.metrics_path and path == self.metrics_path and scope["method"] == "GET":
            return await _respond(send, 200, self.metrics.render().encode(), "text/plain; version=0.0.4; charset=utf-8")
        key = None if path in self.exclude else self.key_func(scope)
        if key is None:
            return await self.app(scope, receive, send)
        t0 = time.perf_counter()
        try:
            decision = await self.limiter.acquire(key)
        except Exception:
            self.metrics.observe(time.perf_counter() - t0)
            if self.fail_open:
                self.metrics.errors_open += 1
                return await self.app(scope, receive, send)
            self.metrics.errors_closed += 1
            return await _respond(send, 503, b"", None, [(b"retry-after", b"1")])
        self.metrics.observe(time.perf_counter() - t0)
        if decision.allowed:
            self.metrics.allowed += 1

            async def send_with_headers(message):
                if message["type"] == "http.response.start":
                    message = {**message, "headers": [*message.get("headers", []),
                                                      (b"x-ratelimit-remaining", str(decision.remaining).encode())]}
                await send(message)

            return await self.app(scope, receive, send_with_headers)
        self.metrics.denied += 1
        body = json.dumps({"error": "rate_limited", "retryAfterMs": decision.retry_after_ms}).encode()
        retry = max(1, (decision.retry_after_ms + 999) // 1000)
        await _respond(send, 429, body, "application/json", [(b"retry-after", str(retry).encode())])


async def _respond(send, status: int, body: bytes, content_type: Optional[str], extra=()):
    headers = list(extra)
    if content_type:
        headers.append((b"content-type", content_type.encode()))
    headers.append((b"content-length", str(len(body)).encode()))
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body})

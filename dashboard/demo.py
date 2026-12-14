#!/usr/bin/env python3
"""Runs everything the dashboard needs on this machine: a local Redis, the service with the rate-limit filter, a small load
generator, and the dashboard. No cloud resources, no Docker. Ctrl-C stops everything this script started.

    make dashboard-demo

The numbers are synthetic: a handful of keys sent at fixed rates against a local service. Every 45 s the script pauses the local
Redis for 3 s (CLIENT PAUSE) so the store failures and the circuit breaker have something to show. It is a demo of the dashboard,
not a benchmark.
"""
import argparse
import http.client
import os
import shutil
import signal
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REDIS_PORT, APP_PORT, DASH_PORT = 6391, 8090, 8099
LIMIT_PER_SECOND = 50
# (key, requests per second): one well under the limit, one far over it, one just over it
KEYS = [("tenant-a", 30), ("tenant-b", 120), ("tenant-c", 55)]

procs = []
stop = threading.Event()


def start(cmd, **kw):
    p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, **kw)
    procs.append(p)
    return p


def wait_http(port, path, seconds=60):
    end = time.time() + seconds
    while time.time() < end:
        try:
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
            c.request("GET", path)
            if c.getresponse().status == 200:
                return True
        except OSError:
            pass
        time.sleep(0.3)
    return False


def load(key, rps):
    conn = http.client.HTTPConnection("127.0.0.1", APP_PORT, timeout=2)
    interval = 1.0 / rps
    nxt = time.monotonic()
    while not stop.is_set():
        try:
            conn.request("GET", "/hello", headers={"X-API-Key": key})
            conn.getresponse().read()
        except OSError:
            conn.close()
            conn = http.client.HTTPConnection("127.0.0.1", APP_PORT, timeout=2)
        nxt += interval
        delay = nxt - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        else:
            nxt = time.monotonic()  # fell behind: do not burst to catch up


def outages(every):
    while not stop.wait(every):
        print("[demo] pausing the local Redis for 3 s (simulated outage)", flush=True)
        subprocess.run(["redis-cli", "-p", str(REDIS_PORT), "CLIENT", "PAUSE", "3000", "ALL"], stdout=subprocess.DEVNULL)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-outage", action="store_true", help="do not pause Redis periodically")
    ap.add_argument("--outage-every", type=float, default=45)
    a = ap.parse_args()

    for tool in ("redis-server", "redis-cli"):
        if not shutil.which(tool):
            sys.exit(f"{tool} is not installed (brew install redis / apt install redis-server)")
    lib = os.path.join(ROOT, "app", "build", "install", "app", "lib")
    if not os.path.isdir(lib):
        sys.exit("build the service first: gradle :app:installDist  (make dashboard-demo does this)")

    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    try:
        start(["redis-server", "--port", str(REDIS_PORT), "--save", "", "--appendonly", "no", "--bind", "127.0.0.1"])
        env = dict(os.environ, PORT=str(APP_PORT), DISTLIMITER_STORE_HOST="127.0.0.1", DISTLIMITER_STORE_PORT=str(REDIS_PORT),
                   DISTLIMITER_LIMIT=str(LIMIT_PER_SECOND), DISTLIMITER_WINDOW="1s", DISTLIMITER_FAIL_POLICY="FAIL_OPEN",
                   DISTLIMITER_STORE_TIMEOUT="200ms", DISTLIMITER_SLOW_CALL="100ms", DISTLIMITER_BREAKER_OPEN="5s")
        start(["java", "-cp", os.path.join(lib, "*"), "dev.distlimiter.app.Application"], env=env)
        print("[demo] starting the service…", flush=True)
        if not wait_http(APP_PORT, "/health"):
            sys.exit("the service did not become healthy")
        label = (f"Local demo data. Synthetic traffic from this script ({', '.join(f'{k} {r}/s' for k, r in KEYS)}; limit "
                 f"{LIMIT_PER_SECOND}/s per key) against a local service and a local Redis"
                 + ("" if a.no_outage else f", with a simulated Redis outage every {a.outage_every:g} s") + ". Not AWS, not a benchmark.")
        start([sys.executable, os.path.join(ROOT, "dashboard", "serve.py"), "--port", str(DASH_PORT), "--label", label,
               "--target", f"spring=http://127.0.0.1:{APP_PORT}/metrics"])
        for k, r in KEYS:
            threading.Thread(target=load, args=(k, r), daemon=True).start()
        if not a.no_outage:
            threading.Thread(target=outages, args=(a.outage_every,), daemon=True).start()
        print(f"[demo] dashboard: http://127.0.0.1:{DASH_PORT}/   (Ctrl-C to stop)", flush=True)
        while not stop.wait(1):
            for p in procs:
                if p.poll() is not None:
                    err = (p.stderr.read() or b"").decode(errors="replace")[-400:]
                    sys.exit(f"a demo process exited early (code {p.returncode}): {err}")
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        for p in procs:
            if p.poll() is None:
                p.terminate()
        for p in procs:
            try:
                p.wait(5)
            except subprocess.TimeoutExpired:
                p.kill()


if __name__ == "__main__":
    main()

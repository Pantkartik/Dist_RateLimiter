# Dashboard

A single static page (`dashboard/index.html`, no libraries, no build step) and a small standard-library server
(`dashboard/serve.py`) that proxies the `/metrics` of the services you name.

**Who it is for:** whoever runs a service behind the limiter. **Decisions it helps with:**

1. Is the limit rejecting what it should? Allowed vs denied per second, and the denied share over the last 30 s. High denied
   with allowed far below the limit suggests the limit is too tight; no denials under overload suggests it is not being enforced.
2. Is the limiter itself healthy? Circuit breaker state (closed, half-open, open), times opened, store failures per second.
   Under `FAIL_OPEN` nothing is denied while the breaker is open, so the limit is not enforced; the dashboard says so.
3. Is the decision fast enough? A histogram of decision latency for the last 30 s with p50 and p99 reported as bucket upper
   bounds ("at most"), because the service exports a fixed-bucket histogram, not raw samples.

## Run it on local demo data

```bash
make dashboard-demo      # needs redis-server and Java 21; opens nothing in the cloud
```
Starts a local Redis, the service, a load generator (three keys at 30, 120 and 55 requests per second against a limit of 50 per
second per key) and the dashboard at http://127.0.0.1:8099/. Every 45 s it pauses the local Redis for 3 s so the store failures
and the breaker have something to show. The banner on the page says this is synthetic local data; it is not a benchmark.

## Point it at a real service

```bash
python3 dashboard/serve.py --target spring=http://localhost:8080/metrics --target fastapi=http://localhost:8000/metrics
```
Both the Spring filter and the FastAPI middleware export the same metric names. Only the named targets can be fetched, and the
server binds to 127.0.0.1. The load balancer in `infra/` answers 404 for `/metrics` on purpose, so on AWS reach the metrics from
inside the VPC (or through an SSM port forward), not through the public address.

## Limits

- It keeps two minutes of samples in the browser; it is a live view, not storage. Use Prometheus for history.
- Rates come from differences between one-second polls, so the first seconds after a restart look odd (a counter reset is shown as 0).
- Colors were checked with a CVD-aware palette validator; orange on the light theme is below 3:1 contrast, so every series is
  also named in a legend and in the table at the bottom of the page.

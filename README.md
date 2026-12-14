# DistLimiter

A distributed rate limiter in Java 21 (Spring Boot filter, FastAPI middleware, Redis Lua token bucket), built metrics-first:
every claim below is backed by a benchmark you can re-run with one command, and the failure behaviour is measured, not asserted.

**Pitch in three sentences.** Per-process limiters enforce N times the limit across N instances; a client-side GET/SET against
Redis races. DistLimiter does the decision atomically in one Lua script, keeps answering when Redis is slow or dead (a circuit
breaker with a per-rule fail policy), and ships the benchmarks and fault-injection runs that show what each choice costs.
It is a learning and portfolio project, measured on one 4-core machine, not a production system (see [Limitations](#limitations)).

**Who it is for.** Teams running several instances of an HTTP service behind a load balancer who need one cap per caller (API key
or address). **Alternatives:** a per-process limiter (no store, but the cap multiplies with instance count) or a managed gateway
limiter (simpler to run, but a fixed rule set you cannot test under faults). The value here is the measured behaviour under faults
and the deliberately broken baselines, not novelty: a token bucket in Redis is a known design.

## Contents

[Measured results](#measured-results) · [Approach](#approach) · [System design](#system-design) · [Challenges and fixes](#challenges-and-fixes) ·
[Trade-offs](#trade-offs) · [AWS](#aws-architecture-and-cost-plan) · [Dashboard](#dashboard) · [Quick start](#quick-start) · [Limitations](#limitations) · [Docs](#docs)

## Measured results

All figures are medians of 5 runs (95% bootstrap intervals are in [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md), raw JSON in
`results/`). Everything ran on **one 4-core machine that also hosts the load generator and Redis**, so absolute latencies are not
production figures; relative comparisons on the same machine are the point.

| Question | Result | Conditions |
| --- | --- | --- |
| Does atomicity matter? | Non-atomic GET/SET admitted **+3,667%** over the ideal count; the Lua script **-0.05%** | S3: 500 concurrent clients on one key |
| Decision latency | p99 **0.62 ms** at 5,000 req/s; p99 passes 5 ms at **40,000 req/s** (knee) | S4/S5, open loop, 1,000 keys, limit never rejects. The naive INCR baseline was not faster (p99 0.56 ms) |
| Memory per key | **88 bytes** (about 56 for a bare INCR counter) | M14, 8-byte key names |
| Window-boundary burst (worst case over the limit) | fixed window **2.00x**, sliding log **1.00x**, sliding counter **1.49x**, token bucket **1.99x** (burst = limit) or **1.09x** (burst = limit/10) | S1, adversarial schedule aligned to a window boundary |
| False rejects when nothing races | **0 of 9,000** | M2, one paced client at 90% of the limit |
| Hot key (80% of traffic on one key) | L1 hit ratio **99.0%**, Redis calls per request **1.00 -> 0.207** (0.059 at 95% hot) | S6. The overall hit ratio cannot beat the hot share: the other 20% is spread over cold keys |
| Redis killed under 5,000 req/s | no breaker: **0.07%** of requests answered; with a breaker: **100%** | S9. Recovery 2.0 to 2.2 s, set by the breaker's open period (5 s here), not by Redis restarting (about 240 ms) |
| Redis +200 ms latency | no breaker: 55% answered, p50 501 ms; with a breaker: 100%, p50 about 0.014 ms | S10 |
| Fail policies while degraded | fail-open allowed everything (**24.5k** over-admissions in 8 s at a 2/s rule); fail-closed rejected everything (**15.5k** false rejects); local fallback allowed about **41%** | S9/S10, deliberately tight 2/s rule so the effect is visible |
| Resharding | adding a node moves **80% / 89% / 94%** of keys with modulo hashing at 4 / 8 / 16 nodes, **19.7% / 10.8% / 5.8%** with the ring (1024 vnodes), within 10% of ideal in every run | S8, placement function only |
| Topology | one Redis, a client-side ring over 3 Redis, and a 3-master Redis Cluster were **not distinguishable** (p50 0.08 to 0.10 ms; p99 intervals overlap) | S13, 5,000 and 20,000 req/s, one box, so it says nothing about scaling |
| Cost of the filter | **not resolvable** on this machine: p99 1.43 / 1.37 ms with the filter vs 1.89 ms without (intervals overlap) | S14, real HTTP over loopback at 2,000 req/s |
| Live rule change | allowed share moved **38.8% -> 74.6%** with zero errors after raising the limit from 2 to 4 per second | S11 hot reload (`reconfigure`) |

A **regression gate** in CI re-runs a reduced sample and fails on regressions: tight for correctness metrics (over-admission,
key movement), loose for p99 (4x plus 3 ms) because CI runners are noisier than the baseline machine. It catches order-of-magnitude
regressions, not 20% ones.

Charts: [`docs/img/`](docs/img) (for example `s9_chaos.svg`, `s4_latency.svg`, `s8_key_movement.svg`).

## Approach

- **Algorithms** (`core/`): fixed window, sliding log, sliding counter, token bucket and leaky bucket behind one interface, all on
  exact integer arithmetic. The distributed one is the token bucket because its worst case is set by one parameter (burst), which
  S1 measures.
- **Atomicity** (`redis/`): the decision is one Lua script, with the time taken from Redis `TIME` so client clocks cannot matter
  ([ADR 0001](docs/adr/0001-lua-script-for-atomicity.md)).
- **Measurement**: open-loop load, with latency taken from each request's intended send time, so a slow server cannot hide its
  queueing ("coordinated omission"; [ADR 0002](docs/adr/0002-open-loop-measurement.md)). Every scenario has a pass criterion and
  an invalid-run check (the generator must hold 99% of the offered rate).
- **Failure handling**: circuit breaker (consecutive failures, single half-open probe, slow-call detection) with `FAIL_OPEN`,
  `FAIL_CLOSED` or `LOCAL_FALLBACK` per rule. An L1 cache takes batches of permits for hot keys.
- **Sharding**: an own consistent-hash ring (MurmurHash3, checked against reference vectors, 1024 virtual nodes), or a Redis
  Cluster client ([ADR 0003](docs/adr/0003-own-consistent-hash-ring.md)).
- **Service layer**: a Spring Boot filter and a FastAPI middleware return `429` with `Retry-After` and export the same Prometheus
  metrics. `X-Forwarded-For` is deliberately not trusted ([ADR 0006](docs/adr/0006-do-not-trust-forwarded-for.md)).
- **Faults without Docker**: a local `redis-server` that is SIGKILLed and restarted, and an in-repo TCP proxy that delays replies
  ([ADR 0004](docs/adr/0004-local-fault-proxy.md)).

## System design

```
 client ──HTTP──> [ Spring filter | FastAPI middleware ] ──> RateLimiter
                          │                                      │
              429 + Retry-After                          L1 permit cache (hot keys)
              /metrics (Prometheus)                              │
                                              circuit breaker + fail policy (open / closed / local fallback)
                                                                 │
                                       ┌─────────────────────────┴───────────────────────────┐
                                  one Redis               consistent-hash ring over N Redis         Redis Cluster
                                       └──────── Lua token bucket, one hash per caller key ──┘
```

Modules: `core` (algorithms, resilience, L1, ring; no I/O), `redis` (Lua limiter, cluster limiter, baselines), `spring`,
`python/distlimiter_fastapi`, `app` (runnable service), `bench` (scenarios, fault injection, load generators), `infra` (AWS stack),
`dashboard`. Full design with requirements and rationale: [`docs/DESIGN.md`](docs/DESIGN.md).

## Challenges and fixes

| Problem | Root cause | Fix |
| --- | --- | --- |
| Token bucket rejected valid requests | The first version used floating point; refill rounding under-refilled | Exact integer scaling; property tests (jqwik) now guard it |
| Open-loop numbers looked too good in closed-loop tests | Closed-loop clients slow down when the server does (coordinated omission) | Open-loop generator, latency from intended send time; closed-loop kept for information only |
| One chaos test was flaky in CI | Requests straddling phase boundaries were counted in the wrong phase; it passed locally and failed on CI | Tolerances on boundary-affected assertions, 6 consecutive clean local runs |
| Spring tests failed only in CI | A CI environment variable `DISTLIMITER_REDIS=localhost:6379` bound onto a config property group of the same name | Renamed the group to `distlimiter.store.*` and added a regression test that sets the stray variable |
| Boundary-burst ratios were misleading | The saturated schedule started unaligned to a window boundary, which fixed-window counting treated as an artifact | Align the start to a window boundary; criteria set to honest bounds |
| Recovery time looked like Redis restart time | It is the breaker's open period; a stale pooled connection also costs one extra period | Documented as such; the pool validates connections on borrow |
| Benchmarks failing on Maven Central HTTP 429 | Shared CI runners get rate limited | Retry loop in the workflow |
| `cdk deploy` could not find the app | `infra/` had no `cdk.json` | Added it (PR 14) |
| The load balancer was open to the whole internet | The CDK listener opens port 80 to the world by default; my first template test missed it | `open(false)` on the listener, and a test that asserts the only inbound CIDR is the one passed in |
| Image built on an Apple Silicon Mac would not run | arm64 image on x86 EC2 hosts | `docker build --platform linux/amd64` in the guide |
| `$REPO:latest` pushed to the wrong name | zsh reads `:l` as a lowercase modifier | `"${REPO}:latest"` |
| Container never started after the first deploy | EC2 user data runs only at first boot, before the image existed; a reboot does not re-run it | Start it through SSM (documented) |

## Trade-offs

- **Fail-open vs fail-closed vs local fallback**: open protects availability and gives up the limit while the store is down
  (24.5k over-admissions in 8 s here); closed protects the backend and turns a Redis outage into an outage for every caller
  (15.5k false rejects); local fallback bounds each process but not the fleet (about 41% allowed). It is a product decision per rule.
- **Per-key memory**: 88 bytes per active key (two hash fields and a TTL), so memory grows linearly with distinct keys. Idle keys expire after the time to
  refill from empty plus one second; a key flood costs memory until then.
- **Resharding**: with the client-side ring a moved key meets a fresh bucket on its new shard, so its limit is relaxed once
  (about 1/N of keys per node change). Redis Cluster migrates state with the slot but needs a cluster-aware client. The cost under
  load is reasoned, not measured.
- **Lua vs simple baselines**: the atomic script was not measurably slower than naive INCR/EXPIRE at this load, and it is far more
  correct than GET/SET. The cost is that Redis runs the logic, so a very heavy script would block Redis.
- **L1 cache**: cuts Redis calls on hot keys (0.207 per request at 80% hot) but reserves permits other nodes cannot see, so it can
  under-admit, never over-admit.
- **Burst size, not algorithm name, sets the worst case**: a bucket allows its capacity plus one window of refill (1.99x with
  burst = limit, 1.09x with burst = limit/10).
- **No persistence** ([ADR 0005](docs/adr/0005-no-persistence.md)): a restarted Redis comes back empty, so buckets are full again;
  cheap and fast, but a restart briefly relaxes limits.

## AWS architecture and cost plan

```
 you (allowed CIDR /32) ──HTTP:80──> Application Load Balancer ──8080──> EC2 t3.micro (container from ECR)
                                       (/metrics answered 404)                      │ 6379 (security group: hosts only)
                                                                         ElastiCache Redis, cache.t3.micro, isolated subnets
 VPC: 2 AZs, public + isolated subnets, no NAT gateway. ECR repo, SSM access (no SSH), IMDSv2, encrypted disk.
```

Defined as code in [`infra/`](infra) (CDK in Java) and unit-tested on the synthesized template (no world-open ingress, Redis only
reachable from the hosts, no SSH, IMDSv2, `/metrics` hidden). Step-by-step, with teardown: [`docs/DEPLOY.md`](docs/DEPLOY.md).

**What was actually run.** The stack was deployed once to ap-south-1 as a functional check and destroyed after: `/health` through the
load balancer returned 200, and a burst of 1,000 requests at 50 concurrent gave 951 allowed and 49 rejected. This is **not** a
latency or throughput benchmark (it ran from a laptop over the internet; details in the benchmarks doc).

**Cost plan.** Almost everything bills by the hour while it exists, so cost is mostly time:

| Service | Billed by | Price in this repo |
| --- | --- | --- |
| EC2 `t3.micro` (x `instances`) | hour, plus the 8 GB encrypted disk | not filled in yet |
| ElastiCache `cache.t3.micro` | hour | not filled in yet |
| Application Load Balancer | hour, plus load balancer capacity units (LCU) | not filled in yet |
| ECR, data transfer | storage per GB, transfer per GB | small at this size, not modeled |
| NAT gateway | not used on purpose | none |

`hourly cost = hosts x EC2 + ElastiCache + ALB fixed + LCU price x assumed LCUs`, and the headline figure is
`cost per million decisions = hourly cost / (sustained decisions per hour / 1e6)`. Prices are read from `infra/prices.json`, which
ships empty on purpose; fill it from the official AWS pricing pages for your region and run `make cost RPS=<measured decisions/s>`.
The script refuses to compute while any value is missing, so no figure in this repo is a guess. The actual bill for the one test
run has not been recorded yet. A stack this small is dominated by fixed hourly cost, so the number mostly says how busy you kept it
and is not a measure of the limiter's efficiency. Cost-saving choices already in the design: no NAT gateway, single small nodes, a
budget alert option, and one `cdk destroy` removes everything.

## Dashboard

A single static page plus a tiny server reads the `/metrics` of the services: allowed vs denied per second, decision-latency
histogram, circuit breaker state and store failures. `make dashboard-demo` runs it on synthetic local traffic (labelled as such on
the page). See [`docs/DASHBOARD.md`](docs/DASHBOARD.md).

## Quick start

Requires JDK 21, Gradle 8, Python 3 and `redis-server` on PATH.

```bash
make test                     # unit, property, Redis integration and outage tests, plus analysis and dashboard tests
make demo                     # narrated run: service + real Redis that is killed and restarted under traffic
make bench SCENARIO=S3        # 5 runs x 10 s, raw JSON into results/
make bench-all                # S2 to S6, S9, S10 (about 1 hour); S8 runs in seconds: make bench SCENARIO=S8
make report                   # results/*.json -> docs/BENCHMARKS.md (median, 95% bootstrap CI)
make dashboard-demo           # dashboard on synthetic local traffic at http://127.0.0.1:8099/
make gate-run && make gate    # reduced benchmark sample compared with bench/baseline.json (as CI does)
make synth                    # AWS template only; needs no credentials and creates nothing
```

Integration tests and `make bench` start a throwaway `redis-server`; set `DISTLIMITER_REDIS=host:port` (tests) or
`REDIS=host:port` (bench) to use an existing one. Run the service itself with `gradle :app:installDist` and the `DISTLIMITER_*`
environment variables in [`docs/SERVICE.md`](docs/SERVICE.md).

## Limitations

- Everything was measured on one shared 4-core machine; latency and knee figures are not transferable, and topology comparisons
  say nothing about scaling. Scale-out (S7) was not measured.
- Clock skew (S12) is argued from the script taking time from Redis, with a test guarding it, but it was not run with skewed clocks.
- Not tested: real network partitions, packet loss, or Redis failover with replicas. The fault proxy delays replies only.
- Docker, Testcontainers and Toxiproxy were not available where this was built, so Redis is a local process and the fault injector
  is in the repository.
- The AWS run was a functional check, not a benchmark; the cost per million decisions (M15) is not computed, and the stack serves
  plain HTTP with an unauthenticated Redis inside an isolated subnet, which is fine for a short demo and not for production.
- The `/metrics` endpoint is unauthenticated; keep it off the public network.
- No result here claims production readiness.

## Docs

[`docs/DESIGN.md`](docs/DESIGN.md) design and trade-offs · [`docs/ALGORITHMS.md`](docs/ALGORITHMS.md) algorithms and complexity ·
[`docs/BENCHMARKS.md`](docs/BENCHMARKS.md) every number with its conditions · [`docs/adr/`](docs/adr) decisions ·
[`docs/SERVICE.md`](docs/SERVICE.md) filter, middleware, metrics · [`docs/DEMO.md`](docs/DEMO.md) captured demo output ·
[`docs/DEPLOY.md`](docs/DEPLOY.md) AWS · [`docs/DASHBOARD.md`](docs/DASHBOARD.md) dashboard.

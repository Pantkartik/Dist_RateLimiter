.PHONY: test test-python demo dashboard-demo synth cost bench bench-all report plots gate gate-run gate-baseline clean

REDIS_PORT ?= 6390
SCENARIO ?= S2
RUNS ?= 5
DURATION ?= 10
CLIENTS ?= 500
RESULTS ?= results
BENCH_ARGS ?=

# Unit, property and integration tests (integration tests start a local redis-server, or use
# DISTLIMITER_REDIS=host:port when set), plus the analysis script's tests.
test:
	gradle --no-daemon test
	python3 -m unittest discover -s bench/analyze -p 'test_*.py'
	python3 -m unittest discover -s dashboard

# Narrated walk-through: Spring service + real Redis that is killed and restarted under traffic (needs redis-server).
demo:
	gradle --no-daemon -q :bench:run -PmainClass=dev.distlimiter.bench.DemoMain

# FastAPI middleware tests (need redis-server on PATH and pip access): creates python/.venv on first use.
test-python:
	@[ -x python/.venv/bin/pytest ] || (python3 -m venv python/.venv && python/.venv/bin/pip install -q -r python/requirements.txt)
	python/.venv/bin/python -m pytest python -q

# make bench SCENARIO=S3 [RUNS=5 DURATION=10 CLIENTS=500] [BENCH_ARGS='--rate 8000 --warmup 5 ...']
# S4/S5 need BENCH_ARGS only to override defaults; DURATION applies to S4 as the measured seconds.
# Starts a throwaway Redis on REDIS_PORT unless REDIS=host:port is given, then stops it.
bench:
	@set -e; \
	if [ -n "$(REDIS)" ]; then TARGET="$(REDIS)"; else \
	  redis-server --port $(REDIS_PORT) --save "" --appendonly no --daemonize yes --pidfile /tmp/distlimiter-redis.pid >/dev/null; \
	  TARGET=127.0.0.1:$(REDIS_PORT); sleep 1; fi; \
	trap '[ -n "$(REDIS)" ] || redis-cli -p $(REDIS_PORT) shutdown nosave >/dev/null 2>&1 || true' EXIT; \
	gradle --no-daemon -q :bench:run --args="--scenario $(SCENARIO) --runs $(RUNS) --duration $(DURATION) --clients $(CLIENTS) --out $(abspath $(RESULTS)) --redis $$TARGET $(BENCH_ARGS)"

bench-all:
	$(MAKE) bench SCENARIO=S2
	$(MAKE) bench SCENARIO=S3
	$(MAKE) bench SCENARIO=S4 DURATION=20
	$(MAKE) bench SCENARIO=S5
	$(MAKE) bench SCENARIO=S6 DURATION=20
	$(MAKE) bench SCENARIO=S6 DURATION=20 BENCH_ARGS='--hot-fraction 0.95 --label S6b'
	$(MAKE) bench SCENARIO=S8
	$(MAKE) bench SCENARIO=S9
	$(MAKE) bench SCENARIO=S10
	$(MAKE) bench SCENARIO=S11
	$(MAKE) bench SCENARIO=S13
	$(MAKE) bench SCENARIO=S13 BENCH_ARGS='--rate 20000 --label S13b'
	$(MAKE) bench SCENARIO=S14
	$(MAKE) bench SCENARIO=M2
	$(MAKE) bench SCENARIO=M14
	$(MAKE) bench SCENARIO=S1 RUNS=1

report:
	python3 bench/analyze/aggregate.py --results $(RESULTS) --out docs/BENCHMARKS.md

# Charts (docs/img/*.svg) from results/. Needs matplotlib: python3 -m venv bench/.venv && bench/.venv/bin/pip install -r bench/analyze/requirements-plots.txt
PYTHON_PLOTS ?= $(if $(wildcard bench/.venv/bin/python),bench/.venv/bin/python,python3)
plots:
	$(PYTHON_PLOTS) bench/analyze/plots.py --results $(RESULTS) --out docs/img

# Regression gate. `gate-run` takes a quick, reduced sample (a few minutes) into GATE_RESULTS and `gate` compares it with
# bench/baseline.json; the baseline holds medians of the committed full runs. `gate-baseline` rewrites the baseline from
# results/ (do this only after an intended change, and say why in the commit).
GATE_RESULTS ?= /tmp/distlimiter-gate
gate-run:
	rm -rf $(GATE_RESULTS)
	$(MAKE) bench SCENARIO=S3 RUNS=3 DURATION=5 RESULTS=$(GATE_RESULTS)
	$(MAKE) bench SCENARIO=S4 RUNS=3 DURATION=10 BENCH_ARGS='--warmup 3' RESULTS=$(GATE_RESULTS)
	$(MAKE) bench SCENARIO=S6 RUNS=3 DURATION=10 BENCH_ARGS='--warmup 3' RESULTS=$(GATE_RESULTS)
	$(MAKE) bench SCENARIO=S8 RUNS=3 RESULTS=$(GATE_RESULTS)
	$(MAKE) bench SCENARIO=S1 RUNS=1 RESULTS=$(GATE_RESULTS)
	$(MAKE) bench SCENARIO=M14 RUNS=3 BENCH_ARGS='--keys 20000' RESULTS=$(GATE_RESULTS)

gate:
	python3 bench/analyze/gate.py --results $(GATE_RESULTS) --baseline bench/baseline.json

gate-baseline:
	python3 bench/analyze/gate.py --results $(RESULTS) --baseline bench/baseline.json --update-baseline

clean:
	gradle --no-daemon clean

# Synthesize the CloudFormation template only. Needs no AWS credentials and creates nothing.
synth:
	mkdir -p $(CURDIR)/infra/cdk.out && CDK_OUTDIR=$(CURDIR)/infra/cdk.out CDK_CONTEXT_JSON='{"allowedCidr":"203.0.113.7/32"}' gradle --no-daemon -q :infra:run

# M15 from infra/prices.json (fill it first) and a throughput measured on the deployed stack: make cost RPS=2000
cost:
	python3 scripts/cost.py --rps $(RPS)

# Dashboard on synthetic local traffic: local Redis + the service + a load generator + the page at http://127.0.0.1:8099/.
# Needs redis-server and Java 21. Starts nothing in the cloud; Ctrl-C stops everything it started.
dashboard-demo:
	gradle --no-daemon -q :app:installDist
	python3 dashboard/demo.py

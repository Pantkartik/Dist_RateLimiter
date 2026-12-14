.PHONY: test bench bench-all report clean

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

report:
	python3 bench/analyze/aggregate.py --results $(RESULTS) --out docs/BENCHMARKS.md

clean:
	gradle --no-daemon clean

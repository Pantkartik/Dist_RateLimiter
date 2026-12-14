#!/usr/bin/env python3
"""Benchmark regression gate: compare fresh results against a committed baseline.

  gate.py --results fresh/ --baseline bench/baseline.json        # exit 1 on any regression
  gate.py --results results/ --baseline bench/baseline.json --update-baseline

A fresh group (scenario, algorithm) is checked in two ways:
  1. every run must have passed its own scenario criterion (the 'pass' field written by the harness);
  2. the median of each gated metric must stay inside a tolerance of the baseline median.

Tolerances are deliberately loose for timing (a shared CI runner is slower and noisier than the machine that wrote
the baseline) and tight for metrics that do not depend on machine speed (over-admission, key movement, cache hit
ratio, Redis calls per request, availability). Groups with no baseline are reported, not failed; baseline groups
absent from the fresh run are ignored, so a quick CI subset can be gated against the full baseline.
Stdlib only.
"""
import argparse
import glob
import json
import os
import statistics
import sys

# metric -> (direction, relative tolerance, absolute tolerance). A value regresses when it is worse than the baseline
# by more than max(relative * |baseline|, absolute). 'lower' = lower is better, 'higher' = higher is better,
# 'near' = must stay close in either direction.
RULES = {
    "M1_over_admission": ("lower_abs", 0.0, 0.01),   # atomic limiters: at most 1 percentage point over ideal
    "M4_p99_ms": ("lower", 3.0, 3.0),                 # up to 4x baseline and at least +3 ms of slack
    "M4_p999_ms": ("lower", 3.0, 5.0),
    "M6_redis_calls_per_req": ("lower", 0.10, 0.02),
    "hot_key_hit_ratio": ("higher", 0.0, 0.03),
    "M10_key_movement_add": ("near", 0.0, 0.03),
    "M10_key_movement_remove": ("near", 0.0, 0.03),
    "M11_availability_fault": ("higher", 0.0, 0.01),
    "allowed_rate_fault": ("near", 0.0, 0.05),
    "M12_mttr_ms": ("lower", 1.0, 1500.0),
    "M3_burst_ratio": ("lower", 0.0, 0.02),                 # deterministic: any rise means an algorithm changed
    "M14_bytes_per_key_memory_usage": ("lower", 0.0, 8.0),  # MEMORY USAGE is stable for a given Redis version
    "M2_false_reject_rate": ("lower_abs", 0.0, 0.005),
}
# Metrics for which a baseline of "never happened" (-1) is not comparable.
SENTINEL = {"M12_mttr_ms"}


def load(results_dir):
    groups = {}
    for f in sorted(glob.glob(os.path.join(results_dir, "*.json"))):
        with open(f) as fh:
            r = json.load(fh)
        groups.setdefault(f"{r['scenario']}/{r['config']['algorithm']}", []).append(r)
    return groups


def medians(runs):
    out = {}
    for metric in RULES:
        vals = [r["metrics"][metric] for r in runs if metric in r["metrics"]]
        if metric in SENTINEL:
            vals = [v for v in vals if v >= 0]
        if vals:
            out[metric] = statistics.median(vals)
    return out


def make_baseline(groups):
    return {"note": "Medians of the committed results/ runs. Regenerate with: make gate-baseline",
            "groups": {k: {"runs": len(v), "metrics": medians(v)} for k, v in sorted(groups.items())}}


def regressed(metric, fresh, base):
    """Return a short reason string if `fresh` is a regression against `base`, else None."""
    kind, rel, absol = RULES[metric]
    slack = max(rel * abs(base), absol)
    if kind == "lower_abs":
        # Correctness bound rather than a comparison: a negative baseline (under-admission) is fine, a positive
        # excess over ideal (or a false-reject rate over its budget) is not.
        return f"{fresh:+.4f} exceeds the {absol:+.4f} bound" if fresh > absol else None
    if kind == "lower" and fresh > base + slack:
        return f"{fresh:.4g} > baseline {base:.4g} + slack {slack:.4g}"
    if kind == "higher" and fresh < base - slack:
        return f"{fresh:.4g} < baseline {base:.4g} - slack {slack:.4g}"
    if kind == "near" and abs(fresh - base) > slack:
        return f"{fresh:.4g} differs from baseline {base:.4g} by more than {slack:.4g}"
    return None


# Baselines that are expected to misbehave on purpose: their over-admission is the point of the scenario.
EXPECTED_BAD = {"non_atomic_get_set", "raw_lua", "modulo_hash", "naive_incr_fixed_window"}


def is_expected_bad(key):
    algo = key.split("/", 1)[1]
    return any(algo.startswith(p) for p in EXPECTED_BAD)


def check(fresh_groups, baseline):
    failures, notes = [], []
    for key, runs in sorted(fresh_groups.items()):
        bad = [r["run"] for r in runs if not r.get("pass", False)]
        # S8 sweeps vnode counts to show why 1024 is the default; only that setting (and modulo) is a criterion.
        exploratory = key.startswith("S8/consistent_hash") and not key.endswith("_v1024")
        if exploratory:
            continue  # low-vnode variants are expected to be noisy; they exist to show the trend
        if bad:
            failures.append(f"{key}: run(s) {bad} did not meet the scenario criterion")
        base = baseline["groups"].get(key)
        if base is None:
            notes.append(f"{key}: no baseline, only the scenario criterion was checked")
            continue
        fresh_m = medians(runs)
        for metric, bval in base["metrics"].items():
            if metric not in fresh_m:
                continue
            if metric == "M1_over_admission" and is_expected_bad(key):
                continue  # compared by the scenario criterion (the race must be reproduced), not by a bound
            if metric in ("M4_p99_ms", "M4_p999_ms") and key.startswith(("S9", "S10")):
                continue
            reason = regressed(metric, fresh_m[metric], bval)
            if reason:
                failures.append(f"{key}: {metric} regressed: {reason}")
    return failures, notes


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", required=True)
    ap.add_argument("--baseline", default="bench/baseline.json")
    ap.add_argument("--update-baseline", action="store_true")
    a = ap.parse_args()
    groups = load(a.results)
    if not groups:
        sys.exit(f"no result files in {a.results}")
    if a.update_baseline:
        with open(a.baseline, "w") as fh:
            json.dump(make_baseline(groups), fh, indent=2, sort_keys=True)
            fh.write("\n")
        print(f"wrote {a.baseline} ({len(groups)} groups)")
        return
    with open(a.baseline) as fh:
        baseline = json.load(fh)
    failures, notes = check(groups, baseline)
    for n in notes:
        print("note:", n)
    for f in failures:
        print("FAIL:", f)
    print(f"{len(groups)} groups checked, {len(failures)} regression(s)")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()

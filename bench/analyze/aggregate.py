#!/usr/bin/env python3
"""Aggregate raw bench results into docs/BENCHMARKS.md.

Reads results/*.json (one file per run), groups by (scenario, algorithm) and reports, per metric,
the median over runs with a 95% percentile-bootstrap confidence interval of the median.
Stdlib only; the bootstrap is seeded so the report is reproducible from the raw data.
"""
import argparse
import glob
import json
import os
import random
import statistics
import sys

BOOTSTRAP_RESAMPLES = 10_000
SEED = 20260101

# Metrics shown in the report, in order, with a display format.
METRICS = [
    ("M1_over_admission", "M1 over-admission", "pct"),
    ("M4_p50_ms", "M4 p50 (ms)", "num"),
    ("M4_p95_ms", "M4 p95 (ms)", "num"),
    ("M4_p99_ms", "M4 p99 (ms)", "num"),
    ("M4_p999_ms", "M4 p99.9 (ms)", "num"),
    ("M5_throughput_rps", "M5 knee throughput (req/s)", "int"),
    ("achieved_rps", "achieved rate (req/s)", "int"),
    ("error_rate", "error rate", "pct"),
    ("M10_key_movement_add", "M10 keys moved on node join", "pct2"),
    ("M10_relative_error_add", "join: error vs ideal 1/(N+1)", "pct"),
    ("M10_key_movement_remove", "M10 keys moved on node leave", "pct2"),
    ("M10_relative_error_remove", "leave: error vs ideal 1/N", "pct"),
    ("balance_max_over_mean", "load max / mean", "num"),
    ("M6_redis_calls_per_req", "M6 Redis calls / req", "num"),
    ("M7_l1_hit_ratio", "M7 L1 hit ratio (all requests)", "ratio"),
    ("hot_key_hit_ratio", "M7 L1 hit ratio (hot key only)", "ratio"),
    ("l1_permits_expired", "L1 permits lost to expiry", "int"),
    ("closed_loop_latency_p99_ms", "closed-loop p99 (ms)*", "num"),
    ("M11_availability_fault", "M11 availability during fault", "ratio3"),
    ("allowed_rate_fault", "share of requests allowed during fault", "ratio"),
    ("M13_over_admissions_fault", "M13 over-admissions during fault", "int"),
    ("M13_false_rejects_fault", "M13 false rejects during fault", "int"),
    ("misdecision_rate_baseline", "misdecision rate before fault (noise floor)", "pct3"),
    ("M4_p50_ms_fault", "M4 p50 during fault (ms)", "num"),
    ("M4_p99_ms_fault", "M4 p99 during fault (ms)", "num"),
    ("M4_p999_ms_fault", "M4 p99.9 during fault (ms)", "num"),
    ("M4_p99_ms_baseline", "M4 p99 before fault (ms)", "num"),
    ("M4_p99_ms_recovery", "M4 p99 after fault removed (ms)", "num"),
    ("breaker_open_after_ms", "breaker opened after (ms)", "num"),
    ("M12_mttr_ms", "M12 time to recover (ms)", "int"),
    ("M3_burst_ratio", "M3 burst ratio (max admitted in any window / limit)", "num"),
    ("M2_false_reject_rate", "M2 false-reject rate", "pct3"),
    ("M14_bytes_per_key_memory_usage", "M14 bytes per key (MEMORY USAGE)", "num"),
    ("M14_bytes_per_key_used_memory_delta", "M14 bytes per key (used_memory delta, noisy)", "num"),
    ("allowed_rate_baseline", "share allowed before the rule change", "ratio"),
    ("node_load_max_over_mean", "node load max / mean (EVALSHA calls)", "num"),
    ("filter_decisions", "requests decided by the filter (incl. warmup)", "int"),
    ("admitted", "admitted", "int"),
    ("ideal_admitted", "ideal admitted", "int"),
]


# -1 means "did not happen" for these (breaker never opened / store never recovered): excluded from the median.
NEGATIVE_MEANS_MISSING = {"breaker_open_after_ms", "M12_mttr_ms"}


def bootstrap_ci(values, rng, resamples=BOOTSTRAP_RESAMPLES, alpha=0.05):
    """Percentile bootstrap CI for the median. With a single run the CI degenerates to the value."""
    n = len(values)
    if n == 1:
        return values[0], values[0]
    meds = sorted(statistics.median(rng.choices(values, k=n)) for _ in range(resamples))
    lo = meds[int((alpha / 2) * resamples)]
    hi = meds[int((1 - alpha / 2) * resamples) - 1]
    return lo, hi


def fmt(value, kind):
    if kind == "pct":
        return f"{value * 100:+.2f}%"
    if kind == "pct2":
        return f"{value * 100:.2f}%"
    if kind == "ratio":
        return f"{value * 100:.1f}%"
    if kind == "ratio3":
        return f"{value * 100:.3f}%"
    if kind == "pct3":
        return f"{value * 100:.3f}%"
    if kind == "int":
        return f"{value:,.0f}"
    return f"{value:.3f}"


def describe_config(cfg):
    """Render every config field except the algorithm (already in the heading), skipping per-run seeds."""
    skip = {"algorithm", "seed"}
    parts = []
    for k, v in cfg.items():
        if k in skip:
            continue
        if isinstance(v, list):
            v = "[" + ", ".join(f"{x:g}" if isinstance(x, (int, float)) else str(x) for x in v) + "]"
        parts.append(f"{k}={v}")
    return ", ".join(parts) + " (per-run seed = base seed + run number)" if "seed" in cfg else ", ".join(parts)


def step_profile(row):
    """S5: per offered rate, the median p99 over runs and how many runs met the SLO at that rate."""
    by_rate = {}
    for steps in row["steps"]:
        for st in steps:
            by_rate.setdefault(st["offered_rps"], []).append(st)
    lines = ["| Offered (req/s) | Runs reaching this step | Median achieved (req/s) | Median p99 (ms) | Runs meeting SLO |",
             "| --- | --- | --- | --- | --- |"]
    for rate in sorted(by_rate):
        sts = by_rate[rate]
        lines.append(f"| {rate:,.0f} | {len(sts)}/{row['runs']} | "
                     f"{statistics.median(s['achieved_rps'] for s in sts):,.0f} | "
                     f"{statistics.median(s['M4_p99_ms'] for s in sts):.2f} | "
                     f"{sum(1 for s in sts if s['meets_slo'])}/{len(sts)} |")
    return lines


def summarise(results):
    groups = {}
    for r in results:
        key = (r["scenario"], r["config"]["algorithm"])
        groups.setdefault(key, []).append(r)
    rng = random.Random(SEED)
    out = {}
    for key, runs in sorted(groups.items()):
        row = {"runs": len(runs), "pass": all(r.get("pass", False) for r in runs), "config": runs[0]["config"],
               "steps": [r["steps"] for r in runs if "steps" in r],
               "raw_metrics": [r["metrics"] for r in runs],
               "raw_pass": [r.get("pass", False) for r in runs],
               "env": runs[0]["env"], "git_sha": sorted({r["git_sha"] for r in runs}), "metrics": {}}
        for mid, _label, _kind in METRICS:
            vals = [r["metrics"][mid] for r in runs if mid in r["metrics"]]
            if mid in NEGATIVE_MEANS_MISSING:
                row.setdefault("did_not_happen", {})[mid] = sum(1 for v in vals if v < 0)
                vals = [v for v in vals if v >= 0]
            if vals:
                lo, hi = bootstrap_ci(vals, rng)
                row["metrics"][mid] = (statistics.median(vals), lo, hi)
        out[key] = row
    return out


def render(summary, charts=()):
    lines = ["# Benchmark results", "",
             "Generated by `make report` from the raw files in `results/`. Do not edit by hand.", "",
             "Each cell is the median over runs with a 95% bootstrap confidence interval of the median "
             f"({BOOTSTRAP_RESAMPLES:,} resamples, seed {SEED}). With fewer than 5 runs the interval is not meaningful.", ""]
    if charts:
        lines += ["## Charts", "", "Bars and lines are medians; dots are the individual runs. Redraw with `make plots`.", ""]
        lines += [f"![{name}](img/{name})" for name in charts] + [""]
    for (scenario, algo), row in summary.items():
        if scenario.startswith(("S8", "S13")) or scenario in ("S1", "M14", "S14"):
            continue  # rendered as comparison tables below
        cfg, env = row["config"], row["env"]
        lines += [f"## {scenario}: {algo}", "",
                  f"- runs: {row['runs']}, result: **{'PASS' if row['pass'] else 'FAIL'}**, git: {', '.join(row['git_sha'])}",
                  "- config: " + describe_config(cfg),
                  f"- env: {env['cpu']} ({env['cores']} cores, {env['ram_gb']} GB), JVM {env['jvm']}, "
                  f"Redis {env['redis']}, instance {env['instance']}, region {env['region']}", "",
                  "| Metric | Median | 95% CI |", "| --- | --- | --- |"]
        for mid, label, kind in METRICS:
            if mid in row["metrics"]:
                med, lo, hi = row["metrics"][mid]
                lines.append(f"| {label} | {fmt(med, kind)} | [{fmt(lo, kind)}, {fmt(hi, kind)}] |")
        if row["steps"]:
            lines += ["", "Step profile (a run stops at the first step that breaks the SLO):", ""] + step_profile(row)
        lines.append("")

    s8 = [(algo, row) for (scenario, algo), row in summary.items() if scenario.startswith("S8")]
    if s8:
        any_row = s8[0][1]
        env = any_row["env"]
        lines += ["## S8: key movement on resharding (consistent hashing vs modulo)", "",
                  f"- runs: {any_row['runs']} per row, keys per run: {any_row['config']['keys']:,}, "
                  f"git: {', '.join(any_row['git_sha'])}",
                  "- one node joins (ideal 1/(N+1) of keys move) or one node leaves (ideal 1/N); node names and the key sample "
                  "change with every run",
                  f"- env: {env['cpu']} ({env['cores']} cores); pure computation, Redis is not involved",
                  "- 'runs passing' = runs where both join and leave movement are within 10% of ideal (consistent hashing) or "
                  "where the join moves more than twice the ideal (modulo baseline)", "",
                  "| Layout | Nodes | Vnodes | Keys moved on join (median [95% CI]) | Join error vs ideal | "
                  "Keys moved on leave (median [95% CI]) | Leave error vs ideal | Load max/mean | Runs passing |",
                  "| --- | --- | --- | --- | --- | --- | --- | --- | --- |"]
        for algo, row in sorted(s8, key=lambda x: (x[1]["config"]["nodes"], x[1]["config"]["vnodes"])):
            m, cfg = row["metrics"], row["config"]
            def cell(mid, kind="pct2"):
                med, lo, hi = m[mid]
                return f"{fmt(med, kind)} [{fmt(lo, kind)}, {fmt(hi, kind)}]"
            passing = sum(1 for r in row["raw_pass"] if r)
            lines.append(f"| {'modulo' if cfg['vnodes'] == 0 else 'consistent'} | {cfg['nodes']} | "
                         f"{cfg['vnodes'] or 'n/a'} | {cell('M10_key_movement_add')} | "
                         f"{fmt(m['M10_relative_error_add'][0], 'pct')} | {cell('M10_key_movement_remove')} | "
                         f"{fmt(m['M10_relative_error_remove'][0], 'pct')} | "
                         f"{m['balance_max_over_mean'][0]:.2f} | {passing}/{row['runs']} |")
        lines.append("")

    by_scenario = {}
    for (scenario, algo), row in summary.items():
        if "M1_over_admission" in row["metrics"]:
            by_scenario.setdefault(scenario, {})[algo] = row["metrics"]["M1_over_admission"][0]
    if "S3" in by_scenario and len(by_scenario["S3"]) == 2:
        s3 = by_scenario["S3"]
        lines += ["## S3 summary: atomic vs non-atomic", "",
                  "| Implementation | M1 over-admission (median) |", "| --- | --- |"]
        for algo, v in s3.items():
            lines.append(f"| {algo} | {fmt(v, 'pct')} |")
        lines.append("")
    s4 = {algo: row for (scenario, algo), row in summary.items() if scenario == "S4"}
    if len(s4) > 1:
        lines += ["## S4 summary: latency by implementation (open loop)", "",
                  "| Implementation | p50 (ms) | p99 (ms) | p99.9 (ms) | Redis calls / req | Runs meeting SLO |",
                  "| --- | --- | --- | --- | --- | --- |"]
        for algo, row in s4.items():
            m = row["metrics"]
            lines.append(f"| {algo} | {m['M4_p50_ms'][0]:.3f} | {m['M4_p99_ms'][0]:.3f} | {m['M4_p999_ms'][0]:.3f} | "
                         f"{m['M6_redis_calls_per_req'][0]:.2f} | {'all' if row['pass'] else 'not all'} |")
        lines.append("")
    for scenario in sorted({sc for (sc, _a) in summary if sc.startswith("S6")}):
        rows = {algo: row for (sc, algo), row in summary.items() if sc == scenario}
        if len(rows) > 1:
            cfg = next(iter(rows.values()))["config"]
            lines += [f"## {scenario} summary: hot key with and without the L1 cache "
                      f"({cfg.get('hot_fraction', 0) * 100:.0f}% of traffic on one key)", "",
                      "| Implementation | Redis calls / req | L1 hit (all) | L1 hit (hot key) | p50 (ms) | p99 (ms) |",
                      "| --- | --- | --- | --- | --- | --- |"]
            for algo, row in rows.items():
                m = row["metrics"]
                allh = fmt(m["M7_l1_hit_ratio"][0], "ratio") if "M7_l1_hit_ratio" in m else "n/a"
                hot = fmt(m["hot_key_hit_ratio"][0], "ratio") if "hot_key_hit_ratio" in m else "n/a"
                lines.append(f"| {algo} | {m['M6_redis_calls_per_req'][0]:.3f} | {allh} | {hot} | "
                             f"{m['M4_p50_ms'][0]:.3f} | {m['M4_p99_ms'][0]:.3f} |")
            lines.append("")
    for scenario in sorted({sc for (sc, _a) in summary if sc.startswith(("S9", "S10"))}):
        rows = {algo: row for (sc, algo), row in summary.items() if sc == scenario}
        cfg = next((r["config"] for r in rows.values() if "breaker_threshold" in r["config"]), next(iter(rows.values()))["config"])
        lines += [f"## {scenario} summary: {cfg.get('fault', 'fault')} under {cfg.get('rate', 0):,.0f} req/s", "",
                  f"- {cfg.get('baseline_s')} s baseline, {cfg.get('fault_s')} s fault, {cfg.get('recovery_s')} s recovery; "
                  f"rule {cfg.get('limit')}/s burst {cfg.get('burst')} per key over {cfg.get('keys')} keys; "
                  f"breaker threshold {cfg.get('breaker_threshold', 'n/a')}, open {cfg.get('breaker_open_s', 'n/a')} s",
                  "- availability = share of requests that got an answer (an allow or a deny) instead of an exception; "
                  "over-admissions and false rejects are measured against an in-process shadow limiter with the same rule "
                  "(M13); 'noise floor' is the same mismatch rate before the fault",
                  "- medians over runs; time columns exclude runs where the event never happened, shown as 'n did not'", "",
                  "| Implementation | Availability | Allowed | Over-admissions | False rejects | p50 (ms) | p99 (ms) | "
                  "Breaker opened after (ms) | Time to recover (ms) | Noise floor | Runs passing |",
                  "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"]
        for algo, row in rows.items():
            m, nh = row["metrics"], row.get("did_not_happen", {})
            def med(mid, kind="num"):
                if mid not in m:
                    return f"never ({nh.get(mid, 0)} of {row['runs']})" if nh.get(mid) else "n/a"
                txt = fmt(m[mid][0], kind)
                return txt + (f" ({nh[mid]} did not)" if nh.get(mid) else "")
            passing = sum(1 for r in row["raw_pass"] if r)
            lines.append(f"| {algo} | {med('M11_availability_fault', 'ratio3')} | {med('allowed_rate_fault', 'ratio')} | "
                         f"{med('M13_over_admissions_fault', 'int')} | {med('M13_false_rejects_fault', 'int')} | "
                         f"{med('M4_p50_ms_fault')} | {med('M4_p99_ms_fault')} | {med('breaker_open_after_ms', 'int')} | "
                         f"{med('M12_mttr_ms', 'int')} | {med('misdecision_rate_baseline', 'pct3')} | {passing}/{row['runs']} |")
        lines.append("")
    s1 = {algo: row for (sc, algo), row in summary.items() if sc == "S1"}
    if s1:
        cfg = next(iter(s1.values()))["config"]
        lines += ["## S1 summary: boundary burst (M3)", "",
                  f"- deterministic replay on a manual clock, limit {cfg['limit']} per {cfg['window_s']:g} s, {cfg['windows']} windows; "
                  "no Redis, no wall-clock timing, so there is one run per row",
                  "- M3 = most requests admitted inside any one-window interval, divided by the limit; 1.0 is the promise of the rule",
                  "- three adversarial schedules: requests either side of each window boundary, a second burst one window minus 1 ms "
                  "after the first, and constant demand of 3x the limit. The ratio is the largest of the three",
                  "- 'burst = limit' rows are informational (a bucket that can hold the whole limit can admit its capacity plus one "
                  "window of refill, about 2.0); the pass criteria apply to the fixed-window baseline (must show about 2.0) and to "
                  "the others at the bounds in the table", "",
                  "| Algorithm | Burst | M3 | Boundary | Refill | Saturated | Bound | Result |",
                  "| --- | --- | --- | --- | --- | --- | --- | --- |"]
        for algo, row in s1.items():
            m, c = row["metrics"], row["config"]
            lines.append(f"| {algo} | {c['burst']} | {m['M3_burst_ratio'][0]:.3f} | {row['raw_metrics'][0]['M3_burst_ratio_boundary']:.3f} | "
                         f"{row['raw_metrics'][0]['M3_burst_ratio_refill']:.3f} | {row['raw_metrics'][0]['M3_burst_ratio_saturated']:.3f} | "
                         f"{c['min_ratio_to_pass'] or 0:g} to {c['max_ratio_to_pass']:g} | {'PASS' if row['pass'] else 'FAIL'} |")
        lines.append("")
    m14 = {algo: row for (sc, algo), row in summary.items() if sc == "M14"}
    if m14:
        cfg = next(iter(m14.values()))["config"]
        lines += ["## M14 summary: memory per key", "",
                  f"- {cfg['keys']:,} keys per run, key names about {cfg['key_name_bytes_avg']} bytes (MEMORY USAGE includes the key name), "
                  f"budget {cfg['budget_bytes']:g} B for the Lua token bucket",
                  "- `used_memory` deltas are shown for completeness but vary between runs (allocator reuse of freed blocks), so MEMORY USAGE is the figure to use", "",
                  "| Implementation | MEMORY USAGE (B/key) | used_memory delta (B/key, median [95% CI]) | Runs passing |", "| --- | --- | --- | --- |"]
        for algo, row in m14.items():
            m = row["metrics"]
            d = m["M14_bytes_per_key_used_memory_delta"]
            lines.append(f"| {algo} | {m['M14_bytes_per_key_memory_usage'][0]:.1f} | {d[0]:.1f} [{d[1]:.1f}, {d[2]:.1f}] | "
                         f"{sum(1 for r in row['raw_pass'] if r)}/{row['runs']} |")
        lines.append("")
    for scenario in sorted({sc for (sc, _a) in summary if sc.startswith("S13")}):
        rows = {algo: row for (sc, algo), row in summary.items() if sc == scenario}
        cfg = next(iter(rows.values()))["config"]
        lines += [f"## {scenario} summary: one Redis, client-side ring over 3 Redis, and a 3-master Redis Cluster at {cfg.get('rate', 0):,.0f} req/s", "",
                  f"- open loop, {cfg.get('keys')} keys, limit that never rejects; same Lua script in all three; all processes share one 4-core machine",
                  "- node load = EVALSHA calls per node over the measured period, max over mean (1.00 is even)", "",
                  "| Topology | Achieved (req/s) | p50 (ms) | p99 (ms) | p99.9 (ms) | Error rate | Node load max/mean | Runs meeting SLO |",
                  "| --- | --- | --- | --- | --- | --- | --- | --- |"]
        for algo, row in rows.items():
            m = row["metrics"]
            ci = m["M4_p99_ms"]
            lines.append(f"| {algo} | {m['achieved_rps'][0]:,.0f} | {m['M4_p50_ms'][0]:.3f} | {ci[0]:.3f} [{ci[1]:.3f}, {ci[2]:.3f}] | "
                         f"{m['M4_p999_ms'][0]:.3f} | {fmt(m['error_rate'][0], 'pct')} | {m['node_load_max_over_mean'][0]:.2f} | "
                         f"{sum(1 for r in row['raw_pass'] if r)}/{row['runs']} |")
        lines.append("")
    s14 = {algo: row for (sc, algo), row in summary.items() if sc == "S14"}
    if s14:
        cfg = next(iter(s14.values()))["config"]
        lines += ["## S14 summary: what the Spring filter adds to an HTTP request", "",
                  f"- one-endpoint Spring Boot service, real HTTP over loopback at {cfg.get('rate', 0):,.0f} req/s open loop, "
                  f"{cfg.get('keys')} keys, limit that never rejects (every request pays the whole decision)",
                  "- p99 columns are the median of the per-run p99 with a 95% bootstrap interval; compare intervals, not single numbers", "",
                  "| Variant | p50 (ms) | p99 (ms) [95% CI] | p99.9 (ms) | Error rate | Runs passing |", "| --- | --- | --- | --- | --- | --- |"]
        for algo, row in s14.items():
            m = row["metrics"]
            ci = m["M4_p99_ms"]
            lines.append(f"| {algo} | {m['M4_p50_ms'][0]:.3f} | {ci[0]:.3f} [{ci[1]:.3f}, {ci[2]:.3f}] | {m['M4_p999_ms'][0]:.3f} | "
                         f"{fmt(m['error_rate'][0], 'pct')} | {sum(1 for r in row['raw_pass'] if r)}/{row['runs']} |")
        lines.append("")
    lines += ["## Limitations", "",
              "- \\* Closed-loop latency (S2/S3 only) suffers coordinated omission and is for information only. "
              "S4 and S5 are open loop: latency is measured from each request's intended send time.",
              "- Client, load generator and Redis share one 4-core machine, so the generator competes with Redis for CPU; "
              "latency and knee figures are not representative of a networked deployment. A run is invalid (fails) if the "
              "generator does not hold 99% of the offered rate.",
              "- S4/S5 use a limit that never rejects, so every request does the full limiter work; this measures decision "
              "latency, not rejection behaviour. Warmup is 5 s (S4) and 2 s per step (S5), shorter than the PRD's 30 s.",
              "- The S4 SLO (p99 < 5 ms) is applied to every implementation; baselines failing it is a result, not a bug.",
              "- S6: the PRD target (L1 hit > 80% and Redis calls < 0.2 per request) assumes the traffic that is not on the hot "
              "key is cacheable too. Here the remaining traffic is spread over many keys that are each requested too rarely to "
              "be cached, so the overall hit ratio cannot exceed the hot-key share and Redis calls per request cannot fall below "
              "1 minus that share. The hot key's own hit ratio is the figure that isolates the cache.",
              "- The L1 cache can under-admit (permits in a reserve are hidden from other nodes and are lost when a reserve "
              "expires); it cannot over-admit. S2 over-admission for the cached limiter is a small negative number for that reason.",
              "- Client and Redis share one machine here, so absolute numbers are not representative of a networked deployment.",
              "- The non-atomic baseline's over-admission depends strongly on concurrency (here 500 closed-loop clients "
              "with no think time); treat the size of the number as an upper-end demonstration of the race, not a typical rate.",
              "- M1 ideal uses T measured from just before the first request to after the last response, so it is slightly "
              "generous to the limiter (a fraction of a token at these rates).",
              "- S8 measures the placement function only. Resharding does not migrate bucket state: keys that move meet a "
              "fresh bucket on their new shard, so the limit is briefly relaxed for those keys (about 1/N of them). That "
              "cost is reasoned about in docs/ALGORITHMS.md and checked functionally in the sharding integration test, "
              "not measured under load.",
              "- S9/S10 use a local redis-server process that the harness SIGKILLs and restarts (S9) and an in-repo TCP "
              "proxy that delays Redis replies (S10), because Docker, Testcontainers and Toxiproxy are not available in the "
              "build environment. The proxy adds latency in the reply direction only and does not model packet loss or "
              "partial failures. A restarted Redis starts empty (no persistence), so per-key buckets are full again.",
              "- Time to recover (M12) is dominated by the circuit breaker's open duration (5 s in these runs, not the PRD's "
              "30 s default): the breaker only sends its probe when that time has elapsed, so recovery is between 0 and one "
              "open period after the fault is removed. With an 8 s fault and a 5 s period the last failed probe lands about "
              "5 s into the fault and the next at about 10 s, which is why every protected variant shows about 2 s; a "
              "different fault length would give a different number. The figure says nothing about how fast Redis itself restarts. "
              "Recovery means two consecutive 250 ms buckets with error rate <= 0.1%, p99 below max(2x baseline p99, "
              "baseline p99 + 1 ms), and a closed breaker.",
              "- For S9 the connection pool validates connections on borrow; without that, every probe after a crash "
              "spends one dead pooled connection and fails, which stretches recovery by one open period per stale "
              "connection. That is a pool setting rather than something the limiter can fix.",
              "- S10: slow calls are only counted when they complete, so the breaker opens roughly one injected latency "
              "after the fault starts. Requests dispatched meanwhile wait on the slow store, which is what the p99 and p99.9 "
              "columns show; the p50 shows what the rest of the fault window looks like. During that window the limiter "
              "still returns the store's real answer, so the allowed share under fail-open/fail-closed is a few percent "
              "away from 100%/0%.",
              "- The chaos rule (2 requests/s per key) is tight on purpose so that fail-open over-admission is visible; "
              "it makes the allowed share and misdecision counts specific to this rule, not general. The load generator "
              "uses platform threads in these scenarios, as Jedis pins virtual threads during socket I/O.",
              "- M2: one paced client at 90% of the limit on one connection, two keys in turn. It checks that the limiter never "
              "rejects a request the rule allows when nothing races; it says nothing about false rejects under 500 concurrent "
              "clients (S2 reports that as a small under-admission in M1).",
              "- S11 changes the limit (2 to 4 per second per key) with `reconfigure`; the shadow limiter keeps the old rule, so "
              "its misdecision counts in the raw files are the rule change, not errors. Changing the window is refused, because "
              "stored tokens are scaled by it.",
              "- S13: everything runs on one 4-core box, so adding Redis processes adds CPU contention instead of capacity; the "
              "comparison says how the topologies behave at a rate one Redis can already serve, not how they scale. The cluster "
              "here has no replicas and no failover test; resharding state migration is described in docs/ALGORITHMS.md, not measured.",
              "- S14: the filter's cost is tiny next to HTTP and scheduling noise on a shared machine, so the figures show that it "
              "is not measurable here, not that it is zero. The Redis variant adds one loopback round trip per request.",
              "- M15 (cost) is not measured: it needs a deployed instance (see docs/DEPLOY.md when present). S7 (scale-out) and "
              "S12 (clock skew) are not measured; reasons in docs/ALGORITHMS.md.", ""]
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results")
    ap.add_argument("--out", default="docs/BENCHMARKS.md")
    args = ap.parse_args()
    files = sorted(glob.glob(os.path.join(args.results, "*.json")))
    if not files:
        sys.exit(f"no result files in {args.results}")
    results = []
    for f in files:
        with open(f) as fh:
            results.append(json.load(fh))
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w") as fh:
        img = os.path.join(os.path.dirname(args.out) or ".", "img")
        charts = sorted(os.path.basename(f) for f in glob.glob(os.path.join(img, "*.svg")))
        fh.write(render(summarise(results), charts))
    print(f"wrote {args.out} from {len(files)} runs")


if __name__ == "__main__":
    main()

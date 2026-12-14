#!/usr/bin/env python3
"""Draw docs/img/*.svg from the raw files in results/ (needs matplotlib: pip install -r bench/analyze/requirements-plots.txt).

Every bar or line shows the median over runs; the individual runs are drawn as dots so the spread is visible
(with 5 runs, a bootstrap interval would hide more than it shows). Colours follow a fixed order per entity.
"""
import argparse
import glob
import json
import os
import statistics
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

INK, MUTED, GRID = "#191919", "#666666", "#e4e4e4"
BLUE, ORANGE, AQUA, YELLOW, MAGENTA, VIOLET = "#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#6a4ce2"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "text.color": INK, "axes.labelcolor": MUTED,
                     "xtick.color": MUTED, "ytick.color": MUTED, "axes.edgecolor": GRID, "axes.spines.top": False,
                     "axes.spines.right": False, "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
                     "axes.axisbelow": True, "svg.fonttype": "none"})


def load(results_dir):
    out = {}
    for f in sorted(glob.glob(os.path.join(results_dir, "*.json"))):
        with open(f) as fh:
            r = json.load(fh)
        out.setdefault((r["scenario"], r["config"]["algorithm"]), []).append(r)
    return out


SENTINEL = {"M12_mttr_ms", "breaker_open_after_ms"}  # -1 means the event never happened


def vals(runs, metric):
    return [r["metrics"][metric] for r in runs
            if metric in r["metrics"] and (metric not in SENTINEL or r["metrics"][metric] >= 0)]


def med(runs, metric):
    v = vals(runs, metric)
    return statistics.median(v) if v else float("nan")


def dots(ax, x, ys, color):
    ax.scatter([x] * len(ys), ys, s=14, color=INK, alpha=0.55, zorder=3, linewidths=0)


def save(fig, out, name):
    os.makedirs(out, exist_ok=True)
    fig.savefig(os.path.join(out, name), format="svg", bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print("wrote", os.path.join(out, name))


def s3(data, out):
    algos = [("non_atomic_get_set", "GET then SET\n(non-atomic)", ORANGE), ("lua_token_bucket", "Lua script\n(atomic)", BLUE)]
    if not all(("S3", a) in data for a, _, _ in algos):
        return
    fig, ax = plt.subplots(figsize=(5.2, 3.6))
    top = 0
    for i, (a, label, color) in enumerate(algos):
        runs = data[("S3", a)]
        m = med(runs, "M1_over_admission") * 100
        ax.bar(i, m, color=color, width=0.5)
        dots(ax, i, [v * 100 for v in vals(runs, "M1_over_admission")], color)
        top = max(top, m, *[v * 100 for v in vals(runs, "M1_over_admission")])
        ax.annotate(f"{m:+.2f}%", (i, max(m, 0)), xytext=(0, 6), textcoords="offset points", ha="center", color=INK, annotation_clip=False)
    ax.set_yscale("symlog", linthresh=1)
    ax.set_ylim(-1, top * 3)
    ax.set_xlim(-0.6, 1.6)
    ax.axhline(0, color=INK, lw=0.8)
    ax.set_xticks(range(2), [l for _, l, _ in algos])
    ax.set_ylabel("over-admission vs ideal (%, symlog axis)")
    ax.set_title("S3: 500 clients on one key, admitted vs ideal", loc="left", color=INK)
    save(fig, out, "s3_over_admission.svg")


def s4(data, out):
    algos = [("lua_token_bucket", "Lua", BLUE), ("naive_incr_fixed_window", "naive INCR", ORANGE), ("non_atomic_get_set", "GET/SET", AQUA)]
    algos = [x for x in algos if ("S4", x[0]) in data]
    if not algos:
        return
    fig, ax = plt.subplots(figsize=(6.4, 3.6))
    metrics = [("M4_p50_ms", "p50"), ("M4_p99_ms", "p99"), ("M4_p999_ms", "p99.9")]
    w = 0.26
    for j, (a, label, color) in enumerate(algos):
        runs = data[("S4", a)]
        xs = [i + (j - (len(algos) - 1) / 2) * w for i in range(len(metrics))]
        ax.bar(xs, [med(runs, m) for m, _ in metrics], width=w - 0.03, color=color, label=label)
        for x, (m, _) in zip(xs, metrics):
            dots(ax, x, vals(runs, m), color)
    ax.axhline(5, color=MUTED, lw=1, ls=(0, (4, 3)))
    ax.text(len(metrics) - 0.55, 5.15, "5 ms p99 target", color=MUTED, ha="right", fontsize=9)
    ax.set_xticks(range(len(metrics)), [l for _, l in metrics])
    ax.set_ylabel("latency (ms), from intended send time")
    ax.set_title("S4: steady 5,000 req/s, open loop", loc="left", color=INK)
    ax.legend(frameon=False, loc="upper left")
    save(fig, out, "s4_latency.svg")


def s5(data, out):
    runs = data.get(("S5", "lua_token_bucket"))
    if not runs:
        return
    by = {}
    for r in runs:
        for st in r.get("steps", []):
            by.setdefault(st["offered_rps"], []).append(st["M4_p99_ms"])
    rates = sorted(by)
    fig, ax = plt.subplots(figsize=(6.4, 3.6))
    ax.plot(rates, [statistics.median(by[x]) for x in rates], color=BLUE, lw=2, marker="o", ms=5)
    for x in rates:
        ax.scatter([x] * len(by[x]), by[x], s=12, color=INK, alpha=0.5, zorder=3, linewidths=0)
    ax.axhline(5, color=MUTED, lw=1, ls=(0, (4, 3)))
    ax.text(rates[0], 5.2, "5 ms p99 target", color=MUTED, fontsize=9)
    ax.set_yscale("log")
    ax.set_xlabel("offered load (req/s)")
    ax.set_ylabel("p99 latency (ms, log scale)")
    ax.set_title("S5: load steps until the p99 target breaks (the knee)", loc="left", color=INK)
    ax.text(rates[-1], statistics.median(by[rates[-1]]), f"  knee ≈ {med(runs, 'M5_throughput_rps'):,.0f} req/s", color=INK, va="bottom", ha="right")
    save(fig, out, "s5_knee.svg")


def s6(data, out):
    pairs = [("S6", "80% of traffic on the hot key"), ("S6b", "95% of traffic on the hot key")]
    pairs = [p for p in pairs if (p[0], "l1_lua_token_bucket") in data and (p[0], "lua_token_bucket") in data]
    if not pairs:
        return
    fig, ax = plt.subplots(figsize=(6.0, 3.6))
    for i, (sc, label) in enumerate(pairs):
        for j, (a, name, color) in enumerate([("lua_token_bucket", "no cache", ORANGE), ("l1_lua_token_bucket", "L1 cache", BLUE)]):
            runs = data[(sc, a)]
            x = i + (j - 0.5) * 0.34
            ax.bar(x, med(runs, "M6_redis_calls_per_req"), width=0.3, color=color, label=name if i == 0 else None)
            dots(ax, x, vals(runs, "M6_redis_calls_per_req"), color)
            ax.text(x, med(runs, "M6_redis_calls_per_req") + 0.03, f"{med(runs, 'M6_redis_calls_per_req'):.3f}", ha="center", fontsize=9)
    ax.set_xticks(range(len(pairs)), [l for _, l in pairs])
    ax.set_ylim(0, 1.3)
    ax.set_ylabel("Redis calls per request")
    ax.set_title("S6: the L1 cache cuts Redis calls on a hot key", loc="left", color=INK)
    ax.legend(frameon=False, ncol=2, loc="upper center")
    save(fig, out, "s6_redis_calls.svg")


def s8(data, out):
    fig, axes = plt.subplots(1, 3, figsize=(9.6, 3.4), sharey=False)
    for ax, n in zip(axes, [4, 8, 16]):
        vn = sorted({int(a.rsplit("_v", 1)[1]) for (sc, a) in data if sc == "S8" and a.startswith(f"consistent_hash_n{n}_v")})
        if not vn:
            continue
        ys = [med(data[("S8", f"consistent_hash_n{n}_v{v}")], "M10_key_movement_add") * 100 for v in vn]
        ax.plot(range(len(vn)), ys, color=BLUE, lw=2, marker="o", ms=5, label="consistent hash")
        ax.axhline(100 / (n + 1), color=MUTED, lw=1, ls=(0, (4, 3)))
        ax.text(len(vn) - 1, 100 / (n + 1) + 4, "ideal 1/(N+1)", color=MUTED, fontsize=9, ha="right")
        mod = data.get(("S8", f"modulo_hash_n{n}"))
        if mod:
            ax.axhline(med(mod, "M10_key_movement_add") * 100, color=ORANGE, lw=2)
            ax.text(len(vn) - 1, med(mod, "M10_key_movement_add") * 100 - 6, "modulo", color=INK, ha="right")
        ax.set_xticks(range(len(vn)), [str(v) for v in vn])
        ax.set_xlabel("virtual nodes per node")
        ax.set_ylim(0, 100)
        ax.set_title(f"{n} nodes", loc="left", color=INK)
    axes[0].set_ylabel("keys moved when a node joins (%)")
    fig.suptitle("S8: key movement on resharding", x=0.01, y=1.04, ha="left", color=INK)
    save(fig, out, "s8_key_movement.svg")


def chaos(data, out):
    algos = [("raw_lua", "no breaker", ORANGE), ("resilient_fail_open", "fail open", BLUE),
             ("resilient_fail_closed", "fail closed", AQUA), ("resilient_local_fallback", "local fallback", YELLOW)]
    for sc, title, name in [("S9", "S9: Redis killed and restarted", "s9_chaos.svg"), ("S10", "S10: +200 ms on every Redis reply", "s10_chaos.svg")]:
        if not all((sc, a) in data for a, _, _ in algos):
            continue
        fig, axes = plt.subplots(1, 3, figsize=(10, 3.4))
        panels = [("M11_availability_fault", "requests answered (%)", 100, (0, 105)),
                  ("allowed_rate_fault", "requests allowed (%)", 100, (0, 105)),
                  ("M12_mttr_ms", "time to recover (ms)", 1, None)]
        for ax, (m, label, scale, lim) in zip(axes, panels):
            for i, (a, nm, color) in enumerate(algos):
                runs = data[(sc, a)]
                v = med(runs, m)
                if v == v:
                    ax.bar(i, v * scale, color=color, width=0.6)
                    dots(ax, i, [x * scale for x in vals(runs, m)], color)
                    ax.text(i, v * scale + (lim[1] if lim else max(1, v)) * 0.02, f"{v * scale:,.1f}" if scale == 100 else f"{v:,.0f}", ha="center", fontsize=9)
            ax.set_xticks(range(len(algos)), [nm.replace(" ", "\n") for _, nm, _ in algos], fontsize=8)
            ax.set_title(label, loc="left", color=INK, fontsize=10, pad=10)
            if lim:
                ax.set_ylim(*lim)
        fig.suptitle(title + " (5,000 req/s, 8 s fault)", x=0.01, y=1.04, ha="left", color=INK)
        save(fig, out, name)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results")
    ap.add_argument("--out", default="docs/img")
    a = ap.parse_args()
    data = load(a.results)
    if not data:
        sys.exit(f"no results in {a.results}")
    for fn in (s3, s4, s5, s6, s8, chaos):
        fn(data, a.out)


if __name__ == "__main__":
    main()

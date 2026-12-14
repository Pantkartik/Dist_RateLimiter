import os
import random
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))
import aggregate  # noqa: E402


def run(scenario, algo, eps, n=1, ok=True):
    return {"scenario": scenario, "git_sha": "abc", "pass": ok,
            "env": {"cpu": "x", "cores": 1, "ram_gb": 1, "jvm": "21", "redis": "7", "instance": "local", "region": "n/a"},
            "config": {"algorithm": algo, "limit": 1, "burst": 1, "window_s": 1.0, "clients": 1, "duration_s": 1,
                       "warmup_s": 0, "loop": "closed"},
            "metrics": {"M1_over_admission": eps}, "run": n}


class AggregateTest(unittest.TestCase):
    def test_ci_contains_median_and_is_deterministic(self):
        vals = [0.001, 0.002, 0.0015, 0.003, 0.0025]
        lo, hi = aggregate.bootstrap_ci(vals, random.Random(1))
        self.assertLessEqual(lo, 0.002)
        self.assertGreaterEqual(hi, 0.002)
        self.assertEqual((lo, hi), aggregate.bootstrap_ci(vals, random.Random(1)))

    def test_single_run_ci_is_degenerate(self):
        self.assertEqual(aggregate.bootstrap_ci([0.5], random.Random(1)), (0.5, 0.5))

    def test_summary_groups_by_scenario_and_algorithm(self):
        runs = [run("S3", "a", 10.0, i) for i in range(5)] + [run("S3", "b", 0.001, i) for i in range(5)]
        s = aggregate.summarise(runs)
        self.assertEqual(set(s), {("S3", "a"), ("S3", "b")})
        self.assertEqual(s[("S3", "a")]["metrics"]["M1_over_admission"][0], 10.0)
        self.assertIn("S3 summary", aggregate.render(s))

    def test_failed_run_marks_group_failed(self):
        s = aggregate.summarise([run("S2", "a", 0.0, 1), run("S2", "a", 0.5, 2, ok=False)])
        self.assertFalse(s[("S2", "a")]["pass"])


    def test_step_profile_and_config_rendering(self):
        step = lambda rate, p99, ok: {"offered_rps": rate, "achieved_rps": rate, "M4_p99_ms": p99, "meets_slo": ok}
        r = run("S5", "a", 0.0)
        r["metrics"] = {"M5_throughput_rps": 100.0}
        r["steps"] = [step(100, 1.0, True), step(200, 9.0, False)]
        r["config"]["rates"] = [100, 200]
        s = aggregate.summarise([r])
        text = aggregate.render(s)
        self.assertIn("Step profile", text)
        self.assertIn("| 200 | 1/1 |", text)
        self.assertIn("rates=[100, 200]", text)


    def test_s6_summary_lists_hot_key_hit_ratio(self):
        def s6(algo, extra):
            r = run("S6", algo, 0.0)
            r["config"]["hot_fraction"] = 0.8
            r["metrics"] = {"M4_p50_ms": 0.1, "M4_p99_ms": 1.0, "M6_redis_calls_per_req": 0.2, **extra}
            return r
        text = aggregate.render(aggregate.summarise([
            s6("lua", {}), s6("l1", {"M7_l1_hit_ratio": 0.79, "hot_key_hit_ratio": 0.99})]))
        self.assertIn("S6 summary", text)
        self.assertIn("99.0%", text)
        self.assertIn("n/a", text)


    def test_s8_renders_a_single_comparison_table(self):
        def s8(algo, vnodes, add, ok=True):
            r = run("S8", algo, 0.0, ok=ok)
            r["config"].update({"nodes": 8, "vnodes": vnodes, "keys": 1000})
            r["metrics"] = {"M10_key_movement_add": add, "M10_relative_error_add": 0.01,
                            "M10_key_movement_remove": add, "M10_relative_error_remove": 0.02,
                            "balance_max_over_mean": 1.05}
            return r
        runs = [s8("consistent_hash_n8_v1024", 1024, 0.111, i != 2) for i in range(3)] + [s8("modulo_hash_n8", 0, 0.88)]
        text = aggregate.render(aggregate.summarise(runs))
        self.assertIn("S8: key movement on resharding", text)
        self.assertIn("| consistent | 8 | 1024 |", text)
        self.assertIn("| 2/3 |", text)
        self.assertIn("| modulo | 8 | n/a |", text)
        self.assertNotIn("## S8: consistent_hash", text)


class ChaosReportTest(unittest.TestCase):
    @staticmethod
    def chaos(algo, mttr, n):
        r = run("S9", algo, 0.0, n)
        r["config"].update({"fault": "sigkill_redis_then_restart", "rate": 5000.0, "baseline_s": 8.0, "fault_s": 8.0,
                            "recovery_s": 12.0, "keys": 1000})
        r["metrics"] = {"M11_availability_fault": 1.0, "allowed_rate_fault": 0.5, "M13_over_admissions_fault": 10,
                        "M13_false_rejects_fault": 5, "M4_p50_ms_fault": 0.1, "M4_p99_ms_fault": 1.0,
                        "misdecision_rate_baseline": 0.001, "breaker_open_after_ms": 20, "M12_mttr_ms": mttr}
        return r

    def test_missing_recovery_is_excluded_from_the_median_and_counted(self):
        runs = [self.chaos("a", 1000, 1), self.chaos("a", 3000, 2), self.chaos("a", -1, 3)]
        row = aggregate.summarise(runs)[("S9", "a")]
        self.assertEqual(row["metrics"]["M12_mttr_ms"][0], 2000)
        self.assertEqual(row["did_not_happen"]["M12_mttr_ms"], 1)
        self.assertIn("2,000 (1 did not)", aggregate.render(aggregate.summarise(runs)))

    def test_never_recovering_is_reported_as_never(self):
        text = aggregate.render(aggregate.summarise([self.chaos("raw", -1, 1)]))
        self.assertIn("never (1 of 1)", text)
        self.assertIn("S9 summary", text)


class NewScenarioReportTest(unittest.TestCase):
    def test_s1_and_m14_tables_render(self):
        s1 = run("S1", "fixed_window", 0.0)
        s1["config"].update({"burst": 100, "limit": 100, "windows": 20, "window_s": 1.0, "min_ratio_to_pass": 1.8, "max_ratio_to_pass": 2.05})
        s1["metrics"] = {"M3_burst_ratio": 2.0, "M3_burst_ratio_boundary": 2.0, "M3_burst_ratio_refill": 2.0, "M3_burst_ratio_saturated": 1.01}
        m14 = run("M14", "lua_token_bucket", 0.0)
        m14["config"].update({"keys": 1000, "key_name_bytes_avg": 8, "budget_bytes": 100})
        m14["metrics"] = {"M14_bytes_per_key_memory_usage": 88.0, "M14_bytes_per_key_used_memory_delta": 80.0}
        text = aggregate.render(aggregate.summarise([s1, m14]))
        self.assertIn("## S1 summary", text)
        self.assertIn("| fixed_window | 100 | 2.000 | 2.000 | 2.000 | 1.010 |", text)
        self.assertIn("## M14 summary", text)
        self.assertIn("| lua_token_bucket | 88.0 |", text)


if __name__ == "__main__":
    unittest.main()

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))
import gate  # noqa: E402


def run(scenario, algo, metrics, n=1, ok=True):
    return {"scenario": scenario, "config": {"algorithm": algo}, "metrics": metrics, "pass": ok, "run": n}


def baseline_of(*runs):
    groups = {}
    for r in runs:
        groups.setdefault(f"{r['scenario']}/{r['config']['algorithm']}", []).append(r)
    return gate.make_baseline(groups)


class GateTest(unittest.TestCase):
    def check(self, base_runs, fresh_runs):
        groups = {}
        for r in fresh_runs:
            groups.setdefault(f"{r['scenario']}/{r['config']['algorithm']}", []).append(r)
        return gate.check(groups, baseline_of(*base_runs))

    def test_same_results_pass(self):
        r = run("S4", "lua", {"M4_p99_ms": 0.6, "M6_redis_calls_per_req": 1.0})
        self.assertEqual(self.check([r], [r])[0], [])

    def test_latency_regression_beyond_slack_fails_but_noise_passes(self):
        base = run("S4", "lua", {"M4_p99_ms": 0.6})
        self.assertEqual(self.check([base], [run("S4", "lua", {"M4_p99_ms": 2.5})])[0], [])  # noisy runner
        fails, _ = self.check([base], [run("S4", "lua", {"M4_p99_ms": 12.0})])
        self.assertEqual(len(fails), 1)
        self.assertIn("M4_p99_ms", fails[0])

    def test_atomic_limiter_over_admission_is_a_hard_bound(self):
        base = run("S3", "lua_token_bucket", {"M1_over_admission": -0.0005})
        fails, _ = self.check([base], [run("S3", "lua_token_bucket", {"M1_over_admission": 0.2})])
        self.assertTrue(any("M1_over_admission" in f for f in fails))
        self.assertEqual(self.check([base], [run("S3", "lua_token_bucket", {"M1_over_admission": -0.3})])[0], [])

    def test_baseline_that_is_meant_to_race_is_not_bounded(self):
        base = run("S3", "non_atomic_get_set", {"M1_over_admission": 36.0})
        self.assertEqual(self.check([base], [base])[0], [])

    def test_failed_scenario_criterion_fails_the_gate(self):
        r = run("S3", "lua_token_bucket", {"M1_over_admission": 0.0}, ok=False)
        fails, _ = self.check([run("S3", "lua_token_bucket", {"M1_over_admission": 0.0})], [r])
        self.assertTrue(any("did not meet" in f for f in fails))

    def test_exploratory_s8_variants_do_not_gate(self):
        r = run("S8", "consistent_hash_n4_v16", {"M10_key_movement_add": 0.15}, ok=False)
        self.assertEqual(self.check([r], [r])[0], [])

    def test_key_movement_and_hit_ratio_directions(self):
        base = [run("S8", "consistent_hash_n4_v1024", {"M10_key_movement_add": 0.20}),
                run("S6", "l1", {"hot_key_hit_ratio": 0.99})]
        fresh = [run("S8", "consistent_hash_n4_v1024", {"M10_key_movement_add": 0.30}),
                 run("S6", "l1", {"hot_key_hit_ratio": 0.90})]
        fails, _ = self.check(base, fresh)
        self.assertEqual(len(fails), 2)

    def test_burst_ratio_and_memory_per_key_regressions_are_caught(self):
        base = [run("S1", "token_bucket_burst_tenth", {"M3_burst_ratio": 1.09}),
                run("M14", "lua_token_bucket", {"M14_bytes_per_key_memory_usage": 88.0})]
        self.assertEqual(self.check(base, base)[0], [])
        fails, _ = self.check(base, [run("S1", "token_bucket_burst_tenth", {"M3_burst_ratio": 1.5}),
                                     run("M14", "lua_token_bucket", {"M14_bytes_per_key_memory_usage": 120.0})])
        self.assertEqual(len(fails), 2)

    def test_unknown_group_is_a_note_not_a_failure(self):
        fails, notes = self.check([run("S4", "a", {"M4_p99_ms": 1.0})], [run("S4", "b", {"M4_p99_ms": 1.0})])
        self.assertEqual(fails, [])
        self.assertEqual(len(notes), 1)

    def test_mttr_never_recovering_in_baseline_is_skipped_and_new_failure_to_recover_is_caught(self):
        base = run("S9", "resilient_fail_open", {"M12_mttr_ms": 2000})
        self.assertEqual(self.check([base], [run("S9", "resilient_fail_open", {"M12_mttr_ms": 2100})])[0], [])
        fails, _ = self.check([base], [run("S9", "resilient_fail_open", {"M12_mttr_ms": 9000})])
        self.assertEqual(len(fails), 1)


if __name__ == "__main__":
    unittest.main()

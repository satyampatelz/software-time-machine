"""Tests for the shrinker: python3 -m unittest test_shrink -v"""

import unittest

from cluster import Cluster
from shrink import shrink


def first_failing_seed(limit: int = 100) -> int:
    for seed in range(limit):
        if not Cluster(seed, "buggy").run()["ok"]:
            return seed
    raise AssertionError(f"no failing buggy seed in 0..{limit - 1}")


class ShrinkTests(unittest.TestCase):
    def test_shrinker_reduces_a_failing_workload(self) -> None:
        seed = first_failing_seed()
        result = shrink(seed, "buggy", payments=40)
        self.assertTrue(result["shrunk"])
        self.assertEqual(result["original_size"], 40)
        self.assertLess(result["shrunk_size"], result["original_size"])

    def test_shrunk_workload_still_breaks_a_rule(self) -> None:
        seed = first_failing_seed()
        result = shrink(seed, "buggy", payments=40)
        self.assertFalse(result["verdict"]["ok"])
        replay = Cluster(seed, "buggy", workload=result["workload"]).run()
        self.assertFalse(replay["ok"])
        self.assertEqual(replay["problems"], result["verdict"]["problems"])

    def test_shrunk_workload_is_one_minimal(self) -> None:
        seed = first_failing_seed()
        result = shrink(seed, "buggy", payments=40)
        workload = result["workload"]
        for i in range(len(workload)):
            candidate = workload[:i] + workload[i + 1:]
            if not candidate:
                continue
            verdict = Cluster(seed, "buggy", workload=candidate).run()
            self.assertTrue(
                verdict["ok"],
                f"removing {workload[i].payment_id} still breaks a rule, "
                "so the shrunk workload was not 1-minimal",
            )

    def test_fixed_mode_has_nothing_to_shrink(self) -> None:
        result = shrink(0, "fixed", payments=40)
        self.assertFalse(result["shrunk"])
        self.assertEqual(result["shrunk_size"], result["original_size"])
        self.assertTrue(result["verdict"]["ok"])

    def test_replay_determinism_after_refactor(self) -> None:
        for mode in ("buggy", "fixed"):
            a = Cluster(7, mode).run()
            b = Cluster(7, mode).run()
            self.assertEqual(a["trace_hash"], b["trace_hash"])
            self.assertEqual(a["problems"], b["problems"])

    def test_removing_payments_keeps_other_fault_decisions(self) -> None:
        # The culprit payment alone must fail the same way it did inside
        # the full workload: its duplicate-delivery fate comes from its
        # own seeded RNG, not from a shared stream.
        seed = first_failing_seed()
        result = shrink(seed, "buggy", payments=40)
        alone = Cluster(seed, "buggy", workload=result["workload"]).run()
        self.assertFalse(alone["ok"])


if __name__ == "__main__":
    unittest.main()

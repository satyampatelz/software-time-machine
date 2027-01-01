"""Tests for coverage-guided hunt: python3 -m unittest test_hunt -v"""

import unittest

from cluster import FEATURES
from hunt import blind_search, evaluate, hunt


class HuntTests(unittest.TestCase):
    def test_hunt_is_deterministic(self) -> None:
        a = hunt("buggy", budget=60, hunt_seed=5)
        b = hunt("buggy", budget=60, hunt_seed=5)
        self.assertEqual(a["failures"], b["failures"])
        self.assertEqual(a["features"], b["features"])
        self.assertEqual(a["corpus_size"], b["corpus_size"])
        self.assertEqual(a["coverage_history"], b["coverage_history"])

    def test_hunt_finds_failures_in_buggy_mode(self) -> None:
        result = hunt("buggy", budget=60, hunt_seed=0)
        self.assertEqual(result["seeds_tried"], 60)
        self.assertGreater(len(result["failures"]), 0)
        for failure in result["failures"]:
            self.assertIn("seed", failure)
            self.assertIn("problem", failure)

    def test_hunt_finds_no_failure_in_fixed_mode(self) -> None:
        result = hunt("fixed", budget=60, hunt_seed=0)
        self.assertEqual(result["failures"], [])

    def test_coverage_is_monotonic_and_known(self) -> None:
        result = hunt("buggy", budget=60, hunt_seed=1)
        history = result["coverage_history"]
        self.assertEqual(len(history), 60)
        self.assertEqual(history, sorted(history))  # never shrinks
        self.assertEqual(history[-1], len(result["features"]))
        self.assertTrue(set(result["features"]) <= FEATURES)

    def test_corpus_genomes_have_their_claimed_features(self) -> None:
        result = hunt("buggy", budget=60, hunt_seed=2)
        self.assertGreater(result["corpus_size"], 0)
        for entry, genome in zip(result["corpus"],
                                 result["_corpus_genomes"]):
            verdict = evaluate(genome, "buggy")
            self.assertEqual(set(verdict["features"]),
                             set(entry["features"]))
            self.assertEqual(not verdict["ok"], entry["failed"])

    def test_hunt_beats_blind_on_coverage(self) -> None:
        # Same run budget. Hunt searches a wider input space (mutated
        # workloads), so coverage is the honest claim being tested.
        # Failure *count* no longer discriminates since B4: history
        # violations (stale single-replica reads) make even blind
        # search fail ~90% of seeds, near the ceiling.
        blind = blind_search("buggy", budget=100)
        guided = hunt("buggy", budget=100, hunt_seed=0)
        self.assertGreater(len(guided["features"]),
                           len(blind["features"]))
        self.assertGreater(len(guided["failures"]), 50)


    def test_invalid_budget_and_payments_raise_value_error(self) -> None:
        for bad in (-1, 2.5, True):
            with self.assertRaises(ValueError):
                blind_search("buggy", budget=bad)
            with self.assertRaises(ValueError):
                hunt("buggy", budget=bad)
            with self.assertRaises(ValueError):
                blind_search("buggy", budget=1, payments=bad)
            with self.assertRaises(ValueError):
                hunt("buggy", budget=1, payments=bad)

    def test_zero_budget_tries_no_seeds(self) -> None:
        blind = blind_search("buggy", budget=0)
        guided = hunt("buggy", budget=0)
        self.assertEqual(blind["seeds_tried"], 0)
        self.assertEqual(blind["failures"], [])
        self.assertEqual(guided["seeds_tried"], 0)
        self.assertEqual(guided["failures"], [])


if __name__ == "__main__":
    unittest.main()

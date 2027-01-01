"""Tests for the failure-kind breakdown (results.py)."""

import unittest

from results import aggregate, breakdown, classify_problem, format_breakdown


class ClassifyTests(unittest.TestCase):
    def test_ledger_classes(self) -> None:
        cases = {
            "node 0: ram balance -400 (negative)": "negative-balance",
            "node 1: pay-3 applied 2 times": "double-apply",
            "node 2: money not conserved": "money-conservation",
            "replicas did not converge to the same balances": "convergence",
            "expired payment pay-7 committed after its deadline":
                "expired-committed",
            "node 0: WAL entry pay-1 checksum mismatch "
            "(disk corruption undetected)": "wal-checksum-corruption",
        }
        for problem, expected in cases.items():
            self.assertEqual(classify_problem(problem), expected, problem)

    def test_history_classes(self) -> None:
        for prefix in ("read-your-writes", "monotonic-reads",
                       "phantom-commit", "ack-honesty",
                       "read-consistency"):
            problem = f"history: {prefix}: something happened"
            self.assertEqual(classify_problem(problem),
                             f"history:{prefix}")

    def test_unknown_is_other(self) -> None:
        self.assertEqual(classify_problem("something entirely new"),
                         "other")
        self.assertEqual(classify_problem("history: mystery: x"), "other")


class AggregateTests(unittest.TestCase):
    def test_counts_overlap_and_first_seed(self) -> None:
        summaries = [
            {"seed": 5, "ok": False,
             "classes": ["convergence", "convergence",
                         "history:read-your-writes"],
             "history_bad": True, "events": 10},
            {"seed": 2, "ok": False, "classes": ["convergence"],
             "history_bad": False, "events": 7},
            {"seed": 9, "ok": True, "classes": [],
             "history_bad": False, "events": 3},
        ]
        result = aggregate(summaries)
        self.assertEqual(result["total"], 3)
        self.assertEqual(result["failures"], 2)
        self.assertEqual(result["first_failing_seed"], 2)
        self.assertEqual(result["history_failures"], 1)
        self.assertEqual(result["events"], 20)
        conv = result["per_class"]["convergence"]
        # 2 seeds affected (overlap allowed), 3 instances, first = min.
        self.assertEqual((conv["seeds"], conv["instances"],
                          conv["first_seed"]), (2, 3, 2))
        ryw = result["per_class"]["history:read-your-writes"]
        self.assertEqual((ryw["seeds"], ryw["first_seed"]), (1, 5))

    def test_unknown_class_counts_as_other_not_crash(self) -> None:
        result = aggregate([
            {"seed": 1, "ok": False, "classes": ["brand-new-rule"],
             "history_bad": False, "events": 5},
        ])
        other = result["per_class"]["other"]
        self.assertEqual((other["seeds"], other["instances"],
                          other["first_seed"]), (1, 1, 1))

    def test_empty(self) -> None:
        result = aggregate([])
        self.assertEqual(result["total"], 0)
        self.assertIsNone(result["first_failing_seed"])


class BreakdownRunTests(unittest.TestCase):
    def test_worker_count_does_not_change_result(self) -> None:
        one = breakdown(20, mode="buggy", workers=1)
        two = breakdown(20, mode="buggy", workers=2)
        self.assertEqual(one["failures"], two["failures"])
        self.assertEqual(one["per_class"], two["per_class"])
        self.assertEqual(one["events"], two["events"])

    def test_fixed_small_run_is_clean_and_formats(self) -> None:
        result = breakdown(10, mode="fixed", workers=1)
        self.assertEqual(result["failures"], 0)
        text = format_breakdown(result)
        self.assertIn("failing seeds: 0/10", text)

    def test_format_survives_inconsistent_zero_failure_rows(self) -> None:
        # Hand-built / merged results can carry class rows with a zero
        # failure total; formatting must not divide by zero.
        result = aggregate([
            {"seed": 1, "ok": True, "classes": ["convergence"],
             "history_bad": False, "events": 5},
        ])
        result.update({"mode": "buggy", "payments": 40, "workers": 1})
        text = format_breakdown(result)
        self.assertIn("convergence", text)
        self.assertIn("failing seeds: 0/1", text)

    def test_validation(self) -> None:
        with self.assertRaises(ValueError):
            breakdown(-1)
        with self.assertRaises(ValueError):
            breakdown(10, workers=0)


if __name__ == "__main__":
    unittest.main()

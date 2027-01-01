"""Tests for parallel seed search: python3 -m unittest test_parallel -v"""

import unittest

from cluster import Cluster
from parallel import (bench, compare_modes, default_worker_counts,
                      evaluate_seeds)


def aggregate_without_workers(result: dict) -> dict:
    return {k: v for k, v in result.items() if k != "workers"}


class ParallelTests(unittest.TestCase):
    def test_parallel_matches_sequential_exactly(self) -> None:
        sequential = evaluate_seeds(range(40), "buggy", workers=1)
        parallel = evaluate_seeds(range(40), "buggy", workers=2)
        self.assertEqual(parallel["workers"], 2)
        self.assertEqual(aggregate_without_workers(parallel),
                         aggregate_without_workers(sequential))
        self.assertGreater(sequential["failures"], 0)

    def test_first_failing_seed_is_the_minimum(self) -> None:
        result = evaluate_seeds(range(40), "buggy", workers=2)
        self.assertEqual(result["first_failing_seed"],
                         min(result["failure_seeds"]))
        self.assertEqual(result["failure_seeds"],
                         sorted(result["failure_seeds"]))

    def test_workers_one_and_small_ranges_stay_sequential(self) -> None:
        self.assertEqual(
            evaluate_seeds(range(40), "fixed", workers=1)["workers"], 1)
        # Below the threshold the pool is not spawned at all.
        small = evaluate_seeds(range(4), "fixed", workers=4)
        self.assertEqual(small["workers"], 1)
        self.assertEqual(small["total"], 4)
        self.assertEqual(small["failures"], 0)

    def test_checksum_cache_keeps_verdicts_identical(self) -> None:
        # The memoized checksum must not change any verdict, features,
        # or trace hash -- including seeds where disk corruption flips
        # a WAL amount (the cache key covers every checksummed field).
        for mode in ("buggy", "fixed"):
            for seed in range(30):
                first = Cluster(seed, mode).run()
                second = Cluster(seed, mode).run()
                self.assertEqual(first, second)

    def test_bench_smoke_rows_do_the_same_work(self) -> None:
        rows = bench(seeds=8, payments=20, worker_counts=[1, 2])
        self.assertEqual([r["workers"] for r in rows], [1, 2])
        for row in rows:
            self.assertEqual(row["runs"], 16)
            self.assertGreater(row["seeds_per_sec"], 0)
            self.assertGreater(row["events_per_sec"], 0)
        # Same seeds, same failures -- only the speed may differ.
        self.assertEqual(rows[0]["failures"], rows[1]["failures"])
        self.assertEqual(rows[0]["speedup"], 1.0)

    def test_default_worker_counts_end_at_cpu_count(self) -> None:
        import os
        counts = default_worker_counts()
        self.assertEqual(counts[0], 1)
        self.assertEqual(counts[-1], os.cpu_count() or 1)
        self.assertEqual(counts, sorted(set(counts)))


    def test_invalid_workers_and_payments_raise_value_error(self) -> None:
        for bad_workers in (0, -1, 1.5, True):
            with self.assertRaises(ValueError):
                evaluate_seeds(range(2), "fixed", workers=bad_workers)
        for bad_payments in (-1, 2.5, True):
            with self.assertRaises(ValueError):
                evaluate_seeds(range(2), "fixed", payments=bad_payments,
                               workers=1)

    def test_invalid_seed_and_worker_counts_raise_value_error(self) -> None:
        for bad in (-1, 2.5, True):
            with self.assertRaises(ValueError):
                compare_modes(bad)
            with self.assertRaises(ValueError):
                bench(seeds=bad)
        with self.assertRaises(ValueError):
            bench(seeds=1, worker_counts=[1, True])


if __name__ == "__main__":
    unittest.main()

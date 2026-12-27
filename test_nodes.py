"""Tests for N-node clusters: python3 -m unittest test_nodes -v

The load-bearing test is the default-3 regression: generalizing to N
nodes must not change a single existing seed's run. Trace hashes below
were captured from the 3-node code before the generalization.
"""

import unittest

from cluster import (Cluster, Payment, fault_schedule, generate_reads,
                     generate_workload, quorum_size)
from parallel import compare_modes, evaluate_seeds

# Captured pre-generalization (B10 code, default nodes=3).
KNOWN_HASHES = {
    ("buggy", 0): "db6cfd18b78a85e0",
    ("buggy", 42): "688b5849a7d9a620",
    ("fixed", 0): "3f0535f66d4bcf3d",
    ("fixed", 42): "a30c7776fa82ce27",
}


class QuorumMathTests(unittest.TestCase):
    def test_majority_quorum(self) -> None:
        self.assertEqual([quorum_size(n) for n in range(1, 9)],
                         [1, 2, 2, 3, 3, 4, 4, 5])

    def test_even_size_wastes_a_node(self) -> None:
        # 4 nodes need the same quorum as 5: the 4th node buys no
        # extra fault tolerance. Allowed, but documented as wasteful.
        self.assertEqual(quorum_size(4), quorum_size(5))

    def test_invalid_nodes_rejected(self) -> None:
        for bad in (0, -1, -7, 2.5, "3", True, None):
            with self.assertRaises(ValueError, msg=f"nodes={bad!r}"):
                quorum_size(bad)
            with self.assertRaises(ValueError, msg=f"nodes={bad!r}"):
                Cluster(0, "fixed", nodes=bad)
        with self.assertRaises(ValueError):
            generate_workload(0, 10, nodes=0)
        with self.assertRaises(ValueError):
            generate_reads(0, 10, nodes=0)
        with self.assertRaises(ValueError):
            fault_schedule(0, nodes=0)


class DefaultThreeRegressionTests(unittest.TestCase):
    def test_known_trace_hashes_unchanged(self) -> None:
        for (mode, seed), expected in KNOWN_HASHES.items():
            verdict = Cluster(seed, mode).run()
            self.assertEqual(verdict["trace_hash"], expected,
                             f"{mode} seed {seed}")
            self.assertEqual(verdict["nodes"], 3)
            self.assertEqual(verdict["quorum"], 2)
            # Explicit nodes=3 is the same run as the default.
            explicit = Cluster(seed, mode, nodes=3).run()
            self.assertEqual(explicit["trace_hash"], expected)

    def test_known_compare_numbers_unchanged(self) -> None:
        # The B10 headline numbers, exactly.
        results = compare_modes(500, workers=4)
        # B16 serializability checker: was 430/387 before it.
        self.assertEqual(results["buggy"]["failures"], 455)
        self.assertEqual(results["buggy"]["history_failures"], 430)
        self.assertEqual(results["fixed"]["failures"], 0)
        self.assertEqual(results["fixed"]["history_failures"], 0)


class LargerClusterTests(unittest.TestCase):
    def test_fixed_clean_at_5_and_7_over_100_seeds(self) -> None:
        for nodes in (5, 7):
            result = evaluate_seeds(range(100), "fixed", workers=4,
                                    nodes=nodes)
            self.assertEqual(result["failures"], 0,
                             f"nodes={nodes}: {result['failure_seeds']}")
            self.assertEqual(result["history_failures"], 0)

    def test_buggy_still_breaks_at_5(self) -> None:
        result = evaluate_seeds(range(50), "buggy", workers=4, nodes=5)
        self.assertGreater(result["failures"], 0)

    def test_partition_is_a_minority(self) -> None:
        for nodes in (2, 4, 5, 6, 7, 9):
            for seed in range(20):
                sched = fault_schedule(seed, nodes)
                minority = sched["partition_nodes"]
                self.assertGreaterEqual(len(minority), 1)
                self.assertLess(len(minority), quorum_size(nodes))
                self.assertTrue(all(0 <= n < nodes for n in minority))

    def test_minority_side_cannot_commit_in_fixed(self) -> None:
        # 5 nodes, partition cuts {0, 1} off for the whole run.
        # A payment via the minority must be rejected (2 < quorum 3);
        # a payment via the majority must commit.
        workload = [
            Payment("pay-minority", "ram", "asha", 100, node_id=0,
                    at_ms=10, expires_at_ms=100_000, transit_ms=0),
            Payment("pay-majority", "ram", "asha", 100, node_id=2,
                    at_ms=20, expires_at_ms=100_000, transit_ms=0),
        ]
        faults = {
            "partition_nodes": [0, 1],
            "partition_start": 0, "partition_heal": 100_000,
            "crash_at": 100_000, "restart_at": 100_100,
            "pause_start": 100_000, "pause_end": 100_100,
            "corruption_enabled": False,
            "clock_skews": [0] * 5, "synced_skews": [0] * 5,
        }
        cluster = Cluster(0, "fixed", workload=workload, reads=[],
                          faults=faults, nodes=5)
        verdict = cluster.run()
        by_id = {e.payment_id: e for e in cluster.history
                 if hasattr(e, "payment_id")}
        self.assertEqual(by_id["pay-minority"].status, "rejected")
        self.assertIn("no quorum (2/5", by_id["pay-minority"].detail)
        self.assertEqual(by_id["pay-majority"].status, "committed")
        self.assertEqual(verdict["committed"], 1)
        self.assertTrue(verdict["ok"], verdict["problems"])


class SingleNodeTests(unittest.TestCase):
    def test_nodes_1_runs_and_cannot_partition(self) -> None:
        for mode in ("buggy", "fixed"):
            verdict = Cluster(0, mode, nodes=1).run()
            self.assertEqual(verdict["nodes"], 1)
            self.assertEqual(verdict["quorum"], 1)
            self.assertEqual(verdict["faults"]["partition_nodes"], [])
        self.assertEqual(fault_schedule(5, nodes=1)["partition_nodes"],
                         [])

    def test_fixed_single_node_clean_without_disk_corruption(self) -> None:
        for seed in range(50):
            verdict = Cluster(seed, "fixed", nodes=1,
                              faults={"corruption_enabled": False}).run()
            self.assertTrue(verdict["ok"],
                            f"seed {seed}: {verdict['problems']}")

    def test_fixed_single_node_disk_corruption_rejects_safely(self) -> None:
        # Safety now holds even at nodes=1, at a liveness price.
        # Measured history: fixed single-node failed 19/200 seeds,
        # then 3/200 after the B16 seq-gap guard (the remaining
        # seeds lost the highest-seq entry, leaving no gap to
        # detect), then 0/200 after nodes learned to remember
        # quarantined seqs (known_missing_seqs, B21 soak fix): the
        # node knows a committed entry is missing from its disk and
        # rejects every later read/payment instead of deciding from
        # incomplete state. Seed 42 was one of the 3: seq 2 is
        # quarantined and everything after it rejects safely. The
        # acked payment's data is still gone -- final sync restores
        # it from the simulator's committed set, a real single node
        # has no such oracle -- so nodes=1 remains a sanity mode,
        # not a safe deployment: safety by refusing to work.
        cluster = Cluster(42, "fixed", nodes=1)
        verdict = cluster.run()
        self.assertTrue(verdict["ok"], verdict["problems"])
        details = [e.detail for e in cluster.history]
        self.assertTrue(
            any("quorum state incomplete (missing seq [2])" in d
                for d in details),
            details)


if __name__ == "__main__":
    unittest.main()

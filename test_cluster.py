"""Tests for the real cluster: python3 -m unittest test_cluster -v"""

import unittest

from cluster import Cluster


class ClusterTests(unittest.TestCase):
    def test_buggy_mode_breaks_rules(self) -> None:
        failures = [
            seed for seed in range(100)
            if not Cluster(seed, "buggy").run()["ok"]
        ]
        self.assertGreater(len(failures), 0)

    def test_fixed_mode_survives_500_seeds(self) -> None:
        for seed in range(500):
            verdict = Cluster(seed, "fixed").run()
            self.assertTrue(verdict["ok"], f"seed {seed}: {verdict['problems']}")

    def test_replay_is_identical(self) -> None:
        a = Cluster(7, "buggy").run()
        b = Cluster(7, "buggy").run()
        self.assertEqual(a["trace_hash"], b["trace_hash"])
        self.assertEqual(a["problems"], b["problems"])

    def test_fixed_replicas_converge(self) -> None:
        cluster = Cluster(11, "fixed")
        verdict = cluster.run()
        self.assertTrue(verdict["ok"])
        balances = [node.balances for node in cluster.nodes]
        self.assertEqual(balances[0], balances[1])
        self.assertEqual(balances[1], balances[2])

    def test_money_is_conserved_when_fixed(self) -> None:
        verdict = Cluster(3, "fixed").run()
        self.assertEqual(sum(verdict["final_balances"].values()), 50000)


if __name__ == "__main__":
    unittest.main()

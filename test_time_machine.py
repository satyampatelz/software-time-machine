"""Tests: python3 -m unittest test_time_machine -v"""

import unittest

from demo import find_bug, run_once


class TimeMachineTests(unittest.TestCase):
    def test_machine_finds_the_planted_bug(self) -> None:
        seed = find_bug()
        self.assertIsNotNone(seed)
        _sim, system, broken = run_once(seed, fixed=False)
        self.assertIsNotNone(broken)
        self.assertLess(system.balances["ram"], 0)

    def test_some_orderings_are_safe(self) -> None:
        # The bug is ordering-dependent: not every seed breaks a rule.
        results = [run_once(seed, fixed=False)[2] for seed in range(100)]
        self.assertTrue(any(broken is None for broken in results))
        self.assertTrue(any(broken is not None for broken in results))

    def test_same_seed_replays_identically(self) -> None:
        sim_a, system_a, _ = run_once(7, fixed=True)
        sim_b, system_b, _ = run_once(7, fixed=True)
        self.assertEqual(sim_a.trace, sim_b.trace)
        self.assertEqual(sim_a.trace_hash(), sim_b.trace_hash())
        self.assertEqual(system_a.balances, system_b.balances)

    def test_fixed_system_never_breaks_a_rule(self) -> None:
        for seed in range(500):
            _sim, system, broken = run_once(seed, fixed=True)
            self.assertIsNone(broken)
            self.assertGreaterEqual(system.balances["ram"], 0)
            self.assertEqual(system.total_money(), 1000)

    def test_only_one_payment_can_win(self) -> None:
        _sim, system, broken = run_once(3, fixed=True)
        self.assertIsNone(broken)
        paid = system.balances["asha"] + system.balances["vikram"]
        self.assertEqual(paid, 700)
        self.assertEqual(system.balances["ram"], 300)


if __name__ == "__main__":
    unittest.main()

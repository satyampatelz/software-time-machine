"""Tests for workload profiles: python3 -m unittest test_profiles -v

Load-bearing tests: (1) the default ``uniform`` profile is the exact
pre-profile workload -- same payments, same trace hashes, same
compare numbers; (2) fixed mode stays clean under every profile;
(3) each new profile actually has the shape it claims (bursts are
tight, the hot account dominates, the chain links, whales are huge).
"""

import subprocess
import sys
import unittest
from collections import Counter

from cluster import (ACCOUNTS, PROFILES, START_BALANCE, Cluster,
                     generate_workload, validate_profile)
from hunt import blind_search, hunt
from parallel import compare_modes, evaluate_seeds
from results import breakdown
from shrink import shrink

NEW_PROFILES = ("bursty", "hot-account", "chain", "whale")

# Captured before profiles existed (same pins as test_nodes.py).
KNOWN_HASHES = {
    ("buggy", 0): "db6cfd18b78a85e0",
    ("buggy", 42): "688b5849a7d9a620",
    ("fixed", 0): "3f0535f66d4bcf3d",
    ("fixed", 42): "a30c7776fa82ce27",
}


class UniformRegressionTests(unittest.TestCase):
    def test_default_is_uniform_and_bit_identical(self) -> None:
        for (mode, seed), expected in KNOWN_HASHES.items():
            self.assertEqual(Cluster(seed, mode).run()["trace_hash"],
                             expected, f"{mode} seed {seed}")
            verdict = Cluster(seed, mode, profile="uniform").run()
            self.assertEqual(verdict["trace_hash"], expected)
            self.assertEqual(verdict["profile"], "uniform")

    def test_uniform_workload_unchanged(self) -> None:
        # First payments of seed 0, captured pre-profile.
        workload = generate_workload(0, 40)
        self.assertEqual(
            [(p.payment_id, p.sender, p.receiver, p.amount, p.node_id,
              p.at_ms) for p in workload[:3]],
            [("pay-0", "kabir", "vikram", 200, 0, 138),
             ("pay-1", "ram", "kabir", 300, 0, 40),
             ("pay-2", "vikram", "kabir", 500, 2, 318)])
        self.assertEqual(workload,
                         generate_workload(0, 40, profile="uniform"))

    def test_uniform_compare_numbers_unchanged(self) -> None:
        results = compare_modes(500, workers=4, profile="uniform")
        # B16 serializability checker: was 430/387 before it.
        self.assertEqual(results["buggy"]["failures"], 455)
        self.assertEqual(results["buggy"]["history_failures"], 430)
        self.assertEqual(results["fixed"]["failures"], 0)


class ProfileShapeTests(unittest.TestCase):
    def test_profiles_listed_and_validated(self) -> None:
        self.assertEqual(PROFILES, ("uniform",) + NEW_PROFILES)
        for profile in PROFILES:
            self.assertEqual(validate_profile(profile), profile)
        for bad in ("", "hot", "BURSTY", None, 3):
            with self.assertRaises(ValueError, msg=f"profile={bad!r}"):
                validate_profile(bad)
            with self.assertRaises(ValueError, msg=f"profile={bad!r}"):
                Cluster(0, "fixed", profile=bad)
            with self.assertRaises(ValueError, msg=f"profile={bad!r}"):
                generate_workload(0, 10, profile=bad)

    def test_each_profile_deterministic_replay(self) -> None:
        for profile in PROFILES:
            for mode in ("buggy", "fixed"):
                first = Cluster(7, mode, profile=profile).run()
                second = Cluster(7, mode, profile=profile).run()
                self.assertEqual(first["trace_hash"],
                                 second["trace_hash"],
                                 f"{profile} {mode}")
                self.assertEqual(first["profile"], profile)
            # A different profile is a different world.
            self.assertNotEqual(
                generate_workload(7, 40, profile=profile),
                generate_workload(7, 40, profile="uniform")
                if profile != "uniform" else
                generate_workload(7, 40, profile="whale"))

    def test_payment_i_independent_of_total_count(self) -> None:
        # Per-payment streams: generating more payments must not
        # change the earlier ones (compositional determinism).
        for profile in NEW_PROFILES:
            short = generate_workload(3, 10, profile=profile)
            long = generate_workload(3, 40, profile=profile)
            self.assertEqual(short, long[:10], profile)

    def test_bursty_bursts_are_tight(self) -> None:
        for seed in range(10):
            workload = generate_workload(seed, 40, profile="bursty")
            times = sorted(p.at_ms for p in workload)
            # Some 10ms window holds a whole burst of 8.
            densest = max(
                sum(1 for t in times if start <= t <= start + 10)
                for start in times)
            self.assertGreaterEqual(densest, 8, f"seed {seed}")

    def test_hot_account_dominates_and_drains(self) -> None:
        concentrations = []
        for seed in range(20):
            workload = generate_workload(seed, 40,
                                         profile="hot-account")
            touches = Counter()
            for p in workload:
                touches[p.sender] += 1
                touches[p.receiver] += 1
            hot, count = touches.most_common(1)[0]
            concentrations.append(
                sum(1 for p in workload
                    if hot in (p.sender, p.receiver)) / len(workload))
            outflow = sum(p.amount for p in workload
                          if p.sender == hot)
            inflow = sum(p.amount for p in workload
                         if p.receiver == hot)
            # The hot account drains by construction (large sends,
            # small receives) -- that is the overdraft pressure.
            self.assertGreater(outflow, inflow, f"seed {seed}")
        self.assertGreater(sum(concentrations) / len(concentrations),
                           0.65)

    def test_chain_links_and_amounts(self) -> None:
        workload = generate_workload(5, 40, profile="chain")
        for current, nxt in zip(workload, workload[1:]):
            self.assertEqual(current.receiver, nxt.sender)
            self.assertLess(current.at_ms, nxt.at_ms)
        for p in workload:
            self.assertIn(p.amount, (3000, 4000, 5000))
            self.assertNotEqual(p.sender, p.receiver)
        self.assertEqual({p.sender for p in workload}, set(ACCOUNTS))

    def test_whale_has_huge_and_small(self) -> None:
        amounts = [p.amount for seed in range(20)
                   for p in generate_workload(seed, 40, profile="whale")]
        self.assertTrue(any(a > START_BALANCE for a in amounts))
        self.assertTrue(any(a >= 6000 for a in amounts))
        self.assertTrue(any(a <= 300 for a in amounts))
        # Whales are the minority: most payments stay small.
        self.assertLess(
            sum(1 for a in amounts if a >= 6000) / len(amounts), 0.3)


class ProfileRunTests(unittest.TestCase):
    def test_fixed_clean_100_seeds_every_profile(self) -> None:
        for profile in NEW_PROFILES:
            result = evaluate_seeds(range(100), "fixed", workers=4,
                                    profile=profile)
            self.assertEqual(result["failures"], 0,
                             f"{profile}: {result['failure_seeds']}")
            self.assertEqual(result["history_failures"], 0, profile)
            self.assertEqual(result["profile"], profile)

    def test_buggy_breaks_every_profile(self) -> None:
        for profile in NEW_PROFILES:
            result = evaluate_seeds(range(50), "buggy", workers=4,
                                    profile=profile)
            self.assertGreater(result["failures"], 25, profile)

    def test_hot_account_reaches_negative_balance(self) -> None:
        # The uniform profile produced 0 negative-balance seeds in
        # 2000 (RESULTS.md); the draining hot account reaches it
        # immediately -- seed 0 already ends at -5100.
        verdict = Cluster(0, "buggy", profile="hot-account").run()
        self.assertTrue(any("(negative)" in p
                            for p in verdict["problems"]))
        self.assertIn("negative-balance", verdict["features"])
        result = breakdown(100, mode="buggy", workers=4,
                           profile="hot-account")
        self.assertGreater(
            result["per_class"]["negative-balance"]["seeds"], 0)
        self.assertEqual(result["profile"], "hot-account")

    def test_shrink_works_under_a_profile(self) -> None:
        result = shrink(0, "buggy", profile="hot-account")
        self.assertFalse(result["verdict"]["ok"])
        self.assertLess(result["shrunk_size"], result["original_size"])
        self.assertEqual(result["profile"], "hot-account")
        # 1-minimal: removing any remaining payment fixes the run.
        for i in range(len(result["workload"])):
            candidate = (result["workload"][:i]
                         + result["workload"][i + 1:])
            if candidate:
                verdict = Cluster(0, "buggy", workload=candidate,
                                  profile="hot-account").run()
                self.assertTrue(verdict["ok"],
                                f"removing index {i} still breaks")

    def test_hunt_and_blind_under_a_profile(self) -> None:
        result = hunt("buggy", 30, profile="whale")
        self.assertEqual(result["profile"], "whale")
        self.assertGreater(len(result["failures"]), 0)
        self.assertTrue(all(c["profile"] == "whale"
                            for c in result["corpus"]))
        blind = blind_search("buggy", 30, profile="whale")
        self.assertEqual(blind["profile"], "whale")
        self.assertGreater(len(blind["failures"]), 0)
        fixed = hunt("fixed", 30, profile="chain")
        self.assertEqual(len(fixed["failures"]), 0)

    def test_invalid_profile_rejected_everywhere(self) -> None:
        with self.assertRaises(ValueError):
            evaluate_seeds(range(5), "buggy", profile="bogus")
        with self.assertRaises(ValueError):
            breakdown(5, profile="bogus")
        with self.assertRaises(ValueError):
            hunt("buggy", 5, profile="bogus")
        with self.assertRaises(ValueError):
            blind_search("buggy", 5, profile="bogus")
        with self.assertRaises(ValueError):
            shrink(0, "buggy", profile="bogus")

    def test_cli_profile_flag_and_validation(self) -> None:
        ok = subprocess.run(
            [sys.executable, "cli.py", "compare", "--seeds", "20",
             "--workers", "2", "--profile", "whale"],
            capture_output=True, text=True)
        self.assertEqual(ok.returncode, 0, ok.stderr)
        self.assertIn("profile=whale", ok.stdout)
        self.assertIn("fixed: 0/20", ok.stdout)
        bad = subprocess.run(
            [sys.executable, "cli.py", "compare", "--profile", "bogus"],
            capture_output=True, text=True)
        self.assertEqual(bad.returncode, 2)
        self.assertNotIn("Traceback", bad.stderr)


if __name__ == "__main__":
    unittest.main()

"""Tests for fault intensity levels: python3 -m unittest test_intensity -v

Load-bearing tests: (1) the default ``normal`` intensity is the exact
pre-intensity fault model -- same trace hashes, same compare numbers;
(2) fault occurrence/severity is ordered mild < normal < brutal, and
monotone per seed; (3) fixed mode stays clean (safety) at every
level, including brutal, where it rejects most payments instead of
committing unsafely (liveness is what brutal costs).
"""

import subprocess
import sys
import unittest

from cluster import (INTENSITIES, Cluster, fault_schedule,
                     validate_intensity)
from hunt import blind_search, hunt
from parallel import compare_modes, evaluate_seeds
from report import render_report
from results import breakdown
from shrink import shrink

# Captured before intensities existed (same pins as test_nodes.py).
KNOWN_HASHES = {
    ("buggy", 0): "db6cfd18b78a85e0",
    ("buggy", 42): "688b5849a7d9a620",
    ("fixed", 0): "3f0535f66d4bcf3d",
    ("fixed", 42): "a30c7776fa82ce27",
}


class NormalRegressionTests(unittest.TestCase):
    def test_default_is_normal_and_bit_identical(self) -> None:
        for (mode, seed), expected in KNOWN_HASHES.items():
            self.assertEqual(Cluster(seed, mode).run()["trace_hash"],
                             expected, f"{mode} seed {seed}")
            verdict = Cluster(seed, mode, intensity="normal").run()
            self.assertEqual(verdict["trace_hash"], expected)
            self.assertEqual(verdict["intensity"], "normal")

    def test_normal_fault_schedule_always_fires(self) -> None:
        # The original model: partition, crash, and pause in every
        # seed; corruption in about a fifth.
        for seed in range(50):
            sched = fault_schedule(seed)
            self.assertTrue(sched["partition_enabled"])
            self.assertTrue(sched["crash_enabled"])
            self.assertTrue(sched["pause_enabled"])
            self.assertEqual(sched, fault_schedule(seed,
                                                   intensity="normal"))

    def test_normal_compare_numbers_unchanged(self) -> None:
        results = compare_modes(500, workers=4, intensity="normal")
        # B16 serializability checker: was 430/387 before it.
        self.assertEqual(results["buggy"]["failures"], 455)
        self.assertEqual(results["buggy"]["history_failures"], 430)
        self.assertEqual(results["fixed"]["failures"], 0)


class OrderingTests(unittest.TestCase):
    def test_fault_rates_ordered_by_intensity(self) -> None:
        counts = {}
        for intensity in INTENSITIES:
            schedules = [fault_schedule(seed, intensity=intensity)
                         for seed in range(500)]
            counts[intensity] = {
                key: sum(1 for s in schedules if s[key])
                for key in ("partition_enabled", "crash_enabled",
                            "pause_enabled", "corruption_enabled")}
        for key in counts["mild"]:
            self.assertLess(counts["mild"][key], counts["normal"][key],
                            key)
            self.assertLessEqual(counts["normal"][key],
                                 counts["brutal"][key], key)
        # Corruption is the one fault whose rate keeps rising past
        # normal (the others already fire in every normal seed).
        self.assertLess(counts["normal"]["corruption_enabled"],
                        counts["brutal"]["corruption_enabled"])

    def test_fault_occurrence_monotone_per_seed(self) -> None:
        # Same enable rolls, higher thresholds: a fault that fires at
        # mild fires at normal and brutal for that seed.
        for seed in range(200):
            mild = fault_schedule(seed, intensity="mild")
            brutal = fault_schedule(seed, intensity="brutal")
            for key in ("partition_enabled", "crash_enabled",
                        "pause_enabled"):
                if mild[key]:
                    self.assertTrue(brutal[key], f"seed {seed} {key}")

    def test_severity_ordered_by_intensity(self) -> None:
        def avg(intensity, fn):
            schedules = [fault_schedule(seed, intensity=intensity)
                         for seed in range(500)]
            return sum(fn(s) for s in schedules) / len(schedules)

        partition_window = lambda s: (s["partition_heal"]
                                      - s["partition_start"])
        pause_window = lambda s: s["pause_end"] - s["pause_start"]
        max_skew = lambda s: max(abs(x) for x in s["clock_skews"])
        for fn in (partition_window, pause_window, max_skew):
            self.assertLess(avg("mild", fn), avg("normal", fn))
            self.assertLess(avg("normal", fn), avg("brutal", fn))
        # Skew bounds are hard caps per level, synced bound included:
        # the expiry interval bound must cover the synced readings.
        for intensity, raw_cap, synced_cap in (
                ("mild", 60, 5), ("normal", 200, 20),
                ("brutal", 400, 60)):
            for seed in range(100):
                sched = fault_schedule(seed, intensity=intensity)
                self.assertTrue(all(abs(x) <= raw_cap
                                    for x in sched["clock_skews"]))
                self.assertTrue(all(abs(x) <= synced_cap
                                    for x in sched["synced_skews"]))
                self.assertEqual(sched["synced_skew_bound"], synced_cap)


class BehaviourTests(unittest.TestCase):
    def test_fixed_clean_every_level(self) -> None:
        # Safety at mild and normal is required; brutal is measured
        # clean too (500 seeds in RESULTS.md), so pin 100 here.
        for intensity in INTENSITIES:
            result = evaluate_seeds(range(100), "fixed", workers=4,
                                    intensity=intensity)
            self.assertEqual(result["failures"], 0, intensity)
            self.assertEqual(result["history_failures"], 0, intensity)

    def test_buggy_breaks_at_mild_and_brutal(self) -> None:
        mild = evaluate_seeds(range(100), "buggy", workers=4,
                              intensity="mild")
        brutal = evaluate_seeds(range(100), "buggy", workers=4,
                                intensity="brutal")
        self.assertGreater(mild["failures"], 0)
        self.assertGreater(brutal["failures"], mild["failures"])

    def test_brutal_fixed_rejects_rather_than_commits_unsafely(
            self) -> None:
        # The honest brutal story: safety holds, liveness collapses.
        # Fixed commits far fewer payments under brutal than mild,
        # and every seed is still ok.
        committed = {}
        for intensity in ("mild", "brutal"):
            total = 0
            for seed in range(50):
                verdict = Cluster(seed, "fixed",
                                  intensity=intensity).run()
                self.assertTrue(verdict["ok"],
                                f"{intensity} seed {seed}: "
                                f"{verdict['problems']}")
                total += verdict["committed"]
            committed[intensity] = total
        self.assertLess(committed["brutal"], committed["mild"] // 2)

    def test_deterministic_replay_per_level(self) -> None:
        for intensity in INTENSITIES:
            first = Cluster(7, "buggy", intensity=intensity).run()
            second = Cluster(7, "buggy", intensity=intensity).run()
            self.assertEqual(first["trace_hash"], second["trace_hash"])
            self.assertEqual(first["intensity"], intensity)
        # Same seed, different dial: a different world.
        mild = Cluster(7, "buggy", intensity="mild").run()
        brutal = Cluster(7, "buggy", intensity="brutal").run()
        self.assertNotEqual(mild["trace_hash"], brutal["trace_hash"])

    def test_override_implies_fault_fires(self) -> None:
        # A targeted override must not silently no-op at mild
        # intensity just because the seed's enable roll said no.
        seed = next(s for s in range(100)
                    if not fault_schedule(s, intensity="mild")
                    ["crash_enabled"])
        cluster = Cluster(seed, "fixed", intensity="mild",
                          faults={"crash_at": 100, "restart_at": 200})
        self.assertTrue(cluster.faults["crash_enabled"])
        cluster = Cluster(seed, "fixed", intensity="mild",
                          faults={"crash_enabled": False,
                                  "crash_at": 100})
        self.assertFalse(cluster.faults["crash_enabled"])

    def test_synced_bound_widens_for_override_skews(self) -> None:
        # Expiry safety needs the interval bound to cover the actual
        # synced offsets, even if an override injects larger ones.
        cluster = Cluster(0, "fixed",
                          faults={"synced_skews": [50, -50, 0]})
        self.assertEqual(cluster.synced_skew_bound, 50)


class PlumbingTests(unittest.TestCase):
    def test_invalid_intensity_rejected_everywhere(self) -> None:
        with self.assertRaises(ValueError):
            validate_intensity("extreme")
        with self.assertRaises(ValueError):
            Cluster(0, "buggy", intensity="extreme")
        with self.assertRaises(ValueError):
            fault_schedule(0, intensity="extreme")
        with self.assertRaises(ValueError):
            evaluate_seeds(range(3), "buggy", intensity="extreme")
        with self.assertRaises(ValueError):
            breakdown(3, intensity="extreme")
        with self.assertRaises(ValueError):
            hunt("buggy", 3, intensity="extreme")
        with self.assertRaises(ValueError):
            blind_search("buggy", 3, intensity="extreme")
        with self.assertRaises(ValueError):
            shrink(0, "buggy", intensity="extreme")

    def test_cli_intensity_choices_validated(self) -> None:
        proc = subprocess.run(
            [sys.executable, "cli.py", "compare", "--seeds", "5",
             "--intensity", "extreme"],
            capture_output=True, text=True)
        self.assertEqual(proc.returncode, 2)
        self.assertIn("invalid choice", proc.stderr)

    def test_shrink_under_brutal(self) -> None:
        # Seed 0 breaks under brutal; shrinking must replay under
        # brutal faults and stay 1-minimal there.
        result = shrink(0, "buggy", intensity="brutal")
        self.assertEqual(result["intensity"], "brutal")
        self.assertFalse(result["verdict"]["ok"])
        self.assertLess(result["shrunk_size"], result["original_size"])
        for i in range(len(result["workload"])):
            candidate = (result["workload"][:i]
                         + result["workload"][i + 1:])
            if candidate:
                verdict = Cluster(0, "buggy", workload=candidate,
                                  intensity="brutal").run()
                self.assertTrue(verdict["ok"],
                                f"removing payment {i} still breaks")

    def test_hunt_and_blind_under_brutal(self) -> None:
        result = hunt("buggy", 30, intensity="brutal")
        self.assertEqual(result["intensity"], "brutal")
        self.assertEqual(result["seeds_tried"], 30)
        self.assertTrue(all(entry["intensity"] == "brutal"
                            for entry in result["corpus"]))
        blind = blind_search("fixed", 20, intensity="brutal")
        self.assertEqual(blind["intensity"], "brutal")
        self.assertEqual(blind["failures"], [])

    def test_report_shows_intensity_and_skipped_faults(self) -> None:
        seed = next(s for s in range(100)
                    if not fault_schedule(s, intensity="mild")
                    ["partition_enabled"])
        cluster = Cluster(seed, "buggy", intensity="mild")
        verdict = cluster.run()
        html = render_report(cluster, verdict)
        self.assertIn("Fault intensity", html)
        self.assertIn("mild", html)
        self.assertIn("--intensity mild", html)
        self.assertIn("not injected this seed", html)


if __name__ == "__main__":
    unittest.main()

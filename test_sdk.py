"""Tests for the SDK: python3 -m unittest test_sdk -v"""

import unittest

from example_counter import (BuggyCounter, FixedCounter,
                             no_lost_or_double_increments,
                             workload as counter_workload)
from example_kv import BuggyKV, FixedKV, no_stale_reads, workload as kv_workload
from sdk import Faults, Machine, Op, search

NO_FAULTS = Faults(drop_p=0.0, duplicate_p=0.0, partition=False,
                   pause=False, crash=False, delay_ms=(1, 1))


class SdkTests(unittest.TestCase):
    def test_same_seed_identical_trace_hash(self):
        a = Machine(FixedCounter, seed=7).run(counter_workload())
        b = Machine(FixedCounter, seed=7).run(counter_workload())
        self.assertEqual(a.trace_hash, b.trace_hash)
        self.assertEqual(a.trace, b.trace)
        self.assertEqual([r.n for r in a.replicas],
                         [r.n for r in b.replicas])

    def test_different_seed_different_world(self):
        a = Machine(FixedCounter, seed=7).run(counter_workload())
        b = Machine(FixedCounter, seed=8).run(counter_workload())
        self.assertNotEqual(a.trace_hash, b.trace_hash)

    def test_crash_restart_restores_disk_snapshot(self):
        class Vault:
            def __init__(self):
                self.saved = 0
                self.volatile = 0

            def snapshot(self):
                return {"saved": self.saved}  # volatile does not survive

            def restore(self, state):
                self.saved = state["saved"]
                self.volatile = 0

            def deposit(self, ctx, amount):
                self.saved += amount
                self.volatile += amount
                return self.saved

            def read(self, ctx):
                return (self.saved, self.volatile)

        faults = Faults(drop_p=0.0, duplicate_p=0.0, partition=False,
                        pause=False, crash=True, delay_ms=(1, 1))
        # One replica: whichever node the seed crashes, it is this one.
        ops = [Op("deposit", args=(50,), at_ms=0, node=0),
               Op("read", at_ms=800, node=0)]
        result = Machine(Vault, nodes=1, seed=3, faults=faults).run(ops)
        reads = [h for h in result.history if h["method"] == "read"]
        self.assertEqual(reads[-1]["result"], (50, 0))
        self.assertIn("crash", result.features)
        self.assertIn("restart", result.features)

    def test_duplicate_delivery_caught_in_buggy_counter(self):
        faults = Faults(drop_p=0.0, duplicate_p=1.0, partition=False,
                        pause=False, crash=False, delay_ms=(1, 5))
        result = Machine(BuggyCounter, seed=0, faults=faults).run(
            counter_workload(), [no_lost_or_double_increments])
        self.assertFalse(result.ok)
        self.assertIn("duplicate-delivery", result.features)

    def test_fixed_counter_clean_over_100_seeds(self):
        for seed in range(100):
            result = Machine(FixedCounter, seed=seed).run(
                counter_workload(), [no_lost_or_double_increments])
            self.assertTrue(result.ok, f"seed {seed}: {result.problems}")

    def test_kv_stale_read_caught_and_fixed_clean(self):
        buggy_failures = sum(
            0 if Machine(BuggyKV, seed=s).run(
                kv_workload(), [no_stale_reads]).ok else 1
            for s in range(50))
        self.assertGreater(buggy_failures, 0)
        for seed in range(100):
            result = Machine(FixedKV, seed=seed).run(
                kv_workload(), [no_stale_reads])
            self.assertTrue(result.ok, f"seed {seed}: {result.problems}")

    def test_ctx_rng_is_deterministic(self):
        class Dice:
            def __init__(self):
                self.rolls = []

            def roll(self, ctx):
                value = ctx.rng("dice").randint(1, 1_000_000)
                self.rolls.append(value)
                return value

        ops = [Op("roll", at_ms=i * 10, node=0) for i in range(5)]
        a = Machine(Dice, nodes=1, seed=42, faults=NO_FAULTS).run(ops)
        b = Machine(Dice, nodes=1, seed=42, faults=NO_FAULTS).run(ops)
        c = Machine(Dice, nodes=1, seed=43, faults=NO_FAULTS).run(ops)
        rolls_a = [h["result"] for h in a.history]
        self.assertEqual(rolls_a, [h["result"] for h in b.history])
        self.assertNotEqual(rolls_a, [h["result"] for h in c.history])
        self.assertEqual(len(set(rolls_a)), 5)  # stream advances

    def test_ctx_now_is_virtual_time(self):
        class Clock:
            def what_time(self, ctx):
                return ctx.now()

        ops = [Op("what_time", at_ms=123, node=0)]
        result = Machine(Clock, nodes=1, seed=0, faults=NO_FAULTS).run(ops)
        # Delivered after the 1ms network delay, in virtual time.
        self.assertEqual(result.history[0]["result"], 124)

    def test_search_finds_failing_seed_and_replays(self):
        found = search(BuggyCounter, counter_workload(),
                       [no_lost_or_double_increments], seeds=50)
        self.assertIsNotNone(found.seed)
        self.assertFalse(found.result.ok)
        replay = found.replay()
        self.assertEqual(replay.trace_hash, found.result.trace_hash)
        self.assertEqual(replay.problems, found.result.problems)

    def test_search_fixed_counter_finds_nothing(self):
        found = search(FixedCounter, counter_workload(),
                       [no_lost_or_double_increments], seeds=30)
        self.assertIsNone(found.seed)
        self.assertEqual(found.searched, 30)

    def test_handler_error_is_a_problem_not_a_crash(self):
        class Broken:
            def boom(self, ctx):
                raise RuntimeError("kaboom")

        result = Machine(Broken, nodes=1, seed=0, faults=NO_FAULTS).run(
            [Op("boom", at_ms=0, node=0)])
        self.assertFalse(result.ok)
        self.assertIn("kaboom", result.problems[0])
        self.assertEqual(result.history[0]["status"], "error")


if __name__ == "__main__":
    unittest.main()

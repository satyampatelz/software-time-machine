"""Tests for SDK coverage features + hunt: python3 -m unittest test_sdk_hunt -v"""

import unittest

from example_counter import (BuggyCounter, FixedCounter,
                             no_lost_or_double_increments,
                             workload as counter_workload)
from example_kv import FixedKV, no_stale_reads, workload as kv_workload
from example_queue import (SETTLE_MS, FixedQueue, exactly_once,
                           workload as queue_workload)
from sdk import AUTO_FEATURES, Faults, Machine, Op, blind_hunt, hunt

NO_FAULTS = Faults(drop_p=0.0, duplicate_p=0.0, partition=False,
                   pause=False, crash=False, delay_ms=(1, 1))


class FeatureTests(unittest.TestCase):
    def test_ctx_feature_marks_coverage(self):
        class Marker:
            def go(self, ctx, amount):
                if amount > 10:
                    ctx.feature("big-amount")
                ctx.feature("went")
                return amount

        ops = [Op("go", args=(5,), at_ms=0, node=0),
               Op("go", args=(50,), at_ms=10, node=0)]
        result = Machine(Marker, nodes=1, seed=0,
                         faults=NO_FAULTS).run(ops)
        self.assertTrue(result.ok)
        self.assertIn("went", result.features)
        self.assertIn("big-amount", result.features)
        self.assertEqual(result.features, sorted(result.features))

    def test_invalid_feature_name_is_a_problem_not_a_crash(self):
        class Bad:
            def go(self, ctx):
                ctx.feature("   ")

        result = Machine(Bad, nodes=1, seed=0,
                         faults=NO_FAULTS).run([Op("go", node=0)])
        self.assertFalse(result.ok)
        self.assertIn("feature name", result.problems[0])

    def test_auto_features_recorded(self):
        result = Machine(FixedCounter, seed=0).run(
            counter_workload(), [no_lost_or_double_increments])
        for feature in ("client-op", "crash", "restart",
                        "disk-snapshot", "disk-restore", "partition",
                        "timer"):
            self.assertIn(feature, result.features)
            self.assertIn(feature, AUTO_FEATURES)
        # Service-marked features from the fixed counter itself.
        self.assertIn("duplicate-ignored", result.features)
        self.assertIn("gossip-repair", result.features)

    def test_features_do_not_change_verdict(self):
        # Same seed/workload with and without feature marks: the
        # trace (and therefore the world) must be identical.
        class Plain:
            def __init__(self):
                self.n = 0

            def inc(self, ctx):
                self.n += 1
                return self.n

        class Marked(Plain):
            def inc(self, ctx):
                ctx.feature("incremented")
                return super().inc(ctx)

        ops = [Op("inc", at_ms=i * 10) for i in range(10)]
        a = Machine(Plain, seed=3).run(ops)
        b = Machine(Marked, seed=3).run(ops)
        self.assertEqual(a.trace_hash, b.trace_hash)
        self.assertEqual(a.ok, b.ok)
        self.assertIn("incremented", b.features)
        self.assertNotIn("incremented", a.features)


class HuntTests(unittest.TestCase):
    def test_hunt_finds_buggy_counter_failure_and_replays(self):
        result = hunt(BuggyCounter, counter_workload(),
                      [no_lost_or_double_increments],
                      budget=40, hunt_seed=0)
        self.assertEqual(result.searched, 40)
        self.assertGreater(result.failure_count, 0)
        self.assertIsNotNone(result.first_failure)
        replay = result.replay()
        self.assertEqual(replay.trace_hash,
                         result.first_failure.trace_hash)
        self.assertEqual(replay.problems,
                         result.first_failure.problems)

    def test_hunt_deterministic_given_hunt_seed(self):
        kwargs = dict(budget=60, hunt_seed=7)
        a = hunt(BuggyCounter, counter_workload(),
                 [no_lost_or_double_increments], **kwargs)
        b = hunt(BuggyCounter, counter_workload(),
                 [no_lost_or_double_increments], **kwargs)
        self.assertEqual(a.failures, b.failures)
        self.assertEqual(a.features, b.features)
        self.assertEqual(a.coverage_history, b.coverage_history)
        self.assertEqual(a.corpus_size, b.corpus_size)

    def test_coverage_history_shape(self):
        result = hunt(BuggyCounter, counter_workload(),
                      [no_lost_or_double_increments],
                      budget=50, hunt_seed=1)
        self.assertEqual(len(result.coverage_history), 50)
        self.assertEqual(result.coverage_history[-1],
                         len(result.features))
        self.assertEqual(result.coverage_history,
                         sorted(result.coverage_history))

    def test_blind_hunt_baseline(self):
        result = blind_hunt(BuggyCounter, counter_workload(),
                            [no_lost_or_double_increments], budget=30)
        self.assertFalse(result.guided)
        self.assertEqual(result.searched, 30)
        self.assertEqual(result.corpus_size, 0)
        # Buggy counter breaks on every seed (measured 200/200).
        self.assertEqual(result.failure_count, 30)
        self.assertEqual([f["seed"] for f in result.failures],
                         list(range(30)))
        replay = result.replay()
        self.assertEqual(replay.trace_hash,
                         result.first_failure.trace_hash)

    def test_fixed_queue_hunt_clean_small_budget(self):
        result = hunt(FixedQueue, queue_workload(), [exactly_once],
                      budget=30, hunt_seed=0, settle_ms=SETTLE_MS)
        self.assertEqual(result.failure_count, 0)
        self.assertEqual(result.searched, 30)
        with self.assertRaises(ValueError):
            result.replay()

    def test_fixed_kv_hunt_clean_under_mutated_workloads(self):
        # Regression: duplicated/retimed puts are later writes, not
        # stale reads. The invariant and version scheme must agree
        # under hunt mutations, not just the standard workload.
        result = hunt(FixedKV, kv_workload(), [no_stale_reads],
                      budget=100, hunt_seed=0)
        self.assertEqual(result.failure_count, 0,
                         result.failures[:1])

    def test_budget_zero(self):
        for result in (hunt(BuggyCounter, counter_workload(), budget=0),
                       blind_hunt(BuggyCounter, counter_workload(),
                                  budget=0)):
            self.assertEqual(result.searched, 0)
            self.assertEqual(result.failures, [])
            self.assertEqual(result.features, [])
            with self.assertRaises(ValueError):
                result.replay()

    def test_validation(self):
        with self.assertRaises(ValueError):
            hunt(BuggyCounter, counter_workload(), budget=-1)
        with self.assertRaises(ValueError):
            blind_hunt(BuggyCounter, counter_workload(), budget=-1)
        with self.assertRaises(ValueError):
            hunt(BuggyCounter, counter_workload(), budget=1, nodes=0)
        with self.assertRaises(ValueError):
            hunt(BuggyCounter, counter_workload(), budget=1,
                 node_choices=(3, 0))
        with self.assertRaises(ValueError):
            hunt(BuggyCounter, counter_workload(), budget=1,
                 settle_ms=-1)

    def test_node_choices_opt_in_resize(self):
        class AnySize:
            def inc(self, ctx):
                return 1

        def always_fails(replicas, history):
            return "always"

        ops = [Op("inc", at_ms=i * 10) for i in range(5)]
        result = hunt(AnySize, ops, [always_fails], budget=60,
                      hunt_seed=0, nodes=3, node_choices=(1, 3, 5))
        self.assertEqual(result.failure_count, 60)
        self.assertGreater(len({f["nodes"] for f in result.failures}),
                           1)
        # Without the opt-in, cluster size never changes.
        fixed = hunt(AnySize, ops, [always_fails], budget=20,
                     hunt_seed=0, nodes=3)
        self.assertEqual({f["nodes"] for f in fixed.failures}, {3})

    def test_callable_workload(self):
        result = hunt(BuggyCounter, lambda seed: counter_workload(),
                      [no_lost_or_double_increments],
                      budget=20, hunt_seed=0)
        self.assertEqual(result.searched, 20)
        self.assertGreater(result.failure_count, 0)


if __name__ == "__main__":
    unittest.main()

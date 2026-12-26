"""Tests for example_queue.py: buggy vs fixed job queue."""

import unittest

from example_queue import (BuggyQueue, FixedQueue, SETTLE_MS,
                           acked_jobs, exactly_once, side_effect_totals,
                           workload)
from sdk import Faults, Machine, search


class FakeCtx:
    """Minimal ctx stub for handler-level lease tests."""

    def __init__(self, node_id=0, now=0):
        self.node_id = node_id
        self.request_id = None
        self.client = None
        self._now = now

    def now(self):
        return self._now


def run(factory, seed, faults=None):
    return Machine(factory, nodes=3, seed=seed, faults=faults).run(
        workload(), [exactly_once], settle_ms=SETTLE_MS)


class TestQueueExample(unittest.TestCase):
    def test_fixed_clean_50_seeds(self):
        for seed in range(50):
            result = run(FixedQueue, seed)
            self.assertTrue(result.ok,
                            f"seed {seed}: {result.problems}")

    def test_buggy_breaks(self):
        failures = sum(0 if run(BuggyQueue, seed).ok else 1
                       for seed in range(50))
        # Measured 199/200 over the full example run; require the
        # overwhelming majority, not an exact count.
        self.assertGreater(failures, 40)

    def test_buggy_loses_and_duplicates(self):
        lost = duplicated = 0
        for seed in range(50):
            result = run(BuggyQueue, seed)
            totals = side_effect_totals(result.replicas)
            if any(totals.get(job, 0) == 0
                   for job in acked_jobs(result.history)):
                lost += 1
            if any(count > 1 for count in totals.values()):
                duplicated += 1
        self.assertGreater(lost, 0)
        self.assertGreater(duplicated, 0)

    def test_search_replay_determinism(self):
        found = search(BuggyQueue, workload(), [exactly_once],
                       seeds=50, settle_ms=SETTLE_MS)
        self.assertIsNotNone(found.seed)
        replay = found.replay()
        self.assertEqual(found.result.trace_hash, replay.trace_hash)
        self.assertFalse(replay.ok)

    def test_fixed_survives_crash_only_faults(self):
        faults = Faults(drop_p=0.0, duplicate_p=0.0, partition=False,
                        pause=False, crash=True)
        crashed = 0
        for seed in range(20):
            result = run(FixedQueue, seed, faults=faults)
            self.assertTrue(result.ok,
                            f"seed {seed}: {result.problems}")
            crashed += "crash" in result.features
        self.assertGreater(crashed, 0)  # the crash really happened


class TestLeaseReclaim(unittest.TestCase):
    def test_expired_lease_can_be_reclaimed(self):
        queue = FixedQueue()
        ctx = FakeCtx(node_id=0, now=0)
        queue.store_job(ctx, "job-0")
        self.assertEqual(queue.lease_status(ctx, "job-0"), "free")
        self.assertEqual(
            queue.try_lease(ctx, "job-0", owner=0, lease_until=180,
                            token="0:1"), "granted")
        # Another worker is refused while the lease is live...
        ctx._now = 100
        self.assertEqual(queue.lease_status(ctx, "job-0"), "leased")
        self.assertEqual(
            queue.try_lease(ctx, "job-0", owner=1, lease_until=280,
                            token="1:1"), "leased")
        # ...and can reclaim once it expires (crashed/paused owner).
        ctx._now = 181
        self.assertEqual(queue.lease_status(ctx, "job-0"), "free")
        self.assertEqual(
            queue.try_lease(ctx, "job-0", owner=1, lease_until=361,
                            token="1:1"), "granted")

    def test_done_job_cannot_be_leased(self):
        queue = FixedQueue()
        ctx = FakeCtx()
        queue.store_job(ctx, "job-0")
        self.assertEqual(queue.mark_done(ctx, "job-0", "0:1"), "recorded")
        self.assertEqual(queue.done_status(ctx, "job-0", "0:1"), "mine")
        self.assertEqual(queue.done_status(ctx, "job-0", "1:1"), "other")
        self.assertEqual(
            queue.try_lease(ctx, "job-0", owner=1, lease_until=180,
                            token="1:1"), "done")
        # Rollback removes only our own uncommitted record.
        self.assertEqual(queue.rollback_done(ctx, "job-0", "1:1"), "kept")
        self.assertEqual(
            queue.rollback_done(ctx, "job-0", "0:1"), "rolled back")
        self.assertEqual(queue.lease_status(ctx, "job-0"), "free")

    def test_ack_persistence_buggy_vs_fixed(self):
        buggy = BuggyQueue()
        buggy.queue = ["job-1"]
        buggy.done_counts = {"job-0": 1}
        restored = BuggyQueue()
        restored.restore(buggy.snapshot())
        self.assertEqual(restored.queue, ["job-1"])
        self.assertEqual(restored.done_counts, {})  # ack was volatile

        fixed = FixedQueue()
        ctx = FakeCtx()
        fixed.store_job(ctx, "job-0")
        fixed.mark_done(ctx, "job-0", "0:1")
        fixed.done_counts = {"job-0": 1}
        fixed.counted = {"job-0"}
        # Default SDK snapshot is a deepcopy of __dict__: ack survives.
        import copy
        revived = FixedQueue()
        revived.__dict__ = copy.deepcopy(fixed.__dict__)
        self.assertEqual(revived.done_counts, {"job-0": 1})
        self.assertEqual(revived.done_status(ctx, "job-0", "0:1"), "mine")


if __name__ == "__main__":
    unittest.main()

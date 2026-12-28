"""Tests for example_lock.py (SDK example 6: lock + fencing)."""

import unittest

from example_lock import (CLIENTS, SETTLE_MS, BuggyLock, FixedLock,
                          measure, no_stale_write, workload)
from sdk import Faults, Machine, Op, search

NO_FAULTS = Faults(drop_p=0.0, duplicate_p=0.0, partition=False,
                   pause=False, crash=False)


class FakeCtx:
    """Minimal ctx for calling handlers directly."""

    def __init__(self, node_id=0, now=1000):
        self.node_id = node_id
        self.request_id = None
        self.client = None
        self._now = now
        self.sent = []
        self.timers = []
        self.features = []

    def now(self):
        return self._now

    def rng(self, label):
        raise AssertionError("lock handlers use no rng")

    def send(self, node, method, *args):
        self.sent.append((node, method, args))

    def after(self, delay_ms, method, *args):
        self.timers.append((delay_ms, method, args))

    def feature(self, name):
        self.features.append(name)


class LockExampleTest(unittest.TestCase):
    def test_fixed_clean_50_seeds(self):
        failures, stale, avg, first = measure(FixedLock, seeds=50)
        self.assertEqual(failures, 0, first)
        self.assertEqual(stale, 0)
        # Liveness: fencing is not "reject everyone". A solid
        # number of writes still lands under the full fault model.
        self.assertGreater(avg, 5)

    def test_buggy_breaks(self):
        failures, stale, avg, _first = measure(BuggyLock, seeds=50)
        self.assertGreater(failures, 25)
        self.assertGreater(stale, 25)  # stale holders overwrite

    def test_search_replay_determinism(self):
        found = search(BuggyLock, workload(), [no_stale_write],
                       seeds=50, settle_ms=SETTLE_MS)
        self.assertIsNotNone(found.seed)
        replay = found.replay()
        self.assertEqual(found.result.trace_hash, replay.trace_hash)
        self.assertFalse(replay.ok)

    def test_same_seed_same_trace(self):
        hashes = []
        for _ in range(2):
            result = Machine(FixedLock, nodes=3, seed=7).run(
                workload(), [no_stale_write], settle_ms=SETTLE_MS)
            hashes.append(result.trace_hash)
            self.assertTrue(result.ok, result.problems)
        self.assertEqual(hashes[0], hashes[1])

    def test_fixed_sequential_clients_all_write_without_faults(self):
        # Clients spaced well past lease+work, no faults: every
        # grant succeeds, tokens increase, every write lands.
        ops = [Op("acquire", args=(f"client-{i}", f"value-{i}", 50),
                  at_ms=i * 300, client=f"client-{i}")
               for i in range(5)]
        result = Machine(FixedLock, nodes=3, seed=0,
                         faults=NO_FAULTS).run(
            ops, [no_stale_write], settle_ms=500)
        self.assertTrue(result.ok, result.problems)
        answers = [h["result"] for h in result.history
                   if h["method"] == "acquire"]
        self.assertEqual(answers, [f"granted token {i + 1}"
                                   for i in range(5)])
        for replica in result.replicas:
            self.assertEqual(
                [entry[0] for entry in replica.write_log],
                [1, 2, 3, 4, 5])
            self.assertEqual(replica.value, "value-4")


class FencingTest(unittest.TestCase):
    def test_stale_token_rejected_by_storage(self):
        node = FixedLock()
        ctx = FakeCtx()
        self.assertEqual(
            node.record_write(ctx, "client-new", "value-new", 7),
            "recorded")
        # The paused holder wakes with its older token: fenced.
        self.assertEqual(
            node.record_write(ctx, "client-old", "value-old", 5),
            "fenced")
        self.assertEqual(node.value, "value-new")
        self.assertIn("fencing-rejected-stale-write", ctx.features)
        # Same token again (duplicate sync) is also rejected.
        self.assertEqual(
            node.sync_write(ctx, "client-new", "value-new", 7),
            "fenced")

    def test_fencing_monotonic_across_crash_restart(self):
        node = FixedLock()
        ctx = FakeCtx(now=1000)
        self.assertEqual(
            node.try_grant(ctx, "client-0", 3, 1150), "granted")
        self.assertEqual(
            node.record_write(ctx, "client-0", "value-0", 3),
            "recorded")
        restarted = FixedLock()
        restarted.restore(node.snapshot())
        # Counter and highest accepted token survive the crash:
        # an old token can neither be re-granted nor written.
        later = FakeCtx(now=2000)
        self.assertEqual(
            restarted.try_grant(later, "client-1", 3, 2150),
            "stale-token")
        self.assertEqual(
            restarted.record_write(later, "client-0", "value-0", 3),
            "fenced")
        self.assertEqual(restarted.value, "value-0")
        # The next real grant must use a higher token, and works.
        self.assertEqual(
            restarted.try_grant(later, "client-1", 4, 2150),
            "granted")
        self.assertEqual(
            restarted.record_write(later, "client-1", "value-1", 4),
            "recorded")
        self.assertEqual(restarted.value, "value-1")

    def test_stale_holder_cannot_release_current_lock(self):
        node = FixedLock()
        ctx = FakeCtx(now=1000)
        node.try_grant(ctx, "client-old", 1, 1150)
        # Lease expires, new holder granted token 2.
        later = FakeCtx(now=1200)
        self.assertEqual(
            node.try_grant(later, "client-new", 2, 1350), "granted")
        # Stale holder finishes and releases: must not unlock.
        self.assertEqual(
            node.release_if_token(later, "client-old", 1), "kept")
        self.assertEqual(node.holder, "client-new")
        self.assertEqual(
            node.release_if_token(later, "client-new", 2),
            "released")
        self.assertIsNone(node.holder)

    def test_buggy_stale_write_overwrites_and_is_caught(self):
        node = BuggyLock()
        ctx = FakeCtx()
        # Newer holder writes first, stale holder writes after:
        # buggy storage accepts both, newest value is lost.
        node.apply_write(ctx, "client-new", "value-new",
                         (200, "client-new"))
        node.apply_write(ctx, "client-old", "value-old",
                         (100, "client-old"))
        self.assertEqual(node.value, "value-old")
        problems = no_stale_write([node], [])
        self.assertTrue(any("stale write" in p for p in problems))
        self.assertTrue(any("overwrote" in p for p in problems))

    def test_buggy_crash_forgets_holder_and_log(self):
        node = BuggyLock()
        ctx = FakeCtx(now=1000)
        self.assertEqual(
            node.acquire(ctx, "client-0", "value-0", 50), "granted")
        node.apply_write(ctx, "client-0", "value-0",
                         (1000, "client-0"))
        restarted = BuggyLock()
        restarted.restore(node.snapshot())
        self.assertEqual(restarted.value, "value-0")  # value kept
        self.assertIsNone(restarted.holder)           # holder lost
        self.assertEqual(restarted.write_log, [])     # log lost


class InvariantTest(unittest.TestCase):
    def test_invariant_catches_out_of_order_tokens(self):
        replica = FixedLock()
        replica.write_log = [(2, "client-1", "value-1"),
                             (1, "client-0", "value-0")]
        replica.value = "value-0"
        problems = no_stale_write([replica], [])
        self.assertTrue(any("stale write" in p for p in problems))

    def test_invariant_clean_log_passes(self):
        replica = FixedLock()
        replica.write_log = [(1, "client-0", "value-0"),
                             (2, "client-1", "value-1")]
        replica.value = "value-1"
        self.assertIsNone(no_stale_write([replica], []))

    def test_workload_shape(self):
        ops = workload()
        self.assertEqual(len(ops), CLIENTS * 2)  # attempt + retry
        clients = {op.args[0] for op in ops}
        self.assertEqual(len(clients), CLIENTS)


if __name__ == "__main__":
    unittest.main()

"""Tests for example_inventory.py (SDK example 5: inventory oversell)."""

import unittest

from example_inventory import (BUYERS, SETTLE_MS, STOCK, BuggyInventory,
                               FixedInventory, confirmed_reservations,
                               measure, no_oversell, workload)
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
        self.features = []

    def now(self):
        return self._now

    def rng(self, label):
        raise AssertionError("inventory handlers use no rng")

    def send(self, node, method, *args):
        self.sent.append((node, method, args))

    def after(self, delay_ms, method, *args):
        pass

    def feature(self, name):
        self.features.append(name)


class InventoryExampleTest(unittest.TestCase):
    def test_fixed_clean_50_seeds(self):
        failures, oversell, double, negative, avg, first = measure(
            FixedInventory, seeds=50)
        self.assertEqual(failures, 0, first)
        self.assertEqual((oversell, double, negative), (0, 0, 0))
        # Liveness: safety is not "confirm nobody". Nearly every
        # unit still sells under the full fault model.
        self.assertGreater(avg, STOCK - 1)

    def test_buggy_breaks(self):
        failures, oversell, _double, negative, avg, _first = measure(
            BuggyInventory, seeds=50)
        self.assertGreater(failures, 25)
        self.assertGreater(oversell, 10)   # more buyers than units
        self.assertGreater(negative, 10)   # stock through zero
        self.assertGreater(avg, STOCK)     # confirms past the stock

    def test_search_replay_determinism(self):
        found = search(BuggyInventory, workload(), [no_oversell],
                       seeds=50, settle_ms=SETTLE_MS)
        self.assertIsNotNone(found.seed)
        replay = found.replay()
        self.assertEqual(found.result.trace_hash, replay.trace_hash)
        self.assertFalse(replay.ok)

    def test_same_seed_same_trace(self):
        hashes = []
        for _ in range(2):
            result = Machine(FixedInventory, nodes=3, seed=7).run(
                workload(), [no_oversell], settle_ms=SETTLE_MS)
            hashes.append(result.trace_hash)
            self.assertTrue(result.ok, result.problems)
        self.assertEqual(hashes[0], hashes[1])


class IdempotencyTest(unittest.TestCase):
    def test_fixed_retry_is_replay_not_second_unit(self):
        # One buyer, three attempts with the same key, no faults:
        # exactly one unit is sold, retries replay the answer.
        ops = [Op("reserve", args=("buyer-0", "key-0"), at_ms=i * 100,
                  node=i % 3) for i in range(3)]
        result = Machine(FixedInventory, nodes=3, seed=0,
                         faults=NO_FAULTS).run(
            ops, [no_oversell], settle_ms=500)
        self.assertTrue(result.ok, result.problems)
        answers = [h["result"] for h in result.history
                   if h["method"] == "reserve"]
        self.assertEqual(answers[0], "confirmed")
        self.assertEqual(answers[1:],
                         ["confirmed (idempotent replay)"] * 2)
        self.assertEqual(confirmed_reservations(result.history),
                         ["key-0"])
        for replica in result.replicas:
            self.assertEqual(replica.stock_left, STOCK - 1)
            self.assertEqual(replica.confirmed_keys(), ["key-0"])

    def test_fixed_sells_exactly_stock_without_faults(self):
        result = Machine(FixedInventory, nodes=3, seed=0,
                         faults=NO_FAULTS).run(
            workload(), [no_oversell], settle_ms=500)
        self.assertTrue(result.ok, result.problems)
        self.assertEqual(
            len(set(confirmed_reservations(result.history))), STOCK)
        for replica in result.replicas:
            self.assertEqual(replica.stock_left, 0)

    def test_buggy_retry_reserves_twice(self):
        node = BuggyInventory()
        ctx = FakeCtx(node_id=0)
        self.assertEqual(node.reserve(ctx, "buyer-0", "key-0"),
                         "confirmed")
        # Same key again: buggy has no idempotency, second unit gone.
        self.assertEqual(node.reserve(ctx, "buyer-0", "key-0"),
                         "confirmed")
        self.assertEqual(node.stock_left, STOCK - 2)
        self.assertEqual(node.confirmed_keys(), ["key-0", "key-0"])


class PersistenceTest(unittest.TestCase):
    def test_fixed_confirmation_survives_crash_restart(self):
        node = FixedInventory()
        node.slots[0] = {"key": "key-0", "token": "0:1",
                         "lease_until": 0, "committed": True}
        restarted = FixedInventory()
        restarted.restore(node.snapshot())
        self.assertEqual(restarted.confirmed_keys(), ["key-0"])
        self.assertEqual(restarted.stock_left, STOCK - 1)
        # The slot is still sold after restart: another buyer
        # cannot hold it, the same buyer replays.
        ctx = FakeCtx(node_id=1)
        self.assertEqual(
            restarted.try_hold(ctx, 0, "key-1", "1:1", 2000), "sold")
        self.assertEqual(
            restarted.try_hold(ctx, 0, "key-0", "1:2", 2000),
            "already-mine")

    def test_buggy_crash_forgets_who_was_confirmed(self):
        node = BuggyInventory()
        ctx = FakeCtx(node_id=0)
        node.reserve(ctx, "buyer-0", "key-0")
        restarted = BuggyInventory()
        restarted.restore(node.snapshot())
        self.assertEqual(restarted.stock_left, STOCK - 1)
        self.assertEqual(restarted.confirmed_keys(), [])  # forgotten

    def test_expired_hold_releases_slot(self):
        node = FixedInventory()
        ctx = FakeCtx(node_id=0, now=1000)
        self.assertEqual(
            node.try_hold(ctx, 0, "key-0", "0:1", 1250), "held")
        # While the lease runs, another buyer is refused...
        self.assertEqual(
            node.try_hold(ctx, 0, "key-1", "1:1", 1250),
            "held-by-other")
        # ...but once it expires uncommitted, the slot is released.
        later = FakeCtx(node_id=1, now=1300)
        self.assertEqual(
            node.try_hold(later, 0, "key-1", "1:1", 1550), "held")
        self.assertIn("hold-expired-released", later.features)
        # The stale holder can no longer commit over the new hold.
        self.assertEqual(
            node.commit_hold(later, 0, "key-0", "0:1"), "not-held")


class InvariantTest(unittest.TestCase):
    def test_invariant_catches_oversell_and_double(self):
        history = [
            {"method": "reserve", "args": (f"buyer-{i}", f"key-{i}"),
             "status": "ok", "result": "confirmed"}
            for i in range(STOCK + 1)]
        history.append(
            {"method": "reserve", "args": ("buyer-0", "key-0"),
             "status": "ok", "result": "confirmed"})
        replicas = [FixedInventory() for _ in range(3)]
        problems = no_oversell(replicas, history)
        self.assertTrue(any("oversold" in p for p in problems))
        self.assertTrue(any("two reservations" in p for p in problems))

    def test_invariant_catches_negative_stock(self):
        replica = BuggyInventory()
        replica.stock = -2
        problems = no_oversell([replica], [])
        self.assertTrue(any("negative" in p for p in problems))

    def test_workload_shape(self):
        ops = workload()
        self.assertEqual(len(ops), BUYERS + 10)
        keys = [op.args[1] for op in ops]
        self.assertEqual(len(set(keys)), BUYERS)  # retries reuse keys


if __name__ == "__main__":
    unittest.main()

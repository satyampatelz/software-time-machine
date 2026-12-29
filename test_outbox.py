"""Tests for example_outbox.py (SDK example 7: transactional outbox)."""

import unittest

from example_outbox import (ORDERS, SETTLE_MS, BuggyOutbox,
                            FixedOutbox, completed_orders,
                            event_id, exactly_once_saga, measure,
                            workload)
from sdk import Faults, Machine, Op, search

NO_FAULTS = Faults(drop_p=0.0, duplicate_p=0.0, partition=False,
                   pause=False, crash=False)


def confirmed_history(*order_ids):
    return [{"method": "place_order", "status": "ok",
             "result": "confirmed", "args": (order_id, 100)}
            for order_id in order_ids]


class FakeCtx:
    """Minimal ctx; with peers, query() dispatches to them."""

    def __init__(self, node_id=0, peers=None, now=1000):
        self.node_id = node_id
        self.peers = peers
        self.request_id = None
        self.client = None
        self._now = now
        self.sent = []
        self.timers = []
        self.features = []

    def now(self):
        return self._now

    def rng(self, label):
        raise AssertionError("outbox handlers use no rng")

    def send(self, node, method, *args):
        self.sent.append((node, method, args))

    def query(self, node, method, *args):
        peer_ctx = FakeCtx(node_id=node, peers=self.peers,
                           now=self._now)
        return getattr(self.peers[node], method)(peer_ctx, *args)

    def reachable_peers(self):
        if self.peers is None:
            return [self.node_id]
        return list(range(len(self.peers)))

    def after(self, delay_ms, method, *args):
        self.timers.append((delay_ms, method, args))

    def feature(self, name):
        self.features.append(name)


def fixed_cluster():
    nodes = [FixedOutbox() for _ in range(3)]
    return nodes, FakeCtx(node_id=0, peers=nodes)


class OutboxExampleTest(unittest.TestCase):
    def test_fixed_clean_50_seeds(self):
        (failures, lost, double, phantom, avg_done,
         avg_confirmed, first) = measure(FixedOutbox, seeds=50)
        self.assertEqual(failures, 0, first)
        self.assertEqual((lost, double, phantom), (0, 0, 0))
        # Liveness: exactly-once is not "confirm nothing". Nearly
        # every order confirms (retry after faults) and completes.
        self.assertGreater(avg_confirmed, ORDERS - 1)
        self.assertGreater(avg_done, ORDERS - 1)

    def test_buggy_breaks(self):
        (failures, lost, double, _phantom, avg_done,
         _confirmed, _first) = measure(BuggyOutbox, seeds=50)
        self.assertGreater(failures, 40)
        self.assertGreater(lost, 25)    # events lost in the gap
        self.assertGreater(double, 25)  # no consumer dedup
        self.assertLess(avg_done, ORDERS - 2)

    def test_search_replay_determinism(self):
        found = search(BuggyOutbox, workload(), [exactly_once_saga],
                       seeds=50, settle_ms=SETTLE_MS)
        self.assertIsNotNone(found.seed)
        replay = found.replay()
        self.assertEqual(found.result.trace_hash, replay.trace_hash)
        self.assertFalse(replay.ok)

    def test_same_seed_same_trace(self):
        hashes = []
        for _ in range(2):
            result = Machine(FixedOutbox, nodes=3, seed=7).run(
                workload(), [exactly_once_saga],
                settle_ms=SETTLE_MS)
            hashes.append(result.trace_hash)
            self.assertTrue(result.ok, result.problems)
        self.assertEqual(hashes[0], hashes[1])

    def test_fixed_all_orders_complete_without_faults(self):
        result = Machine(FixedOutbox, nodes=3, seed=0,
                         faults=NO_FAULTS).run(
            workload(), [exactly_once_saga], settle_ms=SETTLE_MS)
        self.assertTrue(result.ok, result.problems)
        done, confirmed = completed_orders(result.replicas,
                                           result.history)
        self.assertEqual((done, confirmed), (ORDERS, ORDERS))
        for replica in result.replicas:
            self.assertEqual(len(replica.charges), ORDERS)
            self.assertEqual(len(replica.emails), ORDERS)


class BuggySagaTest(unittest.TestCase):
    def test_buggy_crash_between_save_and_publish_loses_event(self):
        node = BuggyOutbox()
        ctx = FakeCtx()
        self.assertEqual(node.place_order(ctx, "order-0", 100),
                         "confirmed")
        # The publish exists only as a pending timer; a crash
        # before it fires restores the order but not the event.
        self.assertEqual(len(ctx.timers), 1)
        restarted = BuggyOutbox()
        restarted.restore(node.snapshot())
        self.assertIn("order-0", restarted.orders)
        problems = exactly_once_saga(
            [restarted], confirmed_history("order-0"))
        self.assertTrue(any("never charged" in p
                            for p in problems))
        self.assertTrue(any("never emailed" in p
                            for p in problems))

    def test_buggy_duplicate_delivery_double_charges(self):
        node = BuggyOutbox()
        ctx = FakeCtx()
        node.orders["order-0"] = 100
        node.charge_event(ctx, "order-0", 100)
        node.charge_event(ctx, "order-0", 100)  # duplicate
        node.email_event(ctx, "order-0")
        node.email_event(ctx, "order-0")         # duplicate
        self.assertEqual(len(node.charges), 2)
        problems = exactly_once_saga(
            [node], confirmed_history("order-0"))
        self.assertTrue(any("charged 2 times" in p
                            for p in problems))
        self.assertTrue(any("emailed 2 times" in p
                            for p in problems))


class FixedSagaTest(unittest.TestCase):
    def test_order_and_outbox_atomic_across_crash(self):
        node = FixedOutbox()
        ctx = FakeCtx()
        self.assertEqual(node.record_order(ctx, event_id("order-0"), "order-0", 100),
                         "recorded")
        restarted = FixedOutbox()
        restarted.restore(node.snapshot())
        # Both or neither: the event cannot be lost in the gap.
        self.assertEqual(restarted.orders, {"order-0": 100})
        self.assertEqual(restarted.outbox,
                         {event_id("order-0"): "order-0"})

    def test_no_quorum_rejects_without_recording(self):
        node = FixedOutbox()
        ctx = FakeCtx(peers=[node])  # minority of one
        self.assertEqual(node.place_order(ctx, "order-0", 100),
                         "rejected: no quorum")
        self.assertEqual(node.orders, {})
        self.assertEqual(node.outbox, {})
        self.assertIn("order-rejected-no-quorum", ctx.features)

    def test_minority_commit_never_delivered(self):
        nodes, ctx = fixed_cluster()
        event = event_id("order-0")
        # Commit round interrupted after one replica: pending +
        # committed on a minority only. Relay must not deliver
        # an order the client was never confirmed for.
        nodes[0].record_order(ctx, event, "order-0", 100)
        nodes[0].commit_order(ctx, event, "order-0", 100)
        nodes[0].relay_once(ctx)
        for node in nodes:
            self.assertEqual(node.charges, {})
            self.assertEqual(node.emails, {})
        # A proper retry commits on a majority and completes.
        self.assertEqual(nodes[0].place_order(ctx, "order-0", 100),
                         "confirmed")
        nodes[0].relay_once(ctx)
        self.assertIsNone(exactly_once_saga(
            nodes, confirmed_history("order-0")))

    def test_retry_and_relay_exactly_once(self):
        nodes, ctx = fixed_cluster()
        self.assertEqual(nodes[0].place_order(ctx, "order-0", 100),
                         "confirmed")
        # Client retry of the same order id: still one event.
        self.assertEqual(nodes[0].place_order(ctx, "order-0", 100),
                         "confirmed")
        nodes[0].relay_once(ctx)
        nodes[0].relay_once(ctx)  # relay retry: dedup absorbs it
        for node in nodes:
            self.assertEqual(len(node.charges), 1)
            self.assertEqual(len(node.emails), 1)
        self.assertIsNone(exactly_once_saga(
            nodes, confirmed_history("order-0")))

    def test_consumer_dedup_persisted_across_crash(self):
        node = FixedOutbox()
        ctx = FakeCtx()
        event = event_id("order-0")
        self.assertEqual(
            node.record_charge(ctx, event, "order-0", 100),
            "recorded")
        restarted = FixedOutbox()
        restarted.restore(node.snapshot())
        # Redelivery after restart is still a duplicate, not a
        # second charge: the dedup record is on disk.
        self.assertEqual(
            restarted.record_charge(ctx, event, "order-0", 100),
            "duplicate")
        self.assertEqual(len(restarted.charges), 1)
        self.assertIn("duplicate-charge-ignored", ctx.features)

    def test_relay_after_crash_completes_pending_event(self):
        nodes, ctx = fixed_cluster()
        nodes[0].place_order(ctx, "order-0", 100)
        # Placer crashes before its relay runs; a surviving
        # majority holder's relay completes the saga.
        restarted = FixedOutbox()
        restarted.restore(nodes[0].snapshot())
        nodes[0] = restarted
        ctx = FakeCtx(node_id=1, peers=nodes)
        nodes[1].relay_once(ctx)
        self.assertIsNone(exactly_once_saga(
            nodes, confirmed_history("order-0")))


class InvariantTest(unittest.TestCase):
    def test_invariant_catches_phantom_effect(self):
        node = FixedOutbox()
        node.charges[event_id("order-x")] = ("order-x", 100)
        problems = exactly_once_saga([node], [])
        self.assertTrue(any("phantom" in p for p in problems))

    def test_invariant_clean_saga_passes(self):
        node = FixedOutbox()
        node.orders["order-0"] = 100
        node.charges[event_id("order-0")] = ("order-0", 100)
        node.emails[event_id("order-0")] = "order-0"
        self.assertIsNone(exactly_once_saga(
            [node], confirmed_history("order-0")))

    def test_workload_shape(self):
        ops = workload()
        self.assertEqual(len(ops), ORDERS * 2)  # attempt + retry
        orders = {op.args[0] for op in ops}
        self.assertEqual(len(orders), ORDERS)


if __name__ == "__main__":
    unittest.main()

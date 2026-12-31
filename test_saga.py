"""Tests for example_saga.py (SDK example 12: saga compensation)."""

import unittest

from example_saga import (SETTLE_MS, TRIPS, BuggySaga, FixedSaga,
                          fail_step, measure, saga_atomicity,
                          workload)
from sdk import Faults, Machine, Op, search

NO_FAULTS = Faults(drop_p=0.0, duplicate_p=0.0, partition=False,
                   pause=False, crash=False)


class FakeCtx:
    """Minimal ctx; with peers, query() dispatches to them."""

    def __init__(self, node_id=0, peers=None, reachable=None):
        self.node_id = node_id
        self.peers = peers
        self._reachable = reachable
        self.request_id = None
        self.client = None
        self.sent = []
        self.timers = []
        self.features = []

    def now(self):
        return 1000

    def rng(self, label):
        raise AssertionError("saga handlers use no rng")

    def send(self, node, method, *args):
        self.sent.append((node, method, args))

    def query(self, node, method, *args):
        peer_ctx = FakeCtx(node_id=node, peers=self.peers,
                           reachable=self._reachable)
        return getattr(self.peers[node], method)(peer_ctx, *args)

    def reachable_peers(self):
        if self._reachable is not None:
            return list(self._reachable)
        if self.peers is None:
            return [self.node_id]
        return list(range(len(self.peers)))

    def after(self, delay_ms, method, *args):
        self.timers.append((delay_ms, method, args))

    def feature(self, name):
        self.features.append(name)


def fixed_cluster():
    nodes = [FixedSaga() for _ in range(3)]
    return nodes, FakeCtx(node_id=0, peers=nodes)


class SagaExampleTest(unittest.TestCase):
    def test_fixed_clean_50_seeds(self):
        failures, orphan, double, avg_finished, avg_booked, \
            first = measure(FixedSaga, seeds=50)
        self.assertEqual(failures, 0, first)
        self.assertEqual((orphan, double), (0, 0))
        # Liveness: nearly every saga finishes, half booked.
        self.assertGreater(avg_finished, TRIPS * 0.9)
        self.assertGreater(avg_booked, TRIPS * 0.4)

    def test_buggy_breaks(self):
        failures, orphan, double, _fin, _booked, _first = \
            measure(BuggySaga, seeds=50)
        self.assertGreater(failures, 40)
        self.assertGreater(double, 40)

    def test_search_replay_determinism(self):
        found = search(BuggySaga, workload(), [saga_atomicity],
                       seeds=200, settle_ms=SETTLE_MS)
        self.assertIsNotNone(found.seed)
        self.assertEqual(found.result.trace_hash,
                         found.replay().trace_hash)

    def test_same_seed_same_trace(self):
        hashes = []
        for _ in range(2):
            result = Machine(FixedSaga, nodes=3, seed=7).run(
                workload(), [saga_atomicity],
                settle_ms=SETTLE_MS)
            self.assertTrue(result.ok, result.problems)
            hashes.append(result.trace_hash)
        self.assertEqual(hashes[0], hashes[1])

    def test_no_faults_booked_and_compensated_exactly(self):
        result = Machine(FixedSaga, nodes=3, seed=0,
                         faults=NO_FAULTS).run(
            workload(), [saga_atomicity], settle_ms=SETTLE_MS)
        self.assertTrue(result.ok, result.problems)
        booked = {h["args"][0] for h in result.history
                  if h["result"] == "booked"}
        compensated = {h["args"][0] for h in result.history
                       if h["result"] == "compensated"}
        self.assertEqual(len(booked), 6)
        self.assertEqual(len(compensated), 6)

    def test_buggy_retry_charges_twice(self):
        node = BuggySaga()
        ctx = FakeCtx()
        node.book_trip(ctx, "trip-0")
        node.book_trip(ctx, "trip-0")  # retry re-runs everything
        flights = [e for e in node.effects
                   if e == ("trip-0", "flight")]
        self.assertEqual(len(flights), 2)

    def test_buggy_duplicate_refund(self):
        node = BuggySaga()
        ctx = FakeCtx()
        node.apply_effect(ctx, "trip-3", "refund")
        node.apply_effect(ctx, "trip-3", "refund")
        self.assertEqual(node.effects.count(("trip-3", "refund")),
                         2)

    def test_fixed_retry_resolves_same_outcome(self):
        nodes, ctx = fixed_cluster()
        self.assertEqual(nodes[0].book_trip(ctx, "trip-0"),
                         "booked")
        self.assertEqual(nodes[0].book_trip(ctx, "trip-0"),
                         "booked")
        for node in nodes:
            self.assertEqual(
                node.effects.count(("trip-0", "charge")), 1)

    def test_fixed_compensation_exactly_once(self):
        nodes, ctx = fixed_cluster()
        # trip-3: card declined -> cancel hotel + flight, no
        # charge, so no refund.
        self.assertEqual(nodes[0].book_trip(ctx, "trip-3"),
                         "compensated")
        self.assertEqual(nodes[0].book_trip(ctx, "trip-3"),
                         "compensated")
        for node in nodes:
            self.assertEqual(
                node.effects.count(("trip-3", "cancel_flight")),
                1)
            self.assertEqual(
                node.effects.count(("trip-3", "cancel_hotel")), 1)
            self.assertNotIn(("trip-3", "refund"), node.effects)
            self.assertNotIn(("trip-3", "charge"), node.effects)

    def test_duplicate_effect_ignored(self):
        node = FixedSaga()
        ctx = FakeCtx()
        self.assertEqual(
            node.apply_effect(ctx, "trip-0", "charge"), "applied")
        self.assertEqual(
            node.apply_effect(ctx, "trip-0", "charge"),
            "duplicate")
        self.assertEqual(len(node.effects), 1)

    def test_compensation_records_step_it_undoes(self):
        # Cancel landing on a replica that never saw the flight
        # must not leave a cancel without a booking.
        node = FixedSaga()
        node.apply_effect(FakeCtx(), "trip-1", "cancel_flight")
        self.assertIn(("trip-1", "flight"), node.effects)
        self.assertIsNone(saga_atomicity([node] * 3, []))

    def test_first_decision_wins(self):
        node = FixedSaga()
        ctx = FakeCtx()
        self.assertEqual(
            node.record_decision(ctx, "trip-0", "compensate"),
            "compensate")
        self.assertEqual(
            node.record_decision(ctx, "trip-0", "booked"),
            "compensate")

    def test_failure_outcome_is_sticky(self):
        node = FixedSaga()
        ctx = FakeCtx()
        node.record_outcome(ctx, "trip-1", "hotel", "failed")
        self.assertEqual(
            node.record_outcome(ctx, "trip-1", "hotel", "ok"),
            "failed")

    def test_no_quorum_rejects_without_recording(self):
        nodes, _ctx = fixed_cluster()
        ctx = FakeCtx(node_id=0, peers=nodes, reachable=[0])
        self.assertEqual(nodes[0].book_trip(ctx, "trip-0"),
                         "rejected: no quorum")
        self.assertEqual(nodes[0].effects, [])
        self.assertEqual(nodes[0].decisions, {})

    def test_recovery_finishes_crashed_coordinator(self):
        nodes, ctx = fixed_cluster()
        # Coordinator logged flight ok + hotel failed on a
        # majority, then crashed before compensating.
        for node in nodes[:2]:
            node.record_outcome(ctx, "trip-1", "flight", "ok")
            node.record_outcome(ctx, "trip-1", "hotel", "failed")
            node.apply_effect(ctx, "trip-1", "flight")
        nodes[0].recovery_tick(FakeCtx(node_id=0, peers=nodes))
        for node in nodes:
            self.assertIn(("trip-1", "cancel_flight"),
                          node.effects)
        self.assertIsNone(saga_atomicity(nodes, []))

    def test_recovery_compensates_effect_without_outcome(self):
        # Regression (seed 79): a replica held the flight effect
        # but not its outcome record; recovery must still
        # cancel it, not call the saga locally terminal.
        nodes, ctx = fixed_cluster()
        for node in nodes:
            node.record_decision(ctx, "trip-9", "compensate")
            node.record_outcome(ctx, "trip-9", "hotel", "failed")
        nodes[2].apply_effect(ctx, "trip-9", "flight")
        nodes[2].recovery_tick(FakeCtx(node_id=2, peers=nodes))
        self.assertIn(("trip-9", "cancel_flight"),
                      nodes[2].effects)

    def test_log_survives_crash(self):
        nodes, ctx = fixed_cluster()
        nodes[0].book_trip(ctx, "trip-0")
        revived = FixedSaga()
        revived.restore(nodes[0].snapshot())
        self.assertEqual(revived.decisions["trip-0"], "booked")
        self.assertEqual(revived.effects, nodes[0].effects)

    def test_invariant_units(self):
        booked = FixedSaga()
        for effect in ("flight", "hotel", "charge"):
            booked.effects.append(("trip-0", effect))
        self.assertIsNone(saga_atomicity([booked] * 3, []))
        orphan = FixedSaga()
        orphan.effects.append(("trip-0", "charge"))
        problems = saga_atomicity([orphan] * 3, [])
        self.assertTrue(any("orphan" in p for p in problems))
        double = FixedSaga()
        double.effects += [("trip-0", "refund")] * 2
        problems = saga_atomicity([double] * 3, [])
        self.assertTrue(any("twice" in p for p in problems))

    def test_workload_shape(self):
        ops = workload()
        self.assertEqual(len(ops), TRIPS * 2)
        self.assertEqual(
            sum(1 for i in range(TRIPS) if fail_step(i)), 6)
        self.assertTrue(all(isinstance(op, Op) for op in ops))


if __name__ == "__main__":
    unittest.main()

"""Tests for example_breaker.py (SDK example 13: circuit
breaker + retry storm)."""

import unittest

from example_breaker import (BUDGET, DOWN_END_MS, REQUESTS,
                             RECOVERY_FROM, SETTLE_MS,
                             BuggyBreaker, FixedBreaker,
                             breaker_safety, downstream_down,
                             measure, window_of, workload)
from sdk import Faults, Machine, search

NO_FAULTS = Faults(drop_p=0.0, duplicate_p=0.0, partition=False,
                   pause=False, crash=False)


class FakeCtx:
    """Minimal ctx; with peers, query() dispatches to them."""

    def __init__(self, node_id=0, peers=None, reachable=None,
                 now=1000):
        self.node_id = node_id
        self.peers = peers
        self._reachable = reachable
        self._now = now
        self.request_id = None
        self.client = None
        self.sent = []
        self.timers = []
        self.features = []

    def now(self):
        return self._now

    def rng(self, label):
        raise AssertionError("breaker handlers use no rng")

    def send(self, node, method, *args):
        self.sent.append((node, method, args))

    def query(self, node, method, *args):
        peer_ctx = FakeCtx(node_id=node, peers=self.peers,
                           reachable=self._reachable,
                           now=self._now)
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


def fixed_cluster(now=1000):
    nodes = [FixedBreaker() for _ in range(3)]
    return nodes, FakeCtx(node_id=0, peers=nodes, now=now)


def open_breaker(nodes, opened_at=400, epoch=1):
    state = {"epoch": epoch, "state": "open",
             "opened_at": opened_at, "probe_holder": None,
             "probe_request": None, "probe_at": -10 ** 9}
    for node in nodes:
        node.breaker = dict(state)


class BreakerExampleTest(unittest.TestCase):
    def test_fixed_clean_50_seeds(self):
        failures, overload, double, probes, _calls, avg_max, \
            avg_recovery, first = measure(FixedBreaker, seeds=50)
        self.assertEqual(failures, 0, first)
        self.assertEqual((overload, double, probes), (0, 0, 0))
        self.assertLessEqual(avg_max, BUDGET)
        # Liveness: most post-recovery requests succeed.
        self.assertGreater(avg_recovery,
                           (REQUESTS - RECOVERY_FROM) * 0.7)

    def test_buggy_breaks(self):
        failures, overload, double, probes, _calls, avg_max, \
            _rec, _first = measure(BuggyBreaker, seeds=50)
        self.assertGreater(failures, 40)
        self.assertGreater(overload, 40)
        self.assertGreater(double, 40)
        self.assertGreater(avg_max, BUDGET)

    def test_search_replay_determinism(self):
        found = search(BuggyBreaker, workload(),
                       [breaker_safety], seeds=200,
                       settle_ms=SETTLE_MS)
        self.assertIsNotNone(found.seed)
        self.assertEqual(found.result.trace_hash,
                         found.replay().trace_hash)

    def test_same_seed_same_trace(self):
        hashes = []
        for _ in range(2):
            result = Machine(FixedBreaker, nodes=3, seed=7).run(
                workload(), [breaker_safety],
                settle_ms=SETTLE_MS)
            self.assertTrue(result.ok, result.problems)
            hashes.append(result.trace_hash)
        self.assertEqual(hashes[0], hashes[1])

    def test_no_faults_recovers_fully(self):
        result = Machine(FixedBreaker, nodes=3, seed=0,
                         faults=NO_FAULTS).run(
            workload(), [breaker_safety], settle_ms=SETTLE_MS)
        self.assertTrue(result.ok, result.problems)
        recovered = {h["args"][0] for h in result.history
                     if str(h["result"]).startswith("ok")
                     and int(h["args"][0].split("-")[1])
                     >= RECOVERY_FROM}
        self.assertEqual(len(recovered),
                         REQUESTS - RECOVERY_FROM)
        calls = [e for r in result.replicas for e in r.executed]
        probes = [e for e in calls if e[2] == "probe"]
        self.assertTrue(probes)  # half-open really happened
        self.assertEqual(len({e[3] for e in probes}),
                         len(probes))  # one per epoch

    def test_buggy_retry_executes_twice(self):
        node = BuggyBreaker()
        ctx = FakeCtx(now=100)  # downstream healthy
        self.assertEqual(node.call(ctx, "req-0"), "ok")
        self.assertEqual(node.call(ctx, "req-0"), "ok")
        self.assertEqual(len(node.executed), 2)

    def test_buggy_all_nodes_probe_same_epoch(self):
        nodes = [BuggyBreaker() for _ in range(3)]
        for index, node in enumerate(nodes):
            node.state = "open"
            node.opened_at = 400
            ctx = FakeCtx(node_id=index, now=700)
            node.call(ctx, f"req-{index}")
        problems = breaker_safety(nodes, [])
        self.assertTrue(any("probes in half-open epoch 1" in p
                            for p in problems), problems)

    def test_buggy_crash_forgets_open_breaker(self):
        node = BuggyBreaker()
        node.state = "open"
        node.opened_at = 400
        node.restore(node.snapshot())
        self.assertEqual(node.state, "closed")
        ctx = FakeCtx(now=450)  # downstream down, breaker shut
        self.assertEqual(node.call(ctx, "req-9"),
                         "failed: downstream")
        self.assertEqual(len(node.executed), 1)

    def test_fixed_dedup_retry(self):
        nodes, ctx = fixed_cluster(now=100)
        self.assertEqual(nodes[0].call(ctx, "req-0"), "ok")
        ctx2 = FakeCtx(node_id=1, peers=nodes, now=150)
        self.assertEqual(nodes[1].call(ctx2, "req-0"),
                         "rejected: duplicate")
        calls = [e for n in nodes for e in n.executed]
        self.assertEqual(len(calls), 1)

    def test_fixed_fail_fast_while_open(self):
        nodes, ctx = fixed_cluster(now=500)
        open_breaker(nodes, opened_at=400)
        self.assertEqual(nodes[0].call(ctx, "req-9"),
                         "rejected: breaker open")
        self.assertEqual(
            [e for n in nodes for e in n.executed], [])

    def test_fixed_single_probe_claim(self):
        nodes, ctx = fixed_cluster(now=1100)
        open_breaker(nodes, opened_at=400)
        # First gateway claims the probe and executes it
        # (downstream still down: probe fails, re-opens).
        self.assertEqual(nodes[0].call(ctx, "req-20"),
                         "failed: downstream")
        probes = [e for n in nodes for e in n.executed
                  if e[2] == "probe"]
        self.assertEqual(len(probes), 1)
        # Breaker re-opened in a new epoch: next request
        # fails fast instead of probing again.
        ctx2 = FakeCtx(node_id=1, peers=nodes, now=1150)
        self.assertEqual(nodes[1].call(ctx2, "req-21"),
                         "rejected: breaker open")
        probes = [e for n in nodes for e in n.executed
                  if e[2] == "probe"]
        self.assertEqual(len(probes), 1)

    def test_fixed_probe_success_closes(self):
        nodes, ctx = fixed_cluster(now=DOWN_END_MS + 50)
        open_breaker(nodes, opened_at=1100)
        self.assertEqual(nodes[0].call(ctx, "req-24"),
                         "ok (probe)")
        self.assertTrue(all(n.breaker["state"] == "closed"
                            for n in nodes))
        ctx2 = FakeCtx(node_id=2, peers=nodes,
                       now=DOWN_END_MS + 100)
        self.assertEqual(nodes[2].call(ctx2, "req-25"), "ok")

    def test_fixed_claimed_probe_blocks_others(self):
        nodes, _ctx = fixed_cluster(now=1200)
        claim = {"epoch": 2, "state": "half-open",
                 "opened_at": 400, "probe_holder": 0,
                 "probe_request": "req-20", "probe_at": 1100}
        for node in nodes[:2]:  # majority holds the claim
            node.breaker = dict(claim)
        ctx = FakeCtx(node_id=1, peers=nodes, now=1200)
        self.assertEqual(nodes[1].call(ctx, "req-21"),
                         "rejected: probe in flight")
        self.assertEqual(
            [e for n in nodes for e in n.executed], [])

    def test_fixed_budget_cap(self):
        nodes, ctx = fixed_cluster(now=100)
        window = window_of(100)
        for node in nodes:
            node.reservations[window] = [
                f"req-{i}" for i in range(BUDGET)]
        self.assertEqual(nodes[0].call(ctx, "req-99"),
                         "rejected: retry budget exhausted")
        self.assertEqual(
            [e for n in nodes for e in n.executed], [])

    def test_fixed_no_quorum_no_call(self):
        nodes, _ctx = fixed_cluster(now=100)
        ctx = FakeCtx(node_id=0, peers=nodes, reachable=[0],
                      now=100)
        self.assertEqual(nodes[0].call(ctx, "req-0"),
                         "rejected: no quorum")
        self.assertEqual(
            [e for n in nodes for e in n.executed], [])
        self.assertEqual(nodes[0].reservations, {})

    def test_fixed_state_survives_crash(self):
        nodes, ctx = fixed_cluster(now=100)
        self.assertEqual(nodes[0].call(ctx, "req-0"), "ok")
        revived = FixedBreaker()
        revived.restore(nodes[0].snapshot())
        self.assertIn("req-0", revived.outcomes)
        self.assertEqual(revived.breaker, nodes[0].breaker)
        self.assertEqual(len(revived.executed), 1)

    def test_fixed_old_epoch_never_regresses(self):
        nodes, ctx = fixed_cluster()
        open_breaker(nodes, opened_at=400, epoch=3)
        stale = {"epoch": 2, "state": "closed",
                 "opened_at": 0, "probe_holder": None,
                 "probe_request": None, "probe_at": 0}
        stored = nodes[0].record_breaker(ctx, stale)
        self.assertEqual(stored["epoch"], 3)
        self.assertEqual(nodes[0].breaker["state"], "open")

    def test_invariant_units(self):
        class Replica:
            def __init__(self, executed):
                self.executed = executed

        clean = [Replica([(0, "req-0", "call", 0, True, 0),
                          (1, "req-1", "probe", 2, True, 600)])]
        self.assertIsNone(breaker_safety(clean, []))
        overload = [Replica([(0, f"req-{i}", "call", 0, True, i)
                             for i in range(BUDGET + 1)])]
        self.assertTrue(any("overload" in p for p in
                            breaker_safety(overload, [])))
        double = [Replica([(0, "req-0", "call", 0, True, 0),
                           (0, "req-0", "call", 0, True, 10)])]
        self.assertTrue(any("executed downstream" in p
                            for p in breaker_safety(double, [])))
        probes = [Replica([(1, "req-0", "probe", 2, False, 600),
                           (1, "req-1", "probe", 2, False, 610)])]
        self.assertTrue(any("probes in half-open" in p
                            for p in breaker_safety(probes, [])))

    def test_workload_shape(self):
        ops = workload()
        self.assertEqual(len(ops), REQUESTS * 3)
        ids = [op.args[0] for op in ops]
        for i in range(REQUESTS):
            self.assertEqual(ids.count(f"req-{i}"), 3)
        self.assertFalse(downstream_down(0))
        self.assertTrue(downstream_down(1000))
        self.assertFalse(downstream_down(DOWN_END_MS))


if __name__ == "__main__":
    unittest.main()

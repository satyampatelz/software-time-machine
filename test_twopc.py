"""Tests for example_twopc.py (SDK example 10: two-phase commit)."""

import unittest

from example_twopc import (INITIAL_A, INITIAL_B, SETTLE_MS, TOTAL,
                           TRANSFERS, BuggyTwoPhaseCommit,
                           FixedTwoPhaseCommit, amount_of,
                           atomic_transfer, measure, workload)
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
        raise AssertionError("twopc handlers use no rng")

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
    nodes = [FixedTwoPhaseCommit() for _ in range(3)]
    return nodes, FakeCtx(node_id=0, peers=nodes)


class TwoPhaseCommitExampleTest(unittest.TestCase):
    def test_fixed_clean_50_seeds(self):
        failures, partial, double, total, avg_committed, first = \
            measure(FixedTwoPhaseCommit, seeds=50)
        self.assertEqual(failures, 0, first)
        self.assertEqual((partial, double, total), (0, 0, 0))
        # Liveness: safety is not "commit nobody" -- nearly every
        # transfer commits despite the fault model.
        self.assertGreater(avg_committed, TRANSFERS * 0.9)

    def test_buggy_breaks(self):
        failures, partial, double, total, _committed, _first = \
            measure(BuggyTwoPhaseCommit, seeds=50)
        self.assertGreater(failures, 40)
        self.assertGreater(partial, 40)
        self.assertGreater(total, 40)

    def test_search_replay_determinism(self):
        found = search(BuggyTwoPhaseCommit, workload(),
                       [atomic_transfer], seeds=200,
                       settle_ms=SETTLE_MS)
        self.assertIsNotNone(found.seed)
        self.assertEqual(found.result.trace_hash,
                         found.replay().trace_hash)

    def test_same_seed_same_trace(self):
        hashes = []
        for _ in range(2):
            result = Machine(FixedTwoPhaseCommit, nodes=3,
                             seed=7).run(workload(),
                                         [atomic_transfer],
                                         settle_ms=SETTLE_MS)
            self.assertTrue(result.ok, result.problems)
            hashes.append(result.trace_hash)
        self.assertEqual(hashes[0], hashes[1])

    def test_no_faults_all_commit_exactly_once(self):
        result = Machine(FixedTwoPhaseCommit, nodes=3, seed=0,
                         faults=NO_FAULTS).run(
                             workload(), [atomic_transfer],
                             settle_ms=SETTLE_MS)
        self.assertTrue(result.ok, result.problems)
        moved = sum(amount_of(i) for i in range(TRANSFERS))
        for replica in result.replicas:
            self.assertEqual(replica.balance_a, INITIAL_A - moved)
            self.assertEqual(replica.balance_b, INITIAL_B + moved)
            self.assertEqual(len(replica.applied), TRANSFERS)

    def test_buggy_retry_debits_twice(self):
        node = BuggyTwoPhaseCommit()
        ctx = FakeCtx()
        self.assertEqual(node.transfer(ctx, "txn-0", 50),
                         "committed")
        # Retry before the credit timer fires: no dedup, so the
        # debit side runs again for the same transaction id.
        self.assertEqual(node.transfer(ctx, "txn-0", 50),
                         "committed")
        self.assertEqual(node.debits, ["txn-0", "txn-0"])
        self.assertEqual(node.balance_a, INITIAL_A - 100)
        self.assertEqual(node.credits, [])

    def test_buggy_crash_between_debit_and_credit(self):
        node = BuggyTwoPhaseCommit()
        ctx = FakeCtx()
        node.transfer(ctx, "txn-0", 50)
        # Crash before credit_step: balances survive, the credit
        # timer and the applied log do not. Money vanished.
        restarted = BuggyTwoPhaseCommit()
        restarted.restore(node.snapshot())
        self.assertEqual(restarted.balance_a, INITIAL_A - 50)
        self.assertEqual(restarted.balance_b, INITIAL_B)
        self.assertNotEqual(
            restarted.balance_a + restarted.balance_b, TOTAL)

    def test_fixed_retry_resolves_same_decision(self):
        nodes, ctx = fixed_cluster()
        self.assertEqual(nodes[0].transfer(ctx, "txn-0", 50),
                         "committed")
        # Retry on another coordinator: same decision, no second
        # application on any replica.
        ctx1 = FakeCtx(node_id=1, peers=nodes)
        self.assertEqual(nodes[1].transfer(ctx1, "txn-0", 50),
                         "committed")
        for node in nodes:
            self.assertEqual(node.applied, ["txn-0"])
            self.assertEqual(node.balance_a, INITIAL_A - 50)
            self.assertEqual(node.balance_b, INITIAL_B + 50)

    def test_duplicate_commit_applies_once(self):
        nodes, ctx = fixed_cluster()
        node = nodes[0]
        self.assertEqual(node.apply_commit(ctx, "txn-0", 50),
                         "applied")
        self.assertEqual(node.apply_commit(ctx, "txn-0", 50),
                         "duplicate")
        self.assertEqual(node.balance_a, INITIAL_A - 50)
        self.assertEqual(node.balance_b, INITIAL_B + 50)

    def test_prepare_vote_no_when_insufficient(self):
        node = FixedTwoPhaseCommit()
        ctx = FakeCtx()
        self.assertEqual(node.prepare(ctx, "txn-big", INITIAL_A + 1),
                         "no")
        self.assertEqual(node.prepared, {})
        # Holds count against available balance: two prepares that
        # together exceed shard A cannot both vote yes.
        self.assertEqual(node.prepare(ctx, "txn-1", INITIAL_A - 10),
                         "yes")
        self.assertEqual(node.prepare(ctx, "txn-2", 50), "no")
        # Duplicate prepare is the same vote, not a second hold.
        self.assertEqual(node.prepare(ctx, "txn-1", INITIAL_A - 10),
                         "yes")
        self.assertEqual(len(node.prepared), 1)

    def test_first_decision_wins(self):
        node = FixedTwoPhaseCommit()
        ctx = FakeCtx()
        self.assertEqual(
            node.record_decision(ctx, "txn-0", 50, "abort"),
            "abort")
        self.assertEqual(
            node.record_decision(ctx, "txn-0", 50, "commit"),
            "abort")
        # An aborted transaction can never be applied afterwards.
        self.assertEqual(node.apply_commit(ctx, "txn-0", 50),
                         "conflict")
        self.assertEqual(node.balance_a, INITIAL_A)

    def test_no_quorum_rejects_without_recording(self):
        nodes, _ctx = fixed_cluster()
        ctx = FakeCtx(node_id=0, peers=nodes, reachable=[0])
        self.assertEqual(nodes[0].transfer(ctx, "txn-0", 50),
                         "rejected: no quorum")
        for node in nodes:
            self.assertEqual(node.prepared, {})
            self.assertEqual(node.decisions, {})
            self.assertEqual(node.applied, [])
            self.assertEqual(node.balance_a, INITIAL_A)

    def test_recovery_finishes_crashed_coordinator(self):
        nodes, ctx = fixed_cluster()
        # Coordinator prepared and majority-logged commit, then
        # crashed before applying anywhere.
        for node in nodes[:2]:
            self.assertEqual(node.prepare(ctx, "txn-0", 50), "yes")
            self.assertEqual(
                node.record_decision(ctx, "txn-0", 50, "commit"),
                "commit")
        self.assertTrue(all(not n.applied for n in nodes))
        # A survivor's recovery tick adopts the decision onto a
        # majority and drives the apply to every replica.
        nodes[1].recovery_tick(FakeCtx(node_id=1, peers=nodes))
        for node in nodes:
            self.assertEqual(node.applied, ["txn-0"])
            self.assertEqual(node.balance_a, INITIAL_A - 50)
            self.assertEqual(node.balance_b, INITIAL_B + 50)

    def test_recovery_never_applies_minority_decision(self):
        nodes, ctx = fixed_cluster()
        # Only one replica holds a commit decision; the majority
        # decision is abort. Recovery on the minority holder must
        # discover the winner and drive abort, never apply.
        nodes[0].record_decision(ctx, "txn-0", 50, "commit")
        for node in nodes[1:]:
            node.record_decision(ctx, "txn-0", 50, "abort")
        nodes[0].recovery_tick(FakeCtx(node_id=0, peers=nodes))
        for node in nodes:
            self.assertEqual(node.applied, [])
            self.assertEqual(node.balance_a, INITIAL_A)
            self.assertEqual(node.balance_b, INITIAL_B)

    def test_decision_and_prepare_survive_crash(self):
        node = FixedTwoPhaseCommit()
        ctx = FakeCtx()
        node.prepare(ctx, "txn-0", 50)
        node.record_decision(ctx, "txn-0", 50, "commit")
        restarted = FixedTwoPhaseCommit()
        restarted.restore(node.snapshot())
        self.assertEqual(restarted.prepared, {"txn-0": 50})
        self.assertEqual(restarted.decisions,
                         {"txn-0": ("commit", 50)})
        # The restarted participant still applies exactly once.
        self.assertEqual(
            restarted.apply_commit(ctx, "txn-0", 50), "applied")
        self.assertEqual(
            restarted.apply_commit(ctx, "txn-0", 50), "duplicate")

    def test_invariant_units(self):
        nodes, ctx = fixed_cluster()
        nodes[0].transfer(ctx, "txn-0", 50)
        history = [{"method": "transfer", "status": "ok",
                    "result": "committed", "args": ("txn-0", 50)}]
        self.assertIsNone(atomic_transfer(nodes, history))
        # Told aborted but applied: caught.
        history[0]["result"] = "aborted"
        problems = atomic_transfer(nodes, history)
        self.assertTrue(any("aborted" in p for p in problems))
        # Partial on a buggy replica: caught.
        buggy = [BuggyTwoPhaseCommit() for _ in range(3)]
        buggy[0].transfer(FakeCtx(), "txn-1", 50)
        problems = atomic_transfer(buggy, [])
        self.assertTrue(any("partial" in p for p in problems))
        self.assertTrue(any("total" in p for p in problems))

    def test_workload_shape(self):
        ops = workload()
        self.assertEqual(len(ops), TRANSFERS * 2)
        ids = [op.args[0] for op in ops]
        for i in range(TRANSFERS):
            self.assertEqual(ids.count(f"txn-{i}"), 2)
        self.assertTrue(all(op.method == "transfer" for op in ops))


if __name__ == "__main__":
    unittest.main()

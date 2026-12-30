"""Tests for example_session.py (SDK example 11: revocation)."""

import unittest

from example_session import (ATTACKER_REQUESTS, LEGIT_REQUESTS,
                             SETTLE_MS, USERS, BuggyAuth,
                             FixedAuth, accepted_requests,
                             acked_revokes, measure,
                             no_revoked_token_accepted, workload)
from sdk import Faults, Machine, search

NO_FAULTS = Faults(drop_p=0.0, duplicate_p=0.0, partition=False,
                   pause=False, crash=False)
USER = "user-0"


class FakeCtx:
    """Minimal ctx; with peers, query() dispatches to them."""

    def __init__(self, node_id=0, peers=None):
        self.node_id = node_id
        self.peers = peers
        self.request_id = None
        self.client = None
        self.sent = []
        self.features = []

    def now(self):
        return 1000

    def rng(self, label):
        raise AssertionError("auth handlers use no rng")

    def send(self, node, method, *args):
        self.sent.append((node, method, args))

    def query(self, node, method, *args):
        peer_ctx = FakeCtx(node_id=node, peers=self.peers)
        return getattr(self.peers[node], method)(peer_ctx, *args)

    def reachable_peers(self):
        if self.peers is None:
            return [self.node_id]
        return list(range(len(self.peers)))

    def after(self, delay_ms, method, *args):
        raise AssertionError("auth handlers set no timers")

    def feature(self, name):
        self.features.append(name)


def fixed_cluster():
    nodes = [FixedAuth() for _ in range(3)]
    return nodes, FakeCtx(node_id=0, peers=nodes)


def history_entry(method, result, invoke_at, response_at,
                  user=USER, client=None):
    return {"method": method, "status": "ok", "result": result,
            "invoke_at": invoke_at, "response_at": response_at,
            "client": client or user, "args": (user, 1)}


class SessionExampleTest(unittest.TestCase):
    def test_fixed_clean_50_seeds(self):
        failures, revoked, avg_legit, _att, _rev, first = \
            measure(FixedAuth, seeds=50)
        self.assertEqual(failures, 0, first)
        self.assertEqual(revoked, 0)
        # Liveness: safety is not "refuse everyone" -- most
        # legit current-epoch requests still get in.
        self.assertGreater(avg_legit, LEGIT_REQUESTS * 0.7)

    def test_buggy_breaks(self):
        failures, revoked, _legit, avg_attacker, _rev, _first = \
            measure(BuggyAuth, seeds=50)
        self.assertGreater(failures, 40)
        self.assertGreater(revoked, 40)
        self.assertGreater(avg_attacker, 3)

    def test_search_replay_determinism(self):
        found = search(BuggyAuth, workload(),
                       [no_revoked_token_accepted], seeds=50,
                       settle_ms=SETTLE_MS)
        self.assertIsNotNone(found.seed)
        replay = found.replay()
        self.assertEqual(found.result.trace_hash,
                         replay.trace_hash)
        self.assertFalse(replay.ok)

    def test_same_seed_same_trace(self):
        hashes = []
        for _ in range(2):
            result = Machine(FixedAuth, nodes=3, seed=7).run(
                workload(), [no_revoked_token_accepted],
                settle_ms=SETTLE_MS)
            hashes.append(result.trace_hash)
            self.assertTrue(result.ok, result.problems)
        self.assertEqual(hashes[0], hashes[1])

    def test_fixed_without_faults(self):
        result = Machine(FixedAuth, nodes=3, seed=0,
                         faults=NO_FAULTS).run(
            workload(), [no_revoked_token_accepted],
            settle_ms=SETTLE_MS)
        self.assertTrue(result.ok, result.problems)
        accepted = accepted_requests(result.history)
        self.assertEqual(
            sum(1 for c, *_ in accepted
                if c.endswith("-legit")), LEGIT_REQUESTS)
        # Every stolen-token request after an acked logout is
        # refused; none slips through even the async window.
        self.assertEqual(
            sum(1 for c, *_ in accepted
                if c.endswith("-attacker")), 0)
        self.assertEqual(len(acked_revokes(result.history)),
                         USERS * 2)


class BuggyAuthTest(unittest.TestCase):
    def test_lost_revoke_broadcast_token_still_works(self):
        revoker, peer = BuggyAuth(), BuggyAuth()
        peer.login(FakeCtx(node_id=1), USER, 1)
        self.assertEqual(
            revoker.revoke(FakeCtx(node_id=0), USER, 2),
            "revoked epoch2")
        # The broadcast to `peer` is lost: it never heard about
        # the logout, so the stolen epoch1 token still works.
        self.assertEqual(
            peer.request(FakeCtx(node_id=1), USER, 1),
            "accepted epoch1")

    def test_delayed_old_login_resurrects_token(self):
        node = BuggyAuth()
        ctx = FakeCtx()
        node.revoke(ctx, USER, 2)
        self.assertEqual(node.request(ctx, USER, 1),
                         "rejected: revoked")
        # A delayed duplicate of the epoch1 login broadcast
        # rewinds the local epoch: token resurrected.
        node.apply_login(ctx, USER, 1)
        self.assertEqual(node.request(ctx, USER, 1),
                         "accepted epoch1")

    def test_delayed_old_revoke_regresses_epoch(self):
        node = BuggyAuth()
        ctx = FakeCtx()
        node.revoke(ctx, USER, 3)
        self.assertEqual(node.request(ctx, USER, 2),
                         "rejected: revoked")
        node.apply_revoke(ctx, USER, 2)
        self.assertEqual(node.request(ctx, USER, 2),
                         "accepted epoch2")

    def test_crash_forgets_revocation(self):
        node = BuggyAuth()
        node.revoke(FakeCtx(), USER, 2)
        restarted = BuggyAuth()
        restarted.restore(node.snapshot())
        self.assertEqual(
            restarted.request(FakeCtx(), USER, 1),
            "accepted epoch1")


class FixedAuthTest(unittest.TestCase):
    def test_revoke_then_any_node_rejects_old_token(self):
        nodes, ctx = fixed_cluster()
        self.assertEqual(nodes[0].login(ctx, USER, 1),
                         "token epoch1")
        self.assertEqual(nodes[0].revoke(ctx, USER, 2),
                         "revoked epoch2")
        for node_id, node in enumerate(nodes):
            node_ctx = FakeCtx(node_id=node_id, peers=nodes)
            self.assertEqual(node.request(node_ctx, USER, 1),
                             "rejected: revoked")
        # Fresh login at the new epoch works everywhere.
        self.assertEqual(nodes[1].login(
            FakeCtx(node_id=1, peers=nodes), USER, 2),
            "token epoch2")
        for node_id, node in enumerate(nodes):
            node_ctx = FakeCtx(node_id=node_id, peers=nodes)
            self.assertEqual(node.request(node_ctx, USER, 2),
                             "accepted epoch2")

    def test_old_epoch_login_superseded(self):
        nodes, ctx = fixed_cluster()
        nodes[0].revoke(ctx, USER, 2)
        self.assertEqual(nodes[0].login(ctx, USER, 1),
                         "rejected: superseded")
        self.assertIn("login-superseded-rejected", ctx.features)

    def test_unknown_token_rejected(self):
        nodes, ctx = fixed_cluster()
        # Epoch never issued by any login: forged/future token.
        self.assertEqual(nodes[0].request(ctx, USER, 9),
                         "rejected: unknown token")

    def test_no_quorum_request_refused(self):
        node = FixedAuth()
        node.min_epoch[USER] = 1
        node.sessions.append([USER, 1])
        ctx = FakeCtx(peers=[node])  # minority of one
        self.assertEqual(node.request(ctx, USER, 1),
                         "rejected: no quorum")
        self.assertIn("request-rejected-no-quorum", ctx.features)

    def test_no_quorum_revoke_rejected_without_recording(self):
        node = FixedAuth()
        ctx = FakeCtx(peers=[node])
        self.assertEqual(node.revoke(ctx, USER, 2),
                         "rejected: no quorum")
        self.assertEqual(node.min_epoch.get(USER, 1), 1)
        self.assertIn("revoke-rejected-no-quorum", ctx.features)

    def test_epoch_and_session_persist_across_crash(self):
        nodes, ctx = fixed_cluster()
        nodes[0].login(ctx, USER, 2)
        nodes[0].revoke(ctx, USER, 2)
        restarted = FixedAuth()
        restarted.restore(nodes[0].snapshot())
        nodes[0] = restarted
        node_ctx = FakeCtx(node_id=0, peers=nodes)
        self.assertEqual(nodes[0].request(node_ctx, USER, 1),
                         "rejected: revoked")
        self.assertEqual(nodes[0].request(node_ctx, USER, 2),
                         "accepted epoch2")

    def test_old_epoch_cannot_regress_replica(self):
        nodes, ctx = fixed_cluster()
        nodes[0].revoke(ctx, USER, 3)
        # Delayed/duplicated older revoke: acked as superseded,
        # but no replica's epoch moves backwards.
        nodes[0].revoke(ctx, USER, 2)
        for node in nodes:
            self.assertEqual(node.min_epoch[USER], 3)

    def test_request_read_repairs_stale_replica(self):
        nodes, _ctx = fixed_cluster()
        # Majority (0+1) recorded logout epoch2; node 2 stale.
        for node in nodes[:2]:
            node.min_epoch[USER] = 2
            node.sessions.append([USER, 2])
        ctx = FakeCtx(node_id=2, peers=nodes)
        self.assertEqual(nodes[2].request(ctx, USER, 1),
                         "rejected: revoked")
        self.assertEqual(nodes[2].min_epoch[USER], 2)
        self.assertIn("stale-epoch-repaired", ctx.features)
        self.assertIn("revoked-token-rejected", ctx.features)


class InvariantTest(unittest.TestCase):
    def test_invariant_catches_revoked_token(self):
        history = [
            history_entry("revoke", "revoked epoch2", 100, 110),
            history_entry("request", "accepted epoch1", 200, 210,
                          client=f"{USER}-attacker"),
        ]
        problems = no_revoked_token_accepted([], history)
        self.assertTrue(any("revoked token accepted" in p
                            for p in problems))

    def test_invariant_clean_history_passes(self):
        history = [
            history_entry("revoke", "revoked epoch2", 100, 110),
            # Concurrent with the logout: epoch1 still legal.
            history_entry("request", "accepted epoch1", 105, 115,
                          client=f"{USER}-attacker"),
            history_entry("request", "accepted epoch2", 200, 210,
                          client=f"{USER}-legit"),
            history_entry("request", "rejected: revoked",
                          300, 310,
                          client=f"{USER}-attacker"),
            # Another user's logout does not revoke this user.
            history_entry("revoke", "revoked epoch5", 100, 110,
                          user="user-9"),
        ]
        self.assertIsNone(
            no_revoked_token_accepted([], history))

    def test_workload_shape(self):
        ops = workload()
        self.assertEqual(
            sum(1 for op in ops if op.method == "revoke"),
            USERS * 2)
        self.assertEqual(
            sum(1 for op in ops
                if op.client.endswith("-legit")),
            LEGIT_REQUESTS)
        self.assertEqual(
            sum(1 for op in ops
                if op.client.endswith("-attacker")),
            ATTACKER_REQUESTS)
        self.assertEqual(LEGIT_REQUESTS, ATTACKER_REQUESTS)


if __name__ == "__main__":
    unittest.main()

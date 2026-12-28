"""Tests for example_election.py (SDK example 4: leader election)."""

import random
import unittest

from example_election import (BuggyElection, FixedElection, SETTLE_MS,
                              election_safety, leader_claims, measure,
                              workload)
from sdk import Machine, search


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
        return random.Random(0)

    def send(self, node, method, *args):
        self.sent.append((node, method, args))

    def after(self, delay_ms, method, *args):
        pass

    def feature(self, name):
        self.features.append(name)


class ElectionExampleTest(unittest.TestCase):
    def test_fixed_clean_50_seeds(self):
        failures, split, no_majority, first = measure(
            FixedElection, seeds=50)
        self.assertEqual(failures, 0, first)
        self.assertEqual(split, 0)
        self.assertEqual(no_majority, 0)

    def test_fixed_clean_5_nodes_30_seeds(self):
        failures, _split, _no_majority, first = measure(
            FixedElection, seeds=30, nodes=5)
        self.assertEqual(failures, 0, first)

    def test_buggy_breaks(self):
        failures, split, _no_majority, _first = measure(
            BuggyElection, seeds=50)
        self.assertGreater(failures, 5)
        self.assertGreater(split, 5)  # two leaders in one term

    def test_search_replay_determinism(self):
        found = search(lambda: BuggyElection(3), workload(),
                       [election_safety], seeds=50,
                       settle_ms=SETTLE_MS)
        self.assertIsNotNone(found.seed)
        replay = found.replay()
        self.assertEqual(found.result.trace_hash, replay.trace_hash)
        self.assertFalse(replay.ok)

    def test_same_seed_same_trace(self):
        hashes = []
        for _ in range(2):
            result = Machine(lambda: FixedElection(3), nodes=3,
                             seed=7).run(workload(), [election_safety],
                                         settle_ms=SETTLE_MS)
            hashes.append(result.trace_hash)
            self.assertTrue(result.ok, result.problems)
        self.assertEqual(hashes[0], hashes[1])


class VotePersistenceTest(unittest.TestCase):
    def test_fixed_vote_survives_crash_restart(self):
        voter = FixedElection(3)
        ctx = FakeCtx(node_id=2)
        self.assertEqual(voter.request_vote(ctx, 1, 0), "granted")
        # Crash: fresh instance, restore from the disk snapshot.
        restarted = FixedElection(3)
        restarted.restore(voter.snapshot())
        ctx2 = FakeCtx(node_id=2)
        answer = restarted.request_vote(ctx2, 1, 1)
        self.assertIn("already voted", answer)
        # The refusal is what the candidate hears, too.
        self.assertEqual(ctx2.sent[-1], (1, "vote_reply", (1, 2, False)))
        # Re-asking by the same candidate is fine (duplicate request).
        self.assertEqual(restarted.request_vote(ctx2, 1, 0), "granted")
        # A higher term may get the vote.
        self.assertEqual(restarted.request_vote(ctx2, 2, 1), "granted")

    def test_fixed_term_survives_crash_restart(self):
        node = FixedElection(3)
        ctx = FakeCtx(node_id=1)
        node.request_vote(ctx, 5, 0)
        restarted = FixedElection(3)
        restarted.restore(node.snapshot())
        self.assertEqual(restarted.current_term, 5)
        answer = restarted.request_vote(FakeCtx(node_id=1), 3, 2)
        self.assertIn("stale term", answer)

    def test_buggy_votes_twice_in_same_term(self):
        voter = BuggyElection(3)
        ctx = FakeCtx(node_id=2)
        voter.request_vote(ctx, 1, 0)
        voter.request_vote(ctx, 1, 1)
        grants = [args for _node, method, args in ctx.sent
                  if method == "vote_reply" and args[2]]
        self.assertEqual(len(grants), 2)  # both candidates, same term
        # And after a crash the term itself is forgotten.
        restarted = BuggyElection(3)
        restarted.restore(voter.snapshot())
        self.assertEqual(restarted.current_term, 0)


class ElectionRulesTest(unittest.TestCase):
    def test_fixed_counts_distinct_voters_only(self):
        candidate = FixedElection(3)
        ctx = FakeCtx(node_id=0)
        candidate._start_election(ctx)  # term 1, self-vote counted
        candidate.vote_reply(ctx, 1, 1, True)
        self.assertEqual(candidate.role, "leader")  # {0, 1} = majority
        # A duplicate reply cannot manufacture a second claim.
        candidate.vote_reply(ctx, 1, 1, True)
        self.assertEqual(len(candidate.leaders_log), 1)

    def test_fixed_leader_steps_down_on_higher_term(self):
        leader = FixedElection(3)
        ctx = FakeCtx(node_id=0)
        leader._start_election(ctx)
        leader.vote_reply(ctx, 1, 1, True)
        self.assertEqual(leader.role, "leader")
        leader.heartbeat(FakeCtx(node_id=0), 2, 1)
        self.assertEqual(leader.role, "follower")
        self.assertEqual(leader.current_term, 2)
        self.assertEqual(leader.leader_id, 1)

    def test_buggy_leader_never_steps_down(self):
        leader = BuggyElection(3)
        ctx = FakeCtx(node_id=0)
        leader._start_election(ctx)
        leader.vote_reply(ctx, 1, 1, True)
        self.assertEqual(leader.role, "leader")
        leader.heartbeat(FakeCtx(node_id=0), 9, 1)
        self.assertEqual(leader.role, "leader")  # split-brain stays

    def test_invariant_catches_two_leaders_one_term(self):
        replicas = [FixedElection(3) for _ in range(3)]
        replicas[0].leaders_log = [[1, 0, [0, 2]]]
        replicas[1].leaders_log = [[1, 1, [1, 2]]]
        problems = election_safety(replicas, [])
        self.assertTrue(any("2 leaders" in p for p in problems))
        self.assertTrue(any("voted for both" in p for p in problems))

    def test_invariant_catches_leader_without_majority(self):
        replicas = [FixedElection(3) for _ in range(3)]
        # Duplicate replies counted twice: one distinct voter only.
        replicas[0].leaders_log = [[1, 0, [0, 0]]]
        problems = election_safety(replicas, [])
        self.assertTrue(any("majority" in p for p in problems))
        self.assertEqual(leader_claims(replicas), {1: {0: [0, 0]}})


if __name__ == "__main__":
    unittest.main()

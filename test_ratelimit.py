"""Tests for example_ratelimit.py (SDK example 8: rate limiter)."""

import unittest

from example_ratelimit import (KEY, LIMIT, REQUESTS, SETTLE_MS,
                               WINDOW, BuggyRateLimiter,
                               FixedRateLimiter, admissions,
                               limit_respected, measure, slot,
                               workload)
from sdk import Faults, Machine, Op, search

NO_FAULTS = Faults(drop_p=0.0, duplicate_p=0.0, partition=False,
                   pause=False, crash=False)


def admitted_history(*request_ids):
    return [{"method": "check", "status": "ok",
             "result": "admitted", "args": (KEY, rid, WINDOW)}
            for rid in request_ids]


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
        raise AssertionError("ratelimit handlers use no rng")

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
    nodes = [FixedRateLimiter() for _ in range(3)]
    return nodes, FakeCtx(node_id=0, peers=nodes)


class RateLimitExampleTest(unittest.TestCase):
    def test_fixed_clean_50_seeds(self):
        failures, over, double, avg_admitted, first = measure(
            FixedRateLimiter, seeds=50)
        self.assertEqual(failures, 0, first)
        self.assertEqual((over, double), (0, 0))
        # Liveness: safety is not "admit nobody" -- the full
        # limit is used, on average.
        self.assertGreater(avg_admitted, LIMIT - 1)

    def test_buggy_breaks(self):
        failures, over, double, avg_admitted, _first = measure(
            BuggyRateLimiter, seeds=50)
        self.assertGreater(failures, 40)
        self.assertGreater(over, 40)     # local counters overshoot
        self.assertGreater(double, 25)   # no request-id dedup
        self.assertGreater(avg_admitted, LIMIT + 5)

    def test_search_replay_determinism(self):
        found = search(BuggyRateLimiter, workload(),
                       [limit_respected], seeds=50,
                       settle_ms=SETTLE_MS)
        self.assertIsNotNone(found.seed)
        replay = found.replay()
        self.assertEqual(found.result.trace_hash, replay.trace_hash)
        self.assertFalse(replay.ok)

    def test_same_seed_same_trace(self):
        hashes = []
        for _ in range(2):
            result = Machine(FixedRateLimiter, nodes=3, seed=7).run(
                workload(), [limit_respected],
                settle_ms=SETTLE_MS)
            hashes.append(result.trace_hash)
            self.assertTrue(result.ok, result.problems)
        self.assertEqual(hashes[0], hashes[1])

    def test_fixed_admits_exactly_limit_without_faults(self):
        result = Machine(FixedRateLimiter, nodes=3, seed=0,
                         faults=NO_FAULTS).run(
            workload(), [limit_respected], settle_ms=SETTLE_MS)
        self.assertTrue(result.ok, result.problems)
        exact, distinct = admissions(result.history)
        self.assertEqual(len(distinct), LIMIT)
        self.assertTrue(all(count == 1 for count in exact.values()))


class BuggyLimiterTest(unittest.TestCase):
    def test_each_node_admits_full_limit_before_sync(self):
        # No sync has landed: three local counters, three full
        # limits for one key in one window.
        nodes = [BuggyRateLimiter() for _ in range(3)]
        admitted = 0
        for node_id, node in enumerate(nodes):
            ctx = FakeCtx(node_id=node_id)
            for i in range(LIMIT):
                result = node.check(ctx, KEY,
                                    f"req-{node_id}-{i}", WINDOW)
                admitted += result == "admitted"
        self.assertEqual(admitted, 3 * LIMIT)

    def test_buggy_retry_admitted_twice(self):
        node = BuggyRateLimiter()
        ctx = FakeCtx()
        self.assertEqual(node.check(ctx, KEY, "req-0", WINDOW),
                         "admitted")
        self.assertEqual(node.check(ctx, KEY, "req-0", WINDOW),
                         "admitted")  # retry burns a second slot
        problems = limit_respected(
            [node], admitted_history("req-0", "req-0"))
        self.assertTrue(any("admitted 2 times" in p
                            for p in problems))

    def test_buggy_crash_resets_counter(self):
        node = BuggyRateLimiter()
        ctx = FakeCtx()
        for i in range(LIMIT):
            node.check(ctx, KEY, f"req-{i}", WINDOW)
        self.assertEqual(node.check(ctx, KEY, "req-x", WINDOW),
                         "rejected: limit")
        restarted = BuggyRateLimiter()
        restarted.restore(node.snapshot())
        # Counter was memory only: a fresh full limit after crash.
        self.assertEqual(restarted.check(ctx, KEY, "req-x", WINDOW),
                         "admitted")


class FixedLimiterTest(unittest.TestCase):
    def test_retry_dedup_no_second_slot(self):
        nodes, ctx = fixed_cluster()
        self.assertEqual(nodes[0].check(ctx, KEY, "req-0", WINDOW),
                         "admitted")
        self.assertEqual(nodes[0].check(ctx, KEY, "req-0", WINDOW),
                         "admitted (duplicate)")
        for node in nodes:
            self.assertEqual(
                node.admitted[slot(KEY, WINDOW)], ["req-0"])
        self.assertIn("duplicate-admission-ignored", ctx.features)

    def test_limit_enforced_across_nodes(self):
        nodes, ctx = fixed_cluster()
        for i in range(LIMIT):
            # Rotate the coordinating node: the limit is global,
            # not per node.
            ctx = FakeCtx(node_id=i % 3, peers=nodes)
            self.assertEqual(
                nodes[i % 3].check(ctx, KEY, f"req-{i}", WINDOW),
                "admitted")
        ctx = FakeCtx(node_id=1, peers=nodes)
        self.assertEqual(nodes[1].check(ctx, KEY, "req-over", WINDOW),
                         "rejected: limit")

    def test_no_quorum_rejects_without_recording(self):
        node = FixedRateLimiter()
        ctx = FakeCtx(peers=[node])  # minority of one
        self.assertEqual(node.check(ctx, KEY, "req-0", WINDOW),
                         "rejected: no quorum")
        self.assertEqual(node.admitted, {})
        self.assertIn("admission-rejected-no-quorum", ctx.features)

    def test_stray_minority_copy_never_becomes_extra_admission(self):
        nodes, _ctx = fixed_cluster()
        s = slot(KEY, WINDOW)
        # The real limit filled on a majority (nodes 0+1) that
        # never saw req-stray; req-stray is a stray minority copy
        # from an interrupted record round whose client was
        # rejected, surviving only on node 2.
        real = [f"req-{i}" for i in range(LIMIT)]
        nodes[0].admitted[s] = list(real)
        nodes[1].admitted[s] = list(real)
        nodes[2].admitted[s] = ["req-stray"]
        ctx = FakeCtx(node_id=2, peers=nodes)
        # Retry of the stray: the majority union (21 ids) is
        # larger than the limit, so the stray was never a real
        # admission and must not become admission LIMIT+1.
        self.assertEqual(
            nodes[2].check(ctx, KEY, "req-stray", WINDOW),
            "rejected: limit")
        self.assertIn("stray-admission-rejected", ctx.features)
        # A genuinely admitted id still dedups as a duplicate.
        self.assertEqual(
            nodes[2].check(ctx, KEY, "req-0", WINDOW),
            "admitted (duplicate)")

    def test_admissions_persist_across_crash(self):
        nodes, ctx = fixed_cluster()
        for i in range(LIMIT):
            nodes[0].check(ctx, KEY, f"req-{i}", WINDOW)
        restarted = FixedRateLimiter()
        restarted.restore(nodes[0].snapshot())
        nodes[0] = restarted
        ctx = FakeCtx(node_id=0, peers=nodes)
        # Dedup record and count both survived the crash.
        self.assertEqual(nodes[0].check(ctx, KEY, "req-0", WINDOW),
                         "admitted (duplicate)")
        self.assertEqual(nodes[0].check(ctx, KEY, "req-new", WINDOW),
                         "rejected: limit")

    def test_window_and_key_separation(self):
        nodes, ctx = fixed_cluster()
        for i in range(LIMIT):
            nodes[0].check(ctx, KEY, f"req-{i}", WINDOW)
        self.assertEqual(nodes[0].check(ctx, KEY, "req-new", WINDOW),
                         "rejected: limit")
        # A new window and a different key each get a fresh limit.
        self.assertEqual(
            nodes[0].check(ctx, KEY, "req-new", WINDOW + 1),
            "admitted")
        self.assertEqual(
            nodes[0].check(ctx, "api-key-2", "req-new", WINDOW),
            "admitted")


class InvariantTest(unittest.TestCase):
    def test_invariant_catches_over_admission(self):
        history = admitted_history(
            *[f"req-{i}" for i in range(LIMIT + 1)])
        problems = limit_respected([], history)
        self.assertTrue(any("over-admission" in p for p in problems))

    def test_invariant_clean_history_passes(self):
        history = admitted_history(
            *[f"req-{i}" for i in range(LIMIT)])
        history.append({"method": "check", "status": "ok",
                        "result": "admitted (duplicate)",
                        "args": (KEY, "req-0", WINDOW)})
        self.assertIsNone(limit_respected([], history))

    def test_workload_shape(self):
        ops = workload()
        self.assertEqual(len(ops), REQUESTS * 2)  # attempt + retry
        request_ids = {op.args[1] for op in ops}
        self.assertEqual(len(request_ids), REQUESTS)
        self.assertTrue(all(op.args[0] == KEY for op in ops))


if __name__ == "__main__":
    unittest.main()

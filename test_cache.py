"""Tests for example_cache.py (SDK example 9: cache invalidation)."""

import unittest

from example_cache import (KEY, READS_PER_SESSION, SESSIONS,
                           SETTLE_MS, TTL_MS, WRITES, BuggyCache,
                           FixedCache, acked_writes, measure,
                           no_stale_reads, price_for, served_reads,
                           workload)
from sdk import Faults, Machine, Op, search

NO_FAULTS = Faults(drop_p=0.0, duplicate_p=0.0, partition=False,
                   pause=False, crash=False)


class FakeCtx:
    """Minimal ctx; with peers, query() dispatches to them."""

    def __init__(self, node_id=0, peers=None, now=1000):
        self.node_id = node_id
        self.peers = peers
        self.request_id = None
        self.client = None
        self._now = now
        self.sent = []
        self.features = []

    def now(self):
        return self._now

    def rng(self, label):
        raise AssertionError("cache handlers use no rng")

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
        raise AssertionError("cache handlers set no timers")

    def feature(self, name):
        self.features.append(name)


def fixed_cluster():
    nodes = [FixedCache() for _ in range(3)]
    return nodes, FakeCtx(node_id=0, peers=nodes)


def history_entry(method, result, invoke_at, response_at,
                  client="buyer-0"):
    return {"method": method, "status": "ok", "result": result,
            "invoke_at": invoke_at, "response_at": response_at,
            "client": client, "args": (KEY,)}


class CacheExampleTest(unittest.TestCase):
    def test_fixed_clean_50_seeds(self):
        failures, stale, regression, avg_served, _acked, first = \
            measure(FixedCache, seeds=50)
        self.assertEqual(failures, 0, first)
        self.assertEqual((stale, regression), (0, 0))
        # Liveness: safety is not "serve nobody" -- most reads
        # are answered despite partition/pause/crash faults.
        self.assertGreater(
            avg_served, SESSIONS * READS_PER_SESSION * 0.75)

    def test_buggy_breaks(self):
        failures, stale, regression, _served, _acked, _first = \
            measure(BuggyCache, seeds=50)
        self.assertGreater(failures, 40)
        self.assertGreater(stale, 40)       # lost invalidation
        self.assertGreater(regression, 25)  # old update regresses

    def test_search_replay_determinism(self):
        found = search(BuggyCache, workload(), [no_stale_reads],
                       seeds=50, settle_ms=SETTLE_MS)
        self.assertIsNotNone(found.seed)
        replay = found.replay()
        self.assertEqual(found.result.trace_hash, replay.trace_hash)
        self.assertFalse(replay.ok)

    def test_same_seed_same_trace(self):
        hashes = []
        for _ in range(2):
            result = Machine(FixedCache, nodes=3, seed=7).run(
                workload(), [no_stale_reads],
                settle_ms=SETTLE_MS)
            hashes.append(result.trace_hash)
            self.assertTrue(result.ok, result.problems)
        self.assertEqual(hashes[0], hashes[1])

    def test_fixed_serves_newest_without_faults(self):
        result = Machine(FixedCache, nodes=3, seed=0,
                         faults=NO_FAULTS).run(
            workload(), [no_stale_reads], settle_ms=SETTLE_MS)
        self.assertTrue(result.ok, result.problems)
        self.assertEqual(len(acked_writes(result.history)), WRITES)
        self.assertEqual(len(served_reads(result.history)),
                         SESSIONS * READS_PER_SESSION)
        # Every replica converged on the final price.
        for replica in result.replicas:
            self.assertEqual(replica.db,
                             (WRITES, price_for(WRITES)))


class BuggyCacheTest(unittest.TestCase):
    def test_lost_invalidation_serves_stale_price(self):
        writer, reader = BuggyCache(), BuggyCache()
        ctx = FakeCtx(node_id=0)
        self.assertEqual(writer.write(ctx, KEY, 1), "acked v1")
        # The invalidation message to `reader` is lost: it keeps
        # charging the old price after the write was acked.
        self.assertEqual(reader.read(FakeCtx(node_id=1), KEY),
                         (0, price_for(0)))

    def test_delayed_old_update_regresses_cache(self):
        node = BuggyCache()
        ctx = FakeCtx()
        node.invalidate(ctx, KEY, 3, price_for(3))
        self.assertEqual(node.read(ctx, KEY), (3, price_for(3)))
        # A duplicated/delayed v2 update lands after v3 and is
        # applied unconditionally: the price goes back down.
        node.invalidate(ctx, KEY, 2, price_for(2))
        self.assertEqual(node.read(ctx, KEY), (2, price_for(2)))

    def test_ttl_expiry_reloads_stale_db(self):
        node = BuggyCache()
        # Cache expires, but the local DB replica missed the same
        # update, so the reload re-caches the stale price.
        ctx = FakeCtx(now=TTL_MS + 1)
        self.assertEqual(node.read(ctx, KEY), (0, price_for(0)))

    def test_crash_restart_serves_stale_db_price(self):
        node = BuggyCache()
        restarted = BuggyCache()
        restarted.restore(node.snapshot())
        self.assertEqual(restarted.read(FakeCtx(), KEY),
                         (0, price_for(0)))


class FixedCacheTest(unittest.TestCase):
    def test_write_then_read_any_node_sees_it(self):
        nodes, ctx = fixed_cluster()
        self.assertEqual(nodes[0].write(ctx, KEY, 1), "acked v1")
        for node_id, node in enumerate(nodes):
            read_ctx = FakeCtx(node_id=node_id, peers=nodes)
            self.assertEqual(node.read(read_ctx, KEY),
                             (1, price_for(1)))

    def test_old_version_cannot_regress_replica(self):
        nodes, ctx = fixed_cluster()
        nodes[0].write(ctx, KEY, 3)
        # Delayed/duplicated older write: acked as superseded,
        # but no replica moves backwards.
        nodes[0].write(ctx, KEY, 2)
        for node in nodes:
            self.assertEqual(node.db, (3, price_for(3)))
        self.assertEqual(nodes[1].read(
            FakeCtx(node_id=1, peers=nodes), KEY), (3, price_for(3)))

    def test_read_repairs_stale_replica(self):
        nodes, _ctx = fixed_cluster()
        # Majority (0+1) has v2; node 2 is stale at v0, as if it
        # was partitioned away during the write.
        nodes[0].db = nodes[1].db = (2, price_for(2))
        ctx = FakeCtx(node_id=2, peers=nodes)
        self.assertEqual(nodes[2].read(ctx, KEY), (2, price_for(2)))
        # The read healed node 2 instead of serving its cache.
        self.assertEqual(nodes[2].db, (2, price_for(2)))
        self.assertIn("stale-cache-repaired", ctx.features)

    def test_no_quorum_read_refused_not_stale(self):
        node = FixedCache()
        node.db = (5, price_for(5))
        ctx = FakeCtx(peers=[node])  # minority of one
        self.assertEqual(node.read(ctx, KEY), "unavailable: no quorum")
        self.assertIn("read-rejected-no-quorum", ctx.features)

    def test_no_quorum_write_rejected_without_recording(self):
        node = FixedCache()
        ctx = FakeCtx(peers=[node])
        self.assertEqual(node.write(ctx, KEY, 1),
                         "rejected: no quorum")
        self.assertEqual(node.db, (0, price_for(0)))
        self.assertIn("write-rejected-no-quorum", ctx.features)

    def test_version_persists_across_crash(self):
        nodes, ctx = fixed_cluster()
        nodes[0].write(ctx, KEY, 4)
        restarted = FixedCache()
        restarted.restore(nodes[0].snapshot())
        nodes[0] = restarted
        self.assertEqual(nodes[0].db, (4, price_for(4)))
        self.assertEqual(nodes[0].read(
            FakeCtx(node_id=0, peers=nodes), KEY), (4, price_for(4)))


class InvariantTest(unittest.TestCase):
    def test_invariant_catches_stale_read(self):
        history = [
            history_entry("write", "acked v2", 100, 110,
                          client="seller"),
            history_entry("read", (1, price_for(1)), 200, 210),
        ]
        problems = no_stale_reads([], history)
        self.assertTrue(any("stale read" in p for p in problems))

    def test_invariant_catches_session_regression(self):
        history = [
            history_entry("read", (3, price_for(3)), 100, 110),
            history_entry("read", (2, price_for(2)), 200, 210),
        ]
        problems = no_stale_reads([], history)
        self.assertTrue(any("session regression" in p
                            for p in problems))

    def test_invariant_clean_history_passes(self):
        history = [
            history_entry("write", "acked v2", 100, 110,
                          client="seller"),
            # Concurrent with the write: v1 is still legal.
            history_entry("read", (1, price_for(1)), 105, 115),
            history_entry("read", (2, price_for(2)), 200, 210),
            history_entry("read", "unavailable: no quorum",
                          300, 310),
        ]
        self.assertIsNone(no_stale_reads([], history))

    def test_workload_shape(self):
        ops = workload()
        writes = [op for op in ops if op.method == "write"]
        reads = [op for op in ops if op.method == "read"]
        self.assertEqual([op.args[1] for op in writes],
                         list(range(1, WRITES + 1)))
        self.assertEqual(len(reads), SESSIONS * READS_PER_SESSION)
        self.assertEqual(len({op.client for op in reads}),
                         SESSIONS)


if __name__ == "__main__":
    unittest.main()

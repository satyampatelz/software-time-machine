"""Tests for B3 faults: clock skew, long pause, disk corruption.

python3 -m unittest test_faults -v

Targeted scenarios use Cluster's fault overrides to aim one fault at a
time; standard seeded runs then prove the faults are exercised (and
survived by fixed mode) in ordinary hunt/compare traffic.
"""

import unittest

from cluster import Cluster, Entry, Payment, fault_schedule

# All faults parked after the scenario window, no skew, no corruption.
QUIET = {
    "cut_node": 2, "partition_start": 900, "partition_heal": 901,
    "crash_node": 2, "crash_at": 900, "restart_at": 950,
    "clock_skews": [0, 0, 0], "synced_skews": [0, 0, 0],
    "pause_node": 2, "pause_start": 900, "pause_end": 950,
    "corruption_node": 2, "corruption_at": 895,
    "corruption_enabled": False,
}


def run(mode, workload, seed=0, **overrides):
    cluster = Cluster(seed, mode, workload=workload,
                      faults={**QUIET, **overrides})
    return cluster, cluster.run()


def pay(pid, amount=500, node=0, at=0, transit=0, deadline=2000,
        sender="ram", receiver="asha"):
    return Payment(payment_id=pid, sender=sender, receiver=receiver,
                   amount=amount, node_id=node, at_ms=at,
                   expires_at_ms=deadline, transit_ms=transit)


class ChecksumTests(unittest.TestCase):
    def test_checksum_detects_amount_flip(self) -> None:
        entry = Entry(1, "pay-1", "ram", "asha", 500)
        self.assertTrue(entry.checksum_ok())
        entry.amount = 1000  # disk corruption flips a field
        self.assertFalse(entry.checksum_ok())

    def test_each_node_has_its_own_wal_copy(self) -> None:
        # Corrupting one node's disk must not corrupt another's.
        workload = [pay("pay-1", at=0)]
        cluster, verdict = run("fixed", workload)
        self.assertTrue(verdict["ok"])
        cluster.nodes[0].wal[0].amount += 500
        self.assertFalse(cluster.nodes[0].wal[0].checksum_ok())
        self.assertTrue(cluster.nodes[1].wal[0].checksum_ok())
        self.assertTrue(cluster.committed["pay-1"].checksum_ok())


class ClockSkewTests(unittest.TestCase):
    def test_buggy_accepts_expired_when_clock_behind(self) -> None:
        # Arrives at t=300, deadline 220: truly expired. Node 0's clock
        # is 200ms behind, so buggy mode thinks it is t=100 and accepts.
        workload = [pay("pay-late", at=0, transit=300, deadline=220)]
        _c, verdict = run("buggy", workload,
                          clock_skews=[-200, 0, 0])
        self.assertFalse(verdict["ok"])
        self.assertIn("expired-accepted-skew", verdict["features"])
        self.assertIn("expired-committed", verdict["features"])
        self.assertTrue(any("expired payment" in p
                            for p in verdict["problems"]))

    def test_fixed_rejects_expired_despite_raw_skew(self) -> None:
        workload = [pay("pay-late", at=0, transit=300, deadline=220)]
        _c, verdict = run("fixed", workload,
                          clock_skews=[-200, 0, 0])
        self.assertTrue(verdict["ok"], verdict["problems"])
        self.assertEqual(verdict["committed"], 0)
        self.assertIn("expiry-reject-quorum", verdict["features"])

    def test_buggy_rejects_valid_when_clock_ahead(self) -> None:
        # Arrives t=100, deadline 220: valid. Clock +200 thinks t=300.
        workload = [pay("pay-ok", at=0, transit=100, deadline=220)]
        _c, verdict = run("buggy", workload, clock_skews=[200, 0, 0])
        self.assertEqual(verdict["committed"], 0)
        self.assertIn("valid-rejected-skew", verdict["features"])

    def test_fixed_commits_valid_despite_raw_skew(self) -> None:
        workload = [pay("pay-ok", at=0, transit=100, deadline=220)]
        _c, verdict = run("fixed", workload, clock_skews=[200, 0, 0])
        self.assertTrue(verdict["ok"], verdict["problems"])
        self.assertEqual(verdict["committed"], 1)


class PauseTests(unittest.TestCase):
    def test_queued_payments_burst_on_wake_fixed_safe(self) -> None:
        # Node 0 frozen 50..400ms; two big payments queue, then burst.
        # Fixed: first commits by quorum, second sees the real balance.
        workload = [pay("pay-a", amount=7000, at=60),
                    pay("pay-b", amount=7000, at=70, receiver="vikram")]
        _c, verdict = run("fixed", workload, pause_node=0,
                          pause_start=50, pause_end=400)
        self.assertTrue(verdict["ok"], verdict["problems"])
        self.assertEqual(verdict["committed"], 1)
        self.assertIn("payment-queued-pause", verdict["features"])
        self.assertIn("pause-wake-burst", verdict["features"])

    def test_queued_burst_breaks_buggy_stale_approval(self) -> None:
        # Same burst in buggy mode: both payments are approved against
        # the stale pre-pause balance before either debit lands, so the
        # account overdraws. (Debit delay is per-payment seeded; find a
        # seed where the first debit lands after the second approval.)
        workload = [pay("pay-a", amount=7000, at=60),
                    pay("pay-b", amount=7000, at=70, receiver="vikram"),
                    pay("pay-c", amount=7000, at=80, receiver="priya")]
        found = None
        for seed in range(50):
            _c, verdict = run("buggy", workload, seed=seed, pause_node=0,
                              pause_start=50, pause_end=400)
            if not verdict["ok"]:
                found = verdict
                break
        self.assertIsNotNone(found, "pause burst never broke buggy mode")
        self.assertIn("payment-queued-pause", found["features"])

    def test_duplicate_queued_in_pause_ignored_when_fixed(self) -> None:
        # Payment commits via node 1 while node 0 is frozen; client
        # retries queue on node 0 and burst out after wake. Idempotency
        # key must make them no-ops.
        workload = [pay("pay-dup", node=1, at=10),
                    pay("pay-dup", node=0, at=60),
                    pay("pay-dup", node=0, at=80)]
        cluster, verdict = run("fixed", workload, pause_node=0,
                               pause_start=50, pause_end=300)
        self.assertTrue(verdict["ok"], verdict["problems"])
        self.assertEqual(verdict["committed"], 1)
        for node in cluster.nodes:
            self.assertLessEqual(node.apply_count.get("pay-dup", 0), 1)


class DiskCorruptionTests(unittest.TestCase):
    WORKLOAD = [pay("pay-1", at=0), pay("pay-2", at=10, receiver="vikram"),
                pay("pay-3", at=20, receiver="priya")]
    FAULTS = dict(corruption_enabled=True, corruption_node=0,
                  corruption_at=100, crash_node=0, crash_at=110,
                  restart_at=200)

    def test_fixed_detects_and_recovers_from_peers(self) -> None:
        _c, verdict = run("fixed", self.WORKLOAD, **self.FAULTS)
        self.assertTrue(verdict["ok"], verdict["problems"])
        self.assertIn("disk-corruption", verdict["features"])
        self.assertIn("checksum-mismatch-detected", verdict["features"])
        self.assertIn("corruption-recovered-from-peers",
                      verdict["features"])

    def test_buggy_replays_corruption_and_diverges(self) -> None:
        _c, verdict = run("buggy", self.WORKLOAD, **self.FAULTS)
        self.assertFalse(verdict["ok"])
        self.assertIn("corruption-replayed", verdict["features"])
        self.assertTrue(any("checksum mismatch" in p
                            for p in verdict["problems"]))


class SeededFaultTests(unittest.TestCase):
    def test_fault_schedule_is_deterministic_and_in_range(self) -> None:
        for seed in range(20):
            a, b = fault_schedule(seed), fault_schedule(seed)
            self.assertEqual(a, b)
            self.assertTrue(all(-200 <= s <= 200
                                for s in a["clock_skews"]))
            self.assertTrue(all(-20 <= s <= 20
                                for s in a["synced_skews"]))
            self.assertLess(a["pause_start"], a["pause_end"])
            self.assertLess(a["corruption_at"], a["crash_at"])

    def test_replay_identical_with_new_faults(self) -> None:
        for mode in ("buggy", "fixed"):
            a = Cluster(3, mode).run()
            b = Cluster(3, mode).run()
            self.assertEqual(a["trace_hash"], b["trace_hash"])
            self.assertEqual(a["problems"], b["problems"])
            self.assertEqual(a["features"], b["features"])

    def test_fixed_survives_standard_fault_traffic(self) -> None:
        seen = set()
        for seed in range(50):
            verdict = Cluster(seed, "fixed").run()
            self.assertTrue(verdict["ok"],
                            f"seed {seed}: {verdict['problems']}")
            seen.update(verdict["features"])
        # The new faults really are exercised in ordinary runs.
        for feature in ("clock-skew", "node-paused",
                        "payment-queued-pause", "disk-corruption",
                        "checksum-mismatch-detected"):
            self.assertIn(feature, seen)


if __name__ == "__main__":
    unittest.main()

"""Tests for the client history checker (B4).

Run: python3 -m unittest test_history -v
"""

import unittest

from cluster import Cluster, Payment, ReadRequest
from history import PaymentHistory, ReadHistory, check_history

# Faults off, replication dropped: node 1 never learns about a payment
# committed on node 0 until final sync -- a guaranteed stale replica.
NO_FAULTS = {
    "partition_start": 100_000, "partition_heal": 100_001,
    "pause_start": 100_000, "pause_end": 100_001,
    "crash_at": 100_000, "restart_at": 100_001,
    "corruption_enabled": False,
    "clock_skews": [0, 0, 0], "synced_skews": [0, 0, 0],
    "replication_drop_all": True,
}

WORKLOAD = [Payment("pay-0", "ram", "asha", 700, node_id=0, at_ms=0,
                    transit_ms=0)]
# Ram reads his own balance: first from node 0 (where he paid), then
# from node 1 (stale in buggy mode).
READS = [ReadRequest("ram", "ram", node_id=0, at_ms=150),
         ReadRequest("ram", "ram", node_id=1, at_ms=200)]


def run(mode, workload=WORKLOAD, reads=READS, seed=0):
    cluster = Cluster(seed, mode, workload=list(workload),
                      reads=list(reads), faults=dict(NO_FAULTS))
    return cluster, cluster.run()


class StaleReadScenarioTests(unittest.TestCase):
    def test_buggy_stale_read_breaks_read_your_writes(self) -> None:
        _cluster, verdict = run("buggy")
        self.assertFalse(verdict["ok"])
        ryw = [p for p in verdict["history_problems"]
               if p.startswith("read-your-writes")]
        self.assertEqual(len(ryw), 1)
        self.assertIn("pay-0", ryw[0])
        self.assertIn("balance=10000", ryw[0])  # stale: debit invisible

    def test_buggy_stale_read_breaks_monotonic_reads(self) -> None:
        _cluster, verdict = run("buggy")
        mono = [p for p in verdict["history_problems"]
                if p.startswith("monotonic-reads")]
        self.assertEqual(len(mono), 1)
        self.assertIn("watermark 1 -> 0", mono[0])

    def test_fixed_quorum_read_is_never_stale(self) -> None:
        cluster, verdict = run("fixed")
        self.assertTrue(verdict["ok"], verdict["problems"])
        self.assertEqual(verdict["history_problems"], [])
        reads = [e for e in cluster.history
                 if isinstance(e, ReadHistory)]
        self.assertEqual([r.balance for r in reads], [9300, 9300])
        self.assertTrue(all("pay-0" in r.seen_payment_ids
                            for r in reads))

    def test_history_recorded_with_invoke_and_response(self) -> None:
        cluster, _verdict = run("fixed")
        payment = next(e for e in cluster.history
                       if isinstance(e, PaymentHistory))
        self.assertEqual(payment.client, "ram")
        self.assertEqual(payment.invoke_ms, 0)
        self.assertEqual(payment.status, "committed")
        self.assertIsNotNone(payment.response_ms)
        self.assertEqual(payment.seq, 1)  # ack carries the commit seq


class CheckerUnitTests(unittest.TestCase):
    """Phantom / ack-honesty / consistency, fed histories directly."""

    def payment(self, **kw) -> PaymentHistory:
        base = dict(client="ram", payment_id="pay-0", sender="ram",
                    receiver="asha", amount=700, node_id=0, invoke_ms=0,
                    status="committed", response_ms=10, seq=1)
        return PaymentHistory(**{**base, **kw})

    def test_phantom_committed_ack_not_in_final_set(self) -> None:
        problems = check_history([self.payment()], {}, {}, 10000)
        self.assertTrue(any(p.startswith("phantom-commit")
                            for p in problems))

    def test_rejected_ack_that_actually_committed(self) -> None:
        p = self.payment(status="rejected", seq=None)
        problems = check_history([p], {"pay-0": 1}, {"pay-0": 1}, 10000)
        self.assertTrue(any("acknowledged rejected" in p
                            for p in problems))

    def test_committed_ack_without_seq_is_dishonest(self) -> None:
        problems = check_history([self.payment(seq=None)],
                                 {"pay-0": 1}, {"pay-0": 1}, 10000)
        self.assertTrue(any(p.startswith("ack-honesty")
                            for p in problems))

    def test_duplicate_committed_acks(self) -> None:
        problems = check_history(
            [self.payment(), self.payment(invoke_ms=20, response_ms=30)],
            {"pay-0": 1}, {"pay-0": 1}, 10000)
        self.assertTrue(any("acknowledged committed 2 times" in p
                            for p in problems))

    def test_double_apply_is_phantom(self) -> None:
        problems = check_history([self.payment()], {"pay-0": 1},
                                 {"pay-0": 2}, 10000)
        self.assertTrue(any("applied it 2 times" in p for p in problems))

    def test_read_balance_matching_no_state(self) -> None:
        read = ReadHistory(client="ram", account="ram", node_id=1,
                           invoke_ms=100, status="ok", response_ms=100,
                           balance=8600, watermark=1,
                           seen_payment_ids=("pay-0",))
        problems = check_history([self.payment(), read],
                                 {"pay-0": 1}, {"pay-0": 1}, 10000)
        # Seen state gives 9300, client was shown 8600 (double debit).
        self.assertTrue(any(p.startswith("read-consistency")
                            for p in problems))

    def test_clean_history_passes(self) -> None:
        read = ReadHistory(client="ram", account="ram", node_id=1,
                           invoke_ms=100, status="ok", response_ms=100,
                           balance=9300, watermark=1,
                           seen_payment_ids=("pay-0",))
        self.assertEqual(check_history([self.payment(), read],
                                       {"pay-0": 1}, {"pay-0": 1},
                                       10000), [])


class HistoryIntegrationTests(unittest.TestCase):
    def test_determinism_same_seed_same_history(self) -> None:
        a = Cluster(7, "buggy")
        va = a.run()
        b = Cluster(7, "buggy")
        vb = b.run()
        self.assertEqual([e.summary() for e in a.history],
                         [e.summary() for e in b.history])
        self.assertEqual(va["history_problems"], vb["history_problems"])
        self.assertEqual(va["trace_hash"], vb["trace_hash"])

    def test_fixed_history_clean_50_seeds(self) -> None:
        for seed in range(50):
            verdict = Cluster(seed, "fixed").run()
            self.assertEqual(verdict["history_problems"], [],
                             f"seed {seed}")
            self.assertTrue(verdict["ok"], f"seed {seed}")

    def test_buggy_history_violations_are_found(self) -> None:
        found = sum(1 for seed in range(50)
                    if Cluster(seed, "buggy").run()["history_problems"])
        self.assertGreater(found, 25)  # measured ~83%: stale is normal

    def test_verdict_history_summary_counts(self) -> None:
        verdict = Cluster(3, "fixed").run()
        self.assertEqual(verdict["history"]["payments"], 40)
        self.assertEqual(verdict["history"]["reads"], 4)
        self.assertLessEqual(verdict["history"]["reads_ok"], 4)


if __name__ == "__main__":
    unittest.main()

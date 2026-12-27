"""Tests for the serializability checker (B16, history property 6).

Hand-built histories pin the definition: a single total order of
acknowledged-committed payments + successful reads, extending
real-time order, every read balance equal to its prefix balance,
and the ack seq order itself a valid such order. Integration tests
pin the measured behaviour: fixed clean, buggy caught, and the
fixed-mode seq-gap guard the checker exposed under brutal faults.

Run: python3 -m unittest test_serializability -v
"""

import unittest

from cluster import Cluster
from history import (PaymentHistory, ReadHistory, check_history,
                     check_serializability)
from results import classify_problem

START = 10000


def payment(pid="pay-0", sender="ram", receiver="asha", amount=700,
            invoke=0, response=10, seq=1, client=None):
    return PaymentHistory(
        client=client or sender, payment_id=pid, sender=sender,
        receiver=receiver, amount=amount, node_id=0,
        invoke_ms=invoke, status="committed", response_ms=response,
        seq=seq)


def read(account="ram", invoke=20, response=20, balance=9300,
         client=None):
    return ReadHistory(
        client=client or account, account=account, node_id=0,
        invoke_ms=invoke, status="ok", response_ms=response,
        balance=balance)


class HandBuiltHistoryTests(unittest.TestCase):
    def test_valid_seq_order_passes(self) -> None:
        history = [payment(), read()]
        self.assertEqual(check_serializability(history, START), [])

    def test_concurrent_read_may_sit_either_side(self) -> None:
        # Payment in flight while the read runs: the read may be
        # ordered before it (balance 10000) or after it (9300).
        p = payment(invoke=0, response=100)
        for balance in (10000, 9300):
            r = read(invoke=50, response=50, balance=balance)
            self.assertEqual(
                check_serializability([p, r], START), [],
                f"balance {balance}")

    def test_real_time_order_violation_in_seq(self) -> None:
        # pay-a acked at 10ms, pay-b invoked at 20ms: real time says
        # a before b, but the seqs say b (1) before a (2). Another
        # order (a, b) explains the history, so this is the
        # seq-numbering lie, not an impossible history.
        a = payment("pay-a", invoke=0, response=10, seq=2)
        b = payment("pay-b", sender="asha", receiver="ram",
                    invoke=20, response=30, seq=1)
        problems = check_serializability([a, b], START)
        self.assertEqual(len(problems), 1)
        self.assertIn("acknowledged at 10ms before pay-b was "
                      "invoked at 20ms", problems[0])
        self.assertIn("another total order does explain",
                      problems[0])

    def test_read_prefix_violation_no_order_exists(self) -> None:
        # Payment acked before the read was invoked, so every valid
        # order puts it before the read; the read balance omits it.
        history = [payment(), read(balance=10000)]
        problems = check_serializability(history, START)
        self.assertEqual(len(problems), 1)
        self.assertIn("no total order explains", problems[0])
        self.assertIn("read of ram showed balance 10000",
                      problems[0])

    def test_seq_order_wrong_but_history_explainable(self) -> None:
        # Seq prefixes for ram: 10000, 9300, 10000 -- never 10700.
        # Ordering pay-in before the read and pay-out after it does
        # explain 10700, and everything is concurrent.
        out = payment("pay-out", invoke=0, response=100, seq=1)
        into = payment("pay-in", sender="asha", receiver="ram",
                       invoke=0, response=100, seq=2)
        r = read(invoke=50, response=50, balance=10700)
        problems = check_serializability([out, into, r], START)
        self.assertEqual(len(problems), 1)
        self.assertIn("another total order does explain",
                      problems[0])

    def test_search_cap_reports_inconclusive(self) -> None:
        out = payment("pay-out", invoke=0, response=100, seq=1)
        into = payment("pay-in", sender="asha", receiver="ram",
                       invoke=0, response=100, seq=2)
        r = read(invoke=50, response=50, balance=10700)
        problems = check_serializability(
            [out, into, r], START, search_budget=0)
        self.assertEqual(len(problems), 1)
        # The seq violation is proven; only the alternative-order
        # question is inconclusive, and it must say so.
        self.assertIn("inconclusive", problems[0])
        self.assertIn("search budget 0", problems[0])

    def test_oversized_history_search_inconclusive(self) -> None:
        payments = [payment(f"pay-{i}", amount=1, invoke=0,
                            response=1000, seq=i + 1)
                    for i in range(150)]
        reads = [read(invoke=500, response=500, balance=1)
                 for _ in range(150)]
        problems = check_serializability(payments + reads, START)
        self.assertEqual(len(problems), 1)
        self.assertIn("inconclusive", problems[0])
        self.assertIn("too large", problems[0])

    def test_missing_and_duplicate_seq(self) -> None:
        missing = check_serializability([payment(seq=None)], START)
        self.assertEqual(len(missing), 1)
        self.assertIn("without a seq", missing[0])
        dup = check_serializability(
            [payment("pay-a", seq=1),
             payment("pay-b", sender="asha", receiver="ram",
                     invoke=20, response=30, seq=1)], START)
        self.assertEqual(len(dup), 1)
        self.assertIn("assigned to two payments", dup[0])

    def test_rejected_payments_not_in_order(self) -> None:
        rejected = payment()
        rejected.status = "rejected"
        rejected.seq = None
        history = [rejected, read(balance=10000)]
        self.assertEqual(check_serializability(history, START), [])

    def test_classification(self) -> None:
        problem = ("history: serializability: ack seq order is not "
                   "a valid total order: ...")
        self.assertEqual(classify_problem(problem),
                         "history:serializability")


class IntegrationTests(unittest.TestCase):
    def test_fixed_clean_100_seeds(self) -> None:
        for seed in range(100):
            verdict = Cluster(seed, "fixed").run()
            serial = [p for p in verdict["history_problems"]
                      if p.startswith("serializability:")]
            self.assertEqual(serial, [], f"seed {seed}")
            self.assertTrue(verdict["ok"], f"seed {seed}")

    def test_buggy_serializability_violations_found(self) -> None:
        found = 0
        for seed in range(50):
            verdict = Cluster(seed, "buggy").run()
            if any(p.startswith("serializability:")
                   for p in verdict["history_problems"]):
                found += 1
        # Measured 409/500 seeds (81.8%) at B16.
        self.assertGreater(found, 25)

    def test_fixed_brutal_seq_gap_guard_seed_145(self) -> None:
        # The checker caught this before the guard existed: under
        # brutal faults the only quorum copy of seq 1 was corrupted,
        # and a quorum read answered a balance omitting that
        # committed payment. Now the read rejects safely instead.
        cluster = Cluster(145, "fixed", intensity="brutal")
        verdict = cluster.run()
        self.assertTrue(verdict["ok"], verdict["problems"])
        self.assertEqual(verdict["history_problems"], [])
        details = [e.detail for e in cluster.history]
        self.assertTrue(
            any("quorum state incomplete" in d for d in details),
            details)

    def test_fixed_brutal_trailing_loss_seed_566(self) -> None:
        # Caught by the B21 soak (brutal fixed 1/2000 before the
        # fix): seq 1 committed on nodes {1,2}, node 2's copy was
        # corrupted and quarantined on restart, node 1 was
        # partitioned away, and the {0,2} quorum read answered a
        # stale balance -- an empty WAL union looked like a short
        # history, not a lost entry, because quarantine had erased
        # the evidence seq 1 existed. Nodes now remember
        # quarantined/corrupted seqs (known_missing_seqs), so the
        # read and the next payment reject safely instead.
        cluster = Cluster(566, "fixed", intensity="brutal")
        verdict = cluster.run()
        self.assertTrue(verdict["ok"], verdict["problems"])
        self.assertEqual(verdict["history_problems"], [])
        details = [e.detail for e in cluster.history]
        self.assertTrue(
            any("quorum state incomplete (missing seq [1])" in d
                for d in details),
            details)

    def test_determinism_same_seed_same_problems(self) -> None:
        a = Cluster(11, "buggy").run()
        b = Cluster(11, "buggy").run()
        self.assertEqual(a["history_problems"],
                         b["history_problems"])
        self.assertTrue(any(p.startswith("serializability:")
                            for p in a["history_problems"]))

    def test_check_history_includes_serializability(self) -> None:
        problems = check_history(
            [payment(), read(balance=10000)],
            {"pay-0": 1}, {"pay-0": 1}, START)
        self.assertTrue(any(p.startswith("serializability:")
                            for p in problems))


if __name__ == "__main__":
    unittest.main()

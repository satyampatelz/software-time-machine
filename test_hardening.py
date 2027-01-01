"""Tests for B9 hardening: edge cases and input validation.

python3 -m unittest test_hardening -v

The rule: malformed input is rejected cleanly (a rejected payment, a
recorded problem, or a ValueError/usage error) -- never a crash, never
money created, and never a silent no-op that looks like success.
"""

import io
import unittest
from contextlib import redirect_stderr, redirect_stdout

import cli
from cluster import Cluster, Payment, ReadRequest
from hunt import blind_search, hunt
from parallel import bench, compare_modes, evaluate_seeds
from payment import PaymentSystem
from sdk import Faults, Machine, Op, Service, search
from shrink import shrink

QUIET = {
    "cut_node": 2, "partition_start": 900, "partition_heal": 901,
    "crash_node": 2, "crash_at": 900, "restart_at": 950,
    "clock_skews": [0, 0, 0], "synced_skews": [0, 0, 0],
    "pause_node": 2, "pause_start": 900, "pause_end": 950,
    "corruption_node": 2, "corruption_at": 895,
    "corruption_enabled": False,
}


def pay(pid="pay-1", sender="ram", receiver="asha", amount=500, node=0,
        at=0):
    return Payment(payment_id=pid, sender=sender, receiver=receiver,
                   amount=amount, node_id=node, at_ms=at,
                   expires_at_ms=2000, transit_ms=0)


def run(mode, workload, **overrides):
    cluster = Cluster(0, mode, workload=workload, reads=[],
                      faults={**QUIET, **overrides})
    return cluster, cluster.run()


class ClusterEdgeTests(unittest.TestCase):
    def test_zero_payments(self) -> None:
        for mode in ("buggy", "fixed"):
            verdict = Cluster(0, mode, payments=0).run()
            self.assertTrue(verdict["ok"], verdict["problems"])
            self.assertEqual(verdict["committed"], 0)

    def test_one_payment(self) -> None:
        for mode in ("buggy", "fixed"):
            _cluster, verdict = run(mode, [pay()])
            self.assertTrue(verdict["ok"], verdict["problems"])
            self.assertEqual(verdict["final_balances"]["ram"], 9500)
            self.assertEqual(verdict["final_balances"]["asha"], 10500)

    def test_huge_amount_rejected(self) -> None:
        for mode in ("buggy", "fixed"):
            _cluster, verdict = run(mode, [pay(amount=10 ** 12)])
            self.assertTrue(verdict["ok"], verdict["problems"])
            self.assertEqual(verdict["committed"], 0)
            self.assertEqual(verdict["final_balances"]["ram"], 10000)

    def test_zero_and_negative_amount_rejected_no_money_created(self) -> None:
        for mode in ("buggy", "fixed"):
            for amount in (0, -1, -500):
                _cluster, verdict = run(mode, [pay(amount=amount)])
                self.assertTrue(verdict["ok"], verdict["problems"])
                self.assertEqual(verdict["committed"], 0)
                # The old bug: a negative amount ran the transfer
                # backwards and the sender gained money.
                self.assertEqual(verdict["final_balances"]["ram"], 10000)
                self.assertEqual(verdict["final_balances"]["asha"], 10000)

    def test_self_payment_rejected(self) -> None:
        for mode in ("buggy", "fixed"):
            _cluster, verdict = run(mode, [pay(receiver="ram")])
            self.assertTrue(verdict["ok"], verdict["problems"])
            self.assertEqual(verdict["committed"], 0)
            self.assertEqual(verdict["final_balances"]["ram"], 10000)

    def test_unknown_account_rejected_not_crash(self) -> None:
        for mode in ("buggy", "fixed"):
            for sender, receiver in (("nobody", "asha"),
                                     ("ram", "nobody")):
                _cluster, verdict = run(
                    mode, [pay(sender=sender, receiver=receiver)])
                self.assertTrue(verdict["ok"], verdict["problems"])
                self.assertEqual(verdict["committed"], 0)

    def test_unknown_account_read_rejected_not_crash(self) -> None:
        cluster = Cluster(0, "fixed", workload=[],
                          reads=[ReadRequest("ram", "nobody", 0, 0)],
                          faults=QUIET)
        verdict = cluster.run()
        self.assertTrue(verdict["ok"], verdict["problems"])
        self.assertEqual(cluster.history[0].status, "rejected")

    def test_invalid_mode_and_counts_raise_value_error(self) -> None:
        with self.assertRaises(ValueError):
            Cluster(0, "turbo")
        with self.assertRaises(ValueError):
            Cluster(0, "fixed", payments=-1)
        with self.assertRaises(ValueError):
            Cluster(0, "fixed", workload=[pay(node=7)], reads=[])

    def test_negative_and_huge_seeds(self) -> None:
        for seed in (-1, -10 ** 6, 10 ** 30):
            verdict = Cluster(seed, "fixed", payments=10).run()
            self.assertTrue(verdict["ok"], verdict["problems"])
            again = Cluster(seed, "fixed", payments=10).run()
            self.assertEqual(verdict["trace_hash"], again["trace_hash"])

    def test_thousand_payments_completes(self) -> None:
        verdict = Cluster(3, "fixed", payments=1000).run()
        self.assertTrue(verdict["ok"], verdict["problems"][:3])
        self.assertEqual(sum(verdict["final_balances"].values()), 50000)

    def test_no_node_can_serve_fixed_stays_safe(self) -> None:
        # Node 0 partitioned away, node 1 crashed, node 2 paused: no
        # quorum exists anywhere. Fixed must commit nothing and break
        # nothing; the run still completes and replicas converge.
        workload = [pay("pay-a", node=0, at=100),
                    pay("pay-b", node=1, at=100),
                    pay("pay-c", node=2, at=100)]
        _cluster, verdict = run(
            "fixed", workload,
            cut_node=0, partition_start=0, partition_heal=5000,
            crash_node=1, crash_at=0, restart_at=5000,
            pause_node=2, pause_start=0, pause_end=5000,
            corruption_enabled=False)
        self.assertTrue(verdict["ok"], verdict["problems"])
        self.assertEqual(verdict["committed"], 0)
        self.assertEqual(verdict["final_balances"]["ram"], 10000)

    def test_single_node_payment_system_validation(self) -> None:
        for fixed in (False, True):
            system = PaymentSystem({"ram": 1000, "asha": 0}, fixed=fixed)
            for sender, receiver, amount in (
                    ("ram", "asha", 0), ("ram", "asha", -500),
                    ("ram", "ram", 100), ("nobody", "asha", 100),
                    ("ram", "nobody", 100)):
                answer = system.authorize("p", sender, receiver, amount)
                self.assertTrue(answer.startswith("rejected"), answer)
            self.assertEqual(system.balances, {"ram": 1000, "asha": 0})

    def test_single_node_payment_system_rejects_non_integer_amounts(self) -> None:
        # Floats would create fractional money and True would settle as
        # 1 unit; both are rejected with balances untouched.
        for fixed in (False, True):
            system = PaymentSystem({"ram": 1000, "asha": 0}, fixed=fixed)
            for amount in (10.5, True, "100", None):
                answer = system.authorize("p", "ram", "asha", amount)
                self.assertTrue(answer.startswith("rejected"), answer)
            self.assertEqual(system.balances, {"ram": 1000, "asha": 0})


class SdkEdgeTests(unittest.TestCase):
    def test_empty_workload(self) -> None:
        class Counter(Service):
            def __init__(self):
                self.n = 0

            def inc(self, ctx):
                self.n += 1
                return self.n

        result = Machine(Counter, seed=0).run([])
        self.assertTrue(result.ok, result.problems)
        self.assertEqual(result.history, [])

    def test_unknown_method_recorded_not_crash(self) -> None:
        class Counter(Service):
            def inc(self, ctx):
                return 1

        result = Machine(
            Counter, seed=0,
            faults=Faults(partition=False, pause=False, crash=False,
                          drop_p=0.0, duplicate_p=0.0)).run(
            [Op("nope", at_ms=0, node=0)])
        self.assertFalse(result.ok)
        self.assertIn("no handler", result.problems[0])

    def test_snapshot_raising_recorded_not_crash(self) -> None:
        class BadSnap(Service):
            def snapshot(self):
                raise RuntimeError("snap boom")

            def inc(self, ctx):
                return 1

        result = Machine(BadSnap, seed=0).run([Op("inc", at_ms=0, node=0)])
        self.assertFalse(result.ok)
        self.assertTrue(any("snapshot" in p for p in result.problems),
                        result.problems)

    def test_restore_raising_recorded_not_crash(self) -> None:
        class BadRestore(Service):
            def __init__(self):
                self.n = 0

            def restore(self, state):
                raise RuntimeError("restore boom")

            def inc(self, ctx):
                self.n += 1
                return self.n

        result = Machine(
            BadRestore, seed=0,
            faults=Faults(partition=False, pause=False, crash=True)).run(
            [Op("inc", at_ms=0, node=0)])
        self.assertFalse(result.ok)
        self.assertTrue(any("restore" in p for p in result.problems),
                        result.problems)

    def test_invalid_faults_and_op_node(self) -> None:
        with self.assertRaises(ValueError):
            Faults(drop_p=1.5)
        with self.assertRaises(ValueError):
            Faults(delay_ms=(30, 1))
        with self.assertRaises(ValueError):
            Machine(lambda: Service(), nodes=0)
        with self.assertRaises(ValueError):
            Machine(lambda: Service(), seed=0).run(
                [Op("inc", at_ms=0, node=9)])
        with self.assertRaises(ValueError):
            search(lambda: Service(), [], seeds=-1)


class SearchEdgeTests(unittest.TestCase):
    def test_hunt_budget_zero_and_one(self) -> None:
        result = hunt("buggy", 0)
        self.assertEqual(result["seeds_tried"], 0)
        self.assertEqual(result["failures"], [])
        result = hunt("buggy", 1)
        self.assertEqual(result["seeds_tried"], 1)
        self.assertEqual(blind_search("buggy", 0)["seeds_tried"], 0)
        with self.assertRaises(ValueError):
            hunt("buggy", -1)
        with self.assertRaises(ValueError):
            blind_search("buggy", -1)

    def test_shrink_non_failing_seed(self) -> None:
        result = shrink(0, "fixed")
        self.assertFalse(result["shrunk"])
        self.assertEqual(result["shrunk_size"], result["original_size"])
        self.assertTrue(result["verdict"]["ok"])

    def test_parallel_workers_more_than_seeds(self) -> None:
        result = evaluate_seeds(range(3), "fixed", workers=99)
        self.assertEqual(result["total"], 3)
        self.assertEqual(result["failures"], 0)
        with self.assertRaises(ValueError):
            evaluate_seeds(range(3), "fixed", workers=0)
        with self.assertRaises(ValueError):
            compare_modes(-5)
        with self.assertRaises(ValueError):
            bench(seeds=1, worker_counts=[0])


class CliValidationTests(unittest.TestCase):
    def run_cli(self, argv):
        out, err = io.StringIO(), io.StringIO()
        try:
            with redirect_stdout(out), redirect_stderr(err):
                code = self._main(argv)
        except SystemExit as exc:
            code = exc.code
        return code, out.getvalue(), err.getvalue()

    @staticmethod
    def _main(argv):
        import sys
        old = sys.argv
        sys.argv = ["cli.py", *argv]
        try:
            return cli.main()
        finally:
            sys.argv = old

    def test_negative_counts_are_usage_errors(self) -> None:
        for argv in (["compare", "--seeds", "-5"],
                     ["search", "--seeds", "-1"],
                     ["run", "--payments", "-3"],
                     ["hunt", "--budget", "-1"],
                     ["search", "--show", "-1"],
                     ["compare", "--workers", "0"],
                     ["compare", "--workers", "-2"],
                     ["bench", "--workers", "abc"],
                     ["bench", "--workers", "0,-1"],
                     ["bench", "--seeds", "-1"]):
            code, _out, err = self.run_cli(argv)
            self.assertEqual(code, 2, f"{argv}: exit {code}")
            self.assertIn("error", err)
            self.assertNotIn("Traceback", err)

    def test_version_flag_matches_pyproject(self) -> None:
        import pathlib
        import re
        code, out, _err = self.run_cli(["--version"])
        self.assertEqual(code, 0)
        self.assertEqual(out.strip(), f"cli.py {cli.__version__}")
        pyproject = pathlib.Path(__file__).with_name(
            "pyproject.toml").read_text()
        match = re.search(r'^version = "([^"]+)"', pyproject, re.M)
        self.assertIsNotNone(match)
        self.assertEqual(match.group(1), cli.__version__)

    def test_any_seed_int_is_ok(self) -> None:
        code, out, _err = self.run_cli(
            ["run", "--mode", "fixed", "--seed", "-7", "--payments", "0"])
        self.assertEqual(code, 0, out)
        code, out, _err = self.run_cli(
            ["search", "--seeds", "0", "--workers", "1"])
        self.assertEqual(code, 0, out)
        self.assertIn("searched 0 seeds (none)", out)


if __name__ == "__main__":
    unittest.main()

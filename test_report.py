"""Tests for the standalone HTML report: python3 -m unittest test_report -v

The report is a debugging artifact: it must show the real verdict,
problems, fault windows, per-node balances, and client history for the
seed, be byte-identical on re-render, escape everything dynamic, and
reference nothing external (no JS, no URLs) so it opens offline.
"""

import io
import os
import sys
import tempfile
import unittest
from html import escape
from contextlib import redirect_stderr, redirect_stdout

import cli
from cluster import FEATURES, Cluster
from report import render_report, write_report


def run_and_render(mode="buggy", seed=0, **kwargs):
    cluster = Cluster(seed, mode, **kwargs)
    verdict = cluster.run()
    return cluster, verdict, render_report(cluster, verdict)


class ReportContentTests(unittest.TestCase):
    def test_buggy_seed0_header_and_verdict(self) -> None:
        _cluster, verdict, html_text = run_and_render()
        self.assertFalse(verdict["ok"])
        self.assertIn("FAIL", html_text)
        self.assertIn("seed 0", html_text)
        self.assertIn("buggy", html_text)
        self.assertIn(verdict["trace_hash"], html_text)
        self.assertIn("db6cfd18b78a85e0", html_text)  # known seed-0 hash
        self.assertIn("3 (quorum 2)", html_text)
        self.assertIn("40 payment(s)", html_text)

    def test_problems_are_classified(self) -> None:
        _cluster, verdict, html_text = run_and_render()
        self.assertIn(f"Problems ({len(verdict['problems'])})", html_text)
        # Seed 0 breaks expiry and read-your-writes (see RESULTS.md).
        self.assertIn("expired-committed", html_text)
        self.assertIn("history:read-your-writes", html_text)
        for problem in verdict["problems"]:
            # Escaped form must appear (history problems contain "->").
            self.assertIn(escape(problem, quote=True), html_text)

    def test_fault_timeline_windows(self) -> None:
        cluster, _verdict, html_text = run_and_render()
        faults = cluster.faults
        self.assertIn("Fault timeline (virtual time)", html_text)
        for label in ("Network partition", "Crash / restart",
                      "Long pause (freeze)", "Disk corruption",
                      "Clock skew"):
            self.assertIn(label, html_text)
        self.assertIn(f"{faults['partition_start']} ms - "
                      f"{faults['partition_heal']} ms", html_text)
        self.assertIn(f"crash {faults['crash_at']} ms", html_text)
        self.assertIn(f"restart {faults['restart_at']} ms", html_text)
        self.assertIn(f"{faults['pause_start']} ms - "
                      f"{faults['pause_end']} ms", html_text)
        self.assertIn(f"{faults['corruption_at']} ms", html_text)
        for skew in faults["clock_skews"]:
            self.assertIn(f"raw {skew:+d} ms", html_text)

    def test_balances_per_node_with_divergence_highlight(self) -> None:
        cluster, _verdict, html_text = run_and_render()
        self.assertIn("Final balances per node", html_text)
        for node in cluster.nodes:
            self.assertIn(f"node {node.node_id}", html_text)
            for balance in node.balances.values():
                self.assertIn(f">{balance}<", html_text)
        # Seed 0 buggy diverges during the run but gossip repairs it
        # by the end, so final balances converge...
        self.assertIn("All replicas converged", html_text)
        # ...while seed 1 buggy ends diverged: cells highlighted and
        # the summary names the diverged accounts.
        _c, _v, diverged_html = run_and_render(seed=1)
        self.assertIn('class="num diverge"', diverged_html)
        self.assertIn("Replicas diverged on:", diverged_html)

    def test_client_history_table(self) -> None:
        cluster, _verdict, html_text = run_and_render()
        self.assertIn("Client history (what the customer saw)", html_text)
        self.assertIn("pay-0", html_text)
        self.assertIn("balance of", html_text)  # at least one read row
        self.assertIn('badge good', html_text)  # committed / ok outcomes
        # One row per history entry (plus header rows elsewhere).
        self.assertGreaterEqual(html_text.count("<tr>"),
                                len(cluster.history))

    def test_coverage_features(self) -> None:
        _cluster, verdict, html_text = run_and_render()
        self.assertIn(
            f"Coverage features hit "
            f"({len(verdict['features'])}/{len(FEATURES)})", html_text)
        for feature in verdict["features"]:
            self.assertIn(feature, html_text)

    def test_fixed_seed_is_pass_and_clean(self) -> None:
        _cluster, verdict, html_text = run_and_render(mode="fixed")
        self.assertTrue(verdict["ok"])
        self.assertIn("PASS", html_text)
        self.assertIn("No problems", html_text)
        self.assertIn("All replicas converged", html_text)
        self.assertNotIn('class="num diverge"', html_text)

    def test_other_cluster_sizes(self) -> None:
        _c, _v, html_text = run_and_render(mode="fixed", seed=1, nodes=5)
        self.assertIn("5 (quorum 3)", html_text)
        _c, _v, html_text = run_and_render(mode="fixed", seed=1, nodes=1)
        self.assertIn("1 (quorum 1)", html_text)
        self.assertIn("a single node cannot be partitioned", html_text)


class ReportSafetyTests(unittest.TestCase):
    def test_deterministic_bytes(self) -> None:
        cluster, verdict, first = run_and_render()
        self.assertEqual(first, render_report(cluster, verdict))
        _c2, _v2, second = run_and_render()
        self.assertEqual(first, second)
        self.assertEqual(first.encode("utf-8"), second.encode("utf-8"))

    def test_dynamic_values_are_escaped(self) -> None:
        cluster, verdict, _html = run_and_render()
        evil = dict(verdict)
        evil["problems"] = ['<script>alert("x")</script> & <b>bold</b>']
        evil["ok"] = False
        html_text = render_report(cluster, evil,
                                  note='<img src=x onerror=alert(1)>')
        self.assertNotIn("<script>alert", html_text)
        self.assertNotIn("<img src=x", html_text)
        self.assertIn("&lt;script&gt;", html_text)
        self.assertIn("&lt;img", html_text)
        self.assertIn("&amp;", html_text)

    def test_no_external_references_or_js(self) -> None:
        _cluster, _verdict, html_text = run_and_render()
        for forbidden in ("http://", "https://", "<script", "<link",
                          "src=", "url(", "@import"):
            self.assertNotIn(forbidden, html_text)
        self.assertIn("<style>", html_text)  # inline CSS only

    def test_write_report_round_trip_and_bad_path(self) -> None:
        cluster, verdict, html_text = run_and_render()
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "report.html")
            self.assertEqual(write_report(path, cluster, verdict), path)
            with open(path, encoding="utf-8") as fh:
                self.assertEqual(fh.read(), html_text)
            with self.assertRaises(OSError):
                write_report(os.path.join(tmp, "nope", "report.html"),
                             cluster, verdict)


class CliHtmlTests(unittest.TestCase):
    def run_cli(self, argv):
        out, err = io.StringIO(), io.StringIO()
        old = sys.argv
        sys.argv = ["cli.py", *argv]
        try:
            with redirect_stdout(out), redirect_stderr(err):
                code = cli.main()
        except SystemExit as exc:
            code = exc.code
        finally:
            sys.argv = old
        return code, out.getvalue(), err.getvalue()

    def test_run_html_writes_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "report.html")
            # Buggy seed 0 fails, so run exits 1 -- but the report
            # (the point of the flag) must still be written.
            code, _out, err = self.run_cli(
                ["run", "--mode", "buggy", "--seed", "0",
                 "--html", path])
            self.assertEqual(code, 1)
            self.assertIn("html report written to", err)
            with open(path, encoding="utf-8") as fh:
                content = fh.read()
            self.assertIn("FAIL", content)
            self.assertIn("db6cfd18b78a85e0", content)

            code, _out, _err = self.run_cli(
                ["run", "--mode", "fixed", "--seed", "0",
                 "--html", path])
            self.assertEqual(code, 0)
            with open(path, encoding="utf-8") as fh:
                self.assertIn("PASS", fh.read())

    def test_shrink_html_reports_shrunk_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "report.html")
            code, out, err = self.run_cli(
                ["shrink", "--mode", "buggy", "--seed", "2",
                 "--html", path])
            self.assertEqual(code, 0, err)
            self.assertIn("shrunk workload:", out)
            with open(path, encoding="utf-8") as fh:
                content = fh.read()
            self.assertIn("FAIL", content)
            self.assertIn("Shrunk workload: 3 of 40 payments", content)
            self.assertIn("3 payment(s)", content)

    def test_bad_html_path_is_clean_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            for argv in (
                    ["run", "--mode", "buggy", "--seed", "0", "--html",
                     os.path.join(tmp, "missing-dir", "report.html")],
                    ["run", "--mode", "fixed", "--seed", "0", "--html",
                     tmp],  # a directory, not a file
                    ["shrink", "--mode", "buggy", "--seed", "2",
                     "--html",
                     os.path.join(tmp, "missing-dir", "report.html")]):
                code, _out, err = self.run_cli(argv)
                self.assertEqual(code, 2, f"{argv}: exit {code}")
                self.assertIn("cannot write HTML report", err)
                self.assertNotIn("Traceback", err)


if __name__ == "__main__":
    unittest.main()

"""Standalone HTML report for a single run.

``cli.py run --html report.html`` (or ``shrink --html ...``) writes one
self-contained file that shows, for one seed, everything needed to debug
it visually: the verdict, the classified problems, the fault timeline
in virtual milliseconds, final balances per node with divergence
highlighted, the client-visible history, and the coverage features the
run exercised.

The file is deliberately boring technology: inline CSS, no JavaScript,
no external assets, nothing fetched from anywhere. It opens offline,
prints cleanly, and can be attached to a bug report as-is. Rendering is
deterministic -- the same run produces byte-identical HTML (no
timestamps, no random ids, everything sorted) -- so two reports can be
diffed. Every dynamic value is HTML-escaped.
"""

from __future__ import annotations

from html import escape

from cluster import ACCOUNTS, FEATURES, Cluster
from history import PaymentHistory, ReadHistory
from results import CLASSES, classify_problem

_CSS = """
body { font-family: -apple-system, "Segoe UI", Roboto, Helvetica, Arial,
       sans-serif; color: #1a1a1a; background: #ffffff;
       margin: 2rem auto; max-width: 960px; padding: 0 1rem;
       line-height: 1.45; }
h1 { font-size: 1.4rem; margin-bottom: 0.2rem; }
h2 { font-size: 1.05rem; margin-top: 1.8rem; border-bottom: 2px solid #ddd;
     padding-bottom: 0.25rem; }
h3 { font-size: 0.95rem; margin: 1rem 0 0.3rem; }
table { border-collapse: collapse; width: 100%; margin: 0.5rem 0;
        font-size: 0.88rem; }
th, td { border: 1px solid #ccc; padding: 0.3rem 0.5rem;
         text-align: left; vertical-align: top; }
th { background: #f2f2f2; }
td.num, th.num { text-align: right; font-variant-numeric: tabular-nums; }
.mono { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas,
        monospace; font-size: 0.85em; }
.verdict { display: inline-block; font-weight: 700; padding: 0.15rem 0.6rem;
           border-radius: 0.25rem; color: #ffffff; }
.verdict.pass { background: #1e7d32; }
.verdict.fail { background: #b71c1c; }
.meta { color: #444; }
.note { background: #f7f7f7; border-left: 3px solid #999;
        padding: 0.4rem 0.7rem; }
td.diverge { background: #fff3cd; font-weight: 700; }
td.negative { background: #f8d7da; font-weight: 700; }
.badge { display: inline-block; padding: 0 0.4rem; border-radius: 0.25rem;
         font-size: 0.8em; font-weight: 600; }
.badge.good { background: #d7ecd9; color: #14551f; }
.badge.warn { background: #fdeec9; color: #6b4e00; }
.badge.bad { background: #f8d7da; color: #7a121c; }
ul.problems { margin: 0.3rem 0 0.8rem; padding-left: 1.2rem; }
ul.problems li { margin: 0.2rem 0; overflow-wrap: anywhere; }
.chips { line-height: 2; }
.chip { display: inline-block; background: #eef1f4; border: 1px solid #ccd3da;
        border-radius: 0.8rem; padding: 0 0.55rem; margin-right: 0.3rem;
        font-size: 0.8rem; }
footer { margin-top: 2rem; color: #666; font-size: 0.82rem;
         border-top: 1px solid #ddd; padding-top: 0.5rem; }
@media print {
  body { margin: 0; max-width: none; }
  h2 { break-after: avoid; }
  table, ul.problems { break-inside: avoid; }
}
""".strip()


def _e(value: object) -> str:
    """Escape any dynamic value for HTML text/attribute context."""
    return escape(str(value), quote=True)


def _fmt_ms(value: object) -> str:
    return "-" if value is None else f"{value} ms"


def _header(cluster: Cluster, verdict: dict, note: str | None) -> str:
    passed = bool(verdict["ok"])
    verdict_text = "PASS" if passed else "FAIL"
    verdict_class = "pass" if passed else "fail"
    stats = verdict.get("stats", {})
    history = verdict.get("history", {})
    rows = [
        ("Seed", verdict["seed"]),
        ("Mode", verdict["mode"]),
        ("Nodes", f"{verdict['nodes']} (quorum {verdict['quorum']})"),
        ("Workload profile", verdict.get("profile", "uniform")),
        ("Fault intensity", verdict.get("intensity", "normal")),
        ("Payments", len(cluster.workload)),
        ("Committed / rejected",
         f"{verdict.get('committed', '-')} / {verdict.get('rejected', '-')}"),
        ("Balance reads",
         f"{history.get('reads_ok', '-')} ok of {history.get('reads', '-')}"),
        ("Events", stats.get("events", "-")),
        ("Messages dropped / duplicated / queued",
         f"{stats.get('dropped', '-')} / {stats.get('duplicated', '-')} / "
         f"{stats.get('queued', '-')}"),
        ("Trace hash", verdict["trace_hash"]),
    ]
    table_rows = "\n".join(
        f'<tr><th scope="row">{_e(name)}</th>'
        f'<td class="mono">{_e(value)}</td></tr>'
        for name, value in rows)
    note_html = f'<p class="note">{_e(note)}</p>' if note else ""
    return f"""<h1>Software Time Machine run report</h1>
<p><span class="verdict {verdict_class}">{verdict_text}</span>
<span class="meta">seed {_e(verdict["seed"])}, {_e(verdict["mode"])} mode,
{_e(verdict["nodes"])} node(s), {len(cluster.workload)} payment(s)</span></p>
{note_html}
<table>
{table_rows}
</table>
<p class="meta">Replay this exact world:
<span class="mono">python3 cli.py replay --mode {_e(verdict["mode"])}
--seed {_e(verdict["seed"])} --nodes {_e(verdict["nodes"])}
--profile {_e(verdict.get("profile", "uniform"))}
--intensity {_e(verdict.get("intensity", "normal"))}
--payments {len(cluster.workload)}</span>
(the trace hash must match the one above).</p>"""


def _problems(verdict: dict) -> str:
    problems = list(verdict.get("problems", []))
    if not problems:
        return ("<h2>Problems</h2>\n"
                "<p>No problems: every invariant held and the client "
                "history was clean.</p>")
    grouped: dict[str, list[str]] = {}
    for problem in problems:
        grouped.setdefault(classify_problem(problem), []).append(problem)
    parts = [f"<h2>Problems ({len(problems)})</h2>"]
    # Known classes in results.CLASSES order, then anything unexpected,
    # sorted -- deterministic regardless of problem order.
    order = [c for c in CLASSES if c in grouped]
    order += sorted(c for c in grouped if c not in CLASSES)
    for cls in order:
        items = "\n".join(f"<li>{_e(p)}</li>" for p in grouped[cls])
        parts.append(
            f"<h3>{_e(cls)} ({len(grouped[cls])})</h3>\n"
            f'<ul class="problems">\n{items}\n</ul>')
    return "\n".join(parts)


def _fault_timeline(cluster: Cluster) -> str:
    faults = cluster.faults
    rows: list[tuple[str, str, str]] = []

    partition_nodes = faults.get("partition_nodes") or []
    if partition_nodes and not faults.get("partition_enabled", True):
        rows.append(("Network partition",
                     "not injected this seed (intensity roll said no)",
                     "-"))
    elif partition_nodes:
        nodes = ", ".join(str(n) for n in partition_nodes)
        rows.append((
            "Network partition",
            f"node(s) {nodes} cut off from the rest",
            f"{_fmt_ms(faults.get('partition_start'))} - "
            f"{_fmt_ms(faults.get('partition_heal'))} (then heals)"))
    else:
        rows.append(("Network partition",
                     "none (a single node cannot be partitioned)", "-"))

    if faults.get("crash_enabled", True):
        rows.append((
            "Crash / restart",
            f"node {faults.get('crash_node')} down, WAL replay on "
            "restart",
            f"crash {_fmt_ms(faults.get('crash_at'))}, "
            f"restart {_fmt_ms(faults.get('restart_at'))}"))
    else:
        rows.append(("Crash / restart",
                     "not injected this seed (intensity roll said no)",
                     "-"))
    if faults.get("pause_enabled", True):
        rows.append((
            "Long pause (freeze)",
            f"node {faults.get('pause_node')} frozen; messages queue "
            "and burst out on wake",
            f"{_fmt_ms(faults.get('pause_start'))} - "
            f"{_fmt_ms(faults.get('pause_end'))}"))
    else:
        rows.append(("Long pause (freeze)",
                     "not injected this seed (intensity roll said no)",
                     "-"))

    if faults.get("corruption_enabled"):
        corruption = (f"one WAL entry on node "
                      f"{faults.get('corruption_node')} flipped on disk")
    else:
        corruption = (f"not injected this seed (would have hit node "
                      f"{faults.get('corruption_node')})")
    rows.append(("Disk corruption", corruption,
                 _fmt_ms(faults.get("corruption_at"))))

    skews = faults.get("clock_skews") or []
    synced = faults.get("synced_skews") or []
    skew_text = "; ".join(
        f"node {i}: raw {skews[i]:+d} ms"
        + (f", synced {synced[i]:+d} ms" if i < len(synced) else "")
        for i in range(len(skews))) or "-"
    rows.append((
        "Clock skew",
        skew_text + " (buggy trusts the raw clock; fixed syncs and "
        "decides expiry from the quorum time interval)",
        "whole run"))

    body = "\n".join(
        f"<tr><td>{_e(name)}</td><td>{_e(what)}</td><td>{_e(when)}</td></tr>"
        for name, what, when in rows)
    return f"""<h2>Fault timeline (virtual time)</h2>
<table>
<tr><th>Fault</th><th>What</th><th>When</th></tr>
{body}
</table>"""


def _balances(cluster: Cluster) -> str:
    accounts = list(ACCOUNTS)
    for node in cluster.nodes:
        for name in sorted(node.balances):
            if name not in accounts:
                accounts.append(name)
    diverged = [name for name in accounts
                if len({node.balances.get(name)
                        for node in cluster.nodes}) > 1]
    header = "".join(f'<th class="num">node {node.node_id}</th>'
                     for node in cluster.nodes)
    rows = []
    for name in accounts:
        cells = []
        for node in cluster.nodes:
            balance = node.balances.get(name)
            classes = []
            if name in diverged:
                classes.append("diverge")
            if isinstance(balance, int) and balance < 0:
                classes.append("negative")
            class_attr = (f' class="num {" ".join(classes)}"'
                          if classes else ' class="num"')
            cells.append(f"<td{class_attr}>{_e(balance)}</td>")
        rows.append(f"<tr><td>{_e(name)}</td>{''.join(cells)}</tr>")
    if diverged:
        summary = ("Replicas diverged on: "
                   + ", ".join(_e(name) for name in diverged)
                   + " (highlighted).")
    else:
        summary = "All replicas converged to identical balances."
    return f"""<h2>Final balances per node</h2>
<p>{summary}</p>
<table>
<tr><th>Account</th>{header}</tr>
{chr(10).join(rows)}
</table>"""


def _outcome_badge(status: str) -> str:
    # committed/ok/duplicate-ignored: the client got a good answer.
    # rejected: a clean no (can be correct behaviour, e.g. insufficient
    # funds or no quorum) -- shown neutral, not as a failure.
    # lost/pending: the client never got an answer -- that is a failure.
    if status in ("committed", "ok", "duplicate-ignored"):
        kind = "good"
    elif status == "rejected":
        kind = "warn"
    else:
        kind = "bad"
    return f'<span class="badge {kind}">{_e(status)}</span>'


def _history(cluster: Cluster) -> str:
    entries = sorted(
        cluster.history,
        key=lambda e: (e.invoke_ms, e.kind,
                       getattr(e, "payment_id", ""),
                       getattr(e, "account", "")))
    if not entries:
        return ("<h2>Client history</h2>\n"
                "<p>No client requests were recorded.</p>")
    rows = []
    for entry in entries:
        if isinstance(entry, PaymentHistory):
            what = (f"{entry.payment_id}: {entry.sender} -> "
                    f"{entry.receiver} {entry.amount} via node "
                    f"{entry.node_id}")
            result = f"seq {entry.seq}" if entry.seq is not None else "-"
        elif isinstance(entry, ReadHistory):
            what = (f"balance of {entry.account} via node "
                    f"{entry.node_id}")
            result = (f"balance {entry.balance}, "
                      f"watermark {entry.watermark}"
                      if entry.balance is not None else "-")
        else:  # pragma: no cover - history only holds the two kinds
            what, result = str(entry), "-"
        rows.append(
            f'<tr><td class="num">{entry.invoke_ms}</td>'
            f"<td>{_e(entry.kind)}</td><td>{_e(entry.client)}</td>"
            f"<td>{_e(what)}</td>"
            f"<td>{_outcome_badge(entry.status)}"
            f"{'' if entry.response_ms is None else f' @ {entry.response_ms} ms'}"
            f"</td><td>{_e(result)}</td><td>{_e(entry.detail)}</td></tr>")
    return f"""<h2>Client history (what the customer saw)</h2>
<p class="meta">Outcome: committed/ok = good answer, rejected = clean no
(can be correct), lost = no answer by end of run.</p>
<table>
<tr><th class="num">Invoke (ms)</th><th>Kind</th><th>Client</th>
<th>Request</th><th>Outcome</th><th>Result</th><th>Detail</th></tr>
{chr(10).join(rows)}
</table>"""


def _coverage(verdict: dict) -> str:
    features = sorted(verdict.get("features", []))
    chips = " ".join(f'<span class="chip">{_e(f)}</span>' for f in features)
    return f"""<h2>Coverage features hit ({len(features)}/{len(FEATURES)})</h2>
<p class="chips">{chips if chips else "none"}</p>"""


def render_report(cluster: Cluster, verdict: dict | None = None,
                  note: str | None = None) -> str:
    """Render one finished run as a standalone HTML document.

    ``cluster`` must already have run (``cluster.run()``); pass its
    ``verdict`` if you have it, otherwise it is computed here. The
    output is deterministic: same run, identical bytes.
    """
    if verdict is None:
        verdict = cluster.verdict()
    title = (f"Software Time Machine: seed {verdict['seed']} "
             f"({verdict['mode']}) - "
             f"{'PASS' if verdict['ok'] else 'FAIL'}")
    sections = [
        _header(cluster, verdict, note),
        _problems(verdict),
        _fault_timeline(cluster),
        _balances(cluster),
        _history(cluster),
        _coverage(verdict),
    ]
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{_e(title)}</title>
<style>
{_CSS}
</style>
</head>
<body>
{chr(10).join(sections)}
<footer>Generated by Software Time Machine (report.py). Deterministic:
re-rendering the same run produces this exact file. Virtual times are
simulation milliseconds, not wall clock.</footer>
</body>
</html>
"""


def write_report(path: str, cluster: Cluster,
                 verdict: dict | None = None,
                 note: str | None = None) -> str:
    """Write :func:`render_report` to ``path``; returns the path.

    Raises ``OSError`` unchanged on an unwritable path -- callers (the
    CLI) turn that into a clean usage error.
    """
    html_text = render_report(cluster, verdict, note=note)
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(html_text)
    return path

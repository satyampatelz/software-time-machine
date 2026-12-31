"""Software Time Machine CLI.

Examples:
  python3 cli.py search --mode buggy --seeds 200
  python3 cli.py run    --mode fixed --seed 42 --payments 60
  python3 cli.py replay --mode buggy --seed 7
  python3 cli.py compare --seeds 500
  python3 cli.py compare --seeds 2000 --workers 4
  python3 cli.py search  --mode buggy --seeds 500 --workers 4
  python3 cli.py bench   --seeds 100
  python3 cli.py shrink --mode buggy --seed 0 --payments 40
  python3 cli.py hunt   --mode buggy --budget 200 --compare
  python3 cli.py breakdown --mode buggy --seeds 2000 --workers 4
  python3 cli.py compare --seeds 500 --nodes 5   (also 7; quorum=majority)
  python3 cli.py run    --mode buggy --seed 0 --html report.html
  python3 cli.py shrink --mode buggy --seed 2 --html report.html
  python3 cli.py compare --seeds 500 --profile hot-account
  python3 cli.py hunt   --mode buggy --budget 200 --profile whale --compare
  python3 cli.py compare --seeds 500 --intensity brutal
  python3 cli.py compare --seeds 500 --intensity mild

Workload profiles (--profile, default uniform): uniform, bursty
(payments in tight bursts), hot-account (one draining account takes
~80% of payments), chain (A->B->C->... dependent payments), whale
(a few huge payments among small ones).
"""

from __future__ import annotations

import argparse
import json
import os
import sys

from dataclasses import asdict

from cluster import FEATURES, INTENSITIES, PROFILES, Cluster
from history import format_history
from hunt import blind_search, hunt
from parallel import bench, compare_modes, evaluate_seeds
from report import write_report
from results import breakdown, format_breakdown
from shrink import shrink

__version__ = "0.5.0"


def _non_negative_int(text: str) -> int:
    """argparse type: counts (seeds/payments/budget/show) may be 0
    but never negative -- a clean usage error, not a silent no-op."""
    value = int(text)
    if value < 0:
        raise argparse.ArgumentTypeError(f"must be >= 0, got {value}")
    return value


def _positive_int(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be >= 1, got {value}")
    return value


def _write_html(path: str, cluster: Cluster, verdict: dict,
                note: str | None = None) -> bool:
    """Write the HTML report; an unwritable path is a clean error
    (exit 2 at the call site), never a traceback."""
    try:
        write_report(path, cluster, verdict, note=note)
    except OSError as exc:
        print(f"error: cannot write HTML report to {path!r}: {exc}",
              file=sys.stderr)
        return False
    print(f"html report written to {path}", file=sys.stderr)
    return True


def cmd_run(args: argparse.Namespace) -> int:
    cluster = Cluster(args.seed, args.mode, payments=args.payments,
                      nodes=args.nodes, profile=args.profile,
                      intensity=args.intensity)
    verdict = cluster.run()
    if args.trace:
        print("\n".join(cluster.engine.trace))
    if args.history:
        print("client history (what the customer saw):")
        print(format_history(cluster.history))
        if verdict["history_problems"]:
            print(f"history checker: {len(verdict['history_problems'])} "
                  f"violation(s)")
            for problem in verdict["history_problems"]:
                print(f"  {problem}")
        else:
            print("history checker: clean -- every ack and read was true")
    print(json.dumps(verdict, indent=2))
    if args.report:
        try:
            with open(args.report, "w", encoding="utf-8") as fh:
                json.dump({"verdict": verdict,
                           "trace": cluster.engine.trace,
                           "history": [asdict(e)
                                       for e in cluster.history]},
                          fh, indent=2)
        except OSError as exc:
            print(f"error: cannot write JSON report to "
                  f"{args.report!r}: {exc}", file=sys.stderr)
            return 2
        print(f"report written to {args.report}", file=sys.stderr)
    if args.html and not _write_html(args.html, cluster, verdict):
        return 2
    return 0 if verdict["ok"] else 1


def cmd_search(args: argparse.Namespace) -> int:
    if args.workers == 1:
        # Sequential search stops as soon as enough failures are found.
        failures = []
        history_failures = 0
        searched = 0
        for seed in range(args.seeds):
            verdict = Cluster(seed, args.mode, payments=args.payments,
                              nodes=args.nodes,
                              profile=args.profile,
                              intensity=args.intensity).run()
            searched += 1
            if verdict["history_problems"]:
                history_failures += 1
            if not verdict["ok"]:
                failures.append((seed, verdict["problems"][0]))
                if len(failures) >= args.show:
                    break
        total_failures = None
    else:
        # Parallel search evaluates the whole range (that is what makes
        # it fast), then shows the lowest failing seeds -- the same
        # failures sequential search would find first.
        result = evaluate_seeds(range(args.seeds), args.mode,
                                payments=args.payments,
                                workers=args.workers, nodes=args.nodes,
                                profile=args.profile,
                                intensity=args.intensity)
        searched = result["total"]
        history_failures = result["history_failures"]
        total_failures = result["failures"]
        failures = [(seed, result["first_problems"][seed])
                    for seed in result["failure_seeds"][:args.show]]
    span = f"0..{searched - 1}" if searched else "none"
    print(f"mode={args.mode} nodes={args.nodes} profile={args.profile} "
          f"intensity={args.intensity} searched {searched} seeds "
          f"({span}), failures shown: {len(failures)}"
          + (f" of {total_failures} total" if total_failures is not None
             else "")
          + f" (history violations in {history_failures} of them)")
    for seed, problem in failures:
        print(f"  seed {seed}: {problem}")
        print(f"    replay: python3 cli.py replay --mode {args.mode} "
              f"--seed {seed} --nodes {args.nodes} "
              f"--profile {args.profile} "
              f"--intensity {args.intensity}")
    return 0


def cmd_replay(args: argparse.Namespace) -> int:
    hashes = []
    for attempt in (1, 2):
        cluster = Cluster(args.seed, args.mode, payments=args.payments,
                          nodes=args.nodes, profile=args.profile,
                          intensity=args.intensity)
        verdict = cluster.run()
        hashes.append(verdict["trace_hash"])
        if attempt == 1:
            print("\n".join(cluster.engine.trace))
            print(json.dumps(verdict, indent=2))
    print(f"replay identical: {hashes[0]} == {hashes[1]} -> "
          f"{hashes[0] == hashes[1]}")
    return 0 if hashes[0] == hashes[1] else 1


def cmd_compare(args: argparse.Namespace) -> int:
    results = compare_modes(args.seeds, payments=args.payments,
                            workers=args.workers, nodes=args.nodes,
                            profile=args.profile,
                            intensity=args.intensity)
    print(f"nodes={args.nodes} (quorum {args.nodes // 2 + 1}) "
          f"profile={args.profile} intensity={args.intensity}")
    for mode in ("buggy", "fixed"):
        r = results[mode]
        print(f"{mode:>5}: {r['failures']}/{args.seeds} seeds broke a rule "
              f"(history violations: {r['history_failures']}/{args.seeds})"
              + (f" (first: seed {r['first_failing_seed']})"
                 if r["first_failing_seed"] is not None else ""))
    return 0


def cmd_bench(args: argparse.Namespace) -> int:
    worker_counts = None
    if args.workers:
        worker_counts = [int(w) for w in args.workers.split(",") if w]
    rows = bench(seeds=args.seeds, payments=args.payments,
                 worker_counts=worker_counts, nodes=args.nodes)
    print(f"bench: {args.seeds} seeds/mode x 2 modes, "
          f"{args.payments} payments/run, "
          f"{os.cpu_count()} CPUs on this machine "
          f"(pool startup included in parallel timings)")
    print(f"{'workers':>7} {'runs':>6} {'seconds':>8} "
          f"{'seeds/sec':>10} {'events/sec':>11} {'speedup':>8}  failures")
    for row in rows:
        failures = ", ".join(f"{mode} {count}"
                              for mode, count in row["failures"].items())
        print(f"{row['workers']:>7} {row['runs']:>6} "
              f"{row['seconds']:>8.2f} {row['seeds_per_sec']:>10.1f} "
              f"{row['events_per_sec']:>11.0f} {row['speedup']:>7.2f}x  "
              f"{failures}")
    return 0


def cmd_shrink(args: argparse.Namespace) -> int:
    result = shrink(args.seed, args.mode, payments=args.payments,
                    nodes=args.nodes, profile=args.profile,
                      intensity=args.intensity)
    verdict = result["verdict"]
    print(f"mode={args.mode} seed={args.seed} nodes={args.nodes} "
          f"profile={args.profile} intensity={args.intensity}")
    print(f"original workload: {result['original_size']} payments")
    if verdict["ok"]:
        print("no rule broken -- nothing to shrink")
        note = ("Original workload: no rule broken, nothing to shrink.")
    else:
        print(f"shrunk workload:   {result['shrunk_size']} payments "
              f"({result['runs']} replay runs)")
        print("remaining payments:")
        for p in result["workload"]:
            print(f"  t={p.at_ms:>3}ms  {p.payment_id:<8} "
                  f"{p.sender}->{p.receiver} {p.amount} "
                  f"via node {p.node_id}")
        print("broken rule(s):")
        for problem in verdict["problems"]:
            print(f"  {problem}")
        note = (f"Shrunk workload: {result['shrunk_size']} of "
                f"{result['original_size']} payments "
                f"({result['runs']} replay runs). Removing any one "
                f"remaining payment makes the failure disappear.")
    if args.html:
        # Re-run the (possibly shrunk) workload to get the cluster
        # state behind the verdict; determinism makes it identical.
        cluster = Cluster(args.seed, args.mode,
                          workload=result["workload"], nodes=args.nodes,
                          profile=args.profile,
                          intensity=args.intensity)
        html_verdict = cluster.run()
        if not _write_html(args.html, cluster, html_verdict, note=note):
            return 2
    return 0


def cmd_hunt(args: argparse.Namespace) -> int:
    result = hunt(args.mode, args.budget, payments=args.payments,
                  hunt_seed=args.hunt_seed, nodes=args.nodes,
                  profile=args.profile, intensity=args.intensity)
    print(f"hunt mode={args.mode} budget={args.budget} "
          f"hunt-seed={args.hunt_seed} nodes={args.nodes} "
          f"profile={args.profile} intensity={args.intensity}")
    print(f"runs tried:      {result['seeds_tried']}")
    print(f"failures found:  {len(result['failures'])}")
    for failure in result["failures"][:args.show]:
        print(f"  seed {failure['seed']} ({failure['origin']}, "
              f"{failure['payments']} payments): {failure['problem']}")
    if len(result["failures"]) > args.show:
        print(f"  ... and {len(result['failures']) - args.show} more")
    print(f"feature coverage: {len(result['features'])}/{len(FEATURES)}")
    print(f"  {', '.join(result['features'])}")
    print(f"corpus size:     {result['corpus_size']}")
    if args.compare:
        blind = blind_search(args.mode, args.budget,
                             payments=args.payments, nodes=args.nodes,
                             profile=args.profile,
                             intensity=args.intensity)
        print(f"\nblind sequential, same budget {args.budget}:")
        print(f"failures found:  {len(blind['failures'])}")
        print(f"feature coverage: {len(blind['features'])}/{len(FEATURES)}")
        extra = sorted(set(result["features"]) - set(blind["features"]))
        if extra:
            print(f"features only hunt reached: {', '.join(extra)}")
    return 0


def cmd_breakdown(args: argparse.Namespace) -> int:
    result = breakdown(args.seeds, mode=args.mode,
                       payments=args.payments, workers=args.workers,
                       nodes=args.nodes, profile=args.profile,
                      intensity=args.intensity)
    print(format_breakdown(result))
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Software Time Machine")
    parser.add_argument("--version", action="version",
                        version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    def common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--mode", choices=["buggy", "fixed"], default="buggy")
        p.add_argument("--payments", type=_non_negative_int, default=40)
        p.add_argument("--nodes", type=_positive_int, default=3,
                       help="cluster size (default 3; quorum is a "
                            "majority, floor(N/2)+1 -- even sizes are "
                            "allowed but waste a node, e.g. 4 nodes "
                            "still need a quorum of 3 like 5)")
        p.add_argument("--profile", choices=list(PROFILES),
                       default="uniform",
                       help="workload shape (default uniform; bursty, "
                            "hot-account, chain, whale stress other "
                            "contention shapes)")
        p.add_argument("--intensity", choices=list(INTENSITIES),
                       default="normal",
                       help="fault severity (default normal; mild = "
                            "faults rarer/shorter/smaller, brutal = "
                            "near-certain, long, and large)")

    p = sub.add_parser("run", help="run one seed")
    common(p)
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--trace", action="store_true")
    p.add_argument("--history", action="store_true",
                   help="print client-visible history + checker result")
    p.add_argument("--report", help="write JSON report with full trace")
    p.add_argument("--html", metavar="PATH",
                   help="write a standalone HTML report of this run "
                        "(verdict, problems, fault timeline, balances, "
                        "client history, coverage; no JS, no external "
                        "assets)")
    p.set_defaults(fn=cmd_run)

    p = sub.add_parser("search", help="search seeds for a broken rule")
    common(p)
    p.add_argument("--seeds", type=_non_negative_int, default=200)
    p.add_argument("--show", type=_non_negative_int, default=5)
    p.add_argument("--workers", type=_positive_int, default=None,
                   help="parallel workers (default: CPU count; "
                        "1 = sequential with early stop)")
    p.set_defaults(fn=cmd_search)

    p = sub.add_parser("replay", help="replay one seed twice, prove identical")
    common(p)
    p.add_argument("--seed", type=int, required=True)
    p.set_defaults(fn=cmd_replay)

    p = sub.add_parser("shrink", help="minimize a failing workload")
    common(p)
    p.add_argument("--seed", type=int, required=True)
    p.add_argument("--html", metavar="PATH",
                   help="write a standalone HTML report of the shrunk "
                        "run (same format as run --html)")
    p.set_defaults(fn=cmd_shrink)

    p = sub.add_parser("hunt", help="coverage-guided seed/workload search")
    common(p)
    p.add_argument("--budget", type=_non_negative_int, default=200,
                   help="cluster runs allowed (same unit as blind search)")
    p.add_argument("--hunt-seed", type=int, default=0)
    p.add_argument("--show", type=_non_negative_int, default=5)
    p.add_argument("--compare", action="store_true",
                   help="also run blind sequential search, same budget")
    p.set_defaults(fn=cmd_hunt)

    p = sub.add_parser("compare", help="buggy vs fixed over many seeds")
    p.add_argument("--seeds", type=_non_negative_int, default=500)
    p.add_argument("--payments", type=_non_negative_int, default=40)
    p.add_argument("--workers", type=_positive_int, default=None,
                   help="parallel workers (default: CPU count; "
                        "results identical for any worker count)")
    p.add_argument("--nodes", type=_positive_int, default=3,
                   help="cluster size (default 3; quorum=majority; "
                        "even sizes waste a node)")
    p.add_argument("--profile", choices=list(PROFILES),
                   default="uniform",
                   help="workload shape (default uniform; bursty, "
                        "hot-account, chain, whale)")
    p.add_argument("--intensity", choices=list(INTENSITIES),
                   default="normal",
                   help="fault severity (default normal; mild, "
                        "brutal)")
    p.set_defaults(fn=cmd_compare)

    p = sub.add_parser("bench",
                       help="seeds/sec sequential vs parallel")
    p.add_argument("--seeds", type=_non_negative_int, default=100,
                   help="seeds per mode (both modes are run)")
    p.add_argument("--payments", type=_non_negative_int, default=40)
    p.add_argument("--workers", default=None,
                   help="comma list, e.g. 1,2,4 "
                        "(default: 1,2,4,... up to CPU count)")
    p.add_argument("--nodes", type=_positive_int, default=3,
                   help="cluster size (default 3; quorum=majority)")
    p.set_defaults(fn=cmd_bench)

    p = sub.add_parser("breakdown",
                       help="failure-kind breakdown over many seeds")
    common(p)
    p.add_argument("--seeds", type=_non_negative_int, default=500)
    p.add_argument("--workers", type=_positive_int, default=None,
                   help="parallel workers (default: CPU count; "
                        "results identical for any worker count)")
    p.set_defaults(fn=cmd_breakdown)

    args = parser.parse_args()
    if args.command == "bench" and args.workers:
        # bench takes a comma list ("1,2,4"); validate it here so a
        # typo is a clean usage error (exit 2), never a traceback.
        try:
            counts = [int(w) for w in args.workers.split(",") if w.strip()]
        except ValueError:
            parser.error("--workers must be a comma list of integers, "
                         f"e.g. 1,2,4 (got {args.workers!r})")
        if not counts or any(c < 1 for c in counts):
            parser.error("--workers counts must each be at least 1")
    return args.fn(args)


if __name__ == "__main__":
    raise SystemExit(main())

"""Software Time Machine CLI.

Examples:
  python3 cli.py search --mode buggy --seeds 200
  python3 cli.py run    --mode fixed --seed 42 --payments 60
  python3 cli.py replay --mode buggy --seed 7
  python3 cli.py compare --seeds 500
  python3 cli.py shrink --mode buggy --seed 0 --payments 40
"""

from __future__ import annotations

import argparse
import json
import sys

from cluster import Cluster
from shrink import shrink


def cmd_run(args: argparse.Namespace) -> int:
    cluster = Cluster(args.seed, args.mode, payments=args.payments)
    verdict = cluster.run()
    if args.trace:
        print("\n".join(cluster.engine.trace))
    print(json.dumps(verdict, indent=2))
    if args.report:
        with open(args.report, "w", encoding="utf-8") as fh:
            json.dump({"verdict": verdict, "trace": cluster.engine.trace},
                      fh, indent=2)
        print(f"report written to {args.report}", file=sys.stderr)
    return 0 if verdict["ok"] else 1


def cmd_search(args: argparse.Namespace) -> int:
    failures = []
    for seed in range(args.seeds):
        verdict = Cluster(seed, args.mode, payments=args.payments).run()
        if not verdict["ok"]:
            failures.append(verdict)
            if len(failures) >= args.show:
                break
    print(f"mode={args.mode} searched seeds 0..{args.seeds - 1}, "
          f"failures shown: {len(failures)}")
    for verdict in failures:
        print(f"  seed {verdict['seed']}: {verdict['problems'][0]}")
        print(f"    replay: python3 cli.py replay --mode {args.mode} "
              f"--seed {verdict['seed']}")
    return 0


def cmd_replay(args: argparse.Namespace) -> int:
    hashes = []
    for attempt in (1, 2):
        cluster = Cluster(args.seed, args.mode, payments=args.payments)
        verdict = cluster.run()
        hashes.append(verdict["trace_hash"])
        if attempt == 1:
            print("\n".join(cluster.engine.trace))
            print(json.dumps(verdict, indent=2))
    print(f"replay identical: {hashes[0]} == {hashes[1]} -> "
          f"{hashes[0] == hashes[1]}")
    return 0 if hashes[0] == hashes[1] else 1


def cmd_compare(args: argparse.Namespace) -> int:
    for mode in ("buggy", "fixed"):
        bad = 0
        first = None
        for seed in range(args.seeds):
            verdict = Cluster(seed, mode, payments=args.payments).run()
            if not verdict["ok"]:
                bad += 1
                if first is None:
                    first = verdict["seed"]
        print(f"{mode:>5}: {bad}/{args.seeds} seeds broke a rule"
              + (f" (first: seed {first})" if first is not None else ""))
    return 0


def cmd_shrink(args: argparse.Namespace) -> int:
    result = shrink(args.seed, args.mode, payments=args.payments)
    verdict = result["verdict"]
    print(f"mode={args.mode} seed={args.seed}")
    print(f"original workload: {result['original_size']} payments")
    if verdict["ok"]:
        print("no rule broken -- nothing to shrink")
        return 0
    print(f"shrunk workload:   {result['shrunk_size']} payments "
          f"({result['runs']} replay runs)")
    print("remaining payments:")
    for p in result["workload"]:
        print(f"  t={p.at_ms:>3}ms  {p.payment_id:<8} "
              f"{p.sender}->{p.receiver} {p.amount} via node {p.node_id}")
    print("broken rule(s):")
    for problem in verdict["problems"]:
        print(f"  {problem}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Software Time Machine")
    sub = parser.add_subparsers(dest="command", required=True)

    def common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--mode", choices=["buggy", "fixed"], default="buggy")
        p.add_argument("--payments", type=int, default=40)

    p = sub.add_parser("run", help="run one seed")
    common(p)
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--trace", action="store_true")
    p.add_argument("--report", help="write JSON report with full trace")
    p.set_defaults(fn=cmd_run)

    p = sub.add_parser("search", help="search seeds for a broken rule")
    common(p)
    p.add_argument("--seeds", type=int, default=200)
    p.add_argument("--show", type=int, default=5)
    p.set_defaults(fn=cmd_search)

    p = sub.add_parser("replay", help="replay one seed twice, prove identical")
    common(p)
    p.add_argument("--seed", type=int, required=True)
    p.set_defaults(fn=cmd_replay)

    p = sub.add_parser("shrink", help="minimize a failing workload")
    common(p)
    p.add_argument("--seed", type=int, required=True)
    p.set_defaults(fn=cmd_shrink)

    p = sub.add_parser("compare", help="buggy vs fixed over many seeds")
    p.add_argument("--seeds", type=int, default=500)
    p.add_argument("--payments", type=int, default=40)
    p.set_defaults(fn=cmd_compare)

    args = parser.parse_args()
    return args.fn(args)


if __name__ == "__main__":
    raise SystemExit(main())

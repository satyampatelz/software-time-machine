"""Failure-kind breakdown: WHICH rules break, not just how often.

``compare`` answers "how many seeds broke a rule?". This module answers
the more useful question for a results table: "of those seeds, how many
broke each kind of rule -- negative balance, double-apply, a customer
shown a stale balance, ...?" One seed can break several kinds, so the
per-class seed counts overlap and do not sum to the failure total;
that is stated wherever the numbers are printed.

Aggregation is deterministic: summaries are sorted by seed before
counting, so the result is identical for any worker count.
"""

from __future__ import annotations

import multiprocessing
import os
import re

from cluster import Cluster, validate_intensity, validate_profile

# Display order for reports: ledger safety first, then what the
# customer saw (history), then anything unclassified.
CLASSES = [
    "negative-balance",
    "double-apply",
    "money-conservation",
    "convergence",
    "expired-committed",
    "wal-checksum-corruption",
    "history:read-your-writes",
    "history:monotonic-reads",
    "history:phantom-commit",
    "history:ack-honesty",
    "history:read-consistency",
    "history:serializability",
    "other",
]

_HISTORY_PREFIXES = (
    "read-your-writes",
    "monotonic-reads",
    "phantom-commit",
    "ack-honesty",
    "read-consistency",
    "serializability",
)

_DOUBLE_APPLY = re.compile(r"applied \d+ times")


def classify_problem(problem: str) -> str:
    """Map one verdict problem string to its failure class."""
    if problem.startswith("history: "):
        rest = problem[len("history: "):]
        for prefix in _HISTORY_PREFIXES:
            if rest.startswith(prefix + ":"):
                return f"history:{prefix}"
        return "other"
    if "(negative)" in problem:
        return "negative-balance"
    if _DOUBLE_APPLY.search(problem):
        return "double-apply"
    if "money not conserved" in problem:
        return "money-conservation"
    if "did not converge" in problem:
        return "convergence"
    if problem.startswith("expired payment") and "committed" in problem:
        return "expired-committed"
    if "checksum mismatch" in problem:
        return "wal-checksum-corruption"
    return "other"


def _summarize(seed: int, mode: str, payments: int,
               nodes: int = 3, profile: str = "uniform",
               intensity: str = "normal") -> dict:
    verdict = Cluster(seed, mode, payments=payments, nodes=nodes,
                      profile=profile, intensity=intensity).run()
    classes = [classify_problem(p) for p in verdict["problems"]]
    return {
        "seed": seed,
        "ok": verdict["ok"],
        "classes": classes,
        "history_bad": bool(verdict["history_problems"]),
        "events": verdict["stats"]["events"],
    }


def _chunk(task: tuple[list[int], str, int, int, str, str]) -> list[dict]:
    seeds, mode, payments, nodes, profile, intensity = task
    return [_summarize(seed, mode, payments, nodes, profile, intensity)
            for seed in seeds]


def aggregate(summaries: list[dict]) -> dict:
    """Pure deterministic aggregation over per-seed summaries."""
    summaries = sorted(summaries, key=lambda s: s["seed"])
    per_class = {
        cls: {"seeds": 0, "instances": 0, "first_seed": None}
        for cls in CLASSES
    }
    for summary in summaries:
        # A class name this build does not know (e.g. from a newer
        # checker) counts as "other" instead of crashing aggregation.
        classes = [cls if cls in per_class else "other"
                   for cls in summary["classes"]]
        for cls in classes:
            per_class[cls]["instances"] += 1
        for cls in set(classes):
            per_class[cls]["seeds"] += 1
            if per_class[cls]["first_seed"] is None:
                per_class[cls]["first_seed"] = summary["seed"]
    failures = [s for s in summaries if not s["ok"]]
    return {
        "total": len(summaries),
        "failures": len(failures),
        "first_failing_seed": failures[0]["seed"] if failures else None,
        "history_failures": sum(1 for s in summaries if s["history_bad"]),
        "events": sum(s["events"] for s in summaries),
        "per_class": per_class,
    }


def breakdown(seeds: int, mode: str = "buggy", payments: int = 40,
              workers: int | None = None, nodes: int = 3,
              profile: str = "uniform",
              intensity: str = "normal") -> dict:
    """Run seeds 0..seeds-1 for one mode and break failures down by kind."""
    if seeds < 0:
        raise ValueError(f"seeds must be >= 0, got {seeds}")
    validate_profile(profile)
    validate_intensity(intensity)
    if workers is not None and workers < 1:
        raise ValueError(f"workers must be >= 1, got {workers}")
    seed_list = list(range(seeds))
    if workers is None:
        workers = os.cpu_count() or 1
    workers = max(1, min(workers, len(seed_list) or 1))

    if workers == 1 or len(seed_list) < 16:
        summaries = [_summarize(s, mode, payments, nodes, profile,
                                intensity)
                     for s in seed_list]
        used = 1
    else:
        size = max(1, -(-len(seed_list) // (workers * 4)))
        tasks = [(seed_list[i:i + size], mode, payments, nodes,
                  profile, intensity)
                 for i in range(0, len(seed_list), size)]
        ctx = (multiprocessing.get_context("fork")
               if "fork" in multiprocessing.get_all_start_methods()
               else multiprocessing.get_context())
        with ctx.Pool(processes=workers) as pool:
            summaries = [s for part in pool.map(_chunk, tasks) for s in part]
        used = workers

    result = aggregate(summaries)
    result.update({"mode": mode, "payments": payments,
                   "workers": used, "nodes": nodes,
                   "profile": profile, "intensity": intensity})
    return result


def format_breakdown(result: dict) -> str:
    total = result["total"]
    failures = result["failures"]
    lines = [
        f"mode={result['mode']} seeds={total} "
        f"payments/run={result['payments']} workers={result['workers']} "
        f"nodes={result.get('nodes', 3)} "
        f"profile={result.get('profile', 'uniform')} "
        f"intensity={result.get('intensity', 'normal')}",
        f"failing seeds: {failures}/{total} "
        f"({100 * failures / total:.1f}% of seeds)" if total else
        "failing seeds: 0/0",
        "",
        f"{'failure class':<32} {'seeds':>6} {'% seeds':>8} "
        f"{'% failing':>10} {'instances':>10} {'first seed':>11}",
    ]
    for cls in CLASSES:
        row = result["per_class"][cls]
        if row["seeds"] == 0:
            continue
        lines.append(
            f"{cls:<32} {row['seeds']:>6} "
            f"{100 * row['seeds'] / total if total else 0:>7.1f}% "
            f"{100 * row['seeds'] / failures if failures else 0:>9.1f}% "
            f"{row['instances']:>10} {row['first_seed']:>11}")
    lines.append("")
    lines.append("Note: one seed can break several classes, so class "
                 "seed counts overlap and do not sum to the failing total.")
    return "\n".join(lines)

"""Parallel seed evaluation: many independent worlds, many cores.

Each seed is a fully independent deterministic run, so seed ranges
parallelize perfectly -- there is no shared state to synchronize.
Workers evaluate chunks of seeds and return small summaries; the
parent aggregates deterministically (sorted by seed), so parallel
results are identical to sequential results for the same seeds:
same failure count, same history-violation count, and the first
failing seed is the minimum, never "whichever worker finished first".

Small ranges and ``workers=1`` run sequentially in-process: spawning
a pool for a handful of seeds would cost more than it saves.
"""

from __future__ import annotations

import multiprocessing
import os
import time

from cluster import Cluster, validate_intensity, validate_profile

# Below this many seeds, pool startup costs more than parallelism saves.
SEQUENTIAL_THRESHOLD = 16


def _summarize(seed: int, mode: str, payments: int,
               nodes: int = 3, profile: str = "uniform",
               intensity: str = "normal") -> dict:
    verdict = Cluster(seed, mode, payments=payments, nodes=nodes,
                      profile=profile, intensity=intensity).run()
    return {
        "seed": seed,
        "ok": verdict["ok"],
        "history_bad": bool(verdict["history_problems"]),
        "first_problem": verdict["problems"][0] if verdict["problems"] else None,
        "events": verdict["stats"]["events"],
    }


def _evaluate_chunk(
        task: tuple[list[int], str, int, int, str, str]) -> list[dict]:
    """Top-level (picklable) worker: evaluate one chunk of seeds."""
    seeds, mode, payments, nodes, profile, intensity = task
    return [_summarize(seed, mode, payments, nodes, profile, intensity)
            for seed in seeds]


def _chunks(seeds: list[int], workers: int) -> list[list[int]]:
    """Split into ~4 chunks per worker: enough to balance load when
    some seeds run longer, few enough to keep IPC overhead tiny."""
    size = max(1, -(-len(seeds) // (workers * 4)))
    return [seeds[i:i + size] for i in range(0, len(seeds), size)]


def evaluate_seeds(seeds, mode: str, payments: int = 40,
                   workers: int | None = None, nodes: int = 3,
                   profile: str = "uniform",
                   intensity: str = "normal") -> dict:
    """Evaluate every seed in ``seeds`` for one mode.

    Returns a deterministic aggregate, identical for any worker count.
    """
    seed_list = list(seeds)
    validate_profile(profile)
    validate_intensity(intensity)
    if not isinstance(payments, int) or isinstance(payments, bool) \
            or payments < 0:
        raise ValueError(f"payments must be an integer >= 0, got {payments!r}")
    if workers is not None and (not isinstance(workers, int)
                                 or isinstance(workers, bool)
                                 or workers < 1):
        raise ValueError(f"workers must be an integer >= 1, got {workers!r}")
    if workers is None:
        workers = os.cpu_count() or 1
    workers = max(1, min(workers, len(seed_list) or 1))

    if workers == 1 or len(seed_list) < SEQUENTIAL_THRESHOLD:
        summaries = [_summarize(s, mode, payments, nodes, profile,
                                intensity)
                     for s in seed_list]
        used_workers = 1
    else:
        tasks = [(chunk, mode, payments, nodes, profile, intensity)
                 for chunk in _chunks(seed_list, workers)]
        # fork where available: workers inherit the imported modules,
        # so startup is cheap and no re-import surprises in tests.
        ctx = (multiprocessing.get_context("fork")
               if "fork" in multiprocessing.get_all_start_methods()
               else multiprocessing.get_context())
        with ctx.Pool(processes=workers) as pool:
            summaries = [summary
                         for chunk_result in pool.map(_evaluate_chunk, tasks)
                         for summary in chunk_result]
        used_workers = workers

    summaries.sort(key=lambda s: s["seed"])
    failures = [s for s in summaries if not s["ok"]]
    return {
        "mode": mode,
        "nodes": nodes,
        "profile": profile,
        "intensity": intensity,
        "total": len(summaries),
        "failures": len(failures),
        "failure_seeds": [s["seed"] for s in failures],
        "first_failing_seed": failures[0]["seed"] if failures else None,
        "first_problems": {s["seed"]: s["first_problem"]
                           for s in failures},
        "history_failures": sum(1 for s in summaries if s["history_bad"]),
        "events": sum(s["events"] for s in summaries),
        "workers": used_workers,
    }


def compare_modes(seeds: int, payments: int = 40,
                  workers: int | None = None,
                  nodes: int = 3,
                  profile: str = "uniform",
                  intensity: str = "normal") -> dict[str, dict]:
    """Buggy vs fixed over seeds 0..seeds-1, aggregated deterministically."""
    if not isinstance(seeds, int) or isinstance(seeds, bool) or seeds < 0:
        raise ValueError(f"seeds must be an integer >= 0, got {seeds!r}")
    return {mode: evaluate_seeds(range(seeds), mode, payments,
                                     workers, nodes=nodes,
                                     profile=profile,
                                     intensity=intensity)
            for mode in ("buggy", "fixed")}


def default_worker_counts() -> list[int]:
    """1, 2, 4, ... up to the CPU count (which is always included)."""
    cpu = os.cpu_count() or 1
    counts = []
    w = 1
    while w < cpu:
        counts.append(w)
        w *= 2
    counts.append(cpu)
    return counts


def bench(seeds: int = 100, payments: int = 40,
          worker_counts: list[int] | None = None,
          nodes: int = 3) -> list[dict]:
    """Time the compare workload (``seeds`` per mode, both modes) at
    each worker count. Pool startup is included in parallel timings --
    that is the honest cost a user pays. Failure counts are returned
    per row so callers can verify every row did the same work."""
    if not isinstance(seeds, int) or isinstance(seeds, bool) or seeds < 0:
        raise ValueError(f"seeds must be an integer >= 0, got {seeds!r}")
    if worker_counts is None:
        worker_counts = default_worker_counts()
    if any(not isinstance(w, int) or isinstance(w, bool) or w < 1
           for w in worker_counts):
        raise ValueError(
            f"worker counts must each be >= 1, got {worker_counts}")
    rows = []
    for workers in worker_counts:
        start = time.perf_counter()
        result = compare_modes(seeds, payments, workers, nodes=nodes)
        seconds = time.perf_counter() - start
        runs = sum(r["total"] for r in result.values())
        events = sum(r["events"] for r in result.values())
        rows.append({
            "workers": workers,
            "runs": runs,
            "seconds": seconds,
            "seeds_per_sec": runs / seconds if seconds else float("inf"),
            "events_per_sec": events / seconds if seconds else float("inf"),
            "failures": {mode: r["failures"]
                         for mode, r in result.items()},
        })
    base = rows[0]["seeds_per_sec"] if rows else 0
    for row in rows:
        row["speedup"] = row["seeds_per_sec"] / base if base else 1.0
    return rows

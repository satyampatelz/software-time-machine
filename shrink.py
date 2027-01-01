"""Trace shrinker: delta-debugging minimization of a failing workload.

A failing run usually contains dozens of payments, but only a handful
actually cause the broken rule. The shrinker repeatedly tries removing
chunks of payments, then single payments, keeping a removal only while
the run still breaks a rule. The result is a 1-minimal workload:
removing any one remaining payment makes the failure disappear.

This works because determinism is compositional (see engine.py): each
payment's fault decisions come from its own seeded RNG, so replaying a
subset does not change the fate of the payments that remain.
"""

from __future__ import annotations

from cluster import (Cluster, Payment, generate_workload,
                     validate_intensity, validate_profile)


def _breaks(seed: int, mode: str, workload: list[Payment],
            nodes: int = 3, profile: str = "uniform",
            intensity: str = "normal") -> dict:
    # Intensity must reach the replay: shrinking a workload that
    # broke under brutal faults while replaying under normal faults
    # would minimize against the wrong world.
    return Cluster(seed, mode, workload=workload, nodes=nodes,
                   profile=profile, intensity=intensity).run()


def shrink(seed: int, mode: str, payments: int = 40,
           workload: list[Payment] | None = None,
           nodes: int = 3, profile: str = "uniform",
           intensity: str = "normal") -> dict:
    """Minimize a failing workload. Returns a report dict.

    If the original run breaks no rule there is nothing to shrink: the
    workload is returned unchanged with ``shrunk=False``. ``profile``
    selects which workload shape the seed generates (an explicit
    ``workload`` is replayed as-is; the profile is then just its
    label). Shrinking stays sound under every profile: the workload
    is data, and each remaining payment's fault decisions come from
    its own seeded RNG. ``intensity`` selects the fault severity
    every replay runs under, so a brutal failure shrinks against
    brutal faults.
    """
    validate_profile(profile)
    validate_intensity(intensity)
    if mode not in ("buggy", "fixed"):
        raise ValueError(f"mode must be 'buggy' or 'fixed', got {mode!r}")
    # Validate payments even with an explicit workload: a negative or
    # fractional count is a caller bug, not a label to carry silently.
    if not isinstance(payments, int) or isinstance(payments, bool) \
            or payments < 0:
        raise ValueError(f"payments must be an integer >= 0, got {payments!r}")
    original = (list(workload) if workload is not None
                else generate_workload(seed, payments, nodes=nodes,
                                       profile=profile))
    verdict = _breaks(seed, mode, original, nodes, profile,
                      intensity)
    result = {
        "mode": mode,
        "seed": seed,
        "nodes": nodes,
        "profile": profile,
        "intensity": intensity,
        "original_size": len(original),
        "shrunk_size": len(original),
        "workload": original,
        "verdict": verdict,
        "shrunk": False,
        "runs": 1,
    }
    if verdict["ok"]:
        return result

    current = list(original)
    runs = 1

    def still_breaks(candidate: list[Payment]) -> bool:
        nonlocal runs
        runs += 1
        return not _breaks(seed, mode, candidate, nodes, profile,
                           intensity)["ok"]

    # Delta debugging: try removing chunks, doubling granularity when
    # no chunk removal works, until chunks are single payments.
    granularity = 2
    while len(current) >= 2:
        chunk = max(1, len(current) // granularity)
        removed = False
        i = 0
        while i < len(current):
            candidate = current[:i] + current[i + chunk:]
            if candidate and still_breaks(candidate):
                current = candidate
                removed = True
                # Do not advance i: new payments shifted into this slot.
            else:
                i += chunk
        if removed:
            granularity = max(2, granularity - 1)
        elif chunk == 1:
            break
        else:
            granularity = min(len(current), granularity * 2)

    # Final greedy pass guarantees 1-minimality even if the chunk phase
    # stopped early.
    i = 0
    while i < len(current):
        candidate = current[:i] + current[i + 1:]
        if candidate and still_breaks(candidate):
            current = candidate
        else:
            i += 1

    final_verdict = _breaks(seed, mode, current, nodes, profile,
                            intensity)
    result.update({
        "shrunk_size": len(current),
        "workload": current,
        "verdict": final_verdict,
        "shrunk": len(current) < len(original),
        "runs": runs + 1,
    })
    return result

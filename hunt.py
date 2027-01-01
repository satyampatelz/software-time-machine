"""Coverage-guided hunt: fuzzing-style search over seeds + workloads.

Why not mutate the seed integer alone? A seed is hashed into the
workload and fault schedule, so seed+1 is a completely unrelated world
-- there is no locality for a fuzzer to climb. Blind sequential seeds
and random seeds are the same distribution.

So the genome here is (seed, workload): the seed picks the fault
timeline, the workload is structured data a mutation can actually
shape. The hunt keeps a corpus of genomes that discovered new coverage
features (see cluster.FEATURES) and mutates them with operators that
aim at the interesting windows of that genome's fault timeline:
payments retimed into the partition, routed to the cut-off node,
client-retry duplicates, same-sender bursts, crash-window payments.

Everything is deterministic given the hunt seed.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, replace

from cluster import (ACCOUNTS, Cluster, Payment, fault_schedule,
                     generate_workload, validate_intensity,
                     validate_profile)
from engine import derive_seed


@dataclass(frozen=True)
class Genome:
    seed: int
    workload: tuple[Payment, ...]
    origin: str = "seed"
    # Which workload profile the seed workload was generated under.
    # The profile is a hunt-level choice (``hunt --profile whale``
    # hunts whale-shaped workloads), not a mutation dimension:
    # mutations reshape payments within the chosen profile, so a
    # hunt's failures are all attributable to that shape. Comparing
    # profiles means running one hunt per profile.
    profile: str = "uniform"
    # Same hunt-level-choice design as profile: ``hunt --intensity
    # brutal`` hunts under brutal faults (mutation operators aim at
    # that level's fault windows), mutations do not change the level,
    # and comparing levels means one hunt per level. A per-level
    # coverage feature would be trivially discovered and would make
    # cross-level coverage misleading, so none is added.
    intensity: str = "normal"

    def describe(self) -> dict:
        return {"seed": self.seed, "payments": len(self.workload),
                "origin": self.origin, "profile": self.profile,
                "intensity": self.intensity}


@dataclass
class CorpusEntry:
    genome: Genome
    features: frozenset
    failed: bool
    new_features: int  # features this entry was first to discover


def _validate_budget_payments(budget: int, payments: int) -> None:
    if not isinstance(budget, int) or isinstance(budget, bool) or budget < 0:
        raise ValueError(f"budget must be an integer >= 0, got {budget!r}")
    if not isinstance(payments, int) or isinstance(payments, bool) \
            or payments < 0:
        raise ValueError(f"payments must be an integer >= 0, got {payments!r}")


def evaluate(genome: Genome, mode: str, nodes: int = 3) -> dict:
    return Cluster(genome.seed, mode, workload=list(genome.workload),
                   nodes=nodes, profile=genome.profile,
                   intensity=genome.intensity).run()


def blind_search(mode: str, budget: int, payments: int = 40,
                 nodes: int = 3, profile: str = "uniform",
                 intensity: str = "normal") -> dict:
    """Baseline: sequential seeds, standard workload, no guidance."""
    _validate_budget_payments(budget, payments)
    validate_profile(profile)
    validate_intensity(intensity)
    coverage: set[str] = set()
    failures = []
    history = []
    for seed in range(budget):
        verdict = Cluster(seed, mode, payments=payments, nodes=nodes,
                          profile=profile, intensity=intensity).run()
        coverage.update(verdict["features"])
        history.append(len(coverage))
        if not verdict["ok"]:
            failures.append({"seed": seed, "problem": verdict["problems"][0]})
    return {"mode": mode, "budget": budget, "nodes": nodes,
            "profile": profile, "intensity": intensity,
            "seeds_tried": budget,
            "failures": failures, "features": sorted(coverage),
            "coverage_history": history, "corpus_size": 0}


# -- mutation operators -------------------------------------------------
# Each takes (rng, genome, corpus) and returns a new genome. Operators
# read the genome's fault timeline and aim payments at its windows.

def _retime_into_partition(rng, genome, corpus, nodes: int = 3):
    sched = fault_schedule(genome.seed, nodes, genome.intensity)
    work = list(genome.workload)
    for _ in range(rng.randint(1, 4)):
        i = rng.randrange(len(work))
        work[i] = replace(
            work[i],
            at_ms=rng.randint(sched["partition_start"],
                              sched["partition_heal"]),
            node_id=sched["cut_node"] if rng.random() < 0.7
            else rng.choice([n for n in range(nodes)
                             if n not in sched["partition_nodes"]]
                            or [sched["cut_node"]]),
        )
    return Genome(genome.seed, tuple(work), "retime-into-partition",
                  genome.profile, genome.intensity)


def _retime_into_crash(rng, genome, corpus, nodes: int = 3):
    sched = fault_schedule(genome.seed, nodes, genome.intensity)
    work = list(genome.workload)
    for _ in range(rng.randint(1, 4)):
        i = rng.randrange(len(work))
        work[i] = replace(
            work[i],
            at_ms=rng.randint(sched["crash_at"], sched["restart_at"]),
            node_id=sched["crash_node"],
        )
    return Genome(genome.seed, tuple(work), "retime-into-crash",
                  genome.profile, genome.intensity)


def _duplicate_payment(rng, genome, corpus, nodes: int = 3):
    """Client retry: same payment_id delivered again a few ms later."""
    work = list(genome.workload)
    for _ in range(rng.randint(1, 3)):
        p = rng.choice(work)
        work.append(replace(p, at_ms=p.at_ms + rng.randint(1, 30),
                            node_id=rng.randrange(nodes)))
    return Genome(genome.seed, tuple(work), "duplicate-payment",
                  genome.profile, genome.intensity)


def _same_sender_burst(rng, genome, corpus, nodes: int = 3):
    """Many big payments from one sender at once, via different nodes:
    the double-spend shape. Aims at insufficient-fund / negative."""
    sender = rng.choice(ACCOUNTS)
    receiver = rng.choice([a for a in ACCOUNTS if a != sender])
    work = list(genome.workload)
    at = rng.randint(0, 300)
    for k in range(rng.randint(3, 6)):
        i = rng.randrange(len(work))
        work[i] = replace(work[i], sender=sender, receiver=receiver,
                          amount=rng.choice([700, 1500, 2500]),
                          node_id=k % nodes, at_ms=at + rng.randint(0, 20))
    return Genome(genome.seed, tuple(work), "same-sender-burst",
                  genome.profile, genome.intensity)


def _raise_amounts(rng, genome, corpus, nodes: int = 3):
    work = list(genome.workload)
    for _ in range(rng.randint(2, 6)):
        i = rng.randrange(len(work))
        work[i] = replace(work[i], amount=rng.choice([700, 1500, 3000]))
    return Genome(genome.seed, tuple(work), "raise-amounts",
                  genome.profile, genome.intensity)


def _empty_wal_restart(rng, genome, corpus, nodes: int = 3):
    """Push every payment after the restart: the crashed node comes
    back with an empty WAL (a coverage corner standard runs miss)."""
    sched = fault_schedule(genome.seed, nodes, genome.intensity)
    work = [replace(p, at_ms=sched["restart_at"] + 10 + (p.at_ms % 200))
            for p in genome.workload]
    return Genome(genome.seed, tuple(work), "empty-wal-restart",
                  genome.profile, genome.intensity)


def _new_fault_seed(rng, genome, corpus, nodes: int = 3):
    """Same workload, new fault timeline."""
    return Genome(rng.randrange(1_000_000), genome.workload,
                  "new-fault-seed", genome.profile, genome.intensity)


def _splice(rng, genome, corpus, nodes: int = 3):
    """Half this workload, half another corpus entry's."""
    other = rng.choice(corpus).genome
    cut = len(genome.workload) // 2
    work = genome.workload[:cut] + other.workload[cut:]
    return Genome(genome.seed, tuple(work), "splice",
                  genome.profile, genome.intensity)


def _add_partition_payment(rng, genome, corpus, nodes: int = 3):
    sched = fault_schedule(genome.seed, nodes, genome.intensity)
    sender, receiver = rng.sample(ACCOUNTS, 2)
    extra = Payment(
        payment_id=f"hunt-{rng.randrange(1_000_000)}",
        sender=sender, receiver=receiver,
        amount=rng.choice([700, 1500]),
        node_id=sched["cut_node"],
        at_ms=rng.randint(sched["partition_start"], sched["partition_heal"]),
    )
    return Genome(genome.seed, genome.workload + (extra,),
                  "add-partition-payment", genome.profile,
                  genome.intensity)


OPERATORS = [
    _retime_into_partition, _retime_into_crash, _duplicate_payment,
    _same_sender_burst, _raise_amounts, _empty_wal_restart,
    _new_fault_seed, _splice, _add_partition_payment,
]


def hunt(mode: str, budget: int, payments: int = 40,
         hunt_seed: int = 0, nodes: int = 3,
         profile: str = "uniform",
         intensity: str = "normal") -> dict:
    """Coverage-guided search. Deterministic given ``hunt_seed``.

    Budget is counted in cluster runs, exactly like blind_search, so
    the comparison is apples-to-apples.
    """
    _validate_budget_payments(budget, payments)
    validate_profile(profile)
    validate_intensity(intensity)
    rng = random.Random(derive_seed(hunt_seed, "hunt"))
    coverage: set[str] = set()
    problem_kinds: set[str] = set()
    corpus: list[CorpusEntry] = []
    failures: list[dict] = []
    history: list[int] = []
    tried = 0

    def run_genome(genome: Genome) -> None:
        nonlocal tried
        verdict = evaluate(genome, mode, nodes=nodes)
        tried += 1
        features = frozenset(verdict["features"])
        new = features - coverage
        coverage.update(features)
        history.append(len(coverage))
        failed = not verdict["ok"]
        kind = None
        if failed:
            kind = verdict["problems"][0].split(":")[-1].strip()
            failures.append({"seed": genome.seed,
                             "problem": verdict["problems"][0],
                             "origin": genome.origin,
                             "payments": len(genome.workload)})
        # Corpus admission: new coverage, a new kind of failure, or a
        # failure worth mutating further (sampled, to bound growth).
        if new or (failed and kind not in problem_kinds) or \
                (failed and rng.random() < 0.25):
            corpus.append(CorpusEntry(genome, features, failed, len(new)))
        if kind:
            problem_kinds.add(kind)

    # Phase 1: seed the corpus with standard workloads.
    initial = min(budget, max(10, budget // 8))
    for _ in range(initial):
        seed = rng.randrange(1_000_000)
        run_genome(Genome(seed, tuple(generate_workload(
            seed, payments, nodes=nodes, profile=profile)),
            profile=profile, intensity=intensity))

    # Phase 2: mutate corpus entries, favouring ones that found new
    # coverage or failures.
    while tried < budget:
        if not corpus:  # cannot happen (first run always adds), be safe
            seed = rng.randrange(1_000_000)
            run_genome(Genome(seed, tuple(generate_workload(
                seed, payments, nodes=nodes, profile=profile)),
                profile=profile, intensity=intensity))
            continue
        weights = [1 + 3 * e.new_features + (2 if e.failed else 0)
                   for e in corpus]
        parent = rng.choices(corpus, weights=weights)[0]
        child = parent.genome
        for _ in range(1 if rng.random() < 0.75 else 2):
            child = rng.choice(OPERATORS)(rng, child, corpus, nodes)
        # Keep workloads bounded so a run stays comparable in cost.
        if len(child.workload) > payments + 15:
            child = Genome(child.seed, child.workload[:payments + 15],
                           child.origin, child.profile,
                           child.intensity)
        run_genome(child)

    return {
        "mode": mode, "budget": budget, "hunt_seed": hunt_seed,
        "nodes": nodes, "profile": profile, "intensity": intensity,
        "seeds_tried": tried,
        "failures": failures,
        "features": sorted(coverage),
        "coverage_history": history,
        "corpus_size": len(corpus),
        "corpus": [
            {**e.genome.describe(), "features": sorted(e.features),
             "failed": e.failed}
            for e in corpus
        ],
        "_corpus_genomes": [e.genome for e in corpus],
    }

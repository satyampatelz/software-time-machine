"""Software Time Machine -- demo.

Run:  python3 demo.py

The machine tries seed after seed. Each seed is one possible ordering of
the same two payments. When a rule breaks, it prints the exact trace and
then replays the same seed to prove the bug happens again, identically.
"""

from __future__ import annotations

from checker import InvariantBroken, check
from payment import PaymentSystem
from simulator import Simulator


def run_once(
    seed: int, fixed: bool = False
) -> tuple[Simulator, PaymentSystem, InvariantBroken | None]:
    """Ram has 1000. Two payments of 700 arrive at the same moment.

    All four steps (authorize/settle for each payment) land in the same
    virtual moment, and the seed shuffles their order. Most orderings are
    safe; the dangerous one is both authorizes before either settle.
    """
    system = PaymentSystem(
        balances={"ram": 1000, "asha": 0, "vikram": 0},
        fixed=fixed,
    )
    starting_total = system.total_money()
    sim = Simulator(seed)

    # Network delay is part of the seed: each settle message takes a
    # seed-chosen 0-20ms to arrive after its authorize.
    delay_1 = sim.rng.randint(0, 20)
    delay_2 = sim.rng.randint(0, 20)
    sim.schedule(10, "authorize pay-1 ram->asha 700",
                 lambda: system.authorize("pay-1", "ram", "asha", 700))
    sim.schedule(10, "authorize pay-2 ram->vikram 700",
                 lambda: system.authorize("pay-2", "ram", "vikram", 700))
    sim.schedule(10 + delay_1, "settle pay-1", lambda: system.settle("pay-1"))
    sim.schedule(10 + delay_2, "settle pay-2", lambda: system.settle("pay-2"))
    # Fault injection: the network delivers pay-1's settle message twice.
    sim.schedule(50, "settle pay-1 (duplicate)", lambda: system.settle("pay-1"))

    broken: InvariantBroken | None = None
    try:
        sim.run(after_each=lambda _line: check(system, starting_total))
    except InvariantBroken as exc:
        broken = exc
    return sim, system, broken


def find_bug(max_seed: int = 10_000) -> int | None:
    for seed in range(max_seed):
        _sim, _system, broken = run_once(seed, fixed=False)
        if broken is not None:
            return seed
    return None


def main() -> None:
    print("=== Software Time Machine ===")
    print("Ram has 1000. Two payments of 700 arrive together.")
    print("Searching seeds for a broken rule...\n")

    seed = find_bug()
    if seed is None:
        print("No bug found. (Unexpected -- the bug is planted.)")
        return

    sim, system, broken = run_once(seed, fixed=False)
    print(f"Bug found at seed {seed} (searched {seed + 1} orderings). Trace:")
    for line in sim.trace:
        print(f"  {line}")
    print(f"  RULE BROKEN -> {broken}")
    print(f"  Final balances: {system.balances}")

    # Replay: same seed must produce the identical run, hash included.
    replay, _system, replay_broken = run_once(seed, fixed=False)
    same = sim.trace_hash() == replay.trace_hash() and replay_broken is not None
    print(f"\nReplay seed {seed}: hash {sim.trace_hash()} == "
          f"{replay.trace_hash()} -> {same}")

    print("\nFixed system, 1000 seeds:")
    failures = sum(
        1 for s in range(1000) if run_once(s, fixed=True)[2] is not None
    )
    print(f"Fixed system failures: {failures} / 1000")


if __name__ == "__main__":
    main()

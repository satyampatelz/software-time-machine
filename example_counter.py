"""Example: a replicated counter, buggy vs fixed, inside the machine.

Run:  python3 example_counter.py

Buggy counter: increment locally, broadcast "increment" to peers.
Duplicate delivery double-counts; a partition or dropped broadcast
loses increments on some replicas forever.

Fixed counter: every increment carries the client operation id as an
idempotency key, replicas remember which ids they have applied, and a
gossip timer exchanges applied-id sets so replicas repair each other
after a partition heals or a node restarts.

Invariant: every replica's count equals the number of distinct
increments the client saw acknowledged.
"""

from sdk import Machine, Op, search


class BuggyCounter:
    def __init__(self):
        self.n = 0

    def inc(self, ctx):
        self.n += 1
        for peer in range(3):
            if peer != ctx.node_id:
                ctx.send(peer, "apply_inc")
        return self.n

    def apply_inc(self, ctx):
        self.n += 1
        return self.n


class FixedCounter:
    def __init__(self):
        self.applied = set()  # idempotency keys already counted

    @property
    def n(self):
        return len(self.applied)

    def on_start(self, ctx):
        ctx.after(50, "gossip")

    def inc(self, ctx):
        self._apply(ctx, ctx.request_id)
        return self.n

    def _apply(self, ctx, op_id):
        if op_id in self.applied:
            ctx.feature("duplicate-ignored")
            return  # duplicate delivery: already counted
        self.applied.add(op_id)
        for peer in range(3):
            if peer != ctx.node_id:
                ctx.send(peer, "apply_inc", op_id)

    def apply_inc(self, ctx, op_id):
        self._apply(ctx, op_id)
        return self.n

    def gossip(self, ctx):
        # Anti-entropy: tell peers which increments we have; they merge.
        for peer in range(3):
            if peer != ctx.node_id:
                ctx.send(peer, "merge", tuple(sorted(self.applied)))
        ctx.after(50, "gossip")

    def merge(self, ctx, op_ids):
        before = len(self.applied)
        self.applied.update(op_ids)
        if len(self.applied) > before:
            ctx.feature("gossip-repair")
        return self.n


def workload():
    return [Op("inc", at_ms=i * 10) for i in range(30)]


def no_lost_or_double_increments(replicas, history):
    acked = {h["op_id"] for h in history if h["status"] == "ok"}
    counts = [r.n for r in replicas]
    if any(c != len(acked) for c in counts):
        return f"replica counts {counts} != {len(acked)} acked increments"


def measure(factory, seeds=200):
    failures = 0
    first = None
    for seed in range(seeds):
        result = Machine(factory, nodes=3, seed=seed).run(
            workload(), [no_lost_or_double_increments])
        if not result.ok:
            failures += 1
            if first is None:
                first = (seed, result.problems[0])
    return failures, first


def main():
    print("=== Replicated counter inside the time machine ===")
    print("30 increments, 3 replicas, delay/drop/duplicate/partition/"
          "pause/crash faults, 200 seeds each\n")
    for name, factory in [("buggy", BuggyCounter), ("fixed", FixedCounter)]:
        failures, first = measure(factory)
        print(f"{name:>5}: {failures}/200 seeds broke the invariant"
              + (f" (first: seed {first[0]}: {first[1]})" if first else ""))
    found = search(BuggyCounter, workload(),
                   [no_lost_or_double_increments], seeds=200)
    replay = found.replay()
    print(f"\nsearch found failing seed {found.seed}; replay hash "
          f"{found.result.trace_hash} == {replay.trace_hash} -> "
          f"{found.result.trace_hash == replay.trace_hash}")


if __name__ == "__main__":
    main()

"""Example: a replicated key-value store, buggy vs fixed.

Run:  python3 example_kv.py

Buggy KV: put writes locally and broadcasts; get reads the local
replica. A dropped broadcast or a partition leaves a replica stale
forever, and a later get on that replica returns an old value --
a stale read the client can see.

Fixed KV: quorum writes and quorum reads via ctx.query. A put is
acknowledged only after a majority of replicas stored it (otherwise
it is rejected and rolled back); a get asks a majority and returns
the highest version, or "unavailable" if no majority is reachable.
Read repair writes the winning entry back to reachable replicas.
Majorities intersect, so an acknowledged put is always visible to a
later quorum get.

Invariant (client-visible): a get never returns a version older than
the newest put acknowledged before the get was invoked. Returning
"unavailable" is allowed; returning stale data is not.
"""

from sdk import Machine, NodeUnavailable, Op, search

NODES = 3
MAJORITY = NODES // 2 + 1


class BuggyKV:
    def __init__(self):
        self.data = {}

    def put(self, ctx, key, value):
        self.data[key] = value
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "replicate", key, value)
        return "ok"

    def replicate(self, ctx, key, value):
        self.data[key] = value
        return "ok"

    def get(self, ctx, key):
        return self.data.get(key, "missing")


class FixedKV:
    def __init__(self):
        self.data = {}  # key -> (version, value)

    def put(self, ctx, key, value):
        version = ctx.request_id  # workload order = version order
        if len(ctx.reachable_peers()) < MAJORITY:
            return "rejected: no quorum"
        stored = []
        for peer in ctx.reachable_peers():
            try:
                ctx.query(peer, "store", key, version, value)
                stored.append(peer)
            except NodeUnavailable:
                pass
        if len(stored) < MAJORITY:
            for peer in stored:  # roll back: never ack a minority write
                try:
                    ctx.query(peer, "rollback", key, version)
                except NodeUnavailable:
                    pass
            return "rejected: quorum lost during write"
        return "ok"

    def store(self, ctx, key, version, value):
        current = self.data.get(key)
        if current is None or version > current[0]:
            self.data[key] = (version, value)
        return "stored"

    def rollback(self, ctx, key, version):
        current = self.data.get(key)
        if current is not None and current[0] == version:
            del self.data[key]
        return "rolled back"

    def get(self, ctx, key):
        answers = []
        for peer in ctx.reachable_peers():
            try:
                answers.append((peer, ctx.query(peer, "read_entry", key)))
            except NodeUnavailable:
                pass
        if len(answers) < MAJORITY:
            return "unavailable"
        best = max((entry for _peer, entry in answers if entry),
                   default=None)
        if best is None:
            return "missing"
        for peer, entry in answers:  # read repair
            if entry != best:
                try:
                    ctx.query(peer, "store", key, best[0], best[1])
                except NodeUnavailable:
                    pass
        return best[1]

    def read_entry(self, ctx, key):
        return self.data.get(key)


def workload():
    ops = []
    for i in range(10):
        ops.append(Op("put", args=("x", i), at_ms=i * 60))
        ops.append(Op("get", args=("x",), at_ms=i * 60 + 30))
    # Final reads pinned to every replica, after faults have healed.
    for node in range(NODES):
        ops.append(Op("get", args=("x",), at_ms=800 + node * 10, node=node))
    return ops


def no_stale_reads(replicas, history):
    acked_puts = [h for h in history
                  if h["method"] == "put" and h["status"] == "ok"
                  and h["result"] == "ok"]
    for h in history:
        if h["method"] != "get" or h["status"] != "ok":
            continue
        if h["result"] in ("unavailable",):
            continue
        newest_acked = max(
            (p["args"][1] for p in acked_puts
             if p["response_at"] <= h["invoke_at"]), default=None)
        if newest_acked is None:
            continue
        if h["result"] == "missing" or h["result"] < newest_acked:
            return (f"stale read: get op-{h['op_id']} on node {h['node']} "
                    f"returned {h['result']!r}, but put of "
                    f"{newest_acked} was already acknowledged")


def measure(factory, seeds=200):
    failures = 0
    first = None
    for seed in range(seeds):
        result = Machine(factory, nodes=NODES, seed=seed).run(
            workload(), [no_stale_reads])
        if not result.ok:
            failures += 1
            if first is None:
                first = (seed, result.problems[0])
    return failures, first


def main():
    print("=== Replicated key-value store inside the time machine ===")
    print("10 puts + interleaved gets + final per-replica gets, "
          "full fault model, 200 seeds each\n")
    for name, factory in [("buggy", BuggyKV), ("fixed", FixedKV)]:
        failures, first = measure(factory)
        print(f"{name:>5}: {failures}/200 seeds had a stale read"
              + (f" (first: seed {first[0]}: {first[1]})" if first else ""))
    found = search(BuggyKV, workload(), [no_stale_reads], seeds=200)
    if found.seed is not None:
        replay = found.replay()
        print(f"\nsearch found failing seed {found.seed}; replay hash "
              f"{found.result.trace_hash} == {replay.trace_hash} -> "
              f"{found.result.trace_hash == replay.trace_hash}")


if __name__ == "__main__":
    main()

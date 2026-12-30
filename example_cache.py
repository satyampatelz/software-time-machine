"""Example: cache invalidation / stale price reads, buggy vs fixed.

Run:  python3 example_cache.py

One product, one price, 3 nodes that are each both a DB replica
and a cache. A seller raises the price in 8 versioned writes
(v1..v8); 6 buyer sessions keep reading the price they would be
charged. This is the classic "the write succeeded, why did the
customer see the old price?" problem.

Buggy cache: a write updates the local DB and cache, acks at
once, and fires an async "invalidate / update your cache"
message at the peers.

- if that message is dropped, delayed, or partitioned away, the
  peer keeps serving the old cached price long after the seller
  was told the new price is live -- the buyer is charged the
  stale price (read-your-writes broken for everyone);
- the update message is applied unconditionally, so a
  duplicated or delayed OLD update landing after a newer one
  regresses the cache to an older price: a session can watch
  the price go up, then down again;
- TTL does not save it: when the cached entry expires the node
  reloads from its local DB replica, which missed the same
  update, and re-caches the stale price;
- the cache is memory only but the DB replica persists, so a
  crash/restart also comes back serving the stale price.

Fixed cache: values are versioned and the cache is never
trusted blindly.

- a write records (version, price) on a majority of replicas
  (persisted in the disk snapshot) before it is acked. A
  replica only ever moves to a HIGHER version, so delayed or
  duplicated old writes cannot regress it;
- a read gathers the version from a majority before serving.
  Majorities intersect, so that quorum always contains at
  least one copy of every acked write: the read serves the
  highest version in the quorum, never one older than an
  acked write that completed before the read started;
- the read then read-repairs: it writes the winning version
  back to every reachable replica (and its own cache), so
  stale caches heal instead of waiting for an invalidation
  that may never come;
- a node that cannot reach a majority refuses the read
  ("unavailable: no quorum") rather than serving its cache
  on faith. That is the honest price: during a partition the
  cut-off node's buyers get an error, not a wrong price.
- one stated limit: a write whose record round reaches only a
  minority is rejected to the seller, but a stray copy can
  survive and a later quorum read may surface it. Versions
  still never regress and no acked write is ever hidden --
  the rejected price may become visible, it can never
  un-happen a newer one.

Invariant (client-visible, checked against the history): no
read returns a version older than a write version that was
acked before the read started (linearizable-ish per key), and
within one buyer session the served version never goes down.
"""

from sdk import Machine, NodeUnavailable, Op, search

NODES = 3
MAJORITY = NODES // 2 + 1
KEY = "product-1"
WRITES = 8                 # seller price updates, versions 1..8
SESSIONS = 6               # buyer sessions reading the price
READS_PER_SESSION = 12
TTL_MS = 400               # buggy cache entry lifetime
SETTLE_MS = 700


def price_for(version):
    return 100 + 25 * version   # v0=100, v1=125, ... v8=300


class BuggyCache:
    def __init__(self):
        # DB replica persists; cache is memory only. Both start
        # at v0, and every node starts with v0 cached.
        self.db = (0, price_for(0))          # (version, price)
        self.cache = (0, price_for(0), 0)    # (version, price, at_ms)

    def snapshot(self):
        return {"db": self.db}

    def restore(self, state):
        self.db = state["db"]
        self.cache = None   # cold cache: reload from local DB

    def write(self, ctx, key, version):
        price = price_for(version)
        self.db = (version, price)
        self.cache = (version, price, ctx.now())
        # Fire-and-forget invalidation: dropped, delayed or
        # partitioned messages leave peers serving the old price.
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "invalidate", key, version, price)
        return f"acked v{version}"

    def invalidate(self, ctx, key, version, price):
        # Unconditional: a delayed duplicate of an OLD update
        # overwrites a newer cached price (regression).
        self.db = (version, price)
        self.cache = (version, price, ctx.now())
        return "ok"

    def read(self, ctx, key):
        if self.cache is not None and \
                ctx.now() - self.cache[2] < TTL_MS:
            return (self.cache[0], self.cache[1])
        # TTL expired (or cold cache): reload from the local DB
        # replica -- which missed the same update the cache did.
        version, price = self.db
        self.cache = (version, price, ctx.now())
        return (version, price)


class FixedCache:
    def __init__(self):
        # (version, price) persisted; cache entry is the same
        # pair plus when it was validated, memory only.
        self.db = (0, price_for(0))
        self.cache = (0, price_for(0), 0)

    def snapshot(self):
        return {"db": self.db}

    def restore(self, state):
        self.db = state["db"]
        self.cache = None

    def write(self, ctx, key, version):
        peers = ctx.reachable_peers()
        if len(peers) < MAJORITY:
            # Reject before recording: a minority must not ack a
            # price the next quorum might never see.
            ctx.feature("write-rejected-no-quorum")
            return "rejected: no quorum"
        acks = 0
        for peer in peers:
            try:
                seen = ctx.query(peer, "record_version", key,
                                 version, price_for(version))
                if seen >= version:
                    acks += 1
            except NodeUnavailable:
                continue
        if acks < MAJORITY:
            ctx.feature("write-rejected-no-quorum")
            return "rejected: no quorum"
        self.cache = (max(self.db[0], version),
                      price_for(max(self.db[0], version)),
                      ctx.now())
        return f"acked v{version}"

    def record_version(self, ctx, key, version, price):
        # Monotonic: only a higher version moves the replica, so
        # delayed/duplicated old writes are harmless.
        if version > self.db[0]:
            self.db = (version, price)
            if self.cache is not None and \
                    version > self.cache[0]:
                self.cache = (version, price, ctx.now())
        return self.db[0]

    def version_state(self, ctx, key):
        return self.db

    def read(self, ctx, key):
        peers = ctx.reachable_peers()
        if len(peers) < MAJORITY:
            # Never serve the cache on faith: a wrong price is
            # worse than an honest error.
            ctx.feature("read-rejected-no-quorum")
            return "unavailable: no quorum"
        best = None
        answers = 0
        for peer in peers:
            try:
                version, price = ctx.query(peer, "version_state",
                                           key)
                answers += 1
                if best is None or version > best[0]:
                    best = (version, price)
            except NodeUnavailable:
                continue
        if answers < MAJORITY or best is None:
            ctx.feature("read-rejected-no-quorum")
            return "unavailable: no quorum"
        if self.cache is None or best[0] > self.cache[0]:
            ctx.feature("stale-cache-repaired")
        # Read-repair: heal every reachable replica (and the
        # local cache) to the quorum's newest version.
        for peer in peers:
            try:
                ctx.query(peer, "record_version", key,
                          best[0], best[1])
            except NodeUnavailable:
                continue
        self.cache = (best[0], best[1], ctx.now())
        return best


def workload():
    ops = []
    # Seller raises the price 8 times, one write every 150ms.
    for version in range(1, WRITES + 1):
        ops.append(Op("write", args=(KEY, version),
                      at_ms=version * 150, client="seller"))
    # Buyer sessions read throughout, staggered so reads land
    # before, between and after the writes.
    for session in range(SESSIONS):
        for i in range(READS_PER_SESSION):
            ops.append(Op("read", args=(KEY,),
                          at_ms=60 + session * 35 + i * 120,
                          client=f"buyer-{session}"))
    return ops


def served_reads(history):
    """[(client, invoke_at, response_at, version, price), ...]"""
    reads = []
    for h in history:
        if h["method"] != "read" or h["status"] != "ok":
            continue
        if isinstance(h["result"], tuple):
            version, price = h["result"]
            reads.append((h["client"], h["invoke_at"],
                          h["response_at"], version, price))
    return reads


def acked_writes(history):
    """[(version, response_at), ...] for writes the seller saw acked."""
    writes = []
    for h in history:
        if h["method"] != "write" or h["status"] != "ok":
            continue
        if isinstance(h["result"], str) and \
                h["result"].startswith("acked v"):
            writes.append((int(h["result"].split("v")[1]),
                           h["response_at"]))
    return writes


def no_stale_reads(replicas, history):
    problems = []
    writes = acked_writes(history)
    for client, invoke_at, _resp, version, price in \
            served_reads(history):
        # Newest write acked before this read even started: the
        # read must not return anything older.
        acked_before = [v for v, done_at in writes
                        if done_at < invoke_at]
        if acked_before and version < max(acked_before):
            problems.append(
                f"stale read: {client} charged price {price} "
                f"(v{version}) after v{max(acked_before)} "
                f"(price {price_for(max(acked_before))}) was "
                f"already acked")
            break
    # Session monotonicity: one buyer never watches the price
    # version go down.
    by_client = {}
    for client, _inv, resp, version, _price in \
            served_reads(history):
        by_client.setdefault(client, []).append((resp, version))
    for client, seen in sorted(by_client.items()):
        versions = [v for _resp, v in sorted(seen)]
        for earlier, later in zip(versions, versions[1:]):
            if later < earlier:
                problems.append(
                    f"session regression: {client} saw v{earlier} "
                    f"then v{later}")
                break
    return problems or None


def measure(factory, seeds=200):
    failures = stale_seeds = regression_seeds = 0
    served_total = acked_total = 0
    first = None
    for seed in range(seeds):
        result = Machine(factory, nodes=NODES, seed=seed).run(
            workload(), [no_stale_reads], settle_ms=SETTLE_MS)
        served_total += len(served_reads(result.history))
        acked_total += len(acked_writes(result.history))
        if not result.ok:
            failures += 1
            if any("stale read" in p for p in result.problems):
                stale_seeds += 1
            if any("session regression" in p
                   for p in result.problems):
                regression_seeds += 1
            if first is None:
                first = (seed, result.problems[0])
    return (failures, stale_seeds, regression_seeds,
            served_total / seeds, acked_total / seeds, first)


def main():
    total_reads = SESSIONS * READS_PER_SESSION
    print("=== Cache invalidation inside the time machine ===")
    print(f"one product, {WRITES} price writes, {SESSIONS} buyer "
          f"sessions x {READS_PER_SESSION} reads ({total_reads} "
          f"reads), 3 nodes, delay/drop/duplicate/partition/"
          f"pause/crash faults, 200 seeds each\n")
    for name, factory in [("buggy", BuggyCache),
                          ("fixed", FixedCache)]:
        failures, stale, regression, avg_served, avg_acked, \
            first = measure(factory)
        print(f"{name:>5}: {failures}/200 seeds served a stale "
              f"price (stale read in {stale} seeds, session "
              f"regression in {regression}; avg "
              f"{avg_served:.1f}/{total_reads} reads served, "
              f"avg {avg_acked:.1f}/{WRITES} writes acked)"
              + (f"\n       first: seed {first[0]}: {first[1]}"
                 if first else ""))
    found = search(BuggyCache, workload(), [no_stale_reads],
                   seeds=200, settle_ms=SETTLE_MS)
    if found.seed is not None:
        replay = found.replay()
        print(f"\nsearch found failing seed {found.seed}; replay "
              f"hash {found.result.trace_hash} == "
              f"{replay.trace_hash} -> "
              f"{found.result.trace_hash == replay.trace_hash}")


if __name__ == "__main__":
    main()

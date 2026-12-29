"""Example: distributed rate limiter, buggy vs fixed.

Run:  python3 example_ratelimit.py

One hot API key, limit 20 admitted requests per window, 40 unique
requests (+1 retry each with the same request id) landing on a
3-node limiter service. This is the classic "limit is global,
counters are local" problem: every gateway node can count its own
traffic perfectly and the fleet still admits multiples of the
limit.

Buggy limiter: each node checks its LOCAL counter, admits, and
syncs its count to peers periodically (every 120ms), the way
real local limiters batch their reporting.

- before the first sync lands, every node happily admits up to
  the full limit on its own: the fleet admits up to 3x the limit
  for one key in one window, no fault required -- a partition
  only makes the sync later and the overshoot bigger;
- there is no request-id dedup, so a client retry (or a
  duplicated delivery) that lands while the local counter is
  still under the limit is admitted a second time and burns a
  second slot for the same request;
- the counter and the admitted log are memory only, so a crash
  resets the node's count to zero and it starts admitting
  against a fresh limit.

Fixed limiter: admission is a quorum decision, recorded before
it is answered.

- to admit, a node first gathers the admitted request ids for
  (key, window) from a majority. Majorities intersect, so that
  union contains every admission ever recorded on a majority:
  if the union already holds the limit, reject; if this request
  id is already in it, it is a retry -- answer "admitted
  (duplicate)" without burning a second slot;
- a new admission is recorded on a majority (persisted in the
  disk snapshot) before the client is told "admitted", so no
  later majority can miss it and admit past the limit;
- a node that cannot reach a majority rejects without
  recording: a minority partition admits nothing, rather than
  admitting against a local guess. The price is availability --
  during a partition the cut-off node's clients are rejected
  even if slots remain -- and that trade is stated, not hidden;
- one subtle case: if recording reaches only a minority (dropped
  RPCs), the client is rejected but a stray copy of its id
  survives on one replica. A later retry that finds exactly one
  copy of its id in a majority union already larger than the
  limit knows the stray copy was never a real admission (real
  ones are capped at the limit) and is rejected, so the stray
  can never become the (limit+1)-th admission. Two or more
  copies prove the admission was recorded on a majority, so a
  genuine retry still dedups even if a stray inflates the union.

Invariant (client-visible, checked against the history): per
(key, window), at most LIMIT distinct request ids are admitted,
and no request id is admitted twice. A stray minority copy in
replica state is not an admission -- the client was rejected --
which is exactly why the retry path above re-checks the union
size before honouring it.
"""

from sdk import Machine, NodeUnavailable, Op, copy_state, search

NODES = 3
MAJORITY = NODES // 2 + 1
LIMIT = 20            # admitted requests per key per window
REQUESTS = 40         # unique request ids, each retried once
KEY = "api-key-1"
WINDOW = 0
SYNC_MS = 120         # buggy: periodic count sync period
SETTLE_MS = 700


def slot(key, window):
    return f"{key}|{window}"


class BuggyRateLimiter:
    def __init__(self):
        # Everything memory only: the snapshot below is empty, so
        # a crash resets the count and forgets who was admitted.
        self.counts = {}    # slot -> local admitted count
        self.pending = {}   # slot -> admissions not yet synced
        self.admitted = []  # [(slot, request_id)] local log

    def snapshot(self):
        return {}

    def restore(self, state):
        self.counts = {}
        self.pending = {}
        self.admitted = []

    def on_start(self, ctx):
        ctx.after(SYNC_MS, "sync_tick")

    def check(self, ctx, key, request_id, window):
        s = slot(key, window)
        # Local check only: peers may have admitted a full limit
        # of their own since the last sync.
        if self.counts.get(s, 0) >= LIMIT:
            return "rejected: limit"
        self.counts[s] = self.counts.get(s, 0) + 1
        self.pending[s] = self.pending.get(s, 0) + 1
        self.admitted.append((s, request_id))
        return "admitted"

    def sync_tick(self, ctx):
        ctx.after(SYNC_MS, "sync_tick")
        for s, delta in sorted(self.pending.items()):
            if delta:
                for peer in range(NODES):
                    if peer != ctx.node_id:
                        ctx.send(peer, "sync_count", s, delta)
        self.pending = {}
        return "synced"

    def sync_count(self, ctx, s, delta):
        # Unconditional: a duplicated sync delivery counts the
        # same admissions again (and a lost one never counts).
        self.counts[s] = self.counts.get(s, 0) + delta
        return "ok"


class FixedRateLimiter:
    def __init__(self):
        # slot -> [request_id, ...], persisted: the dedup record
        # and the count both survive crash/restart.
        self.admitted = {}

    def snapshot(self):
        return copy_state(self.__dict__)

    def restore(self, state):
        self.__dict__ = copy_state(state)

    def check(self, ctx, key, request_id, window):
        s = slot(key, window)
        peers = ctx.reachable_peers()
        if len(peers) < MAJORITY:
            # Reject before recording anything: a minority must
            # not admit against a local guess.
            ctx.feature("admission-rejected-no-quorum")
            return "rejected: no quorum"
        union = set()
        copies = 0
        answers = 0
        for peer in peers:
            try:
                ids = ctx.query(peer, "admission_state", s)
                union.update(ids)
                copies += request_id in ids
                answers += 1
            except NodeUnavailable:
                continue
        if answers < MAJORITY:
            ctx.feature("admission-rejected-no-quorum")
            return "rejected: no quorum"
        if request_id in union:
            if copies < MAJORITY and len(union) > LIMIT:
                # Stray minority copy from an interrupted record
                # round, and the real limit is already full:
                # this was never admitted, and admitting it now
                # would be admission LIMIT+1.
                ctx.feature("stray-admission-rejected")
                return "rejected: limit"
            # Retry of an admitted request: heal the copies onto
            # this majority, answer without a second slot.
            self._record(ctx, peers, s, request_id)
            ctx.feature("duplicate-admission-ignored")
            return "admitted (duplicate)"
        if len(union) >= LIMIT:
            return "rejected: limit"
        if self._record(ctx, peers, s, request_id) < MAJORITY:
            # Recorded on a minority at best: reject. The stray
            # copy is handled by the union>LIMIT check above if
            # this request ever retries after the limit fills.
            ctx.feature("admission-rejected-no-quorum")
            return "rejected: no quorum"
        return "admitted"

    def _record(self, ctx, peers, s, request_id):
        acks = 0
        for peer in peers:
            try:
                if ctx.query(peer, "record_admission", s,
                             request_id) in ("recorded",
                                              "duplicate"):
                    acks += 1
            except NodeUnavailable:
                continue
        return acks

    def admission_state(self, ctx, s):
        return list(self.admitted.get(s, ()))

    def record_admission(self, ctx, s, request_id):
        ids = self.admitted.setdefault(s, [])
        if request_id in ids:
            return "duplicate"
        ids.append(request_id)
        return "recorded"


def workload():
    ops = []
    for i in range(REQUESTS):
        request_id = f"req-{i}"
        ops.append(Op("check", args=(KEY, request_id, WINDOW),
                      at_ms=i * 8, client=f"client-{i % 8}"))
        # One client retry later with the same request id, like a
        # caller whose first answer was lost: must not burn a
        # second slot.
        ops.append(Op("check", args=(KEY, request_id, WINDOW),
                      at_ms=600 + i * 8, client=f"client-{i % 8}"))
    return ops


def admissions(history):
    """(exact admissions per request id, distinct admitted ids).

    A retry answered "admitted (duplicate)" is the same admission
    seen again, not a second one; only a fresh "admitted" counts
    as admitting that request id.
    """
    exact = {}
    distinct = set()
    for h in history:
        if h["method"] != "check" or h["status"] != "ok":
            continue
        if h["result"] == "admitted":
            exact[h["args"][1]] = exact.get(h["args"][1], 0) + 1
            distinct.add(h["args"][1])
        elif h["result"] == "admitted (duplicate)":
            distinct.add(h["args"][1])
    return exact, distinct


def limit_respected(replicas, history):
    exact, distinct = admissions(history)
    problems = []
    if len(distinct) > LIMIT:
        problems.append(
            f"{len(distinct)} distinct requests admitted for "
            f"{KEY} window {WINDOW}, limit is {LIMIT} "
            f"(over-admission)")
    for request_id, count in sorted(exact.items()):
        if count > 1:
            problems.append(
                f"{request_id} admitted {count} times "
                f"(no request-id dedup)")
    return problems or None


def measure(factory, seeds=200):
    failures = over_seeds = double_seeds = 0
    admitted_total = 0
    first = None
    for seed in range(seeds):
        result = Machine(factory, nodes=NODES, seed=seed).run(
            workload(), [limit_respected], settle_ms=SETTLE_MS)
        _exact, distinct = admissions(result.history)
        admitted_total += len(distinct)
        if not result.ok:
            failures += 1
            if any("distinct requests admitted" in p
                   for p in result.problems):
                over_seeds += 1
            if any("admitted " in p and "times" in p
                   for p in result.problems):
                double_seeds += 1
            if first is None:
                first = (seed, result.problems[0])
    return (failures, over_seeds, double_seeds,
            admitted_total / seeds, first)


def main():
    print("=== Distributed rate limiter inside the time machine ===")
    print(f"limit {LIMIT}/window for one API key, {REQUESTS} unique "
          f"requests (+1 retry each), 3 nodes, delay/drop/duplicate/"
          f"partition/pause/crash faults, 200 seeds each\n")
    for name, factory in [("buggy", BuggyRateLimiter),
                          ("fixed", FixedRateLimiter)]:
        failures, over, double, avg_admitted, first = measure(factory)
        print(f"{name:>5}: {failures}/200 seeds broke the limit "
              f"(over-admitted in {over} seeds, same request "
              f"admitted twice in {double}; avg "
              f"{avg_admitted:.1f} distinct requests admitted, "
              f"limit {LIMIT})"
              + (f"\n       first: seed {first[0]}: {first[1]}"
                 if first else ""))
    found = search(BuggyRateLimiter, workload(), [limit_respected],
                   seeds=200, settle_ms=SETTLE_MS)
    if found.seed is not None:
        replay = found.replay()
        print(f"\nsearch found failing seed {found.seed}; replay hash "
              f"{found.result.trace_hash} == {replay.trace_hash} -> "
              f"{found.result.trace_hash == replay.trace_hash}")


if __name__ == "__main__":
    main()

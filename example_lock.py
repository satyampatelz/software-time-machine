"""Example: distributed lock with fencing tokens, buggy vs fixed.

Run:  python3 example_lock.py

24 clients take turns holding a lock (a lease) from a 3-node lock
service, do a chunk of work while holding it, then write their
result to shared storage. This is Martin Kleppmann's classic
distributed-locking problem: a lease is not a guarantee, because
the holder can be paused (GC pause, slow disk, network stall)
longer than its lease.

Buggy lock: check LOCAL lock state, grant locally, broadcast
"locked" so peers catch up, and write to storage unconditionally
when the work finishes.

- if the holder is paused (or just slow) past its lease, the lock
  service grants the lock to the next client, who writes a newer
  value; the first holder then wakes up and writes anyway,
  overwriting the newer value with its stale one -- a lost update
  by a client that no longer holds the lock;
- across a partition both sides grant the lock, because neither
  side can see the other's holder;
- a stale holder releasing the lock clears the CURRENT holder's
  lock too (release does not check who holds it now);
- the holder and the write log are memory only (the disk snapshot
  keeps just the storage value), so a crash forgets both.

Fixed lock: every grant carries a fencing token -- a strictly
increasing number issued by a quorum of the lock service -- and
storage remembers the highest token it has accepted.

- acquire asks a majority for the current holder/lease/counter,
  refuses while any majority member shows an unexpired holder,
  and records the new grant (holder + lease + token =
  max counter + 1) on a majority before answering. Majorities
  intersect, so tokens are issued in one global order even
  across partitions and crashes (counter and grant persist in
  the disk snapshot);
- the write presents its token: storage records it on a majority
  only if the token is higher than every token that majority has
  accepted, and rejects it otherwise. A paused holder that wakes
  after a newer holder wrote presents a smaller token and is
  fenced off -- its stale write never lands;
- release only clears a grant whose token matches, so a stale
  holder cannot unlock someone else's lock;
- a holder that cannot reach a majority at write time is
  rejected, never written locally "just in case".

The lease still matters for liveness (a dead holder's lock frees
up), but safety no longer depends on timing: that is the whole
point of fencing.

Invariant: on every replica, accepted storage writes carry
strictly increasing fencing order (grant time for buggy, token
for fixed), and the stored value is the value of the newest
accepted write -- no stale holder overwrites a newer value.
"""

from sdk import Machine, NodeUnavailable, Op, copy_state, search

NODES = 3
MAJORITY = NODES // 2 + 1
CLIENTS = 24
LEASE_MS = 150        # lock lease: holder must write within this
SETTLE_MS = 1500


def work_ms(client_index):
    """How long each client works while holding the lock.

    Deterministic spread 50..190ms: most clients finish inside
    the 150ms lease, some do not -- and a pause fault on top of
    even fast work is exactly how a holder outlives its lease
    in production.
    """
    return 50 + (client_index * 37) % 141


class BuggyLock:
    def __init__(self):
        self.value = None        # storage value, persisted
        self.holder = None       # memory only: NOT persisted
        self.lease_until = 0     # memory only
        self.write_log = []      # memory only: [(grant_key, client, value)]

    def snapshot(self):
        return {"value": self.value}

    def restore(self, state):
        self.value = state["value"]
        self.holder = None       # who held the lock is forgotten
        self.lease_until = 0
        self.write_log = []      # and so is the write history

    def acquire(self, ctx, client, value, work):
        # Local check only: a partitioned peer may have granted
        # the same lock right now, and a paused peer's grant
        # notice may still be in flight.
        if self.holder is not None and self.lease_until > ctx.now() \
                and self.holder != client:
            return "busy"
        self.holder = client
        self.lease_until = ctx.now() + LEASE_MS
        grant_key = (ctx.now(), client)
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "locked_notice", client,
                         self.lease_until)
        # Work while holding the lock, then write. If this node
        # pauses (GC), the timer queues and fires late -- after
        # the lease has expired and someone else has written.
        ctx.after(work, "finish_write", client, value, grant_key)
        return "granted"

    def locked_notice(self, ctx, client, lease_until):
        # Unconditional: a delayed notice overwrites a newer
        # holder's record with an older one.
        self.holder = client
        self.lease_until = lease_until
        return "ok"

    def finish_write(self, ctx, client, value, grant_key):
        # No fencing: the write lands whether or not we still
        # hold the lock. This is the stale overwrite.
        self._apply_write(client, value, grant_key)
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "apply_write", client, value, grant_key)
        # Release without checking we are still the holder: a
        # stale holder unlocks the current holder's lock.
        self.holder = None
        self.lease_until = 0
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "release_notice")
        return "written"

    def apply_write(self, ctx, client, value, grant_key):
        self._apply_write(client, value, grant_key)
        return "ok"

    def _apply_write(self, client, value, grant_key):
        self.value = value       # unconditional overwrite
        entry = (grant_key, client, value)
        if entry not in self.write_log:
            self.write_log.append(entry)

    def release_notice(self, ctx):
        self.holder = None
        self.lease_until = 0
        return "ok"


class FixedLock:
    def __init__(self):
        # Lock grant record + fencing counter + storage, all
        # persisted: a crash cannot reissue an old token or
        # forget the highest token storage has accepted.
        self.holder = None
        self.lease_until = 0
        self.counter = 0         # highest fencing token issued/seen
        self.grant_token = 0     # token of the current grant record
        self.value = None
        self.highest_token = 0   # highest token storage accepted
        self.write_log = []      # [(token, client, value)]

    def snapshot(self):
        return copy_state(self.__dict__)

    def restore(self, state):
        self.__dict__ = copy_state(state)

    # -- acquire: majority check, majority grant record ----------
    def acquire(self, ctx, client, value, work):
        peers = ctx.reachable_peers()
        if len(peers) < MAJORITY:
            return "rejected: no quorum"
        answers = []
        for peer in peers:
            try:
                answers.append(ctx.query(peer, "lock_state"))
            except NodeUnavailable:
                continue
        if len(answers) < MAJORITY:
            return "rejected: quorum lost during check"
        now = ctx.now()
        for holder, lease_until, counter in answers:
            if holder is not None and lease_until > now \
                    and holder != client:
                return "busy"
        # Fencing token: one more than any counter a majority
        # knows. The previous grant also lives on a majority,
        # and majorities intersect, so this token is higher
        # than every token ever issued before it.
        token = max(counter for _h, _l, counter in answers) + 1
        granted_on = []
        for peer in ctx.reachable_peers():
            try:
                answer = ctx.query(peer, "try_grant", client, token,
                                   now + LEASE_MS)
            except NodeUnavailable:
                continue
            if answer == "granted":
                granted_on.append(peer)
        if len(granted_on) < MAJORITY:
            return "rejected: grant not recorded on a majority"
        ctx.after(work, "finish_write", client, value, token)
        return f"granted token {token}"

    def lock_state(self, ctx):
        return (self.holder, self.lease_until, self.counter)

    def try_grant(self, ctx, client, token, lease_until):
        if token <= self.counter:
            return "stale-token"
        if self.holder is not None \
                and self.lease_until > ctx.now() \
                and self.holder != client:
            return "held"
        self.holder = client
        self.lease_until = lease_until
        self.counter = token
        self.grant_token = token
        return "granted"

    # -- write: storage fences by token ---------------------------
    def finish_write(self, ctx, client, value, token):
        peers = ctx.reachable_peers()
        if len(peers) < MAJORITY:
            ctx.feature("write-rejected-no-quorum")
            return "rejected: no quorum"
        answers = []
        for peer in peers:
            try:
                answers.append(ctx.query(peer, "storage_state"))
            except NodeUnavailable:
                continue
        if len(answers) < MAJORITY:
            return "rejected: quorum lost during check"
        if token <= max(answers):
            # A newer holder has already written. We were paused
            # or slow past our lease; fencing rejects the stale
            # write instead of overwriting the newer value.
            ctx.feature("fencing-rejected-stale-write")
            self._release(ctx, client, token)
            return "rejected: fenced off (stale token)"
        recorded_on = []
        for peer in ctx.reachable_peers():
            try:
                answer = ctx.query(peer, "record_write", client,
                                   value, token)
            except NodeUnavailable:
                continue
            if answer == "recorded":
                recorded_on.append(peer)
        if len(recorded_on) < MAJORITY:
            return "rejected: write not recorded on a majority"
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "sync_write", client, value, token)
        self._release(ctx, client, token)
        return "written"

    def storage_state(self, ctx):
        return self.highest_token

    def record_write(self, ctx, client, value, token):
        if token <= self.highest_token:
            ctx.feature("fencing-rejected-stale-write")
            return "fenced"
        self.highest_token = token
        self.counter = max(self.counter, token)
        self.value = value
        self.write_log.append((token, client, value))
        return "recorded"

    def sync_write(self, ctx, client, value, token):
        # Same fencing rule on the async path: a delayed or
        # duplicated sync of an old write cannot overwrite a
        # newer value.
        return self.record_write(ctx, client, value, token)

    def _release(self, ctx, client, token):
        for peer in ctx.reachable_peers():
            try:
                ctx.query(peer, "release_if_token", client, token)
            except NodeUnavailable:
                continue

    def release_if_token(self, ctx, client, token):
        # Only the current grant can be released, and only by
        # its holder: a stale holder cannot unlock the lock
        # someone else now holds.
        if self.holder == client and self.grant_token == token:
            self.holder = None
            self.lease_until = 0
            return "released"
        return "kept"


def workload():
    ops = []
    for i in range(CLIENTS):
        client = f"client-{i}"
        ops.append(Op("acquire",
                      args=(client, f"value-{i}", work_ms(i)),
                      at_ms=i * 40, client=client))
        # One retry a bit later, like a client whose first
        # attempt found the lock busy (or whose answer was lost).
        ops.append(Op("acquire",
                      args=(client, f"value-{i}", work_ms(i)),
                      at_ms=500 + i * 40, client=client))
    return ops


def _order_key(entry):
    # Buggy log entries order by grant key (grant time, client);
    # fixed entries by fencing token. Both are "the order in
    # which the lock was granted", which is what storage must
    # respect.
    return entry[0]


def no_stale_write(replicas, history):
    problems = []
    for node, replica in enumerate(replicas):
        log = replica.write_log
        for earlier, later in zip(log, log[1:]):
            if _order_key(later) <= _order_key(earlier):
                problems.append(
                    f"node {node} accepted a stale write: "
                    f"{later[1]} (grant {_order_key(later)}) landed "
                    f"after {earlier[1]} (grant "
                    f"{_order_key(earlier)})")
                break
        if log:
            newest = max(log, key=_order_key)
            if replica.value != newest[2]:
                problems.append(
                    f"node {node} storage holds {replica.value!r} "
                    f"but the newest accepted write is "
                    f"{newest[2]!r} by {newest[1]} -- a stale "
                    f"holder overwrote it")
    return problems or None


def accepted_writes(replicas):
    """Distinct writes storage accepted anywhere (by client+value
    for buggy, by token for fixed -- the log entry identity)."""
    seen = set()
    for replica in replicas:
        for entry in replica.write_log:
            seen.add((entry[1], entry[2], str(entry[0])))
    return len(seen)


def measure(factory, seeds=200):
    failures = stale_seeds = 0
    accepted_total = 0
    first = None
    for seed in range(seeds):
        result = Machine(factory, nodes=NODES, seed=seed).run(
            workload(), [no_stale_write], settle_ms=SETTLE_MS)
        accepted_total += accepted_writes(result.replicas)
        if not result.ok:
            failures += 1
            if any("stale" in p for p in result.problems):
                stale_seeds += 1
            if first is None:
                first = (seed, result.problems[0])
    return failures, stale_seeds, accepted_total / seeds, first


def main():
    print("=== Distributed lock inside the time machine ===")
    print(f"{CLIENTS} clients (+1 retry each), {LEASE_MS}ms lease, "
          f"work 50-190ms while holding the lock, 3 nodes, "
          f"delay/drop/duplicate/partition/pause/crash faults, "
          f"200 seeds each\n")
    for name, factory in [("buggy", BuggyLock), ("fixed", FixedLock)]:
        failures, stale, avg, first = measure(factory)
        print(f"{name:>5}: {failures}/200 seeds broke no-stale-write "
              f"(stale write accepted in {stale} seeds; avg "
              f"{avg:.1f} writes accepted)"
              + (f"\n       first: seed {first[0]}: {first[1]}"
                 if first else ""))
    found = search(BuggyLock, workload(), [no_stale_write],
                   seeds=200, settle_ms=SETTLE_MS)
    if found.seed is not None:
        replay = found.replay()
        print(f"\nsearch found failing seed {found.seed}; replay hash "
              f"{found.result.trace_hash} == {replay.trace_hash} -> "
              f"{found.result.trace_hash == replay.trace_hash}")


if __name__ == "__main__":
    main()

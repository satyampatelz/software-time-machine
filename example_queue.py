"""Example: a replicated job queue, buggy vs fixed, inside the machine.

Run:  python3 example_queue.py

12 jobs are submitted to a 3-node queue; every node is also a worker.
Processing a job takes 60 virtual ms and has a side effect (counted
per replica, summed by the invariant).

Buggy queue: submit appends locally and broadcasts "enqueue"; a
worker tick pops a job off its local queue, broadcasts "claimed" so
peers remove it, processes it, and records the ack in memory only
(the disk snapshot keeps the queue, not the ack). That loses and
duplicates jobs:

- two workers claim the same job before the "claimed" message
  arrives (or across a partition) -> processed twice;
- a duplicated enqueue puts the job in a queue twice -> twice;
- a crash during processing loses the in-flight job (already popped
  from the persisted queue) -> never processed;
- a crash after processing loses the in-memory ack -> the job looks
  unprocessed even though the side effect happened.

Fixed queue: exactly-once-ish via quorum + leases + idempotency.

- submit is acknowledged only after a majority stored the job
  (otherwise "rejected: no quorum", never a silent ack);
- claiming needs a majority lease grant with an expiry; a crashed
  or paused worker's lease expires and another worker reclaims.
  The claim checks first and writes only if a majority is free: a
  failed claim that still writes a self-lease leaves every node
  holding its own lease and refusing the others (a livelock the
  machine found in 4/200 seeds before this check existed);
- completion is committed by recording "done" (with the lease token)
  on a majority before the side effect is counted, so two workers
  can never both count it -- majorities intersect. A check phase
  plus rollback keeps stray minority "done" records from an aborted
  completion accumulating into a majority that blocks the real one
  (24/200 seeds lost jobs before that fix);
- the done record and completion counts are in the disk snapshot,
  so a crash cannot un-ack a finished job;
- a gossip timer spreads known jobs and COMMITTED completions after
  a partition heals -- never uncommitted done records.

Invariant: every acknowledged job's side effect happens exactly
once by the end of the run, and no job happens more than once.
"""

from sdk import Machine, NodeUnavailable, Op, search

NODES = 3
MAJORITY = NODES // 2 + 1
JOBS = 12
PROCESS_MS = 60
LEASE_MS = 180
TICK_MS = 35
SETTLE_MS = 2000


class BuggyQueue:
    def __init__(self):
        self.queue = []        # persisted (disk snapshot)
        self.done_counts = {}  # ack in memory only: NOT persisted

    def snapshot(self):
        return {"queue": list(self.queue)}

    def restore(self, state):
        self.queue = list(state["queue"])
        self.done_counts = {}  # volatile ack is gone after a crash

    def on_start(self, ctx):
        ctx.after(20 + ctx.node_id * 7, "tick")

    def submit(self, ctx, job):
        self.queue.append(job)  # no idempotency: duplicates enqueue twice
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "enqueue", job)
        return "ok"

    def enqueue(self, ctx, job):
        self.queue.append(job)
        return "ok"

    def tick(self, ctx):
        if self.queue:
            job = self.queue.pop(0)  # claim = remove immediately
            for peer in range(NODES):
                if peer != ctx.node_id:
                    ctx.send(peer, "claimed", job)
            ctx.after(PROCESS_MS, "finish", job)
        ctx.after(TICK_MS, "tick")

    def claimed(self, ctx, job):
        if job in self.queue:
            self.queue.remove(job)
        return "ok"

    def finish(self, ctx, job):
        # Side effect + ack, memory only. Crash before this timer
        # fires loses the job; crash after it loses the ack.
        self.done_counts[job] = self.done_counts.get(job, 0) + 1
        return "done"


class FixedQueue:
    def __init__(self):
        # job -> {"status": pending|leased|done, "owner": node|None,
        #         "lease_until": ms, "token": str|None,
        #         "committed": bool}  # committed = completion counted
        self.jobs = {}
        self.done_counts = {}  # side effects counted by THIS replica
        self.counted = set()   # jobs whose side effect we counted
        self.lease_seq = 0
        # Default snapshot (deepcopy of __dict__) persists all of
        # this, including the ack -- that is the point.

    def on_start(self, ctx):
        ctx.after(20 + ctx.node_id * 7, "tick")

    # -- submit: ack only after a majority stored the job ----------
    def submit(self, ctx, job):
        if len(ctx.reachable_peers()) < MAJORITY:
            return "rejected: no quorum"
        stored = []
        for peer in ctx.reachable_peers():
            try:
                ctx.query(peer, "store_job", job)
                stored.append(peer)
            except NodeUnavailable:
                pass
        if len(stored) < MAJORITY:
            return "rejected: quorum lost during submit"
        return "ok"

    def store_job(self, ctx, job):
        if job in self.jobs:
            ctx.feature("duplicate-submit-ignored")
        if job not in self.jobs:  # idempotent: duplicate submit is fine
            self.jobs[job] = {"status": "pending", "owner": None,
                              "lease_until": 0, "token": None,
                              "committed": False}
        return "stored"

    # -- worker tick: gossip, then try to lease one job ------------
    def tick(self, ctx):
        # Only COMMITTED completions gossip. A stray minority "done"
        # record (completion attempt that never reached a majority)
        # must not spread, or the job would look finished everywhere
        # without its side effect ever being counted.
        done = sorted(j for j, s in self.jobs.items() if s["committed"])
        known = sorted(self.jobs)
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "sync", known, done)
        self._try_claim(ctx)
        ctx.after(TICK_MS, "tick")

    def sync(self, ctx, known, done):
        for job in known:
            if job not in self.jobs:
                self.jobs[job] = {"status": "pending", "owner": None,
                                  "lease_until": 0, "token": None,
                                  "committed": False}
        for job in done:
            state = self.jobs.setdefault(
                job, {"status": "pending", "owner": None,
                      "lease_until": 0, "token": None,
                      "committed": False})
            state.update(status="done", owner=None, committed=True)
        return "synced"

    def _try_claim(self, ctx):
        now = ctx.now()
        candidates = sorted(
            job for job, s in self.jobs.items()
            if s["status"] == "pending"
            or (s["status"] == "leased" and s["lease_until"] <= now))
        if any(self.jobs[j]["status"] == "leased" for j in candidates):
            ctx.feature("lease-expiry-seen")
        if not candidates or len(ctx.reachable_peers()) < MAJORITY:
            return
        for job in candidates:
            if self._claim_one(ctx, job, now):
                return  # one job per tick; a stuck job blocks nobody

    def _claim_one(self, ctx, job, now):
        # Check phase first: a failed claim must write NOTHING.
        # Writing a self-lease and then failing to reach a majority
        # leaves every node holding its own lease and refusing the
        # others -- a livelock the machine found in 4/200 seeds.
        free = done_answers = 0
        for peer in ctx.reachable_peers():
            try:
                answer = ctx.query(peer, "lease_status", job)
            except NodeUnavailable:
                continue
            if answer == "free":
                free += 1
            elif answer in ("done", "committed"):
                done_answers += 1
        if done_answers >= MAJORITY:
            self.sync(ctx, [job], [job])  # majority says finished
            return False
        if free < MAJORITY:
            return False
        self.lease_seq += 1
        token = f"{ctx.node_id}:{self.lease_seq}"
        grants = 0
        for peer in ctx.reachable_peers():
            try:
                answer = ctx.query(peer, "try_lease", job, ctx.node_id,
                                   now + LEASE_MS, token)
            except NodeUnavailable:
                continue
            if answer == "granted":
                grants += 1
        if grants >= MAJORITY:
            # A minority "done" record is a stray from an aborted
            # completion; majority grants outvote it.
            ctx.after(PROCESS_MS, "complete", job, token)
            return True
        return False  # minority grants simply expire

    def lease_status(self, ctx, job):
        state = self.jobs.get(job)
        if state is None:
            return "free"
        if state["status"] == "done":
            return "committed" if state["committed"] else "done"
        if state["status"] == "leased" and state["lease_until"] > ctx.now():
            return "leased"
        return "free"

    def try_lease(self, ctx, job, owner, lease_until, token):
        state = self.jobs.get(job)
        if state is None:
            state = self.jobs[job] = {"status": "pending", "owner": None,
                                      "lease_until": 0, "token": None,
                                      "committed": False}
        if state["status"] == "done":
            return "done"
        if (state["status"] == "leased"
                and state["lease_until"] > ctx.now()
                and state["token"] != token):
            return "leased"
        state.update(status="leased", owner=owner,
                     lease_until=lease_until, token=token)
        return "granted"

    # -- completion: commit "done" on a majority, then count -------
    def complete(self, ctx, job, token):
        if job in self.counted:
            return "already counted"
        if len(ctx.reachable_peers()) < MAJORITY:
            ctx.after(80, "complete", job, token)  # retry after heal
            return "no quorum, retrying"
        # Check phase: if any reachable peer already recorded a
        # different completion, abort WITHOUT recording anywhere --
        # stray minority done records must not accumulate into a
        # majority that blocks the real completer.
        answers = 0
        for peer in ctx.reachable_peers():
            try:
                answer = ctx.query(peer, "done_status", job, token)
            except NodeUnavailable:
                continue
            answers += 1
            if answer == "committed":
                ctx.feature("completion-committed-elsewhere")
                self.sync(ctx, [job], [job])
                return "already committed elsewhere"
            if answer == "other":
                return "another completion recorded first"
        if answers < MAJORITY:
            ctx.after(80, "complete", job, token)
            return "check quorum lost, retrying"
        recorded_on = []
        for peer in ctx.reachable_peers():
            try:
                answer = ctx.query(peer, "mark_done", job, token)
            except NodeUnavailable:
                continue
            if answer in ("recorded", "already-mine"):
                recorded_on.append(peer)
        if len(recorded_on) < MAJORITY:
            # Roll back our stray minority records (best effort) so
            # they cannot accumulate; do NOT count the side effect.
            for peer in recorded_on:
                try:
                    ctx.query(peer, "rollback_done", job, token)
                except NodeUnavailable:
                    pass
            ctx.feature("completion-rolled-back")
            return "completion not committed"
        self.counted.add(job)
        self.done_counts[job] = self.done_counts.get(job, 0) + 1
        state = self.jobs.get(job)
        if state is not None:
            state.update(status="done", owner=None, token=token,
                         committed=True)
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "sync", [job], [job])
        return "done"

    def done_status(self, ctx, job, token):
        state = self.jobs.get(job)
        if state is None or state["status"] != "done":
            return "none"
        if state["committed"]:
            return "committed"
        return "mine" if state["token"] == token else "other"

    def rollback_done(self, ctx, job, token):
        state = self.jobs.get(job)
        if (state is not None and state["status"] == "done"
                and state["token"] == token and not state["committed"]):
            state.update(status="pending", owner=None, token=None)
            return "rolled back"
        return "kept"

    def mark_done(self, ctx, job, token):
        state = self.jobs.get(job)
        if state is None:  # tombstone: never process this later
            self.jobs[job] = {"status": "done", "owner": None,
                              "lease_until": 0, "token": token,
                              "committed": False}
            return "recorded"
        if state["status"] == "done":
            return "already-mine" if state["token"] == token else "already"
        state.update(status="done", owner=None, token=token)
        return "recorded"


def workload():
    return [Op("submit", args=(f"job-{i}",), at_ms=i * 40)
            for i in range(JOBS)]


def acked_jobs(history):
    return {h["args"][0] for h in history
            if h["method"] == "submit" and h["status"] == "ok"
            and h["result"] == "ok"}


def side_effect_totals(replicas):
    totals = {}
    for replica in replicas:
        for job, count in replica.done_counts.items():
            totals[job] = totals.get(job, 0) + count
    return totals


def exactly_once(replicas, history):
    totals = side_effect_totals(replicas)
    problems = []
    lost = sorted(job for job in acked_jobs(history)
                  if totals.get(job, 0) == 0)
    duplicated = sorted(job for job, count in totals.items() if count > 1)
    if lost:
        problems.append(f"lost jobs (acked, never completed): {lost}")
    if duplicated:
        problems.append(
            f"duplicated jobs (side effect more than once): "
            f"{[(job, totals[job]) for job in duplicated]}")
    return problems or None


def measure(factory, seeds=200):
    failures = lost_seeds = duplicated_seeds = 0
    first = None
    for seed in range(seeds):
        result = Machine(factory, nodes=NODES, seed=seed).run(
            workload(), [exactly_once], settle_ms=SETTLE_MS)
        if not result.ok:
            failures += 1
            totals = side_effect_totals(result.replicas)
            if any(totals.get(job, 0) == 0
                   for job in acked_jobs(result.history)):
                lost_seeds += 1
            if any(count > 1 for count in totals.values()):
                duplicated_seeds += 1
            if first is None:
                first = (seed, result.problems[0])
    return failures, lost_seeds, duplicated_seeds, first


def main():
    print("=== Replicated job queue inside the time machine ===")
    print(f"{JOBS} jobs, 3 worker nodes, delay/drop/duplicate/"
          f"partition/pause/crash faults, 200 seeds each\n")
    for name, factory in [("buggy", BuggyQueue), ("fixed", FixedQueue)]:
        failures, lost, duplicated, first = measure(factory)
        print(f"{name:>5}: {failures}/200 seeds broke exactly-once "
              f"(lost jobs in {lost} seeds, duplicated in {duplicated})"
              + (f"\n       first: seed {first[0]}: {first[1]}"
                 if first else ""))
    found = search(BuggyQueue, workload(), [exactly_once], seeds=200,
                   settle_ms=SETTLE_MS)
    if found.seed is not None:
        replay = found.replay()
        print(f"\nsearch found failing seed {found.seed}; replay hash "
              f"{found.result.trace_hash} == {replay.trace_hash} -> "
              f"{found.result.trace_hash == replay.trace_hash}")


if __name__ == "__main__":
    main()

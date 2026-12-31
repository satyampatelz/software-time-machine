"""Example: circuit breaker + retry storm, buggy vs fixed.

Run:  python3 example_breaker.py

36 client requests (+2 retries each, same request id) through
3 gateway nodes to one downstream service. The downstream is
healthy, then failing/slow (every call times out) from
t=400ms to t=1750ms, then recovers. Clients retry on failure,
so a sick downstream receives the original load multiplied --
the classic retry storm that keeps a recovering service down.
Gateways can be partitioned, paused, or crash, and client
operations can be delayed, dropped, or duplicated.

Buggy breaker: each gateway keeps its own failure count.

- no request-id dedup, so every retry (and every duplicated
  delivery) executes downstream again;
- the breaker is local and memory-only: a crash forgets it
  was open, and the other gateways never knew;
- half-open is per node and a failed probe merely counts as
  one failure and closes the breaker again, so all three
  gateways probe at once and then let a fresh burst through
  before re-opening -- downstream calls per window blow past
  any sane budget exactly while it is least able to cope.

Fixed breaker: shared state, majority-recorded, epoch-fenced.

- breaker transitions (closed -> open -> half-open ->
  closed/open) are epochs recorded on a majority, persisted,
  first transition wins; a gateway that cannot reach a
  majority fails fast instead of guessing;
- half-open admits exactly one probe: claiming the probe is
  a majority-recorded lease fenced by the epoch, so a second
  gateway's gather intersects the claim and it fails fast;
  the probe result closes or re-opens the breaker in a new
  epoch;
- every downstream call first reserves a slot in the
  window's retry budget on a majority, deduped by request
  id -- retries of an executed request are answered as
  duplicates and never execute twice, and when the budget
  is spent (or the breaker is open) requests fail fast
  without touching the downstream.

Invariant: downstream calls in any 500ms window <= the
budget (12), at most one probe call per half-open epoch,
and no request id is executed downstream twice. The price,
stated: fail-fast means some requests are rejected while
the downstream might have answered, a minority partition
cannot call downstream at all, and recovery waits for the
single probe instead of the first lucky retry.
"""

from sdk import Machine, NodeUnavailable, Op, copy_state, search

NODES = 3
MAJORITY = NODES // 2 + 1
REQUESTS = 36
WINDOW_MS = 500
BUDGET = 12              # max downstream calls per window
DOWN_START_MS = 400
DOWN_END_MS = 1750
RECOVERY_FROM = 24       # first request scheduled after recovery
FIXED_THRESHOLD = 3      # shared failures before opening
FIXED_OPEN_MS = 600      # open -> half-open probe delay
PROBE_LEASE_MS = 700     # half-open claim expiry if unresolved
BUGGY_THRESHOLD = 4      # per-node failures before opening
BUGGY_OPEN_MS = 200
SETTLE_MS = 1200


def downstream_down(now_ms):
    return DOWN_START_MS <= now_ms < DOWN_END_MS


def window_of(now_ms):
    return now_ms // WINDOW_MS


class BuggyBreaker:
    def __init__(self):
        # Downstream executions are remembered (snapshot keeps
        # them); the breaker itself is memory-only, so a crash
        # forgets it was ever open.
        self.executed = []   # (window, request_id, kind, epoch,
        #                       success, at_ms)
        self.failures = 0
        self.state = "closed"
        self.opened_at = -10 ** 9
        self.epoch = 0

    def snapshot(self):
        return {"executed": list(self.executed)}

    def restore(self, state):
        self.executed = list(state["executed"])
        self.failures = 0
        self.state = "closed"
        self.opened_at = -10 ** 9
        self.epoch = 0

    def call(self, ctx, request_id):
        now = ctx.now()
        if self.state == "open" and \
                now < self.opened_at + BUGGY_OPEN_MS:
            return "rejected: breaker open (local)"
        probe = False
        if self.state == "open":
            # Half-open, per node: every gateway probes on its
            # own schedule, nobody coordinates.
            self.state = "half-open"
            self.epoch += 1
            probe = True
        success = not downstream_down(now)
        self.executed.append(
            (window_of(now), request_id,
             "probe" if probe else "call",
             self.epoch if probe else 0, success, now))
        if success:
            self.failures = 0
            self.state = "closed"
            return "ok (probe)" if probe else "ok"
        self.failures += 1
        if probe:
            # The bug: a failed probe just counts as one
            # failure and closes the breaker, so a fresh
            # burst goes through before it re-opens.
            self.state = "closed"
            self.failures = 1
        elif self.failures >= BUGGY_THRESHOLD:
            self.state = "open"
            self.opened_at = now
        return "failed: downstream"


class FixedBreaker:
    def __init__(self):
        self.executed = []        # this node's downstream calls
        self.breaker = {"epoch": 0, "state": "closed",
                        "opened_at": -10 ** 9,
                        "probe_holder": None,
                        "probe_request": None,
                        "probe_at": -10 ** 9}
        self.reservations = {}    # window -> [request_id]
        self.failure_ids = {}     # epoch -> [request_id]
        self.outcomes = {}        # request_id -> ok/failed

    def snapshot(self):
        return copy_state(self.__dict__)

    def restore(self, state):
        self.__dict__ = copy_state(state)

    # -- gateway side ------------------------------------------

    def call(self, ctx, request_id):
        peers = ctx.reachable_peers()
        if len(peers) < MAJORITY:
            ctx.feature("breaker-rejected-no-quorum")
            return "rejected: no quorum"
        gathered = self._gather(ctx, peers)
        if gathered is None:
            ctx.feature("breaker-rejected-no-quorum")
            return "rejected: no quorum"
        breaker, reserved, failures = gathered
        if request_id in reserved or \
                request_id in self.outcomes:
            ctx.feature("duplicate-request-ignored")
            return "rejected: duplicate"
        now = ctx.now()
        window = window_of(now)
        window_reserved = [rid for (win, rid) in reserved
                           if win == window]
        state = breaker["state"]
        if state == "open" and \
                now < breaker["opened_at"] + FIXED_OPEN_MS:
            ctx.feature("breaker-fail-fast-open")
            return "rejected: breaker open"
        if state == "half-open" and \
                now < breaker["probe_at"] + PROBE_LEASE_MS:
            # The single probe for this epoch is claimed;
            # everyone else fails fast.
            ctx.feature("breaker-fail-fast-probe-claimed")
            return "rejected: probe in flight"
        if len(window_reserved) >= BUDGET:
            ctx.feature("retry-budget-exhausted")
            return "rejected: retry budget exhausted"
        probe = state in ("open", "half-open")
        if state == "closed" and failures >= FIXED_THRESHOLD:
            # Enough shared failures to open, but the open
            # transition was never majority-recorded (drops):
            # record it now and fail fast, no extra call.
            self._transition(ctx, peers, breaker, "open", now)
            ctx.feature("breaker-fail-fast-open")
            return "rejected: breaker open"
        if probe:
            # Claim the single half-open probe: a new epoch,
            # majority-recorded before any downstream call.
            claim = {"epoch": breaker["epoch"] + 1,
                     "state": "half-open",
                     "opened_at": breaker["opened_at"],
                     "probe_holder": ctx.node_id,
                     "probe_request": request_id,
                     "probe_at": now}
            if self._record_breaker(ctx, peers, claim) < MAJORITY:
                ctx.feature("probe-claim-in-doubt")
                return "rejected: probe claim in-doubt"
            breaker = claim
            ctx.feature("half-open-probe-claimed")
        # Reserve a budget slot on a majority before calling
        # downstream; the reservation is the dedup record.
        if self._record_reservation(ctx, peers, window,
                                    request_id) < MAJORITY:
            ctx.feature("reservation-in-doubt")
            return "rejected: reservation in-doubt"
        success = not downstream_down(now)
        self.executed.append(
            (window, request_id, "probe" if probe else "call",
             breaker["epoch"] if probe else 0, success, now))
        self._record_outcome(ctx, peers, request_id,
                             "ok" if success else "failed")
        if success:
            if probe:
                self._transition(ctx, peers, breaker,
                                 "closed", now)
                ctx.feature("breaker-closed-by-probe")
            return "ok (probe)" if probe else "ok"
        self._record_failure(ctx, peers, breaker["epoch"],
                             request_id)
        if probe:
            self._transition(ctx, peers, breaker, "open", now)
            ctx.feature("breaker-reopened-by-probe")
        elif failures + 1 >= FIXED_THRESHOLD:
            self._transition(ctx, peers, breaker, "open", now)
            ctx.feature("breaker-opened")
        return "failed: downstream"

    def _transition(self, ctx, peers, breaker, state, now):
        new = {"epoch": breaker["epoch"] + 1, "state": state,
               "opened_at": now if state == "open"
               else breaker["opened_at"],
               "probe_holder": None, "probe_request": None,
               "probe_at": breaker["probe_at"]}
        return self._record_breaker(ctx, peers, new)

    def _gather(self, ctx, peers):
        breaker = None
        reserved = set()
        failure_ids = {}
        answers = 0
        for peer in peers:
            try:
                found = ctx.query(peer, "breaker_state")
            except NodeUnavailable:
                continue
            answers += 1
            if breaker is None or \
                    found["breaker"]["epoch"] > breaker["epoch"]:
                breaker = found["breaker"]
            for win, ids in found["reservations"].items():
                reserved.update((win, rid) for rid in ids)
            for epoch, ids in found["failure_ids"].items():
                failure_ids.setdefault(epoch, set()).update(ids)
        if answers < MAJORITY or breaker is None:
            return None
        reserved_ids = {rid for _win, rid in reserved}
        # Dedup is by request id across windows; the budget
        # count needs the window, so return both shapes.
        failures = len(failure_ids.get(breaker["epoch"], ()))
        return breaker, _Reserved(reserved, reserved_ids), failures

    def _record_breaker(self, ctx, peers, state):
        acks = 0
        for peer in peers:
            try:
                stored = ctx.query(peer, "record_breaker", state)
                if stored["epoch"] == state["epoch"] and \
                        stored["state"] == state["state"]:
                    acks += 1
            except NodeUnavailable:
                continue
        return acks

    def _record_reservation(self, ctx, peers, window,
                            request_id):
        acks = 0
        for peer in peers:
            try:
                ctx.query(peer, "record_reservation", window,
                          request_id)
                acks += 1
            except NodeUnavailable:
                continue
        return acks

    def _record_failure(self, ctx, peers, epoch, request_id):
        acks = 0
        for peer in peers:
            try:
                ctx.query(peer, "record_failure", epoch,
                          request_id)
                acks += 1
            except NodeUnavailable:
                continue
        return acks

    def _record_outcome(self, ctx, peers, request_id, outcome):
        acks = 0
        for peer in peers:
            try:
                ctx.query(peer, "record_outcome", request_id,
                          outcome)
                acks += 1
            except NodeUnavailable:
                continue
        return acks

    # -- participant side ---------------------------------------

    def breaker_state(self, ctx):
        return {"breaker": dict(self.breaker),
                "reservations": {win: list(ids) for win, ids
                                 in self.reservations.items()},
                "failure_ids": {epoch: list(ids) for epoch, ids
                                in self.failure_ids.items()}}

    def record_breaker(self, ctx, state):
        # First transition into an epoch wins, persisted; an
        # older epoch never regresses the breaker.
        if state["epoch"] > self.breaker["epoch"]:
            self.breaker = dict(state)
        return dict(self.breaker)

    def record_reservation(self, ctx, window, request_id):
        ids = self.reservations.setdefault(window, [])
        if request_id not in ids:
            ids.append(request_id)
        return "recorded"

    def record_failure(self, ctx, epoch, request_id):
        ids = self.failure_ids.setdefault(epoch, [])
        if request_id not in ids:
            ids.append(request_id)
        return "recorded"

    def record_outcome(self, ctx, request_id, outcome):
        self.outcomes.setdefault(request_id, outcome)
        return self.outcomes[request_id]


class _Reserved:
    """(window, id) pairs plus id-only membership for dedup."""

    def __init__(self, pairs, ids):
        self.pairs = pairs
        self.ids = ids

    def __contains__(self, request_id):
        return request_id in self.ids

    def __iter__(self):
        return iter(self.pairs)


def workload():
    ops = []
    for i in range(REQUESTS):
        request_id = f"req-{i}"
        at = i * 75
        ops.append(Op("call", args=(request_id,), at_ms=at,
                      client=f"client-{i % 4}"))
        # Two client retries with the same request id, the
        # retry storm a failing downstream provokes.
        for retry in (150, 300):
            ops.append(Op("call", args=(request_id,),
                          at_ms=at + retry,
                          client=f"client-{i % 4}"))
    return ops


def breaker_safety(replicas, history):
    problems = []
    per_window = {}
    per_request = {}
    probes_per_epoch = {}
    for replica in replicas:
        for window, request_id, kind, epoch, _ok, _at in \
                replica.executed:
            per_window[window] = per_window.get(window, 0) + 1
            per_request[request_id] = \
                per_request.get(request_id, 0) + 1
            if kind == "probe":
                probes_per_epoch[epoch] = \
                    probes_per_epoch.get(epoch, 0) + 1
    for window, calls in sorted(per_window.items()):
        if calls > BUDGET:
            problems.append(
                f"downstream overload in window {window}: "
                f"{calls} calls > budget {BUDGET} "
                f"(retry storm reached the downstream)")
    for request_id, calls in sorted(per_request.items()):
        if calls > 1:
            problems.append(
                f"{request_id} executed downstream {calls} "
                f"times (no request-id dedup)")
    for epoch, probes in sorted(probes_per_epoch.items()):
        if probes > 1:
            problems.append(
                f"{probes} probes in half-open epoch {epoch} "
                f"(half-open not coordinated)")
    return problems or None


def measure(factory, seeds=200):
    failures = overload_seeds = double_seeds = probe_seeds = 0
    calls_total = max_window_total = recovery_total = 0
    first = None
    for seed in range(seeds):
        result = Machine(factory, nodes=NODES, seed=seed).run(
            workload(), [breaker_safety], settle_ms=SETTLE_MS)
        calls = [entry for replica in result.replicas
                 for entry in replica.executed]
        calls_total += len(calls)
        per_window = {}
        for window, *_rest in calls:
            per_window[window] = per_window.get(window, 0) + 1
        max_window_total += max(per_window.values(), default=0)
        recovered = {h["args"][0] for h in result.history
                     if h["method"] == "call"
                     and h["status"] == "ok"
                     and str(h["result"]).startswith("ok")
                     and int(h["args"][0].split("-")[1])
                     >= RECOVERY_FROM}
        recovery_total += len(recovered)
        if not result.ok:
            failures += 1
            if any("overload" in p for p in result.problems):
                overload_seeds += 1
            if any("executed downstream" in p
                   for p in result.problems):
                double_seeds += 1
            if any("probes in half-open" in p
                   for p in result.problems):
                probe_seeds += 1
            if first is None:
                first = (seed, result.problems[0])
    return (failures, overload_seeds, double_seeds, probe_seeds,
            calls_total / seeds, max_window_total / seeds,
            recovery_total / seeds, first)


def main():
    print("=== Circuit breaker + retry storm in the time "
          "machine ===")
    print(f"{REQUESTS} requests (+2 retries each) through 3 "
          f"gateways, downstream down "
          f"t={DOWN_START_MS}-{DOWN_END_MS}ms, budget {BUDGET} "
          f"downstream calls per {WINDOW_MS}ms window, "
          f"delay/drop/duplicate/partition/pause/crash "
          f"faults, 200 seeds each\n")
    for name, factory in [("buggy", BuggyBreaker),
                          ("fixed", FixedBreaker)]:
        failures, overload, double, probes, avg_calls, \
            avg_max, avg_recovery, first = measure(factory)
        print(f"{name:>5}: {failures}/200 seeds broke breaker "
              f"safety (overload in {overload} seeds, request "
              f"executed twice in {double}, multiple probes "
              f"in {probes}; avg {avg_calls:.1f} downstream "
              f"calls, avg worst window {avg_max:.1f}/{BUDGET}, "
              f"avg {avg_recovery:.1f}/"
              f"{REQUESTS - RECOVERY_FROM} post-recovery "
              f"requests succeeded)"
              + (f"\n       first: seed {first[0]}: {first[1]}"
                 if first else ""))
    found = search(BuggyBreaker, workload(), [breaker_safety],
                   seeds=200, settle_ms=SETTLE_MS)
    if found.seed is not None:
        replay = found.replay()
        print(f"\nsearch found failing seed {found.seed}; "
              f"replay hash {found.result.trace_hash} == "
              f"{replay.trace_hash} -> "
              f"{found.result.trace_hash == replay.trace_hash}")


if __name__ == "__main__":
    main()

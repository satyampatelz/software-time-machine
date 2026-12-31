"""Example: saga compensation (trip booking), buggy vs fixed.

Run:  python3 example_saga.py

12 trip bookings (+1 retry each, same saga id). Each booking is
a saga of three steps against separate systems -- book flight,
book hotel, charge card -- and there is no atomic transaction
across them. Some sagas are doomed by the outside world: every
fourth trip finds the hotel sold out, another fourth gets its
card declined. Then the saga must compensate in reverse:
refund the charge, cancel the hotel, cancel the flight. The
coordinator can crash, be paused, or be partitioned mid-saga,
and step/compensation messages can be delayed, dropped, or
duplicated. This is the classic "charged but no booking /
booked but never charged / refunded twice" problem.

Buggy saga: run the steps from memory-only timers, broadcast
each effect, compensate the same way on failure.

- crash between "charge" and the compensation timer and the
  refund is simply gone: customer charged, trip cancelled;
- no saga log, so after a crash (or on the client retry) the
  coordinator cannot tell which steps already happened and
  runs them again: double charge, double booking;
- compensations are not idempotent, so a duplicated cancel /
  refund message refunds twice, and a dropped one leaves an
  orphan flight/hotel reservation nobody cancels;
- a partition leaves some replicas compensated and others
  still holding the booking.

Fixed saga: a majority-persisted saga log drives everything.

- every step outcome (flight booked, hotel sold out, card
  declined, ...) is recorded on a majority, deduped by saga id,
  before the saga moves on; effects are applied idempotently,
  so a duplicated step message books/charges exactly once;
- the terminal decision -- "booked" or "compensate" -- is
  majority-logged, first decision wins, before the client is
  told; compensations then run in reverse order, each one
  majority-recorded and idempotent by saga id, so a refund can
  never happen twice and a cancel is never lost;
- recovery: a periodic tick re-drives every locally known
  saga from its log -- resuming unfinished steps or finishing
  compensations -- so a coordinator that crashed mid-saga is
  completed by whoever notices, and a client retry resolves
  to the same outcome instead of re-booking;
- a minority partition starts nothing it cannot log: it
  rejects, having recorded no effect that needs undoing.

Invariant: on every replica, each effect (flight, hotel,
charge, refund, cancel-flight, cancel-hotel) happens at most
once per saga, and the final state is either fully booked
(flight + hotel + charge, no compensation) or fully
compensated (every completed step undone exactly once: charge
refunded, hotel cancelled, flight cancelled) -- never an
orphan reservation, never charged-without-booking, never a
double refund. A saga told "booked" is booked on a majority;
one told "compensated" is compensated on a majority and booked
nowhere. A lost answer is in-doubt: either outcome is legal,
but it must still end in exactly one of them. The price,
stated: compensation is not rollback -- the customer may
briefly see a charge and a refund, and a minority partition
cannot book trips at all.
"""

from sdk import Machine, NodeUnavailable, Op, copy_state, search

NODES = 3
MAJORITY = NODES // 2 + 1
TRIPS = 12
STEP_DELAY_MS = 40       # buggy: step to step via timers
RECOVERY_MS = 200        # fixed: saga re-drive period
SETTLE_MS = 2500

STEPS = ("flight", "hotel", "charge")
COMPENSATION = {"charge": "refund", "hotel": "cancel_hotel",
                "flight": "cancel_flight"}
EFFECTS = STEPS + ("refund", "cancel_hotel", "cancel_flight")


def fail_step(i):
    """Which step the outside world rejects for trip i."""
    if i % 4 == 1:
        return "hotel"    # sold out
    if i % 4 == 3:
        return "charge"   # card declined
    return None


def trip_index(saga_id):
    return int(saga_id.split("-")[1])


class BuggySaga:
    def __init__(self):
        # External systems remember effects (snapshot keeps the
        # counts); the saga's own progress is memory only, so a
        # crash forgets which steps already ran.
        self.effects = []   # (saga_id, effect) applied here

    def snapshot(self):
        return {"effects": list(self.effects)}

    def restore(self, state):
        self.effects = list(state["effects"])

    def book_trip(self, ctx, saga_id):
        self._run_step(ctx, saga_id, 0)
        return "booking"

    def _run_step(self, ctx, saga_id, index):
        step = STEPS[index]
        if fail_step(trip_index(saga_id)) == step:
            # Failure: compensate what ran, from timers, with
            # no log of what that was beyond this call stack.
            ctx.after(STEP_DELAY_MS, "compensate_step",
                      saga_id, index - 1)
            return
        self._apply(saga_id, step)
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "apply_effect", saga_id, step)
        if index + 1 < len(STEPS):
            ctx.after(STEP_DELAY_MS, "next_step", saga_id,
                      index + 1)

    def next_step(self, ctx, saga_id, index):
        self._run_step(ctx, saga_id, index)
        return "ok"

    def compensate_step(self, ctx, saga_id, index):
        if index < 0:
            return "compensated"
        effect = COMPENSATION[STEPS[index]]
        self._apply(saga_id, effect)
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "apply_effect", saga_id, effect)
        ctx.after(STEP_DELAY_MS, "compensate_step", saga_id,
                  index - 1)
        return "compensating"

    def _apply(self, saga_id, effect):
        # Unconditional: a duplicate delivery applies again.
        self.effects.append((saga_id, effect))

    def apply_effect(self, ctx, saga_id, effect):
        self._apply(saga_id, effect)
        return "ok"


class FixedSaga:
    def __init__(self):
        self.effects = []     # (saga_id, effect), deduped
        self.outcomes = {}    # saga_id -> {step: ok/failed}
        self.decisions = {}   # saga_id -> booked/compensate

    def snapshot(self):
        return copy_state(self.__dict__)

    def restore(self, state):
        self.__dict__ = copy_state(state)

    def on_start(self, ctx):
        ctx.after(RECOVERY_MS, "recovery_tick")

    # -- coordinator side -------------------------------------

    def book_trip(self, ctx, saga_id):
        peers = ctx.reachable_peers()
        if len(peers) < MAJORITY:
            ctx.feature("saga-rejected-no-quorum")
            return "rejected: no quorum"
        return self._drive(ctx, peers, saga_id)

    def _drive(self, ctx, peers, saga_id):
        """Drive one saga to its terminal state from the log."""
        state = self._gather(ctx, peers, saga_id)
        if state is None:
            ctx.feature("saga-rejected-no-quorum")
            return "rejected: no quorum"
        decision = self._majority_decision(state)
        if decision is None and state["decisions"]:
            decision = self._adopt(ctx, peers, saga_id,
                                   state["decisions"][0])
        outcomes = state["outcomes"]
        if decision is None:
            # Resume steps in order, logging each outcome on a
            # majority before moving on.
            failed = any(v == "failed" for v in outcomes.values())
            if not failed:
                for step in STEPS:
                    if outcomes.get(step) == "ok":
                        continue
                    outcome = "failed" if \
                        fail_step(trip_index(saga_id)) == step \
                        else "ok"
                    if self._record_outcome(
                            ctx, peers, saga_id, step,
                            outcome) < MAJORITY:
                        ctx.feature("saga-in-doubt")
                        return "rejected: in-doubt"
                    outcomes[step] = outcome
                    if outcome == "ok":
                        self._apply_majority(ctx, peers, saga_id,
                                             step)
                    else:
                        failed = True
                        break
            wanted = "compensate" if failed else "booked"
            if self._record_decision(ctx, peers, saga_id,
                                     wanted) >= MAJORITY:
                decision = wanted
            else:
                state = self._gather(ctx, peers, saga_id)
                if state is not None:
                    decision = self._majority_decision(state)
                    if decision is None and state["decisions"]:
                        decision = self._adopt(
                            ctx, peers, saga_id,
                            state["decisions"][0])
                    outcomes = state["outcomes"]
                if decision is None:
                    ctx.feature("saga-in-doubt")
                    return "rejected: in-doubt"
        if decision == "booked":
            # Make sure every step effect is on a majority; a
            # coordinator may have logged the decision and
            # crashed before applying the last effect.
            for step in STEPS:
                self._apply_majority(ctx, peers, saga_id, step)
            return "booked"
        # Compensate in reverse, only steps that completed,
        # each compensation idempotent by saga id.
        for step in reversed(STEPS):
            if outcomes.get(step) == "ok" or \
                    step in state["effects"]:
                self._apply_majority(ctx, peers, saga_id,
                                     COMPENSATION[step])
        return "compensated"

    def _gather(self, ctx, peers, saga_id):
        decisions, outcomes, effects, answers = [], {}, set(), 0
        for peer in peers:
            try:
                found = ctx.query(peer, "saga_state", saga_id)
                answers += 1
                if found["decision"]:
                    decisions.append(found["decision"])
                effects.update(found["effects"])
                for step, outcome in found["outcomes"].items():
                    # A recorded failure is never overwritten by
                    # a stray ok from an interrupted round.
                    if outcomes.get(step) != "failed":
                        outcomes[step] = outcome
            except NodeUnavailable:
                continue
        if answers < MAJORITY:
            return None
        return {"decisions": decisions, "outcomes": outcomes,
                "effects": effects}

    @staticmethod
    def _majority_decision(state):
        for decision in ("booked", "compensate"):
            if state["decisions"].count(decision) >= MAJORITY:
                return decision
        return None

    def _adopt(self, ctx, peers, saga_id, decision):
        if self._record_decision(ctx, peers, saga_id,
                                 decision) >= MAJORITY:
            return decision
        state = self._gather(ctx, peers, saga_id)
        if state is not None:
            return self._majority_decision(state)
        return None

    def _record_decision(self, ctx, peers, saga_id, decision):
        acks = 0
        for peer in peers:
            try:
                if ctx.query(peer, "record_decision", saga_id,
                             decision) == decision:
                    acks += 1
            except NodeUnavailable:
                continue
        return acks

    def _record_outcome(self, ctx, peers, saga_id, step, outcome):
        acks = 0
        for peer in peers:
            try:
                if ctx.query(peer, "record_outcome", saga_id,
                             step, outcome) == outcome:
                    acks += 1
            except NodeUnavailable:
                continue
        return acks

    def _apply_majority(self, ctx, peers, saga_id, effect):
        acks = 0
        for peer in peers:
            try:
                ctx.query(peer, "apply_effect", saga_id, effect)
                acks += 1
            except NodeUnavailable:
                continue
        return acks

    def recovery_tick(self, ctx):
        ctx.after(RECOVERY_MS, "recovery_tick")
        peers = ctx.reachable_peers()
        if len(peers) < MAJORITY:
            return "no quorum"
        known = sorted(set(self.outcomes) | set(self.decisions)
                       | {sid for sid, _ in self.effects})
        for saga_id in known:
            if self._locally_terminal(saga_id):
                continue
            before = len(self.effects)
            self._drive(ctx, peers, saga_id)
            if len(self.effects) > before:
                ctx.feature("recovery-drove-saga")
        return "recovered"

    def _locally_terminal(self, saga_id):
        decision = self.decisions.get(saga_id)
        if decision is None:
            return False
        have = {effect for sid, effect in self.effects
                if sid == saga_id}
        if decision == "booked":
            return all(step in have for step in STEPS)
        outcomes = self.outcomes.get(saga_id, {})
        return all(COMPENSATION[step] in have
                   for step in STEPS
                   if outcomes.get(step) == "ok"
                   or step in have)

    # -- participant side -------------------------------------

    def saga_state(self, ctx, saga_id):
        return {"decision": self.decisions.get(saga_id),
                "outcomes": dict(self.outcomes.get(saga_id, {})),
                "effects": [effect for sid, effect in self.effects
                            if sid == saga_id]}

    def record_decision(self, ctx, saga_id, decision):
        existing = self.decisions.get(saga_id)
        if existing is not None:
            return existing  # first decision wins, persisted
        self.decisions[saga_id] = decision
        return decision

    def record_outcome(self, ctx, saga_id, step, outcome):
        steps = self.outcomes.setdefault(saga_id, {})
        existing = steps.get(step)
        if existing == "failed":
            return "failed"  # failure is sticky
        steps[step] = outcome
        return outcome

    def apply_effect(self, ctx, saga_id, effect):
        if (saga_id, effect) in self.effects:
            ctx.feature("duplicate-effect-ignored")
            return "duplicate"
        # A compensation landing on a replica that never saw
        # the step (it was partitioned away) first records the
        # step it undoes, so the replica never shows a cancel
        # without the booking it cancels.
        for step, compensation in COMPENSATION.items():
            if effect == compensation and \
                    (saga_id, step) not in self.effects:
                self.effects.append((saga_id, step))
        self.effects.append((saga_id, effect))
        return "applied"


def workload():
    ops = []
    for i in range(TRIPS):
        saga_id = f"trip-{i}"
        ops.append(Op("book_trip", args=(saga_id,),
                      at_ms=i * 90, client=f"client-{i % 4}"))
        # One retry with the same saga id, like a caller whose
        # answer was lost mid-saga.
        ops.append(Op("book_trip", args=(saga_id,),
                      at_ms=1500 + i * 90,
                      client=f"client-{i % 4}"))
    return ops


def _counts(replica, saga_id):
    counts = {effect: 0 for effect in EFFECTS}
    for sid, effect in replica.effects:
        if sid == saga_id:
            counts[effect] += 1
    return counts


def _classify(counts):
    if any(n > 1 for n in counts.values()):
        return "double"
    booked = all(counts[s] == 1 for s in STEPS) and \
        not any(counts[c] for c in COMPENSATION.values())
    if booked:
        return "booked"
    compensated = all(
        counts[step] == counts[COMPENSATION[step]]
        for step in STEPS)
    if compensated:
        return "compensated"
    return "orphan"


def saga_atomicity(replicas, history):
    problems = []
    booked_on, compensated_on = {}, {}
    for index, replica in enumerate(replicas):
        for i in range(TRIPS):
            saga_id = f"trip-{i}"
            counts = _counts(replica, saga_id)
            state = _classify(counts)
            if state == "double":
                problems.append(
                    f"{saga_id} effect applied twice on replica "
                    f"{index}: {counts} (no saga-id dedup)")
            elif state == "orphan":
                problems.append(
                    f"{saga_id} orphan/partial on replica "
                    f"{index}: {counts} (charged without booking "
                    f"or reservation never cancelled)")
            elif state == "booked":
                booked_on[saga_id] = booked_on.get(saga_id, 0) + 1
            else:
                compensated_on[saga_id] = \
                    compensated_on.get(saga_id, 0) + 1
    for h in history:
        if h["method"] != "book_trip" or h["status"] != "ok":
            continue
        saga_id = h["args"][0]
        if h["result"] == "booked" and \
                booked_on.get(saga_id, 0) < MAJORITY:
            problems.append(
                f"{saga_id} told booked but booked on only "
                f"{booked_on.get(saga_id, 0)} replicas")
        if h["result"] == "compensated" and (
                compensated_on.get(saga_id, 0) < MAJORITY or
                booked_on.get(saga_id, 0)):
            problems.append(
                f"{saga_id} told compensated but compensated on "
                f"{compensated_on.get(saga_id, 0)} replicas, "
                f"booked on {booked_on.get(saga_id, 0)}")
    return problems or None


def measure(factory, seeds=200):
    failures = orphan_seeds = double_seeds = 0
    finished_total = booked_total = 0
    first = None
    for seed in range(seeds):
        result = Machine(factory, nodes=NODES, seed=seed).run(
            workload(), [saga_atomicity], settle_ms=SETTLE_MS)
        finished = {h["args"][0] for h in result.history
                    if h["method"] == "book_trip"
                    and h["status"] == "ok"
                    and h["result"] in ("booked", "compensated")}
        booked = {h["args"][0] for h in result.history
                  if h["method"] == "book_trip"
                  and h["status"] == "ok"
                  and h["result"] == "booked"}
        finished_total += len(finished)
        booked_total += len(booked)
        if not result.ok:
            failures += 1
            if any("orphan" in p for p in result.problems):
                orphan_seeds += 1
            if any("twice" in p for p in result.problems):
                double_seeds += 1
            if first is None:
                first = (seed, result.problems[0])
    return (failures, orphan_seeds, double_seeds,
            finished_total / seeds, booked_total / seeds, first)


def main():
    print("=== Saga compensation inside the time machine ===")
    print(f"{TRIPS} trip bookings (+1 retry each): flight -> "
          f"hotel -> charge, hotel sold out / card declined on "
          f"half, 3 nodes, delay/drop/duplicate/partition/"
          f"pause/crash faults, 200 seeds each\n")
    for name, factory in [("buggy", BuggySaga),
                          ("fixed", FixedSaga)]:
        failures, orphan, double, avg_finished, avg_booked, \
            first = measure(factory)
        print(f"{name:>5}: {failures}/200 seeds broke saga "
              f"atomicity (orphan/partial in {orphan} seeds, "
              f"effect twice in {double}; avg "
              f"{avg_finished:.1f}/{TRIPS} sagas finished, "
              f"{avg_booked:.1f} booked)"
              + (f"\n       first: seed {first[0]}: {first[1]}"
                 if first else ""))
    found = search(BuggySaga, workload(), [saga_atomicity],
                   seeds=200, settle_ms=SETTLE_MS)
    if found.seed is not None:
        replay = found.replay()
        print(f"\nsearch found failing seed {found.seed}; replay "
              f"hash {found.result.trace_hash} == "
              f"{replay.trace_hash} -> "
              f"{found.result.trace_hash == replay.trace_hash}")


if __name__ == "__main__":
    main()

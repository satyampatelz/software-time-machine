"""Example: flash-sale inventory reservation, buggy vs fixed.

Run:  python3 example_inventory.py

10 units in stock, 30 buyers racing to reserve one each through
3 nodes, plus client retries (same buyer, same idempotency key)
under delay/drop/duplicate/partition/pause/crash faults. This is
the classic oversell: every node thinks it sold the last item.

Buggy inventory: check LOCAL stock, decrement locally, broadcast
"decrement" so peers catch up, confirm immediately.

- across a partition both sides sell the same last units, because
  neither side can see the other's sales;
- a duplicated "decrement" delivery decrements twice, and a
  duplicated reserve (client retry) reserves twice -- there is no
  idempotency key anywhere, so stock goes negative;
- the confirmed-buyer list is memory only (the disk snapshot keeps
  just the stock counter), so a crash forgets who was confirmed.

Fixed inventory: every unit is a numbered slot (0..9), and a
reservation is a quorum record on one slot.

- reserve first asks a majority what it knows: if the buyer's
  idempotency key is already committed on any of them, the answer
  is an idempotent replay, never a second unit. A committed key
  lives on a majority, and majorities intersect, so a retry
  routed anywhere that can reach a majority finds it;
- otherwise the coordinator picks a slot no majority member has
  committed or actively held, records a hold (buyer key + token +
  lease expiry) on a majority, then commits that hold on a
  majority, and only then confirms to the buyer. Two coordinators
  cannot commit the same slot: their majorities intersect, and
  the intersecting node refuses the second hold;
- a hold that never commits (coordinator partitioned away, crash,
  lost quorum) is just a lease: it expires and the slot is
  released for the next buyer. Confirmed reservations never
  expire;
- slots, keys and tokens are all in the disk snapshot, so a
  crash/restart cannot un-confirm a buyer or resurrect a unit;
- a gossip timer spreads committed slots after a partition heals
  (never uncommitted holds -- a stray minority hold must not look
  like a sale).

Invariant: confirmed reservations never exceed stock, no
idempotency key is confirmed as two reservations, and no
replica's stock goes negative.
"""

from sdk import Machine, NodeUnavailable, Op, copy_state, search

NODES = 3
MAJORITY = NODES // 2 + 1
STOCK = 10
BUYERS = 30
RETRIES = 10          # first RETRIES buyers retry with the same key
HOLD_LEASE_MS = 250   # uncommitted hold expires -> slot released
SETTLE_MS = 1500


class BuggyInventory:
    def __init__(self):
        self.stock = STOCK      # persisted (disk snapshot)
        self.confirmed = []     # buyer keys, memory only: NOT persisted

    def snapshot(self):
        return {"stock": self.stock}

    def restore(self, state):
        self.stock = state["stock"]
        self.confirmed = []     # who we confirmed is forgotten

    @property
    def stock_left(self):
        return self.stock

    def confirmed_keys(self):
        return list(self.confirmed)

    def reserve(self, ctx, buyer, key):
        # Local check only: a partitioned peer is selling the same
        # units right now and we cannot see it. No idempotency:
        # a retry with the same key reserves a second unit.
        if self.stock <= 0:
            return "sold out"
        self.stock -= 1
        self.confirmed.append(key)
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "decrement", key)
        return "confirmed"

    def decrement(self, ctx, key):
        # Unconditional: a duplicated delivery decrements again,
        # straight through zero.
        self.stock -= 1
        return "ok"


class FixedInventory:
    def __init__(self):
        # slot -> {"key": buyer key, "token": str,
        #          "lease_until": ms, "committed": bool}
        self.slots = {}
        self.hold_seq = 0

    def snapshot(self):
        # Slots, keys and tokens all persist: a crash cannot
        # un-confirm a buyer or resurrect a sold unit.
        return copy_state(self.__dict__)

    def restore(self, state):
        self.__dict__ = copy_state(state)

    @property
    def stock_left(self):
        committed = sum(1 for s in self.slots.values() if s["committed"])
        return STOCK - committed

    def confirmed_keys(self):
        return sorted(s["key"] for s in self.slots.values()
                      if s["committed"])

    def on_start(self, ctx):
        ctx.after(40 + ctx.node_id * 7, "gossip")

    def gossip(self, ctx):
        # Only COMMITTED slots spread. An uncommitted hold is a
        # lease, not a sale; gossiping it would block the slot
        # everywhere until expiry for no reason.
        committed = {slot: (s["key"], s["token"])
                     for slot, s in self.slots.items() if s["committed"]}
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "sync", committed)
        ctx.after(50, "gossip")

    def sync(self, ctx, committed):
        for slot, (key, token) in committed.items():
            state = self.slots.get(slot)
            if state is None or not state["committed"]:
                self.slots[slot] = {"key": key, "token": token,
                                    "lease_until": 0, "committed": True}
        return "synced"

    # -- reserve: majority check, majority hold, majority commit ---
    def reserve(self, ctx, buyer, key):
        peers = ctx.reachable_peers()
        if len(peers) < MAJORITY:
            return "rejected: no quorum"
        # Check phase: what does a majority know? A committed key
        # lives on a majority, so any majority we can reach
        # intersects it -- a retry finds its reservation here.
        answers = []
        for peer in peers:
            try:
                answers.append(ctx.query(peer, "slot_states"))
            except NodeUnavailable:
                continue
        if len(answers) < MAJORITY:
            return "rejected: quorum lost during check"
        committed_keys = {}
        taken = set()
        now = ctx.now()
        for states in answers:
            for slot, (skey, token, lease_until, committed) \
                    in states.items():
                if committed:
                    committed_keys[skey] = slot
                    taken.add(slot)
                elif lease_until > now:
                    taken.add(slot)  # actively held by someone
                # An expired uncommitted hold is released: the
                # slot is free again (see try_hold).
        if key in committed_keys:
            ctx.feature("idempotent-replay")
            slot = committed_keys[key]
            self.slots[slot] = {"key": key, "token": "replay",
                                "lease_until": 0, "committed": True}
            return "confirmed (idempotent replay)"
        candidates = [slot for slot in range(STOCK) if slot not in taken]
        if not candidates:
            if len(committed_keys) >= STOCK:
                ctx.feature("sold-out")
                return "sold out"
            return "rejected: all units held, retry"
        for slot in candidates:
            outcome = self._claim_slot(ctx, slot, key, now)
            if outcome == "confirmed":
                return "confirmed"
            if outcome == "replay":
                return "confirmed (idempotent replay)"
        return "rejected: could not claim a unit, retry"

    def _claim_slot(self, ctx, slot, key, now):
        self.hold_seq += 1
        token = f"{ctx.node_id}:{self.hold_seq}"
        # Hold phase: record the hold on a majority. The check
        # phase above wrote nothing, so a failed claim leaves at
        # most minority holds, and those expire on their own.
        held_on = []
        for peer in ctx.reachable_peers():
            try:
                answer = ctx.query(peer, "try_hold", slot, key, token,
                                   now + HOLD_LEASE_MS)
            except NodeUnavailable:
                continue
            if answer == "held":
                held_on.append(peer)
            elif answer == "already-mine":
                return "replay"
        if len(held_on) < MAJORITY:
            return "failed"  # minority holds simply expire
        # Commit phase: mark the hold committed on a majority
        # BEFORE confirming to the buyer. Only now is the unit
        # sold; a crash after this cannot un-confirm it, because
        # the record is in every holder's disk snapshot.
        committed_on = []
        for peer in ctx.reachable_peers():
            try:
                answer = ctx.query(peer, "commit_hold", slot, key, token)
            except NodeUnavailable:
                continue
            if answer in ("committed", "already-mine"):
                committed_on.append(peer)
        if len(committed_on) < MAJORITY:
            # Roll the holds back (best effort) so the slot is not
            # blocked until lease expiry; do NOT confirm.
            for peer in held_on:
                try:
                    ctx.query(peer, "release_hold", slot, token)
                except NodeUnavailable:
                    pass
            ctx.feature("hold-rolled-back")
            return "failed"
        self.slots[slot] = {"key": key, "token": token,
                            "lease_until": 0, "committed": True}
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "sync", {slot: (key, token)})
        return "confirmed"

    def slot_states(self, ctx):
        return {slot: (s["key"], s["token"], s["lease_until"],
                       s["committed"])
                for slot, s in self.slots.items()}

    def try_hold(self, ctx, slot, key, token, lease_until):
        state = self.slots.get(slot)
        if state is not None:
            if state["committed"]:
                return "already-mine" if state["key"] == key else "sold"
            if state["lease_until"] > ctx.now() \
                    and state["token"] != token:
                return "held-by-other"
            if state["lease_until"] <= ctx.now() \
                    and state["token"] != token:
                ctx.feature("hold-expired-released")
        # Free, expired, or our own hold being refreshed.
        self.slots[slot] = {"key": key, "token": token,
                            "lease_until": lease_until,
                            "committed": False}
        return "held"

    def commit_hold(self, ctx, slot, key, token):
        state = self.slots.get(slot)
        if state is not None and state["committed"]:
            return "already-mine" if state["key"] == key else "sold"
        if state is None or state["token"] != token:
            return "not-held"
        state["committed"] = True
        state["lease_until"] = 0
        return "committed"

    def release_hold(self, ctx, slot, token):
        state = self.slots.get(slot)
        if (state is not None and not state["committed"]
                and state["token"] == token):
            del self.slots[slot]
            return "released"
        return "kept"


def workload():
    ops = [Op("reserve", args=(f"buyer-{i}", f"key-{i}"),
              at_ms=i * 10, client=f"buyer-{i}")
           for i in range(BUYERS)]
    # Client retries: same buyer, same idempotency key, a bit later
    # (the first answer was slow, or the client never saw it).
    ops += [Op("reserve", args=(f"buyer-{i}", f"key-{i}"),
               at_ms=350 + i * 10, client=f"buyer-{i}")
            for i in range(RETRIES)]
    return ops


def confirmed_reservations(history):
    """Keys the client was told are confirmed, in answer order.

    An idempotent replay is the same reservation answering again,
    not a second unit, so only a plain "confirmed" counts here --
    and the invariant separately checks no key appears twice.
    """
    return [h["args"][1] for h in history
            if h["method"] == "reserve" and h["status"] == "ok"
            and h["result"] == "confirmed"]


def no_oversell(replicas, history):
    confirmed = confirmed_reservations(history)
    problems = []
    if len(set(confirmed)) > STOCK:
        problems.append(
            f"oversold: {len(set(confirmed))} distinct buyers "
            f"confirmed for {STOCK} units")
    doubled = sorted({key for key in confirmed
                      if confirmed.count(key) > 1})
    if doubled:
        problems.append(
            f"same idempotency key confirmed as two reservations: "
            f"{doubled}")
    for node, replica in enumerate(replicas):
        if replica.stock_left < 0:
            problems.append(
                f"node {node} stock went negative: "
                f"{replica.stock_left}")
        if len(set(replica.confirmed_keys())) > STOCK:
            problems.append(
                f"node {node} holds "
                f"{len(set(replica.confirmed_keys()))} confirmed "
                f"reservations for {STOCK} units")
    return problems or None


def measure(factory, seeds=200):
    failures = oversell_seeds = double_seeds = negative_seeds = 0
    confirmed_total = 0
    first = None
    for seed in range(seeds):
        result = Machine(factory, nodes=NODES, seed=seed).run(
            workload(), [no_oversell], settle_ms=SETTLE_MS)
        confirmed = confirmed_reservations(result.history)
        confirmed_total += len(set(confirmed))
        if not result.ok:
            failures += 1
            if len(set(confirmed)) > STOCK:
                oversell_seeds += 1
            if len(confirmed) != len(set(confirmed)):
                double_seeds += 1
            if any(r.stock_left < 0 for r in result.replicas):
                negative_seeds += 1
            if first is None:
                first = (seed, result.problems[0])
    return (failures, oversell_seeds, double_seeds, negative_seeds,
            confirmed_total / seeds, first)


def main():
    print("=== Flash-sale inventory inside the time machine ===")
    print(f"{STOCK} units, {BUYERS} buyers (+{RETRIES} retries with "
          f"the same idempotency key), 3 nodes, delay/drop/duplicate/"
          f"partition/pause/crash faults, 200 seeds each\n")
    for name, factory in [("buggy", BuggyInventory),
                          ("fixed", FixedInventory)]:
        failures, oversell, double, negative, avg, first = \
            measure(factory)
        print(f"{name:>5}: {failures}/200 seeds broke no-oversell "
              f"(oversold in {oversell} seeds, same key confirmed "
              f"twice in {double}, negative stock in {negative}; "
              f"avg {avg:.1f} distinct buyers confirmed of {STOCK})"
              + (f"\n       first: seed {first[0]}: {first[1]}"
                 if first else ""))
    found = search(BuggyInventory, workload(), [no_oversell],
                   seeds=200, settle_ms=SETTLE_MS)
    if found.seed is not None:
        replay = found.replay()
        print(f"\nsearch found failing seed {found.seed}; replay hash "
              f"{found.result.trace_hash} == {replay.trace_hash} -> "
              f"{found.result.trace_hash == replay.trace_hash}")


if __name__ == "__main__":
    main()

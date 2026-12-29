"""Example: transactional outbox / exactly-once saga, buggy vs fixed.

Run:  python3 example_outbox.py

16 orders are placed on a 3-node order service. Every confirmed
order must produce exactly two side effects: one payment charge
and one confirmation email. This is the classic dual-write
problem: the order lives in a database, the charge and the email
live outside it, and there is no transaction that spans both.

Buggy saga: save the order locally, confirm to the client, then
publish "order placed" to the payment and email consumers a
moment later. No outbox, no consumer dedup.

- crash (or a dropped/partitioned publish) between the save and
  the publish loses the event forever: the customer was told
  "confirmed" but is never charged and never emailed -- and a
  client retry does not help, because the retry finds the saved
  order and assumes the event already went out;
- duplicate delivery of the publish (or a retry that lands on a
  replica which never saw the order) charges the customer twice
  and emails them twice, because consumers record every delivery
  as a new charge/email;
- the pending publish is memory only (a timer), so it does not
  survive the crash it most needed to survive.

Fixed saga: the transactional outbox pattern.

- placing an order records the order AND its outbox event
  atomically (one handler, one disk snapshot), then marks the
  event committed on a majority, and only then confirms; a
  minority partition rejects without recording, and an event
  whose commit never reached a majority is never delivered --
  a rejected order is never charged later;
- a relay on every replica scans the outbox, verifies the
  commit is held by a majority, and delivers each committed
  event at-least-once: it retries until the charge and the email
  are each recorded on a majority, then marks the event done on
  a majority. A crash between the order write and the publish
  loses nothing -- the event is still in the outbox after
  restart, and the relay picks it up again;
- consumers dedup by event id, persisted in the disk snapshot:
  the charge/email record is keyed by the event id, so the
  relay's retries and duplicate deliveries collapse into exactly
  one charge and one email. At-least-once delivery plus
  idempotent consumers is exactly-once effect.

Invariant: every confirmed order is charged exactly once and
emailed exactly once, no order is charged/emailed more than
once, and no charge/email exists without its order.
"""

from sdk import Machine, NodeUnavailable, Op, copy_state, search

NODES = 3
MAJORITY = NODES // 2 + 1
ORDERS = 16
SETTLE_MS = 1800
PUBLISH_DELAY_MS = 20    # buggy: save now, publish "in a moment"
RELAY_MS = 160            # fixed: relay scan period
PAYMENT_NODE = 0         # buggy consumers live on fixed replicas
EMAIL_NODE = 1


def event_id(order_id):
    return f"event-{order_id}"


class BuggyOutbox:
    def __init__(self):
        self.orders = {}     # order_id -> amount, persisted
        self.charges = []    # [(charge_id, order_id, amount)]
        self.emails = []     # [(email_id, order_id)]
        # The pending publish is just a timer: memory only, and
        # the snapshot below has no record it ever existed.

    def snapshot(self):
        return copy_state({"orders": self.orders,
                           "charges": self.charges,
                           "emails": self.emails})

    def restore(self, state):
        self.orders = state["orders"]
        self.charges = state["charges"]
        self.emails = state["emails"]

    def place_order(self, ctx, order_id, amount):
        if order_id in self.orders:
            # Client retry: order already saved, so we assume the
            # event was published. If it was lost, it stays lost.
            return "confirmed (duplicate)"
        self.orders[order_id] = amount
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "order_notice", order_id, amount)
        # Confirm first, publish later: the dual-write gap. A
        # crash before this timer fires (it fires into a dead
        # node and is lost), a dropped publish, or a partition
        # between here and the consumers loses the event.
        ctx.after(PUBLISH_DELAY_MS, "publish", order_id, amount)
        return "confirmed"

    def order_notice(self, ctx, order_id, amount):
        self.orders.setdefault(order_id, amount)
        return "ok"

    def publish(self, ctx, order_id, amount):
        ctx.send(PAYMENT_NODE, "charge_event", order_id, amount)
        ctx.send(EMAIL_NODE, "email_event", order_id)
        return "published"

    def charge_event(self, ctx, order_id, amount):
        # No dedup: every delivery is a new charge, with a fresh
        # charge id, whether or not this order was charged before.
        charge_id = f"charge-{order_id}-{ctx.node_id}-{len(self.charges)}"
        self.charges.append((charge_id, order_id, amount))
        return "charged"

    def email_event(self, ctx, order_id):
        email_id = f"email-{order_id}-{ctx.node_id}-{len(self.emails)}"
        self.emails.append((email_id, order_id))
        return "emailed"


class FixedOutbox:
    def __init__(self):
        # Everything persisted: order + outbox event are written
        # atomically, and consumer dedup records (charges/emails
        # keyed by event id) survive crash/restart.
        self.orders = {}     # order_id -> amount
        self.outbox = {}     # event_id -> order_id
        self.committed = []  # event_ids committed on a majority
        self.done = []       # event_ids fully delivered
        self.charges = {}    # event_id -> (order_id, amount)
        self.emails = {}     # event_id -> order_id

    def snapshot(self):
        return copy_state(self.__dict__)

    def restore(self, state):
        self.__dict__ = copy_state(state)

    def on_start(self, ctx):
        ctx.after(RELAY_MS, "relay_tick")

    # -- place order: order + outbox, atomically, on a majority --
    def place_order(self, ctx, order_id, amount):
        if len(ctx.reachable_peers()) < MAJORITY:
            # Reject before recording anything: a minority must
            # not leave a pending order a later relay delivers.
            ctx.feature("order-rejected-no-quorum")
            return "rejected: no quorum"
        if not self._record_on_majority(
                ctx, "record_order", event_id(order_id),
                order_id, amount):
            ctx.feature("order-rejected-no-quorum")
            return "rejected: no quorum"
        if not self._record_on_majority(
                ctx, "commit_order", event_id(order_id),
                order_id, amount):
            # Pending on some replicas, committed on fewer than
            # a majority: the relay's commit check keeps it
            # undelivered until a retry commits it properly.
            ctx.feature("order-rejected-no-quorum")
            return "rejected: commit not on a majority"
        ctx.after(10, "relay_once")
        return "confirmed"

    def record_order(self, ctx, event, order_id, amount):
        if order_id in self.orders:
            return "duplicate"
        # The atomic step the buggy version lacks: order and
        # outbox event land in the same handler, so the disk
        # snapshot after this handler holds both or neither.
        self.orders[order_id] = amount
        self.outbox[event] = order_id
        return "recorded"

    def commit_order(self, ctx, event, order_id, amount):
        self.orders.setdefault(order_id, amount)
        self.outbox.setdefault(event, order_id)
        if event in self.committed:
            return "duplicate"
        self.committed.append(event)
        return "recorded"

    def commit_state(self, ctx, event):
        return event in self.committed

    # -- relay: at-least-once delivery until done on a majority --
    def relay_tick(self, ctx):
        ctx.after(RELAY_MS, "relay_tick")
        return self._relay(ctx)

    def relay_once(self, ctx):
        return self._relay(ctx)

    def _relay(self, ctx):
        peers = ctx.reachable_peers()
        if len(peers) < MAJORITY:
            return "no quorum"
        if all(event in self.done or event not in self.committed
               for event in self.outbox):
            return "idle"
        # Anti-entropy first: pull every reachable peer's state
        # so an event recorded on another majority is not missed
        # here, and done/charges/emails converge after a heal.
        for peer in peers:
            if peer == ctx.node_id:
                continue
            try:
                self._merge(ctx.query(peer, "state_summary"))
            except NodeUnavailable:
                continue
        delivered = 0
        for event, order_id in sorted(self.outbox.items()):
            if event in self.done or event not in self.committed:
                continue
            if not self._commit_on_majority(ctx, event):
                # Committed here but not on a majority (the
                # commit round was interrupted): never deliver
                # an order the client was not confirmed for.
                ctx.feature("relay-blocked-uncommitted")
                continue
            amount = self.orders[order_id]
            charged = self._record_on_majority(
                ctx, "record_charge", event, order_id, amount)
            emailed = self._record_on_majority(
                ctx, "record_email", event, order_id, amount)
            if charged and emailed:
                if self._record_on_majority(
                        ctx, "mark_done", event, order_id, amount):
                    delivered += 1
            else:
                # Not done: the event stays in the outbox and a
                # later relay scan retries it. At-least-once.
                ctx.feature("relay-retry-pending")
        return f"delivered {delivered}"

    def _commit_on_majority(self, ctx, event):
        committed_on = 0
        for peer in ctx.reachable_peers():
            try:
                if ctx.query(peer, "commit_state", event):
                    committed_on += 1
            except NodeUnavailable:
                continue
        return committed_on >= MAJORITY

    def _record_on_majority(self, ctx, method, event, order_id,
                            amount):
        recorded_on = []
        for peer in ctx.reachable_peers():
            try:
                answer = ctx.query(peer, method, event, order_id,
                                   amount)
            except NodeUnavailable:
                continue
            if answer in ("recorded", "duplicate"):
                recorded_on.append(peer)
        return len(recorded_on) >= MAJORITY

    def state_summary(self, ctx):
        return copy_state(self.__dict__)

    def _merge(self, other):
        for order_id, amount in other["orders"].items():
            self.orders.setdefault(order_id, amount)
            self.outbox.setdefault(event_id(order_id), order_id)
        # committed is deliberately NOT merged: spreading a
        # minority commit by anti-entropy would defeat the
        # relay's majority-commit check.
        for event in other["done"]:
            if event not in self.done:
                self.done.append(event)
        for event, record in other["charges"].items():
            self.charges.setdefault(event, record)
        for event, order_id in other["emails"].items():
            self.emails.setdefault(event, order_id)

    # -- consumers: dedup by event id, persisted ------------------
    def record_charge(self, ctx, event, order_id, amount):
        # Recording the effect also propagates order+outbox, so a
        # replica that missed the original majority still ends
        # up holding the whole saga state.
        self.orders.setdefault(order_id, amount)
        self.outbox.setdefault(event, order_id)
        if event in self.charges:
            ctx.feature("duplicate-charge-ignored")
            return "duplicate"
        self.charges[event] = (order_id, amount)
        return "recorded"

    def record_email(self, ctx, event, order_id, amount):
        self.orders.setdefault(order_id, amount)
        self.outbox.setdefault(event, order_id)
        if event in self.emails:
            ctx.feature("duplicate-email-ignored")
            return "duplicate"
        self.emails[event] = order_id
        return "recorded"

    def mark_done(self, ctx, event, order_id, amount):
        self.orders.setdefault(order_id, amount)
        self.outbox.setdefault(event, order_id)
        if event in self.done:
            return "duplicate"
        self.done.append(event)
        return "recorded"


def workload():
    ops = []
    for i in range(ORDERS):
        order_id = f"order-{i}"
        amount = 100 + i * 10
        ops.append(Op("place_order", args=(order_id, amount),
                      at_ms=i * 50, client=f"buyer-{i}"))
        # One client retry later, like a buyer whose confirmation
        # was lost: same order id, must not double-charge.
        ops.append(Op("place_order", args=(order_id, amount),
                      at_ms=900 + i * 50, client=f"buyer-{i}"))
    return ops


def _effects(replicas):
    """Distinct charges/emails per order across all replicas.

    A charge is identified by its charge id: buggy consumers mint
    a fresh id per delivery (so a duplicate delivery is a second
    charge), fixed consumers key the record by event id (so
    replicated copies and redeliveries are the same charge).
    """
    orders = {}
    charges = {}
    emails = {}
    for replica in replicas:
        orders.update(replica.orders)
        if isinstance(replica.charges, dict):
            for event, (order_id, _amount) in replica.charges.items():
                charges.setdefault(order_id, set()).add(event)
            for event, order_id in replica.emails.items():
                emails.setdefault(order_id, set()).add(event)
        else:
            for charge_id, order_id, _amount in replica.charges:
                charges.setdefault(order_id, set()).add(charge_id)
            for email_id, order_id in replica.emails:
                emails.setdefault(order_id, set()).add(email_id)
    return orders, charges, emails


def exactly_once_saga(replicas, history):
    orders, charges, emails = _effects(replicas)
    confirmed = {h["args"][0] for h in history
                 if h["method"] == "place_order"
                 and h["status"] == "ok"
                 and str(h["result"]).startswith("confirmed")}
    problems = []
    for order_id in sorted(confirmed):
        n_charges = len(charges.get(order_id, ()))
        n_emails = len(emails.get(order_id, ()))
        if n_charges == 0:
            problems.append(
                f"{order_id} confirmed but never charged "
                f"(lost payment event)")
        elif n_charges > 1:
            problems.append(
                f"{order_id} charged {n_charges} times "
                f"(double charge)")
        if n_emails == 0:
            problems.append(
                f"{order_id} confirmed but never emailed "
                f"(lost email event)")
        elif n_emails > 1:
            problems.append(
                f"{order_id} emailed {n_emails} times "
                f"(double email)")
    for order_id in sorted(set(charges) | set(emails)):
        if order_id not in orders:
            problems.append(
                f"charge/email exists for {order_id} but no "
                f"replica holds that order (phantom effect)")
        elif order_id not in confirmed:
            problems.append(
                f"{order_id} charged/emailed without ever being "
                f"confirmed (rejected order delivered)")
    return problems or None


def completed_orders(replicas, history):
    """Confirmed orders charged exactly once and emailed once."""
    _orders, charges, emails = _effects(replicas)
    confirmed = {h["args"][0] for h in history
                 if h["method"] == "place_order"
                 and h["status"] == "ok"
                 and str(h["result"]).startswith("confirmed")}
    done = sum(1 for order_id in confirmed
               if len(charges.get(order_id, ())) == 1
               and len(emails.get(order_id, ())) == 1)
    return done, len(confirmed)


def measure(factory, seeds=200):
    failures = lost_seeds = double_seeds = phantom_seeds = 0
    completed_total = confirmed_total = 0
    first = None
    for seed in range(seeds):
        result = Machine(factory, nodes=NODES, seed=seed).run(
            workload(), [exactly_once_saga], settle_ms=SETTLE_MS)
        done, confirmed = completed_orders(result.replicas,
                                           result.history)
        completed_total += done
        confirmed_total += confirmed
        if not result.ok:
            failures += 1
            if any("never" in p for p in result.problems):
                lost_seeds += 1
            if any("times" in p for p in result.problems):
                double_seeds += 1
            if any("phantom" in p for p in result.problems):
                phantom_seeds += 1
            if first is None:
                first = (seed, result.problems[0])
    return (failures, lost_seeds, double_seeds, phantom_seeds,
            completed_total / seeds, confirmed_total / seeds, first)


def main():
    print("=== Transactional outbox inside the time machine ===")
    print(f"{ORDERS} orders (+1 retry each), order -> charge + "
          f"email saga, 3 nodes, delay/drop/duplicate/partition/"
          f"pause/crash faults, 200 seeds each\n")
    for name, factory in [("buggy", BuggyOutbox),
                          ("fixed", FixedOutbox)]:
        (failures, lost, double, phantom, avg_done,
         avg_confirmed, first) = measure(factory)
        print(f"{name:>5}: {failures}/200 seeds broke exactly-once "
              f"(lost event in {lost} seeds, double charge/email "
              f"in {double}, phantom in {phantom}; avg "
              f"{avg_done:.1f}/{avg_confirmed:.1f} confirmed "
              f"orders completed exactly once)"
              + (f"\n       first: seed {first[0]}: {first[1]}"
                 if first else ""))
    found = search(BuggyOutbox, workload(), [exactly_once_saga],
                   seeds=200, settle_ms=SETTLE_MS)
    if found.seed is not None:
        replay = found.replay()
        print(f"\nsearch found failing seed {found.seed}; replay hash "
              f"{found.result.trace_hash} == {replay.trace_hash} -> "
              f"{found.result.trace_hash == replay.trace_hash}")


if __name__ == "__main__":
    main()

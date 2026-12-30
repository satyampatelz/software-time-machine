"""Example: two-phase commit across shards, buggy vs fixed.

Run:  python3 example_twopc.py

16 transfers (+1 retry each, same transaction id) moving money
from shard A to shard B. Each of the 3 nodes is a coordinator
replica and also holds a replica of both shards, so a transfer
must debit A and credit B atomically even though the coordinator
can crash, be paused, or be partitioned away mid-commit, and
prepare/commit messages can be delayed, dropped, or duplicated.
This is the classic atomic-commit problem: "debit, then tell the
other shard" is two writes pretending to be one.

Buggy transfer: debit shard A locally, broadcast the debit, then
credit shard B from a memory-only timer and broadcast the credit.

- crash or pause between the debit and the credit timer and the
  credit is simply gone: money vanished, yet the client was
  already told "committed";
- a partition or a dropped broadcast leaves some replicas
  debited and never credited (or the reverse);
- there is no transaction-id dedup, so the client retry debits
  (and credits) a second time, and a duplicated broadcast
  applies the same side twice;
- the applied-transaction log is memory only, so after a crash
  the node cannot even tell which side it already applied.

Fixed transfer: two-phase commit with a majority-logged decision.

- phase 1 (prepare): each participant records a persisted
  prepare vote for the transaction id, holding the debit amount
  against shard A's available balance. No balance moves yet;
- phase 2 (decision): only after a majority of prepare votes
  does the coordinator record the commit decision on a majority
  (persisted, first decision wins per replica -- majorities
  intersect, so commit and abort can never both reach a
  majority). If prepare cannot reach a majority, it records an
  abort decision the same way, or answers "rejected: no quorum"
  having recorded nothing that can move money;
- only a majority-logged decision is ever applied: applying
  debits A and credits B in one handler, deduped by transaction
  id, so a duplicated commit message applies exactly once;
- recovery: a periodic tick re-drives every locally known
  decision -- it first re-records that decision on a majority
  (adopting it; if the opposite decision already won a majority,
  the adoption fails and the winner is driven instead), then
  applies it to reachable replicas. A coordinator that crashed
  after logging commit but before applying is therefore finished
  by whoever notices, and a client retry resolves an in-doubt
  transaction to the same decision instead of re-running it;
- a minority partition moves no money: it cannot prepare, log a
  decision, or apply on a majority, so it rejects.

Invariant: on every replica, each transaction's debit count
equals its credit count and is at most 1 (both sides exactly
once, or neither -- never partial, never doubled); every
replica's total money (A + B) equals the initial total; a
transaction the client was told "committed" is applied on a
majority of replicas; one told "aborted" is applied nowhere. A
transaction whose answer was lost is in-doubt -- either outcome
is legal, but it must still be atomic. The price, stated: 2PC
blocks when no majority is reachable, and prepared holds tie up
shard A's available balance until the decision lands.
"""

from sdk import Machine, NodeUnavailable, Op, copy_state, search

NODES = 3
MAJORITY = NODES // 2 + 1
TRANSFERS = 16
INITIAL_A = 5000
INITIAL_B = 1000
TOTAL = INITIAL_A + INITIAL_B
CREDIT_DELAY_MS = 40     # buggy: debit now, credit "soon"
RECOVERY_MS = 200        # fixed: decision re-drive period
SETTLE_MS = 2000


def amount_of(i):
    return 50 + i * 10


class BuggyTwoPhaseCommit:
    def __init__(self):
        self.balance_a = INITIAL_A
        self.balance_b = INITIAL_B
        # Memory only: snapshot keeps balances, forgets which
        # transactions were applied on which side.
        self.debits = []    # txn ids debited on this replica
        self.credits = []   # txn ids credited on this replica

    def snapshot(self):
        return {"balance_a": self.balance_a,
                "balance_b": self.balance_b}

    def restore(self, state):
        self.balance_a = state["balance_a"]
        self.balance_b = state["balance_b"]
        self.debits = []
        self.credits = []

    def transfer(self, ctx, txn_id, amount):
        # Debit first, answer "committed", credit later from a
        # timer that exists only in this process's memory.
        self._debit(txn_id, amount)
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "debit_shard", txn_id, amount)
        ctx.after(CREDIT_DELAY_MS, "credit_step", txn_id, amount)
        return "committed"

    def _debit(self, txn_id, amount):
        self.balance_a -= amount
        self.debits.append(txn_id)

    def debit_shard(self, ctx, txn_id, amount):
        # Unconditional: a duplicated delivery debits again.
        self._debit(txn_id, amount)
        return "ok"

    def credit_step(self, ctx, txn_id, amount):
        self._credit(txn_id, amount)
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "credit_shard", txn_id, amount)
        return "credited"

    def _credit(self, txn_id, amount):
        self.balance_b += amount
        self.credits.append(txn_id)

    def credit_shard(self, ctx, txn_id, amount):
        self._credit(txn_id, amount)
        return "ok"


class FixedTwoPhaseCommit:
    def __init__(self):
        self.balance_a = INITIAL_A
        self.balance_b = INITIAL_B
        self.prepared = {}    # txn_id -> amount (persisted vote)
        self.decisions = {}   # txn_id -> (decision, amount)
        self.applied = []     # txn ids applied on this replica

    def snapshot(self):
        return copy_state(self.__dict__)

    def restore(self, state):
        self.__dict__ = copy_state(state)

    def on_start(self, ctx):
        ctx.after(RECOVERY_MS, "recovery_tick")

    # -- coordinator side -------------------------------------

    def transfer(self, ctx, txn_id, amount):
        peers = ctx.reachable_peers()
        if len(peers) < MAJORITY:
            ctx.feature("transfer-rejected-no-quorum")
            return "rejected: no quorum"
        state = self._gather(ctx, peers, txn_id)
        if state is None:
            ctx.feature("transfer-rejected-no-quorum")
            return "rejected: no quorum"
        decision = self._majority_decision(state)
        if decision is None and state["decisions"]:
            # A decision exists but only on a minority (its
            # coordinator crashed mid-logging): adopt it onto a
            # majority, or discover the opposite decision won.
            decision = self._adopt(ctx, peers, txn_id, amount,
                                   state["decisions"][0])
        if decision is not None:
            return self._drive(ctx, peers, txn_id, amount, decision)
        # Phase 1: prepare votes on a majority.
        votes = 0
        for peer in peers:
            try:
                if ctx.query(peer, "prepare", txn_id,
                             amount) == "yes":
                    votes += 1
            except NodeUnavailable:
                continue
        if votes < MAJORITY:
            # Cannot commit: log abort on a majority if possible
            # so prepared holds are released consistently.
            if self._record_decision(ctx, peers, txn_id, amount,
                                     "abort") >= MAJORITY:
                return self._drive(ctx, peers, txn_id, amount,
                                   "abort")
            ctx.feature("transfer-rejected-no-quorum")
            return "rejected: no quorum"
        # Phase 2: the decision is majority-logged before any
        # participant applies anything.
        if self._record_decision(ctx, peers, txn_id, amount,
                                 "commit") >= MAJORITY:
            return self._drive(ctx, peers, txn_id, amount,
                               "commit")
        # Someone else's abort may have won the race; resolve to
        # whatever decision a majority holds, never guess.
        state = self._gather(ctx, peers, txn_id)
        if state is not None:
            decision = self._majority_decision(state)
            if decision is None and state["decisions"]:
                decision = self._adopt(ctx, peers, txn_id, amount,
                                       state["decisions"][0])
            if decision is not None:
                return self._drive(ctx, peers, txn_id, amount,
                                   decision)
        ctx.feature("transfer-in-doubt")
        return "rejected: in-doubt"

    def _gather(self, ctx, peers, txn_id):
        decisions = []
        answers = 0
        for peer in peers:
            try:
                found = ctx.query(peer, "txn_state", txn_id)
                answers += 1
                if found is not None:
                    decisions.append(found)
            except NodeUnavailable:
                continue
        if answers < MAJORITY:
            return None
        return {"decisions": decisions}

    @staticmethod
    def _majority_decision(state):
        for decision in ("commit", "abort"):
            if state["decisions"].count(decision) >= MAJORITY:
                return decision
        return None

    def _adopt(self, ctx, peers, txn_id, amount, decision):
        """Re-record an existing decision onto a majority.

        Safe against the opposite decision having won: majorities
        intersect and each replica keeps its first decision, so
        adoption can only reach a majority if no opposite
        majority exists.
        """
        if self._record_decision(ctx, peers, txn_id, amount,
                                 decision) >= MAJORITY:
            return decision
        state = self._gather(ctx, peers, txn_id)
        if state is not None:
            winner = self._majority_decision(state)
            if winner is not None:
                return winner
        return None

    def _record_decision(self, ctx, peers, txn_id, amount, decision):
        acks = 0
        for peer in peers:
            try:
                if ctx.query(peer, "record_decision", txn_id,
                             amount, decision) == decision:
                    acks += 1
            except NodeUnavailable:
                continue
        return acks

    def _drive(self, ctx, peers, txn_id, amount, decision):
        """Apply a majority-logged decision to reachable replicas."""
        method = "apply_commit" if decision == "commit" \
            else "apply_abort"
        for peer in peers:
            try:
                ctx.query(peer, method, txn_id, amount)
            except NodeUnavailable:
                continue
        # The decision is durable on a majority; recovery finishes
        # applying it to replicas that are currently unreachable.
        return "committed" if decision == "commit" else "aborted"

    def recovery_tick(self, ctx):
        ctx.after(RECOVERY_MS, "recovery_tick")
        peers = ctx.reachable_peers()
        if len(peers) < MAJORITY:
            return "no quorum"
        for txn_id, (decision, amount) in sorted(
                self.decisions.items()):
            if decision == "commit" and txn_id in self.applied:
                continue
            adopted = self._adopt(ctx, peers, txn_id, amount,
                                  decision)
            if adopted is not None:
                if adopted != decision:
                    ctx.feature("recovery-found-opposite-decision")
                self._drive(ctx, peers, txn_id, amount, adopted)
                ctx.feature("recovery-drove-decision")
        return "recovered"

    # -- participant side -------------------------------------

    def prepare(self, ctx, txn_id, amount):
        if txn_id in self.decisions:
            return "yes" if self.decisions[txn_id][0] == "commit" \
                else "no"
        if txn_id in self.applied or txn_id in self.prepared:
            return "yes"  # duplicate prepare: same vote
        held = sum(self.prepared.values())
        if self.balance_a - held < amount:
            ctx.feature("prepare-vote-no")
            return "no"
        self.prepared[txn_id] = amount
        return "yes"

    def record_decision(self, ctx, txn_id, amount, decision):
        existing = self.decisions.get(txn_id)
        if existing is not None:
            return existing[0]  # first decision wins, persisted
        self.decisions[txn_id] = (decision, amount)
        return decision

    def txn_state(self, ctx, txn_id):
        found = self.decisions.get(txn_id)
        return found[0] if found else None

    def apply_commit(self, ctx, txn_id, amount):
        if txn_id in self.applied:
            ctx.feature("duplicate-commit-ignored")
            return "duplicate"
        existing = self.decisions.get(txn_id)
        if existing is not None and existing[0] == "abort":
            return "conflict"
        # Both shards move in one handler, deduped by txn id:
        # this replica can never show a partial transfer.
        self.balance_a -= amount
        self.balance_b += amount
        self.applied.append(txn_id)
        self.prepared.pop(txn_id, None)
        return "applied"

    def apply_abort(self, ctx, txn_id, amount):
        if txn_id in self.applied:
            return "conflict"
        self.prepared.pop(txn_id, None)  # release the hold
        return "aborted"


def workload():
    ops = []
    for i in range(TRANSFERS):
        txn_id = f"txn-{i}"
        ops.append(Op("transfer", args=(txn_id, amount_of(i)),
                      at_ms=i * 70, client=f"client-{i % 4}"))
        # One retry with the same transaction id, like a caller
        # whose answer was lost mid-commit.
        ops.append(Op("transfer", args=(txn_id, amount_of(i)),
                      at_ms=1400 + i * 70, client=f"client-{i % 4}"))
    return ops


def _counts(replica):
    """(debit counts, credit counts) per txn on one replica."""
    if hasattr(replica, "applied"):  # fixed: atomic apply
        counts = {}
        for txn_id in replica.applied:
            counts[txn_id] = counts.get(txn_id, 0) + 1
        return counts, dict(counts)
    debits, credits = {}, {}
    for txn_id in replica.debits:
        debits[txn_id] = debits.get(txn_id, 0) + 1
    for txn_id in replica.credits:
        credits[txn_id] = credits.get(txn_id, 0) + 1
    return debits, credits


def atomic_transfer(replicas, history):
    problems = []
    applied_on = {}
    for index, replica in enumerate(replicas):
        if replica.balance_a + replica.balance_b != TOTAL:
            problems.append(
                f"replica {index} total "
                f"{replica.balance_a + replica.balance_b} != {TOTAL} "
                f"(money vanished or was created)")
        debits, credits = _counts(replica)
        for txn_id in sorted(set(debits) | set(credits)):
            d, c = debits.get(txn_id, 0), credits.get(txn_id, 0)
            if d != c:
                problems.append(
                    f"{txn_id} partial on replica {index}: "
                    f"debited {d}x, credited {c}x")
            elif d > 1:
                problems.append(
                    f"{txn_id} applied {d} times on replica "
                    f"{index} (no transaction-id dedup)")
            if d:
                applied_on[txn_id] = applied_on.get(txn_id, 0) + 1
    for h in history:
        if h["method"] != "transfer" or h["status"] != "ok":
            continue
        txn_id = h["args"][0]
        if h["result"] == "committed" and \
                applied_on.get(txn_id, 0) < MAJORITY:
            problems.append(
                f"{txn_id} told committed but applied on only "
                f"{applied_on.get(txn_id, 0)} replicas")
        if h["result"] == "aborted" and applied_on.get(txn_id, 0):
            problems.append(
                f"{txn_id} told aborted but applied on "
                f"{applied_on[txn_id]} replicas")
    return problems or None


def measure(factory, seeds=200):
    failures = partial_seeds = double_seeds = total_seeds = 0
    committed_total = 0
    first = None
    for seed in range(seeds):
        result = Machine(factory, nodes=NODES, seed=seed).run(
            workload(), [atomic_transfer], settle_ms=SETTLE_MS)
        committed = {h["args"][0] for h in result.history
                     if h["method"] == "transfer"
                     and h["status"] == "ok"
                     and h["result"] == "committed"}
        committed_total += len(committed)
        if not result.ok:
            failures += 1
            if any("partial" in p for p in result.problems):
                partial_seeds += 1
            if any("applied " in p and "times" in p
                   for p in result.problems):
                double_seeds += 1
            if any("total" in p for p in result.problems):
                total_seeds += 1
            if first is None:
                first = (seed, result.problems[0])
    return (failures, partial_seeds, double_seeds, total_seeds,
            committed_total / seeds, first)


def main():
    print("=== Two-phase commit inside the time machine ===")
    print(f"{TRANSFERS} transfers (+1 retry each) shard A -> shard B, "
          f"3 nodes, delay/drop/duplicate/partition/pause/crash "
          f"faults, 200 seeds each\n")
    for name, factory in [("buggy", BuggyTwoPhaseCommit),
                          ("fixed", FixedTwoPhaseCommit)]:
        failures, partial, double, total, avg_committed, first = \
            measure(factory)
        print(f"{name:>5}: {failures}/200 seeds broke atomicity "
              f"(partial transfer in {partial} seeds, applied twice "
              f"in {double}, money total wrong in {total}; avg "
              f"{avg_committed:.1f}/{TRANSFERS} transfers committed)"
              + (f"\n       first: seed {first[0]}: {first[1]}"
                 if first else ""))
    found = search(BuggyTwoPhaseCommit, workload(),
                   [atomic_transfer], seeds=200,
                   settle_ms=SETTLE_MS)
    if found.seed is not None:
        replay = found.replay()
        print(f"\nsearch found failing seed {found.seed}; replay hash "
              f"{found.result.trace_hash} == {replay.trace_hash} -> "
              f"{found.result.trace_hash == replay.trace_hash}")


if __name__ == "__main__":
    main()

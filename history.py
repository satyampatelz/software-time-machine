"""Client-visible history recording and checking.

The invariant checker in cluster.py judges the *servers*: balances,
convergence, checksums. This module judges what the *customer saw*.
Every payment request and balance read is recorded with its invoke
time, response, and response time -- the history -- and then checked
against properties a customer is entitled to expect:

1. **Read-your-writes**: after a client's payment is acknowledged
   committed, that client's later balance read (invoked after the
   acknowledgement) must reflect the payment.
2. **Monotonic reads**: a client's successive successful reads never
   go back in time -- the committed-seq watermark never decreases and
   a payment visible in one read never disappears from the next.
3. **No phantom commit**: a payment acknowledged committed is in the
   final committed set exactly once; a payment acknowledged rejected
   or lost never appears there.
4. **Ack honesty**: a committed acknowledgement carries the commit
   sequence number assigned before the ack was sent (in fixed mode
   that means a quorum committed it first); rejected/lost acks carry
   no sequence number; a duplicate-ignored ack refers to a payment
   that really did commit.
5. **Read consistency**: an observed balance equals the starting
   balance plus the effects of exactly the payments the serving node
   had applied for that account (the read's seen set). A balance that
   matches no such state -- double-applied, corrupted, half-applied --
   is a lie the customer was told.
6. **Serializability (total order)**: there is a single total order
   of the acknowledged-committed payments and the successful reads
   that (a) extends real-time order (an operation that responded
   before another was invoked comes first), (b) makes every read's
   balance equal the balance from applying exactly the payments
   before it in that order (the prefix property), and (c) agrees
   with the commit sequence numbers carried by the acks -- the seq
   is the system's own claim of a total order, so the seq order
   itself must be a valid serialization, not just some order.

Properties 1-5 are linearizability-*style* checks. Property 6 goes
further: the seq order is checked directly as a candidate
serialization (polynomial), and if it fails, a bounded backtracking
search (Wing-Gong style, with a step cap) decides whether *any*
total order explains the history, so the report can distinguish
"the seq numbering lied but the history is explainable" from "no
order explains what the customer saw". If the search hits its cap
it says so ("inconclusive") instead of guessing; the seq-order
violation itself is already proven at that point, so the verdict
never depends on the search finishing. This is still not a general
linearizability checker for arbitrary operations: the operation set
is this ledger's payments and balance reads, and rejected/lost
payments are judged by properties 3-4, not placed in the order.
The definitions are deliberately precise so a violation always
names the exact history entries involved.
"""

from __future__ import annotations

import math
import sys
from dataclasses import dataclass, field

# Step cap for the serializability search (one step = one search
# node). Histories here are ~40 payments + ~4 reads; measured on
# buggy seeds the search usually finishes in tens of steps, and the
# cap bounds the pathological tail to a few milliseconds per run.
DEFAULT_SEARCH_BUDGET = 5000


@dataclass
class PaymentHistory:
    """One client payment request and what the client was told."""

    client: str
    payment_id: str
    sender: str
    receiver: str
    amount: int
    node_id: int
    invoke_ms: int
    # pending -> committed | rejected | lost | duplicate-ignored
    status: str = "pending"
    response_ms: int | None = None
    seq: int | None = None  # commit sequence carried by the ack
    detail: str = ""
    kind: str = field(default="payment", init=False)

    def summary(self) -> str:
        return (f"payment {self.payment_id} client={self.client} "
                f"{self.sender}->{self.receiver} {self.amount} "
                f"via node {self.node_id} invoke={self.invoke_ms}ms "
                f"response={self.status}@{self.response_ms}ms "
                f"seq={self.seq}")


@dataclass
class ReadHistory:
    """One client balance read and the balance the client was shown."""

    client: str
    account: str
    node_id: int
    invoke_ms: int
    # pending -> ok | rejected | lost
    status: str = "pending"
    response_ms: int | None = None
    balance: int | None = None
    # Highest commit seq the serving node(s) had applied at read time.
    watermark: int | None = None
    # Payments affecting this account that the serving node(s) had
    # applied -- the state the observed balance claims to reflect.
    seen_payment_ids: tuple[str, ...] = ()
    detail: str = ""
    kind: str = field(default="read", init=False)

    def summary(self) -> str:
        return (f"read client={self.client} account={self.account} "
                f"via node {self.node_id} invoke={self.invoke_ms}ms "
                f"response={self.status}@{self.response_ms}ms "
                f"balance={self.balance} watermark={self.watermark} "
                f"seen={list(self.seen_payment_ids)}")


HistoryEntry = PaymentHistory | ReadHistory


def format_history(history: list[HistoryEntry]) -> str:
    lines = []
    for entry in sorted(history,
                        key=lambda e: (e.invoke_ms, e.kind,
                                       getattr(e, "payment_id", ""))):
        lines.append(f"  {entry.summary()}"
                     + (f"  ({entry.detail})" if entry.detail else ""))
    return "\n".join(lines)


def check_history(history: list[HistoryEntry],
                  final_committed: dict[str, int],
                  max_apply_count: dict[str, int],
                  start_balance: int,
                  search_budget: int = DEFAULT_SEARCH_BUDGET,
                  ) -> list[str]:
    """Check the six properties; return one string per violation,
    each naming the exact history entries involved.

    ``final_committed`` maps payment_id -> commit seq at end of run.
    ``max_apply_count`` maps payment_id -> the most times any single
    replica applied it (exactly-once means this is at most 1).
    ``search_budget`` caps the serializability search (property 6);
    see ``check_serializability``.
    """
    problems: list[str] = []
    payments = [e for e in history if isinstance(e, PaymentHistory)]
    reads = [e for e in history if isinstance(e, ReadHistory)]
    ok_reads = [r for r in reads if r.status == "ok"]
    # Payment effects by id (duplicate requests share one effect).
    effects: dict[str, PaymentHistory] = {}
    for p in payments:
        effects.setdefault(p.payment_id, p)

    # -- 3 + 4: phantom commits and ack honesty -----------------------
    committed_acks: dict[str, list[PaymentHistory]] = {}
    for p in payments:
        if p.status == "committed":
            committed_acks.setdefault(p.payment_id, []).append(p)
    for p in payments:
        if p.status == "committed":
            if p.seq is None:
                problems.append(
                    f"ack-honesty: committed ack carried no commit seq "
                    f"(acknowledged before commit): [{p.summary()}]")
            elif final_committed.get(p.payment_id) != p.seq:
                problems.append(
                    f"phantom-commit: ack seq {p.seq} but final "
                    f"committed seq is "
                    f"{final_committed.get(p.payment_id)}: "
                    f"[{p.summary()}]")
            if p.payment_id not in final_committed:
                problems.append(
                    f"phantom-commit: acknowledged committed but absent "
                    f"from final committed set: [{p.summary()}]")
            if p.response_ms is not None and p.response_ms < p.invoke_ms:
                problems.append(
                    f"ack-honesty: response before invoke: "
                    f"[{p.summary()}]")
        elif p.status in ("rejected", "lost"):
            if p.seq is not None:
                problems.append(
                    f"ack-honesty: {p.status} ack carried seq {p.seq}: "
                    f"[{p.summary()}]")
            # A rejected/lost *retry* of a payment that committed via
            # another request is fine; only flag when no request for
            # this payment was ever acknowledged committed.
            if p.payment_id in final_committed and \
                    p.payment_id not in committed_acks:
                problems.append(
                    f"phantom-commit: acknowledged {p.status} but the "
                    f"payment is in the final committed set "
                    f"(seq {final_committed[p.payment_id]}): "
                    f"[{p.summary()}]")
        elif p.status == "duplicate-ignored":
            if p.payment_id not in final_committed:
                problems.append(
                    f"ack-honesty: duplicate-ignored ack for a payment "
                    f"that never committed: [{p.summary()}]")
        elif p.status == "pending":
            problems.append(
                f"ack-honesty: request never answered: [{p.summary()}]")
    for pid, acks in committed_acks.items():
        if len(acks) > 1:
            problems.append(
                f"phantom-commit: {pid} acknowledged committed "
                f"{len(acks)} times: "
                + "; ".join(f"[{a.summary()}]" for a in acks))
        if max_apply_count.get(pid, 0) > 1:
            problems.append(
                f"phantom-commit: {pid} acknowledged committed once "
                f"but a replica applied it "
                f"{max_apply_count[pid]} times: "
                + "; ".join(f"[{a.summary()}]" for a in acks))

    # -- 1: read-your-writes ------------------------------------------
    for p in payments:
        if p.status != "committed" or p.response_ms is None:
            continue
        # Report the first violating read per payment: one broken
        # promise, one report, however many later reads repeat it.
        violating = [r for r in ok_reads
                     if r.client == p.client and r.account == p.sender
                     and r.invoke_ms > p.response_ms
                     and p.payment_id not in r.seen_payment_ids]
        if violating:
            r = min(violating, key=lambda r: r.invoke_ms)
            problems.append(
                f"read-your-writes: client {p.client} was told "
                f"{p.payment_id} committed, then read a balance "
                f"that does not reflect it: "
                f"[{p.summary()}] then [{r.summary()}]")

    # -- 2: monotonic reads -------------------------------------------
    by_client: dict[str, list[ReadHistory]] = {}
    for r in ok_reads:
        by_client.setdefault(r.client, []).append(r)
    for client, client_reads in by_client.items():
        # Only non-overlapping reads have a real-time order: a read is
        # judged against the freshest read that completed strictly
        # before it was invoked.
        ordered = sorted(client_reads,
                         key=lambda r: (r.invoke_ms, r.response_ms or 0))
        for later in ordered:
            completed = [r for r in ordered
                         if r.account == later.account
                         and (r.response_ms or 0) < later.invoke_ms]
            if not completed:
                continue
            earlier = max(completed, key=lambda r: r.watermark or 0)
            lost = set(earlier.seen_payment_ids) - \
                set(later.seen_payment_ids)
            if (later.watermark or 0) < (earlier.watermark or 0) or lost:
                problems.append(
                    f"monotonic-reads: client {client} read went back "
                    f"in time (watermark {earlier.watermark} -> "
                    f"{later.watermark}"
                    + (f", lost {sorted(lost)}" if lost else "")
                    + f"): [{earlier.summary()}] then "
                    f"[{later.summary()}]")

    # -- 5: read consistency ------------------------------------------
    for r in ok_reads:
        expected = start_balance
        for pid in r.seen_payment_ids:
            p = effects.get(pid)
            if p is None:
                problems.append(
                    f"read-consistency: read reflects unknown payment "
                    f"{pid}: [{r.summary()}]")
                continue
            if p.sender == r.account:
                expected -= p.amount
            if p.receiver == r.account:
                expected += p.amount
        if r.balance != expected:
            problems.append(
                f"read-consistency: client {r.client} was shown "
                f"balance {r.balance} for {r.account} but the state "
                f"the node claimed to reflect gives {expected}: "
                f"[{r.summary()}]")
        seen_seqs = [final_committed[pid] for pid in r.seen_payment_ids
                     if pid in final_committed]
        if seen_seqs and (r.watermark or 0) < max(seen_seqs):
            problems.append(
                f"read-consistency: watermark {r.watermark} below "
                f"seen commit seq {max(seen_seqs)}: [{r.summary()}]")

    # -- 6: serializability (total order) -----------------------------
    problems.extend(check_serializability(
        history, start_balance, search_budget=search_budget))

    return problems


# -- 6: serializability -----------------------------------------------
#
# The operations placed in the total order are the payments the
# customer was told committed (one per payment_id; duplicate acks
# are property 3's problem) and the successful balance reads.
# Rejected/lost payments never committed as far as the customer
# knows, so they have no place in the order.

def _committed_ops(history: list[HistoryEntry],
                   ) -> tuple[list[PaymentHistory], list[ReadHistory]]:
    by_id: dict[str, PaymentHistory] = {}
    for e in history:
        if isinstance(e, PaymentHistory) and e.status == "committed":
            current = by_id.get(e.payment_id)
            if current is None or (e.response_ms or 0) < \
                    (current.response_ms or 0):
                by_id[e.payment_id] = e
    reads = [e for e in history
             if isinstance(e, ReadHistory) and e.status == "ok"
             and e.balance is not None]
    return list(by_id.values()), reads


def _seq_order_problem(payments: list[PaymentHistory],
                       reads: list[ReadHistory],
                       start_balance: int) -> str | None:
    """Is the ack seq order itself a valid serialization?

    Returns None if yes, else a description of the first violation
    found. Polynomial: payments are ordered by seq, each read must
    be placeable at a prefix position of that order consistent with
    real-time order (payments acked before the read was invoked are
    before it; payments invoked after the read responded are after
    it) where the prefix balance equals the observed balance, and
    read positions must respect real-time order between reads.
    """
    for p in payments:
        if p.seq is None:
            return (f"{p.payment_id} was acknowledged committed "
                    f"without a seq, so the ack seqs do not define "
                    f"a total order: [{p.summary()}]")
    by_seq: dict[int, PaymentHistory] = {}
    for p in payments:
        other = by_seq.get(p.seq)  # type: ignore[arg-type]
        if other is not None:
            return (f"seq {p.seq} was assigned to two payments, so "
                    f"the ack seqs do not define a total order: "
                    f"[{other.summary()}] and [{p.summary()}]")
        by_seq[p.seq] = p  # type: ignore[index]
    order = sorted(payments, key=lambda p: p.seq)  # type: ignore[arg-type]
    rank = {p.payment_id: i for i, p in enumerate(order)}

    # Real-time order between payments vs seq order, by sweep line:
    # for each payment b, every a with a.response < b.invoke must
    # have rank(a) < rank(b).
    by_response = sorted(
        (p for p in payments if p.response_ms is not None),
        key=lambda p: p.response_ms)  # type: ignore[arg-type]
    worst: PaymentHistory | None = None
    i = 0
    for b in sorted(payments, key=lambda p: p.invoke_ms):
        while i < len(by_response) and \
                (by_response[i].response_ms or 0) < b.invoke_ms:
            a = by_response[i]
            if worst is None or rank[a.payment_id] > \
                    rank[worst.payment_id]:
                worst = a
            i += 1
        if worst is not None and rank[worst.payment_id] > \
                rank[b.payment_id]:
            return (f"{worst.payment_id} was acknowledged at "
                    f"{worst.response_ms}ms before {b.payment_id} "
                    f"was invoked at {b.invoke_ms}ms, but its seq "
                    f"{worst.seq} is after {b.payment_id}'s seq "
                    f"{b.seq}: [{worst.summary()}] then "
                    f"[{b.summary()}]")

    # Prefix balances per read account: prefix[a][k] is a's balance
    # after applying the first k payments in seq order.
    accounts = {r.account for r in reads}
    prefix: dict[str, list[int]] = {
        a: [start_balance] for a in accounts}
    for p in order:
        for a in accounts:
            balance = prefix[a][-1]
            if p.sender == a:
                balance -= p.amount
            if p.receiver == a:
                balance += p.amount
            prefix[a].append(balance)

    # Allowed prefix positions per read.
    allowed: list[list[int]] = []
    bounds: list[tuple[int, int]] = []
    for r in reads:
        lo, hi = 0, len(order)
        for p in payments:
            if p.response_ms is not None and \
                    p.response_ms < r.invoke_ms:
                lo = max(lo, rank[p.payment_id] + 1)
            if r.response_ms is not None and \
                    r.response_ms < p.invoke_ms:
                hi = min(hi, rank[p.payment_id])
        bounds.append((lo, hi))
        allowed.append([k for k in range(lo, hi + 1)
                        if prefix[r.account][k] == r.balance])

    # Place reads greedily in invoke order (a real-time predecessor
    # read was necessarily invoked earlier), each at its smallest
    # allowed position not before its predecessors' positions.
    # Smallest-first is optimal here: positions only constrain
    # successors from below, so no feasible placement is lost.
    chosen: dict[int, int] = {}
    for idx in sorted(range(len(reads)),
                      key=lambda j: (reads[j].invoke_ms,
                                     reads[j].response_ms or 0)):
        r = reads[idx]
        floor = 0
        floor_read: ReadHistory | None = None
        for j, pos in chosen.items():
            if reads[j].response_ms is not None and \
                    reads[j].response_ms < r.invoke_ms and \
                    pos > floor:
                floor, floor_read = pos, reads[j]
        candidates = [k for k in allowed[idx] if k >= floor]
        if candidates:
            chosen[idx] = candidates[0]
            continue
        lo, hi = bounds[idx]
        if not allowed[idx]:
            return (f"read of {r.account} showed balance "
                    f"{r.balance}, which matches no prefix of the "
                    f"seq order it could be placed at (positions "
                    f"{lo}..{hi} of {len(order)} payments): "
                    f"[{r.summary()}]")
        return (f"reads cannot both be placed in the seq order "
                f"respecting real-time order: [{floor_read.summary()}] "  # type: ignore[union-attr]
                f"then [{r.summary()}]")
    return None


def _search_total_order(payments: list[PaymentHistory],
                        reads: list[ReadHistory],
                        start_balance: int,
                        budget: int) -> tuple[bool | None, str]:
    """Bounded search for ANY valid total order (seq ignored).

    Returns (True, "") if an order exists, (False, "") if the
    search exhausted the space proving none does, and (None, note)
    if it gave up: step budget hit, or history too large for the
    bounded search. Wing-Gong style backtracking over operation
    placement with real-time precedence, dead-state memoization on
    the placed set, and forward checking on read balances.

    Reductions that keep the search exact: payments affecting no
    read account are dropped (they can always be re-inserted
    respecting real-time order without changing any read balance);
    payments forced after every read are dropped (placed last);
    payments forced before every read are applied up front.
    """
    if budget <= 0:
        return None, f"search budget {budget} steps"
    if len(payments) * max(1, len(reads)) > 20_000:
        return None, (f"history too large for bounded search "
                      f"({len(payments)} payments, {len(reads)} reads)")
    ops: list[HistoryEntry] = [*payments, *reads]
    # Real-time precedence cycle check. An edge b -> a means
    # b.response < a.invoke; when every response is at or after its
    # own invoke, invoke times strictly increase along every edge,
    # so the graph is acyclic and the O(n^2) check is skipped. Only
    # an anomalous history (some response precedes its invoke) can
    # contain a cycle, and only then is the graph built.
    if any(op.response_ms is not None and op.response_ms < op.invoke_ms
           for op in ops):
        pred_all = [0] * len(ops)
        for i, a in enumerate(ops):
            for j, b in enumerate(ops):
                if i != j and b.response_ms is not None and \
                        b.response_ms < a.invoke_ms:
                    pred_all[i] |= 1 << j
        remaining = set(range(len(ops)))
        placed_mask = 0
        while remaining:
            ready = [i for i in remaining
                     if not (pred_all[i] & ~placed_mask)]
            if not ready:
                return False, ""
            for i in ready:
                placed_mask |= 1 << i
                remaining.discard(i)
    if not reads:
        return True, ""

    # Accounts are indexed once and balances kept in a list: the
    # search below runs per buggy seed, and dict lookups by account
    # name in its inner loops were a measurable share of it. The
    # traversal order, step counting, and results are unchanged.
    account_index: dict[str, int] = {}
    for r in reads:
        if r.account not in account_index:
            account_index[r.account] = len(account_index)
    accounts = set(account_index)
    first_invoke = min(r.invoke_ms for r in reads)
    relevant: list[PaymentHistory] = []
    balances = [start_balance] * len(account_index)
    for p in payments:
        if p.sender not in accounts and p.receiver not in accounts:
            continue
        if all(r.response_ms is not None and
               r.response_ms < p.invoke_ms for r in reads):
            continue
        if p.response_ms is not None and \
                p.response_ms < first_invoke:
            if p.sender in accounts:
                balances[account_index[p.sender]] -= p.amount
            if p.receiver in accounts:
                balances[account_index[p.receiver]] += p.amount
            continue
        relevant.append(p)

    n_pay = len(relevant)
    n = n_pay + len(reads)
    entries: list[HistoryEntry] = [*relevant, *reads]
    pred = [0] * n
    for i, a in enumerate(entries):
        mask = 0
        for j, b in enumerate(entries):
            if i != j and b.response_ms is not None and \
                    b.response_ms < a.invoke_ms:
                mask |= 1 << j
        pred[i] = mask
    # Per payment: (account index, delta) pairs, sender merged with
    # receiver when both are the same read account (self-payment).
    effects: list[tuple[tuple[int, int], ...]] = []
    for p in relevant:
        merged: dict[int, int] = {}
        if p.sender in accounts:
            idx = account_index[p.sender]
            merged[idx] = merged.get(idx, 0) - p.amount
        if p.receiver in accounts:
            idx = account_index[p.receiver]
            merged[idx] = merged.get(idx, 0) + p.amount
        effects.append(tuple(merged.items()))
    # Per read: payments forced before it (must be included in its
    # prefix) and optional payments (may or may not be), as
    # (placed-bit, effect) pairs, for the forward check that its
    # balance is still reachable.
    read_data: list[tuple[int, int, int | None,
                          list[tuple[int, int]],
                          list[tuple[int, int]]]] = []
    for ri, r in enumerate(reads):
        forced: list[tuple[int, int]] = []
        optional: list[tuple[int, int]] = []
        r_idx = account_index[r.account]
        for i, p in enumerate(relevant):
            effect = 0
            for idx, delta in effects[i]:
                if idx == r_idx:
                    effect = delta
                    break
            if effect == 0:
                continue
            if p.response_ms is not None and \
                    p.response_ms < r.invoke_ms:
                forced.append((1 << i, effect))
            elif r.response_ms is not None and \
                    r.response_ms < p.invoke_ms:
                continue
            else:
                optional.append((1 << i, effect))
        read_data.append((1 << (n_pay + ri), r_idx, r.balance,
                          forced, optional))

    def forward_ok(placed: int) -> bool:
        for read_bit, r_idx, r_balance, forced, optional in read_data:
            if placed & read_bit:
                continue
            base = balances[r_idx]
            for bit, effect in forced:
                if not placed & bit:
                    base += effect
            low = high = gcd = 0
            for bit, effect in optional:
                if placed & bit:
                    continue
                if effect < 0:
                    low += effect
                else:
                    high += effect
                gcd = math.gcd(gcd, abs(effect))
            need = (r_balance or 0) - base
            if need < low or need > high:
                return False
            if gcd and need % gcd:
                return False
        return True

    candidates = sorted(
        range(n_pay),
        key=lambda i: (relevant[i].seq is None,
                       relevant[i].seq or 0,
                       relevant[i].invoke_ms,
                       relevant[i].payment_id))
    steps = 0
    dead: set[int] = set()

    class _BudgetHit(Exception):
        pass

    def dfs(placed: int, count: int) -> bool:
        nonlocal steps
        if count == n:
            return True
        if placed in dead:
            return False
        steps += 1
        if steps > budget:
            raise _BudgetHit
        if not forward_ok(placed):
            dead.add(placed)
            return False
        # A read that can be placed now (predecessors placed, balance
        # matches) is placed immediately: delaying it can only add
        # payments before it, and any valid order with it later can
        # move it to here -- its real-time predecessors are already
        # placed and the balance already matches. No branching lost.
        for ri, (read_bit, r_idx, r_balance, _f, _o) in \
                enumerate(read_data):
            i = n_pay + ri
            if placed & read_bit or (pred[i] & ~placed):
                continue
            if balances[r_idx] == r_balance:
                if dfs(placed | read_bit, count + 1):
                    return True
                dead.add(placed)
                return False
        for i in candidates:
            bit = 1 << i
            if placed & bit or (pred[i] & ~placed):
                continue
            for idx, delta in effects[i]:
                balances[idx] += delta
            if dfs(placed | bit, count + 1):
                return True
            for idx, delta in effects[i]:
                balances[idx] -= delta
        dead.add(placed)
        return False

    old_limit = sys.getrecursionlimit()
    if old_limit < n + 1000:
        sys.setrecursionlimit(n + 1000)
    try:
        return dfs(0, 0), ""
    except _BudgetHit:
        return None, f"search budget {budget} steps"
    finally:
        if sys.getrecursionlimit() != old_limit:
            sys.setrecursionlimit(old_limit)


def check_serializability(history: list[HistoryEntry],
                          start_balance: int,
                          search_budget: int = DEFAULT_SEARCH_BUDGET,
                          ) -> list[str]:
    """Property 6: a single total order explains the history, and
    the ack seq order is such an order.

    The seq order is checked first as a candidate serialization.
    If it is valid, the history is serializable and no search runs
    (this is the fixed-mode path: fast and exact). If it is not,
    that alone is a violation -- the seq numbers claimed an order
    the customer's observations contradict -- and a bounded search
    then determines whether some other order explains the history,
    purely to say which kind of lie it was. An inconclusive search
    is reported as inconclusive, never as a pass or a proof.
    """
    payments, reads = _committed_ops(history)
    if not payments and not reads:
        return []
    seq_problem = _seq_order_problem(payments, reads, start_balance)
    if seq_problem is None:
        return []
    exists, note = _search_total_order(payments, reads, start_balance,
                                       search_budget)
    if exists:
        detail = ("although another total order does explain the "
                  "history")
    elif exists is False:
        detail = "and no total order explains the history"
    else:
        detail = (f"and whether another total order explains the "
                  f"history is inconclusive ({note})")
    return [f"serializability: ack seq order is not a valid total "
            f"order: {seq_problem}; {detail}"]

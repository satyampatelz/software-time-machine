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

This is linearizability-*style* checking, not a full linearizability
proof: it checks the real-time-order properties above over the
recorded history, not the existence of a sequential ordering for
every overlapping operation. The definitions are deliberately precise
so a violation always names the exact history entries involved.
"""

from __future__ import annotations

from dataclasses import dataclass, field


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
                  start_balance: int) -> list[str]:
    """Check the five properties; return one string per violation,
    each naming the exact history entries involved.

    ``final_committed`` maps payment_id -> commit seq at end of run.
    ``max_apply_count`` maps payment_id -> the most times any single
    replica applied it (exactly-once means this is at most 1).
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

    return problems

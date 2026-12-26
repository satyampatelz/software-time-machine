"""A 3-node replicated payment ledger running inside the time machine.

Two modes, same workload, same faults:

* ``buggy`` -- every node accepts payments on its own: check the balance,
  debit later, replicate best-effort, no idempotency key. This is how
  real systems double-spend during a network partition.
* ``fixed`` -- a payment commits only with a quorum (2 of 3 nodes
  reachable), check-and-debit is atomic, every payment has an
  idempotency key, and the write-ahead log (WAL) on disk survives a
  crash so a restarted node recovers its exact state.

Faults injected from the seed: network delay, message drop, duplicate
delivery, a network partition that later heals, and node crash/restart.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from engine import Engine

ACCOUNTS = ["ram", "asha", "vikram", "priya", "kabir"]
START_BALANCE = 10000


@dataclass(frozen=True)
class Payment:
    """One workload item. A workload is a plain list of these, so the
    shrinker can replay any subset of it unchanged."""

    payment_id: str
    sender: str
    receiver: str
    amount: int
    node_id: int
    at_ms: int


def generate_workload(seed: int, payments: int) -> list[Payment]:
    """The workload for a seed, from its own RNG stream.

    Generated once and then treated as data: removing payments from the
    list (shrinking) never regenerates or alters the remaining ones.
    """
    rng = Engine(seed).rng_for("workload")
    workload = []
    for i in range(payments):
        sender, receiver = rng.sample(ACCOUNTS, 2)
        workload.append(Payment(
            payment_id=f"pay-{i}",
            sender=sender,
            receiver=receiver,
            amount=rng.choice([100, 200, 300, 400, 500, 700]),
            node_id=rng.randrange(3),
            at_ms=rng.randint(0, 400),
        ))
    return workload


@dataclass
class Entry:
    seq: int
    payment_id: str
    sender: str
    receiver: str
    amount: int


@dataclass
class Node:
    node_id: int
    balances: dict[str, int]
    wal: list[Entry] = field(default_factory=list)  # disk: survives crash
    applied: set[str] = field(default_factory=set)
    apply_count: dict[str, int] = field(default_factory=dict)
    alive: bool = True

    def apply(self, entry: Entry, idempotent: bool) -> str:
        if entry in self.wal:
            return "duplicate replication of same entry ignored"
        if idempotent and entry.payment_id in self.applied:
            return "duplicate ignored (idempotency key)"
        self.balances[entry.sender] -= entry.amount
        self.balances[entry.receiver] += entry.amount
        self.applied.add(entry.payment_id)
        self.apply_count[entry.payment_id] = self.apply_count.get(entry.payment_id, 0) + 1
        if entry not in self.wal:
            self.wal.append(entry)
        return f"applied {entry.payment_id}: {entry.sender}->{entry.receiver} {entry.amount}"

    def crash(self) -> str:
        self.alive = False
        return f"node {self.node_id} CRASHED"

    def restart(self) -> str:
        # Recover from disk: replay the WAL from the starting balances.
        self.balances = {name: START_BALANCE for name in ACCOUNTS}
        self.applied = set()
        self.apply_count = {}
        for entry in sorted(self.wal, key=lambda e: e.seq):
            self.balances[entry.sender] -= entry.amount
            self.balances[entry.receiver] += entry.amount
            self.applied.add(entry.payment_id)
            self.apply_count[entry.payment_id] = 1
        self.alive = True
        return f"node {self.node_id} restarted, recovered {len(self.wal)} WAL entries"


class Cluster:
    def __init__(self, seed: int, mode: str, payments: int = 40,
                 workload: list[Payment] | None = None) -> None:
        assert mode in ("buggy", "fixed")
        self.mode = mode
        self.fixed = mode == "fixed"
        self.engine = Engine(seed)
        self.nodes = [
            Node(i, {name: START_BALANCE for name in ACCOUNTS}) for i in range(3)
        ]
        self.partition: set[int] | None = None  # nodes cut off from the rest
        self._seq = 0
        self.committed: dict[str, Entry] = {}
        self.rejected = 0
        # An explicit workload (e.g. a shrunk subset) is replayed as-is;
        # otherwise the seed's standard workload is generated.
        self.workload = (list(workload) if workload is not None
                         else generate_workload(seed, payments))
        self._build_workload()
        self._build_faults()

    # -- topology ------------------------------------------------------
    def reachable(self, from_node: int) -> list[Node]:
        out = []
        for node in self.nodes:
            if not node.alive:
                continue
            if self.partition is not None:
                if (from_node in self.partition) != (node.node_id in self.partition):
                    continue
            out.append(node)
        return out

    # -- workload ------------------------------------------------------
    def _build_workload(self) -> None:
        for p in self.workload:
            self.engine.schedule(
                p.at_ms,
                f"client->{p.node_id} {p.payment_id} "
                f"{p.sender}->{p.receiver} {p.amount}",
                lambda p=p: self._receive(
                    p.payment_id, p.sender, p.receiver, p.amount, p.node_id),
            )

    def _build_faults(self) -> None:
        # Fault schedule has its own RNG stream: it depends only on the
        # seed, never on how many payments the workload contains.
        rng = self.engine.rng_for("faults")
        # Partition: one node cut off, then the network heals.
        cut = rng.randrange(3)
        start, heal = rng.randint(50, 150), rng.randint(300, 450)
        self.engine.schedule(start, f"PARTITION node {cut} cut off",
                             lambda: self._set_partition({cut}))
        self.engine.schedule(heal, "partition HEALS", lambda: self._set_partition(None))
        # Crash + restart of a (possibly different) node.
        victim = rng.randrange(3)
        crash_at = rng.randint(80, 250)
        self.engine.schedule(crash_at, f"crash node {victim}",
                             lambda: self.nodes[victim].crash())
        self.engine.schedule(crash_at + rng.randint(50, 150),
                             f"restart node {victim}",
                             lambda: self.nodes[victim].restart())
        # Final sync after everything settles.
        self.engine.schedule(900, "final sync (anti-entropy)", self._sync)

    def _set_partition(self, partition: set[int] | None) -> str:
        self.partition = partition
        if partition:
            self.engine.stats["partitioned"] += 1
        return f"partition={partition}"

    # -- payment path --------------------------------------------------
    def _receive(self, pid: str, sender: str, receiver: str, amount: int,
                 node_id: int) -> str:
        node = self.nodes[node_id]
        if not node.alive:
            self.rejected += 1
            return f"node {node_id} is down, payment lost"
        if self.fixed:
            return self._receive_fixed(pid, sender, receiver, amount, node)
        return self._receive_buggy(pid, sender, receiver, amount, node)

    def _receive_fixed(self, pid, sender, receiver, amount, node) -> str:
        peers = self.reachable(node.node_id)
        if len(peers) < 2:
            self.rejected += 1
            return f"no quorum ({len(peers)}/3 reachable), rejected safely"
        if pid in self.committed:
            return "duplicate ignored (idempotency key)"
        # The quorum's most up-to-date balance decides: use the node that
        # has applied the most committed entries.
        leader = max(peers, key=lambda n: len(n.applied))
        if leader.balances[sender] < amount:
            self.rejected += 1
            return f"rejected, {sender} balance {leader.balances[sender]} < {amount}"
        self._seq += 1
        entry = Entry(self._seq, pid, sender, receiver, amount)
        self.committed[pid] = entry
        for peer in peers:
            peer.apply(entry, idempotent=True)
        return f"committed with quorum {len(peers)}/3 (seq {entry.seq})"

    def _receive_buggy(self, pid, sender, receiver, amount, node) -> str:
        # Bug 1: check now, debit later. Bug 2: no idempotency.
        # Bug 3: any node accepts alone, partition or not.
        if node.balances[sender] < amount:
            self.rejected += 1
            return f"rejected, local balance {node.balances[sender]} < {amount}"
        # This payment's own RNG: its delay/duplicate fate is decided by
        # (seed, payment_id) alone, so shrinking other payments out of
        # the workload cannot change what happens to this one.
        rng = self.engine.rng_for(f"payment:{pid}")
        delay = rng.randint(0, 30)
        self.engine.after(
            delay, f"node {node.node_id} debits {pid}",
            lambda: self._buggy_apply(pid, sender, receiver, amount, node, 0),
        )
        # The network may also deliver this payment a second time.
        if rng.random() < 0.01:
            self.engine.stats["duplicated"] += 1
            self.engine.after(
                delay + rng.randint(1, 20),
                f"node {node.node_id} debits {pid} (duplicate delivery)",
                lambda: self._buggy_apply(pid, sender, receiver, amount, node, 1),
            )
        return f"approved on local balance {node.balances[sender]}, debit in {delay}ms"

    def _buggy_apply(self, pid, sender, receiver, amount, node,
                     apply_index: int) -> str:
        if not node.alive:
            return f"node {node.node_id} down, debit lost"
        self._seq += 1
        entry = Entry(self._seq, pid, sender, receiver, amount)
        self.committed.setdefault(pid, entry)
        result = node.apply(entry, idempotent=False)
        # Best-effort replication: messages can be dropped. Each
        # (payment, apply, peer) decision has its own RNG, so which
        # peers happen to be reachable cannot shift another peer's fate.
        for peer in self.reachable(node.node_id):
            if peer is node:
                continue
            rng = self.engine.rng_for(
                f"payment:{pid}:apply:{apply_index}:replicate:{peer.node_id}")
            if rng.random() < 0.25:
                self.engine.stats["dropped"] += 1
                continue
            delay = rng.randint(0, 40)
            self.engine.after(
                delay, f"replicate {pid} -> node {peer.node_id}",
                lambda peer=peer, entry=entry: (
                    peer.apply(entry, idempotent=False)
                    if peer.alive else "peer down, replication lost"
                ),
            )
        return result

    def _sync(self) -> str:
        """Anti-entropy: every live node learns every committed entry."""
        entries = sorted(self.committed.values(), key=lambda e: e.seq)
        notes = []
        for node in self.nodes:
            if not node.alive:
                node.restart()
            for entry in entries:
                if entry.payment_id not in node.applied:
                    node.apply(entry, idempotent=True)
            notes.append(f"node{node.node_id}={node.balances}")
        return "; ".join(notes)

    # -- run + verdict -------------------------------------------------
    def run(self) -> dict:
        self.engine.run()
        return self.verdict()

    def verdict(self) -> dict:
        problems: list[str] = []
        for node in self.nodes:
            for name, balance in node.balances.items():
                if balance < 0:
                    problems.append(
                        f"node {node.node_id}: {name} balance {balance} (negative)")
            if sum(node.balances.values()) != START_BALANCE * len(ACCOUNTS):
                problems.append(f"node {node.node_id}: money not conserved")
            for pid, count in node.apply_count.items():
                if count > 1:
                    problems.append(
                        f"node {node.node_id}: {pid} applied {count} times")
        snapshots = [tuple(sorted(n.balances.items())) for n in self.nodes]
        if len(set(snapshots)) != 1:
            problems.append("replicas did not converge to the same balances")
        return {
            "mode": self.mode,
            "seed": self.engine.seed,
            "ok": not problems,
            "problems": problems,
            "committed": len(self.committed),
            "rejected": self.rejected,
            "trace_hash": self.engine.trace_hash(),
            "stats": self.engine.stats,
            "final_balances": self.nodes[0].balances,
        }

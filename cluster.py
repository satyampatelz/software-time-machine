"""An N-node replicated payment ledger running inside the time machine.

The cluster size is configurable (``nodes=3`` by default; 5 and 7 are
the interesting larger sizes, 1 is a degenerate single node). A quorum
is a majority: ``floor(N/2) + 1``. Even sizes are allowed but waste a
node -- 4 nodes need a quorum of 3, exactly like 5 -- so odd sizes are
the sensible choice, same as in real quorum systems.

Two modes, same workload, same faults:

* ``buggy`` -- every node accepts payments on its own: check the balance,
  debit later, replicate best-effort, no idempotency key, trust its own
  (skewed) clock for payment expiry, and replay its WAL on restart
  without checking it. This is how real systems double-spend during a
  network partition, accept expired payments, and resurrect corrupted
  disk state.
* ``fixed`` -- a payment commits only with a quorum (a majority of
  nodes reachable; 2 of 3 by default), check-and-debit is atomic, every payment has an
  idempotency key, clocks are synced (small residual offset) and expiry
  is decided from the quorum's time interval -- commit only when even
  the latest possible true time is before the deadline -- and every WAL
  entry carries a checksum that is verified on restart, with corrupted
  entries discarded and recovered from peers.

Faults injected from the seed: network delay, message drop, duplicate
delivery, a network partition that later heals, node crash/restart,
clock skew, a long node pause (GC-style freeze; messages queue and
burst out on wake), and disk corruption of one WAL entry just before
the crash. Replicas run periodic anti-entropy gossip, so staleness is
a window, not a permanent state.

Clients also read balances, interleaved with payments. Every request
and read is recorded in a client-visible history (history.py) and
checked in the verdict: read-your-writes, monotonic reads, no phantom
commits, ack honesty, read consistency. Buggy reads answer from a
single possibly stale replica; fixed reads are quorum reads with WAL
catch-up, so a committed payment can never be missing from the answer.

The workload shape is configurable (``profile=``): ``uniform`` (the
default; every existing seed's run is bit-identical to before
profiles existed), ``bursty`` (payments arrive in tight bursts),
``hot-account`` (most payments touch one draining hot account),
``chain`` (A->B->C->... dependent payments), and ``whale`` (a few
huge payments near/over the balance among small ones). Each profile
stresses a different contention shape; the fault model, the reads,
and the invariants are the same for all of them.

Fault severity is configurable too (``intensity=``): ``normal`` (the
default; every existing seed's run is bit-identical to before
intensities existed), ``mild`` (faults are rarer, shorter, and
smaller -- a healthy production day), and ``brutal`` (partition,
crash, pause, and corruption are near-certain, long, and large, with
heavy drop/duplicate/delay -- a very bad day). Intensity scales
thresholds and ranges on the same labelled RNG streams, so a seed is
the same world at every level, just with the dial turned.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from operator import attrgetter
from typing import Callable

from engine import Engine
from history import (HistoryEntry, PaymentHistory, ReadHistory,
                     check_history)

ACCOUNTS = ["ram", "asha", "vikram", "priya", "kabir"]
START_BALANCE = 10000

# Payment expiry model: a payment is issued at ``at_ms`` with a deadline
# PAYMENT_TTL_MS later, and spends a seed-chosen 0..MAX_TRANSIT_MS in
# transit, so some payments genuinely arrive expired. A node's raw clock
# can be off by up to MAX_CLOCK_SKEW_MS; fixed mode syncs clocks, leaving
# a residual offset of at most SYNCED_SKEW_BOUND_MS, and decides expiry
# from the quorum time interval [latest reading - bound,
# earliest reading + bound] (TrueTime style): safety never depends on
# any single clock being right.
PAYMENT_TTL_MS = 220
MAX_TRANSIT_MS = 250
MAX_CLOCK_SKEW_MS = 200
SYNCED_SKEW_BOUND_MS = 20

# Every coverage feature a run can exercise. hunt.py keeps seeds /
# workloads that discover new ones, coverage-guided-fuzzing style.
FEATURES = frozenset({
    "payment-received", "duplicate-payment-received", "big-payment",
    "payment-committed", "commit-during-partition",
    "quorum-1", "quorum-2", "quorum-3", "quorum-4", "quorum-5",
    "quorum-6", "quorum-7", "quorum-reject",
    "insufficient-reject", "node-down-reject",
    "partition-payment", "partitioned-node-payment",
    "majority-side-payment", "partition-healed",
    "duplicate-delivered", "duplicate-ignored",
    "replication-dropped", "replication-delivered",
    "replication-lost-peer-down", "debit-lost-node-down",
    "crash", "crash-during-partition",
    "restart-recovery", "restart-empty",
    "replica-divergence", "divergence-3way",
    "negative-balance", "double-apply",
    "convergence-failure", "converged", "sync-repaired",
    # B3 faults: clock skew + expiry, long pause, disk corruption.
    "clock-skew", "clock-skew-large",
    "expired-accepted-skew", "valid-rejected-skew",
    "expiry-reject-local-clock", "expiry-reject-quorum",
    "expiry-uncertain-reject", "expired-committed",
    "node-paused", "payment-queued-pause", "debit-queued-pause",
    "replication-queued-pause", "pause-wake-burst",
    "disk-corruption", "corruption-noop",
    "checksum-mismatch-detected", "corruption-recovered-from-peers",
    "corruption-replayed",
    # B4 client history: balance reads and what the customer saw.
    "balance-read", "quorum-read", "stale-read", "read-rejected",
    "history-violation", "anti-entropy-gossip",
})


def quorum_size(nodes: int) -> int:
    """Majority quorum for ``nodes`` replicas: floor(N/2) + 1."""
    if not isinstance(nodes, int) or isinstance(nodes, bool) or nodes < 1:
        raise ValueError(f"nodes must be an integer >= 1, got {nodes!r}")
    return nodes // 2 + 1


# Fault severity levels. ``normal`` is the original fault model and
# the default everywhere; its parameters are exactly the constants
# the schedule and payment path used before intensities existed, so
# every existing seed produces the identical run (same trace hash).
# ``mild`` makes each fault rarer/shorter/smaller; ``brutal`` makes
# them near-certain/longer/larger. The same labelled RNG streams are
# drawn in the same order at every level -- only thresholds and
# ranges change -- so a seed is recognisably the same world with the
# dial turned, and fault occurrence is monotone in intensity (a fault
# that fires at mild also fires at normal and brutal for that seed).
INTENSITIES = ("mild", "normal", "brutal")

FAULT_PARAMS = {
    "mild": {
        # Partition / crash / pause may not happen at all.
        "partition_p": 0.3, "partition_start": (50, 150),
        "partition_heal": (200, 300),
        "crash_p": 0.3, "crash_at": (80, 250),
        "restart_delay": (30, 80),
        "raw_skew_ms": 60, "synced_skew_ms": 5,
        "pause_p": 0.3, "pause_start": (60, 200),
        "pause_duration": (50, 100),
        "corruption_p": 0.05,
        # Network: fast transit, tiny slow tail, rare drop/duplicate.
        "transit_fast_p": 0.99, "transit_fast": (0, 60),
        "transit_tail": (100, 260),
        "debit_delay": (0, 10), "duplicate_p": 0.002,
        "replication_drop_p": 0.05, "replication_delay": (0, 15),
    },
    "normal": {
        "partition_p": 1.0, "partition_start": (50, 150),
        "partition_heal": (300, 450),
        "crash_p": 1.0, "crash_at": (80, 250),
        "restart_delay": (50, 150),
        "raw_skew_ms": MAX_CLOCK_SKEW_MS,
        "synced_skew_ms": SYNCED_SKEW_BOUND_MS,
        "pause_p": 1.0, "pause_start": (60, 200),
        "pause_duration": (100, 250),
        "corruption_p": 0.2,
        "transit_fast_p": 0.95, "transit_fast": (0, 100),
        "transit_tail": (100, MAX_TRANSIT_MS + 70),
        "debit_delay": (0, 30), "duplicate_p": 0.01,
        "replication_drop_p": 0.25, "replication_delay": (0, 40),
    },
    "brutal": {
        # Everything fires, early, and for a long time. The partition
        # alone outlasts most of the workload window; combined with
        # the crash and the freeze, a majority is often unavailable
        # (fixed mode must reject safely -- liveness suffers, safety
        # must not). Synced skew grows too, and the quorum expiry
        # interval bound grows with it, so expiry safety still never
        # depends on one clock.
        "partition_p": 1.0, "partition_start": (20, 80),
        "partition_heal": (600, 900),
        "crash_p": 1.0, "crash_at": (50, 150),
        "restart_delay": (200, 400),
        "raw_skew_ms": 400, "synced_skew_ms": 60,
        "pause_p": 1.0, "pause_start": (40, 120),
        "pause_duration": (300, 500),
        "corruption_p": 0.8,
        "transit_fast_p": 0.80, "transit_fast": (0, 150),
        "transit_tail": (100, 450),
        "debit_delay": (0, 80), "duplicate_p": 0.05,
        "replication_drop_p": 0.5, "replication_delay": (0, 100),
    },
}


def validate_intensity(intensity: str) -> str:
    """Return ``intensity`` if known, else raise ValueError listing
    the choices (same clean-error style as profile validation)."""
    if intensity not in INTENSITIES:
        raise ValueError(
            f"intensity must be one of {', '.join(INTENSITIES)}, "
            f"got {intensity!r}")
    return intensity


def fault_schedule(seed: int, nodes: int = 3,
                   intensity: str = "normal") -> dict:
    """The fault timeline for a seed, from its own RNG stream.

    Pure function of the seed: the hunt mutations use it to aim
    payments into the partition / crash windows on purpose.

    For the defaults ``nodes=3, intensity="normal"`` the draw order
    and values match the original inline schedule exactly, so every
    existing seed produces the identical run (same trace hash) as
    before N-node support and intensities. For other sizes the
    partition cuts off a seed-chosen minority subset (size < quorum,
    so the majority side can still commit in fixed mode and the
    minority side provably cannot); a single node cannot be
    partitioned at all.

    Whether the partition / crash / pause fire at all is decided by
    enable rolls on a separate ``faults:intensity`` stream, compared
    against the level's probability. Keeping them off the main
    ``faults`` stream is what lets ``normal`` (probability 1.0, the
    original always-fires model) stay bit-identical, and comparing
    the same rolls against higher thresholds is what makes fault
    occurrence monotone in intensity for a given seed.
    """
    params = FAULT_PARAMS[validate_intensity(intensity)]
    quorum = quorum_size(nodes)
    enable = Engine(seed).rng_for("faults:intensity")
    partition_enabled = enable.random() < params["partition_p"]
    crash_enabled = enable.random() < params["crash_p"]
    pause_enabled = enable.random() < params["pause_p"]
    rng = Engine(seed).rng_for("faults")
    cut = rng.randrange(nodes)
    if nodes == 3:
        partition_nodes = [cut]
    elif quorum == 1:
        partition_nodes = []
    else:
        size = rng.randint(1, quorum - 1)
        others = [n for n in range(nodes) if n != cut]
        partition_nodes = sorted([cut] + rng.sample(others, size - 1))
    start = rng.randint(*params["partition_start"])
    heal = rng.randint(*params["partition_heal"])
    victim = rng.randrange(nodes)
    crash_at = rng.randint(*params["crash_at"])
    restart_at = crash_at + rng.randint(*params["restart_delay"])
    # B3 faults, drawn after the original schedule so the partition /
    # crash timeline for a seed is unchanged from earlier batches.
    raw_skew = params["raw_skew_ms"]
    clock_skews = [rng.randint(-raw_skew, raw_skew)
                   for _ in range(nodes)]
    synced_skew = params["synced_skew_ms"]
    synced_skews = [rng.randint(-synced_skew, synced_skew)
                    for _ in range(nodes)]
    pause_node = rng.randrange(nodes)
    pause_start = rng.randint(*params["pause_start"])
    pause_end = pause_start + rng.randint(*params["pause_duration"])
    return {"cut_node": cut, "partition_nodes": partition_nodes,
            "nodes": nodes, "quorum": quorum,
            "intensity": intensity,
            "partition_enabled": partition_enabled,
            "crash_enabled": crash_enabled,
            "pause_enabled": pause_enabled,
            "partition_start": start,
            "partition_heal": heal, "crash_node": victim,
            "crash_at": crash_at, "restart_at": restart_at,
            "clock_skews": clock_skews, "synced_skews": synced_skews,
            # Bound the quorum expiry interval must use: synced
            # readings are within this of true time at this level.
            "synced_skew_bound": synced_skew,
            "pause_node": pause_node, "pause_start": pause_start,
            "pause_end": pause_end,
            # One WAL entry on the crash victim's disk is corrupted
            # just before it crashes, so restart must face it. Gated
            # on the crash firing: corruption without the crash would
            # be a different fault than the one modelled. (At normal
            # intensity the crash always fires, so this gate changes
            # nothing there.) Disk corruption is rare in real life;
            # injecting it in every run would saturate the buggy
            # failure rate and hide the other faults. About a fifth
            # of normal seeds get it.
            "corruption_node": victim,
            "corruption_at": max(1, crash_at - 5),
            "corruption_enabled": rng.random() < params["corruption_p"]
            and crash_enabled}


@dataclass(frozen=True, slots=True)
class Payment:
    """One workload item. A workload is a plain list of these, so the
    shrinker can replay any subset of it unchanged."""

    payment_id: str
    sender: str
    receiver: str
    amount: int
    node_id: int
    at_ms: int
    # Expiry deadline in true time. None = issued at at_ms with the
    # standard TTL, so retiming a payment (hunt mutations) moves its
    # deadline with it.
    expires_at_ms: int | None = None
    # Transit time override; None = this payment's seeded transit fate.
    # Targeted tests set it to place arrival exactly vs the deadline.
    transit_ms: int | None = None

    @property
    def deadline_ms(self) -> int:
        if self.expires_at_ms is not None:
            return self.expires_at_ms
        return self.at_ms + PAYMENT_TTL_MS


# Workload shapes. ``uniform`` is the original profile and the
# default everywhere; the others each aim at one contention shape a
# uniform workload rarely produces (see generate_workload).
PROFILES = ("uniform", "bursty", "hot-account", "chain", "whale")


def validate_profile(profile: str) -> str:
    """Return ``profile`` if known, else raise ValueError listing the
    choices (same clean-error style as mode/nodes validation)."""
    if profile not in PROFILES:
        raise ValueError(
            f"profile must be one of {', '.join(PROFILES)}, "
            f"got {profile!r}")
    return profile


def generate_workload(seed: int, payments: int,
                      nodes: int = 3,
                      profile: str = "uniform") -> list[Payment]:
    """The workload for a seed under one profile.

    Generated once and then treated as data: removing payments from the
    list (shrinking) never regenerates or alters the remaining ones.

    ``uniform`` draws from the original single "workload" stream, so
    every existing seed produces the identical workload (and trace
    hash) as before profiles existed. The other profiles draw each
    payment from its own labelled stream
    (``workload:<profile>:pay-<i>``), so payment i is the same
    whatever the total count is -- compositional determinism at
    generation time too, not just at run time.

    Profiles (all keep the standard 0..400ms arrival window at the
    default 40 payments, so the fault windows overlap them the same
    way; client reads stay uniform for every profile -- the profile
    shapes payments only):

    * ``bursty`` -- bursts of 8 payments land within ~5ms of each
      other (flash-sale / salary-day contention): many approvals race
      on the same stale balances at the same virtual instant.
    * ``hot-account`` -- ~80% of payments touch one seed-chosen hot
      account, and it drains: hot sends are large (700..2000), hot
      receives small (100..300). One balance is the contention point
      and negative balances become reachable in buggy mode, which the
      uniform profile essentially never produces.
    * ``chain`` -- A->B, B->C, C->D, ... one link every 10ms, amounts
      3000..5000 against a 10000 starting balance: each payment
      depends on the previous link having landed, so ordering and
      replication lag decide who can pay. Long chains run past the
      standard window (10ms per link); the final sync waits for them.
    * ``whale`` -- ~15% of payments are huge (6000..12000, near or
      over the whole starting balance) among small ones (100..300):
      overdraft pressure, where one stale approval is catastrophic.
    """
    if payments < 0:
        raise ValueError("payments must be >= 0")
    quorum_size(nodes)  # validates nodes >= 1
    validate_profile(profile)
    engine = Engine(seed)
    if profile == "uniform":
        rng = engine.rng_for("workload")
        workload = []
        for i in range(payments):
            sender, receiver = rng.sample(ACCOUNTS, 2)
            workload.append(Payment(
                payment_id=f"pay-{i}",
                sender=sender,
                receiver=receiver,
                amount=rng.choice([100, 200, 300, 400, 500, 700]),
                node_id=rng.randrange(nodes),
                at_ms=rng.randint(0, 400),
            ))
        return workload

    # The hot account is a property of the seed, not of any one
    # payment, so it gets its own stream.
    hot = engine.rng_for("workload:hot-account:hot").choice(ACCOUNTS)
    workload = []
    for i in range(payments):
        rng = engine.rng_for(f"workload:{profile}:pay-{i}")
        if profile == "bursty":
            sender, receiver = rng.sample(ACCOUNTS, 2)
            amount = rng.choice([100, 200, 300, 400, 500, 700])
            # Burst centre is shared by the burst's 8 payments; the
            # per-payment jitter keeps them within ~5ms of it.
            centre = engine.rng_for(
                f"workload:bursty:burst-{i // 8}").randint(0, 380)
            at_ms = centre + rng.randint(0, 5)
        elif profile == "hot-account":
            if rng.random() < 0.8:
                other = rng.choice([a for a in ACCOUNTS if a != hot])
                if rng.random() < 0.5:
                    sender, receiver = hot, other
                    amount = rng.choice([700, 1000, 1500, 2000])
                else:
                    sender, receiver = other, hot
                    amount = rng.choice([100, 200, 300])
            else:
                sender, receiver = rng.sample(ACCOUNTS, 2)
                amount = rng.choice([100, 200, 300, 400, 500, 700])
            at_ms = rng.randint(0, 400)
        elif profile == "chain":
            sender = ACCOUNTS[i % len(ACCOUNTS)]
            receiver = ACCOUNTS[(i + 1) % len(ACCOUNTS)]
            amount = rng.choice([3000, 4000, 5000])
            at_ms = i * 10 + rng.randint(0, 5)
        else:  # whale
            sender, receiver = rng.sample(ACCOUNTS, 2)
            amount = (rng.choice([6000, 8000, 10000, 12000])
                      if rng.random() < 0.15
                      else rng.choice([100, 200, 300]))
            at_ms = rng.randint(0, 400)
        workload.append(Payment(
            payment_id=f"pay-{i}",
            sender=sender,
            receiver=receiver,
            amount=amount,
            node_id=rng.randrange(nodes),
            at_ms=at_ms,
        ))
    return workload


@dataclass(frozen=True, slots=True)
class ReadRequest:
    """One client balance read. The client is the account owner reading
    their own balance -- the read-your-writes promise applies to them."""

    client: str
    account: str
    node_id: int
    at_ms: int


def generate_reads(seed: int, count: int,
                   nodes: int = 3) -> list[ReadRequest]:
    """Seed-driven balance reads interleaved with the payments, from
    their own RNG stream so they never shift payment/fault decisions."""
    if count < 0:
        raise ValueError("read count must be >= 0")
    quorum_size(nodes)  # validates nodes >= 1
    rng = Engine(seed).rng_for("reads")
    reads = []
    for _ in range(count):
        account = rng.choice(ACCOUNTS)
        reads.append(ReadRequest(
            client=account,
            account=account,
            node_id=rng.randrange(nodes),
            at_ms=rng.randint(0, 700),
        ))
    return reads


@dataclass(slots=True)
class Entry:
    seq: int
    payment_id: str
    sender: str
    receiver: str
    amount: int
    # Integrity checksum over the entry's fields, written with the entry
    # to disk. If the disk flips a field later, the checksum no longer
    # matches -- that is how fixed mode detects corruption on restart.
    checksum: str = ""
    # Memoized checksum verdict, keyed by every field the checksum
    # covers. Gossip verifies every WAL entry on every round, so
    # recomputing sha256 each time dominated the profile (1.28M calls
    # per 400 runs). If a field flips on disk (corruption), the key no
    # longer matches and the checksum is recomputed -- detection is
    # unchanged. compare=False: the cache is not part of the entry.
    _ok_cache: tuple | None = field(default=None, compare=False,
                                    repr=False)

    def __post_init__(self) -> None:
        if not self.checksum:
            self.checksum = self.compute_checksum()

    def compute_checksum(self) -> str:
        raw = (f"{self.seq}:{self.payment_id}:{self.sender}:"
               f"{self.receiver}:{self.amount}")
        return hashlib.sha256(raw.encode()).hexdigest()[:16]

    def checksum_ok(self) -> bool:
        # Fast path first: gossip calls this ~1M times per 400 runs,
        # almost always on an unchanged entry whose string fields are
        # the very objects the cache key holds (WAL copies share them),
        # so identity checks settle it without building a key tuple.
        # Anything else falls through to the full key comparison, so
        # a flipped field (disk corruption) still invalidates.
        cache = self._ok_cache
        if cache is not None:
            key, ok = cache
            if (key[4] == self.amount and key[0] == self.seq
                    and key[1] is self.payment_id
                    and key[2] is self.sender
                    and key[3] is self.receiver
                    and key[5] is self.checksum):
                return ok
            if key == (self.seq, self.payment_id, self.sender,
                       self.receiver, self.amount, self.checksum):
                return ok
        key = (self.seq, self.payment_id, self.sender, self.receiver,
               self.amount, self.checksum)
        ok = self.checksum == self.compute_checksum()
        self._ok_cache = (key, ok)
        return ok

    def copy(self) -> "Entry":
        """This node's own disk copy of the entry (see Node.apply).

        Manual construction instead of dataclasses.replace: apply()
        copies on every replication, and replace() re-inspects the
        dataclass fields on each call. The checksum verdict cache
        carries over -- the copy's fields are identical, so the
        verdict is too (and its key holds the same string objects,
        which is what checksum_ok's identity fast path relies on).
        """
        entry = Entry(self.seq, self.payment_id, self.sender,
                      self.receiver, self.amount, self.checksum)
        entry._ok_cache = self._ok_cache
        return entry


@dataclass(slots=True)
class Node:
    node_id: int
    balances: dict[str, int]
    wal: list[Entry] = field(default_factory=list)  # disk: survives crash
    # Disk metadata: seqs this node knows were committed but whose
    # only local copy was quarantined as corrupted (or is corrupted
    # in place). Survives crash like the WAL. Without it, quarantine
    # erases the evidence that the entry ever existed, and a quorum
    # whose union is empty (or ends below that seq) cannot tell a
    # trailing loss from a short history -- it would answer stale
    # balances / decide payments from incomplete state (brutal
    # seed 566, caught by the B21 soak). Cleared when a valid copy
    # of the seq lands back on disk (append_wal).
    known_missing_seqs: set[int] = field(default_factory=set)
    applied: set[str] = field(default_factory=set)
    apply_count: dict[str, int] = field(default_factory=dict)
    alive: bool = True
    clock_skew_ms: int = 0       # raw local clock offset (buggy trusts it)
    synced_skew_ms: int = 0      # residual offset after clock sync (fixed)
    paused: bool = False         # long GC-style freeze
    # Messages that arrived while paused, in arrival order. They are
    # delivered in a burst when the node wakes.
    pause_queue: list[tuple[str, Callable[[], str]]] = field(
        default_factory=list)
    # Derived indexes, maintained wherever wal/apply_count change
    # (apply, restart, final-sync scrub). They exist so the hot paths
    # never scan: apply() used to list-scan the WAL with dataclass
    # equality on every replication, and the per-event coverage
    # observer scanned every apply_count. compare=False: derived
    # state is not part of what a node *is*.
    _wal_seqs: set[int] = field(default_factory=set, compare=False,
                                repr=False)
    max_apply_count: int = field(default=0, compare=False, repr=False)

    def local_now(self, true_now: int, synced: bool) -> int:
        return true_now + (self.synced_skew_ms if synced
                           else self.clock_skew_ms)

    def has_wal_entry(self, entry: Entry) -> bool:
        """Is an entry equal to this one already on this node's disk?

        The seq set answers "no" in O(1) for the common case (a new
        entry); the list scan only runs when the seq is present,
        which is exactly the duplicate-replication case it must
        confirm by full equality (a corrupted copy has the same seq
        but is not equal, and must not count as having the entry).
        """
        return entry.seq in self._wal_seqs and entry in self.wal

    def append_wal(self, entry: Entry) -> None:
        self.wal.append(entry)
        self._wal_seqs.add(entry.seq)
        # A valid copy is back on disk: this seq is no longer
        # known-missing (entries are only appended checksum-valid;
        # corruption flips a field in place afterwards).
        self.known_missing_seqs.discard(entry.seq)

    def discard_wal_entry(self, entry: Entry) -> None:
        self.wal.remove(entry)
        # Another copy with the same seq may remain (buggy duplicate
        # deliveries write separate entries); only drop the seq when
        # no entry carries it any more.
        if all(e.seq != entry.seq for e in self.wal):
            self._wal_seqs.discard(entry.seq)

    def apply(self, entry: Entry, idempotent: bool) -> str:
        if self.has_wal_entry(entry):
            return "duplicate replication of same entry ignored"
        if idempotent and entry.payment_id in self.applied:
            return "duplicate ignored (idempotency key)"
        self.balances[entry.sender] -= entry.amount
        self.balances[entry.receiver] += entry.amount
        self.applied.add(entry.payment_id)
        count = self.apply_count.get(entry.payment_id, 0) + 1
        self.apply_count[entry.payment_id] = count
        if count > self.max_apply_count:
            self.max_apply_count = count
        # Each node keeps its own copy on its own disk: corrupting
        # one node's WAL must not corrupt the others'. (The duplicate
        # check above already proved no equal entry is on disk, so
        # appending unconditionally here matches the old scan.)
        self.append_wal(entry.copy())
        return f"applied {entry.payment_id}: {entry.sender}->{entry.receiver} {entry.amount}"

    def crash(self) -> str:
        self.alive = False
        return f"node {self.node_id} CRASHED"

    def restart(self, verify_checksum: bool = False) -> tuple[str, list[Entry]]:
        """Recover from disk: replay the WAL from the starting balances.

        With ``verify_checksum`` (fixed mode), entries whose checksum
        does not match their fields are quarantined -- removed from the
        WAL and returned so the caller can recover them from peers --
        instead of being replayed. Buggy mode replays whatever is on
        disk, corrupted or not.
        """
        corrupted = [e for e in self.wal if not e.checksum_ok()]
        if verify_checksum and corrupted:
            # Quarantine the entries, but remember their seqs: they
            # were committed, and until a valid copy is recovered
            # this node must not let a quorum decide as if they
            # never existed.
            self.known_missing_seqs.update(e.seq for e in corrupted)
            self.wal = [e for e in self.wal if e.checksum_ok()]
            self._wal_seqs = {e.seq for e in self.wal}
        else:
            corrupted = corrupted if not verify_checksum else []
        self.balances = {name: START_BALANCE for name in ACCOUNTS}
        self.applied = set()
        self.apply_count = {}
        # Replay below sets every count to 1, so the max is 1 when
        # the WAL is non-empty and 0 when it is empty.
        self.max_apply_count = 1 if self.wal else 0
        for entry in sorted(self.wal, key=attrgetter("seq")):
            self.balances[entry.sender] -= entry.amount
            self.balances[entry.receiver] += entry.amount
            self.applied.add(entry.payment_id)
            self.apply_count[entry.payment_id] = 1
        self.alive = True
        note = (f", quarantined {len(corrupted)} corrupted WAL entries"
                if verify_checksum and corrupted else "")
        return (f"node {self.node_id} restarted, recovered "
                f"{len(self.wal)} WAL entries{note}", corrupted)


class Cluster:
    def __init__(self, seed: int, mode: str, payments: int = 40,
                 workload: list[Payment] | None = None,
                 faults: dict | None = None,
                 reads: list[ReadRequest] | None = None,
                 nodes: int = 3, profile: str = "uniform",
                 intensity: str = "normal") -> None:
        if mode not in ("buggy", "fixed"):
            raise ValueError(f"mode must be 'buggy' or 'fixed', got {mode!r}")
        if payments < 0:
            raise ValueError("payments must be >= 0")
        # Validated even with an explicit workload: the profile is the
        # label the verdict/report carry for where the workload came
        # from, and a typo should fail loudly, not mislabel a run.
        self.profile = validate_profile(profile)
        # Fault severity; "normal" is the original fault model,
        # bit-identical for every seed.
        self.intensity = validate_intensity(intensity)
        self.fault_params = FAULT_PARAMS[self.intensity]
        # Same parameter name as the SDK's Machine(nodes=...).
        self.node_count = nodes
        self.quorum = quorum_size(nodes)  # validates nodes >= 1
        self.mode = mode
        self.fixed = mode == "fixed"
        self.engine = Engine(seed)
        self.engine.stats.update({"queued": 0, "corrupted": 0,
                                  "expired_accepted": 0,
                                  "expiry_rejected": 0})
        # Fault timeline: seed-derived, with optional overrides so tests
        # can aim one fault at a time (targeted scenarios).
        self.faults = {**fault_schedule(seed, nodes, intensity),
                       **(faults or {})}
        if faults and "cut_node" in faults \
                and "partition_nodes" not in faults:
            # Targeted tests written for 3 nodes override cut_node
            # alone; honour it as the whole minority side.
            self.faults["partition_nodes"] = [faults["cut_node"]]
        # An override that aims a fault (its node/window) implies the
        # fault fires, even at an intensity where this seed's enable
        # roll said no -- targeted tests should not silently no-op.
        # An explicit *_enabled override always wins.
        for enabled_key, trigger_keys in (
                ("partition_enabled",
                 ("cut_node", "partition_nodes", "partition_start",
                  "partition_heal")),
                ("crash_enabled",
                 ("crash_node", "crash_at", "restart_at")),
                ("pause_enabled",
                 ("pause_node", "pause_start", "pause_end"))):
            if faults and enabled_key not in faults and \
                    any(key in faults for key in trigger_keys):
                self.faults[enabled_key] = True
        if faults and faults.get("corruption_enabled") \
                and "crash_enabled" not in faults:
            # Corruption is modelled as "just before the crash";
            # asking for it asks for the crash too.
            self.faults["crash_enabled"] = True
        # Skew lists from an override may be shorter than the cluster;
        # pad with 0 (no skew) rather than crash. Exact-length lists
        # (the seed-derived default) pass through unchanged.
        for key in ("clock_skews", "synced_skews"):
            skews = list(self.faults[key])[:nodes]
            self.faults[key] = skews + [0] * (nodes - len(skews))
        # The quorum expiry interval bound must cover every synced
        # reading's true offset, or expiry safety is void. Take the
        # level's bound, widened if an override injected larger
        # synced skews than the level would.
        self.synced_skew_bound = max(
            self.faults.get("synced_skew_bound", SYNCED_SKEW_BOUND_MS),
            max((abs(s) for s in self.faults["synced_skews"]),
                default=0))
        for key in ("crash_node", "pause_node", "corruption_node"):
            if not 0 <= self.faults[key] < nodes:
                raise ValueError(
                    f"fault {key}={self.faults[key]} out of range "
                    f"0..{nodes - 1}")
        for node_id in self.faults["partition_nodes"]:
            if not 0 <= node_id < nodes:
                raise ValueError(
                    f"partition node {node_id} out of range "
                    f"0..{nodes - 1}")
        self.nodes = [
            Node(i, {name: START_BALANCE for name in ACCOUNTS},
                 clock_skew_ms=self.faults["clock_skews"][i],
                 synced_skew_ms=self.faults["synced_skews"][i])
            for i in range(nodes)
        ]
        self.partition: set[int] | None = None  # nodes cut off from the rest
        self._seq = 0
        self.committed: dict[str, Entry] = {}
        self.rejected = 0
        self.expired_committed: list[str] = []
        self.features: set[str] = set()  # coverage exercised by this run
        self._seen_pids: set[str] = set()
        # An explicit workload (e.g. a shrunk subset) is replayed as-is;
        # otherwise the seed's standard workload is generated.
        self.workload = (list(workload) if workload is not None
                         else generate_workload(seed, payments, nodes=nodes,
                                                profile=profile))
        for p in self.workload:
            if not 0 <= p.node_id < nodes:
                raise ValueError(
                    f"payment {p.payment_id}: node_id {p.node_id} "
                    f"out of range 0..{nodes - 1}")
        # Client-visible history: every payment request and balance
        # read, with invoke/response times and what the client was
        # told. Checked in verdict() by history.check_history.
        self.history: list[HistoryEntry] = []
        # Explicit reads (targeted tests) are replayed as-is; otherwise
        # seed-driven reads interleaved with the payments.
        # Sparse client reads (1 per 10 payments): dense reads against
        # a partitioned single-replica-read system violate
        # read-your-writes in nearly every seed, which saturates the
        # measurement and hides the other faults.
        self.reads = (list(reads) if reads is not None
                      else generate_reads(
                          seed, max(4, len(self.workload) // 10),
                          nodes=nodes))
        for r in self.reads:
            if not 0 <= r.node_id < nodes:
                raise ValueError(
                    f"read of {r.account}: node_id {r.node_id} "
                    f"out of range 0..{nodes - 1}")
        self._build_workload()
        self._build_reads()
        self._build_faults()

    # -- topology ------------------------------------------------------
    def reachable(self, from_node: int) -> list[Node]:
        """Nodes that can answer right now: alive, not paused (a frozen
        node cannot ack a quorum), and on the same side of a partition."""
        out = []
        for node in self.nodes:
            if not node.alive or node.paused:
                continue
            if self.partition is not None:
                if (from_node in self.partition) != (node.node_id in self.partition):
                    continue
            out.append(node)
        return out

    # -- workload ------------------------------------------------------
    def _build_workload(self) -> None:
        for p in self.workload:
            # Transit time is this payment's own seeded fate: issued at
            # at_ms, delivered transit_ms later, deadline in between for
            # some payments -- those arrive genuinely expired. Most
            # payments are fast; a slow tail (retries, congestion) is
            # what crosses the deadline.
            rng = self.engine.rng_for(f"payment:{p.payment_id}:transit")
            params = self.fault_params
            transit = p.transit_ms if p.transit_ms is not None else (
                rng.randint(*params["transit_fast"])
                if rng.random() < params["transit_fast_p"]
                else rng.randint(*params["transit_tail"]))
            # The client is the sender; invoke time is when they issued
            # the payment, before transit. The response is recorded
            # when the system answers (commit ack / reject / lost).
            hist = PaymentHistory(
                client=p.sender, payment_id=p.payment_id,
                sender=p.sender, receiver=p.receiver, amount=p.amount,
                node_id=p.node_id, invoke_ms=p.at_ms)
            self.history.append(hist)
            self.engine.schedule(
                p.at_ms + transit,
                f"client->{p.node_id} {p.payment_id} "
                f"{p.sender}->{p.receiver} {p.amount} "
                f"(deadline {p.deadline_ms}ms)",
                lambda p=p, hist=hist: self._receive(
                    p.payment_id, p.sender, p.receiver, p.amount, p.node_id,
                    p.deadline_ms, hist),
            )

    def _build_reads(self) -> None:
        for r in self.reads:
            hist = ReadHistory(client=r.client, account=r.account,
                               node_id=r.node_id, invoke_ms=r.at_ms)
            self.history.append(hist)
            self.engine.schedule(
                r.at_ms,
                f"client read {r.account} balance via node {r.node_id}",
                lambda r=r, hist=hist: self._read(r, hist),
            )

    def _read(self, request: ReadRequest, hist: ReadHistory) -> str:
        if request.account not in ACCOUNTS:
            hist.response_ms = self.engine.now
            hist.status = "rejected"
            hist.detail = f"unknown account {request.account!r}"
            return f"read rejected: unknown account {request.account!r}"
        node = self.nodes[request.node_id]
        if node.paused:
            # Frozen node: the read queues and is answered on wake with
            # whatever state the node then has.
            name = (f"client read {request.account} balance via node "
                    f"{request.node_id} (queued during pause)")
            self._queue_if_paused(
                node, name, lambda: self._read(request, hist),
                "payment-queued-pause")
            return f"node {request.node_id} paused, read queued"
        self.features.add("balance-read")
        hist.response_ms = self.engine.now
        if not node.alive:
            self.features.add("read-rejected")
            hist.status = "lost"
            hist.detail = f"node {request.node_id} is down"
            return f"node {request.node_id} is down, read lost"
        if self.fixed:
            peers = self.reachable(node.node_id)
            if len(peers) < self.quorum:
                self.features.add("read-rejected")
                hist.status = "rejected"
                hist.detail = f"no quorum ({len(peers)}/{self.node_count} reachable)"
                return (f"no quorum ({len(peers)}/{self.node_count} reachable), "
                        f"read rejected safely")
            # Quorum read: catch the quorum up first (same WAL exchange
            # as the payment path), then answer. Any two quorums
            # intersect, so a previously committed payment cannot be
            # missing -- unless the intersecting copy is the corrupted
            # one: checksum-filtered catch-up then leaves a seq gap
            # in the union, and answering would show a balance that
            # silently omits a committed payment. Reject safely
            # instead; anti-entropy repairs the gap after the heal.
            missing = self._quorum_catch_up(peers)
            if missing:
                self.features.add("read-rejected")
                hist.status = "rejected"
                hist.detail = (f"quorum state incomplete "
                               f"(missing seq {missing})")
                return (f"quorum state incomplete (missing seq "
                        f"{missing}), read rejected safely")
            self.features.add("quorum-read")
            serving = peers[0]
            hist.detail = f"quorum read {len(peers)}/{self.node_count}"
        else:
            # Buggy read: whichever replica the client happened to ask,
            # however stale it is.
            serving = node
            hist.detail = "single-replica read"
        hist.status = "ok"
        hist.balance = serving.balances[request.account]
        hist.watermark = max((e.seq for e in serving.wal), default=0)
        hist.seen_payment_ids = tuple(sorted({
            e.payment_id for e in serving.wal
            if e.payment_id in serving.applied
            and request.account in (e.sender, e.receiver)}))
        # Stale = a payment committed before this read was invoked is
        # missing from the state the client was shown.
        if any(pid not in hist.seen_payment_ids
               for pid, entry in self.committed.items()
               if request.account in (entry.sender, entry.receiver)):
            self.features.add("stale-read")
        return (f"{request.account} balance {hist.balance} "
                f"(watermark {hist.watermark}, "
                f"{hist.detail})")

    def _quorum_catch_up(self, peers: list[Node]) -> list[int]:
        """Peers exchange WALs so every peer has applied every entry
        any of them has. Any two quorums intersect, so no committed
        entry can be missing from the union -- unless the only
        intersecting copy failed its checksum (disk corruption) and
        was filtered out. Returns the seq gaps in the union (see
        _quorum_missing_seqs), computed from the same scan: applying
        checksum-valid entries cannot change the union's seq set, so
        the gaps before catch-up are the gaps after it, and callers
        need not rescan every WAL to ask."""
        # Only checksum-valid entries are exchanged: a corrupted disk
        # copy must never spread to peers through catch-up. Its seq
        # is still evidence, though: a corrupted entry in a peer's
        # WAL proves that seq was committed, so it counts as
        # known-missing until a valid copy turns up in the union.
        union: dict[str, Entry] = {}
        known: set[int] = set()
        for peer in peers:
            known.update(peer.known_missing_seqs)
            for e in peer.wal:
                if e.checksum_ok():
                    union[e.payment_id] = e
                else:
                    known.add(e.seq)
        entries = sorted(union.values(), key=attrgetter("seq"))
        union_pids = union.keys()
        for peer in peers:
            # Set difference in C beats scanning every entry per peer
            # in Python; apply order (seq order) is unchanged.
            missing_pids = union_pids - peer.applied
            if missing_pids:
                for entry in entries:
                    if entry.payment_id in missing_pids:
                        peer.apply(entry, idempotent=True)
        return self._missing_seqs({e.seq for e in entries}, known)

    @staticmethod
    def _missing_seqs(valid_seqs: set[int],
                      known_seqs: set[int]) -> list[int]:
        """Committed seqs absent from the checksum-valid union.

        Seqs are assigned contiguously from 1 at commit, so every
        seq up to the highest one anyone in the quorum knows about
        -- valid in the union, corrupted in a peer's WAL, or
        remembered from a quarantine -- was committed. Any of those
        not in the valid union is a committed entry this quorum
        cannot see: deciding (balance check, balance read) from
        such state would silently omit that payment, so callers
        reject safely instead. The known-seqs term is what catches
        a trailing loss (highest seq, or an empty union): brutal
        seed 566 committed seq 1 on nodes {1,2}, node 2's copy was
        corrupted and quarantined on restart, node 1 was
        partitioned away, and the {0,2} quorum read answered a
        stale balance because an empty union looked like a short
        history rather than a lost entry."""
        horizon = max(valid_seqs | known_seqs, default=0)
        return [s for s in range(1, horizon + 1)
                if s not in valid_seqs]

    def _quorum_missing_seqs(self, peers: list[Node]) -> list[int]:
        """Seq gaps in the quorum's checksum-valid WAL union,
        counting corrupted/quarantined seqs peers know about (see
        _missing_seqs)."""
        valid: set[int] = set()
        known: set[int] = set()
        for peer in peers:
            known.update(peer.known_missing_seqs)
            for e in peer.wal:
                if e.checksum_ok():
                    valid.add(e.seq)
                else:
                    known.add(e.seq)
        return self._missing_seqs(valid, known)

    def _build_faults(self) -> None:
        # Fault schedule has its own RNG stream: it depends only on the
        # seed, never on how many payments the workload contains.
        sched = self.faults
        cut = sched["cut_node"]
        victim = sched["crash_node"]
        skews = sched["clock_skews"]
        self.engine.schedule(
            0, "clock skew offsets",
            lambda: self._announce_skew(skews, sched["synced_skews"]))
        minority = set(sched["partition_nodes"])
        if minority and sched.get("partition_enabled", True):
            label = (f"PARTITION node {cut} cut off"
                     if len(minority) == 1 else
                     f"PARTITION nodes {sorted(minority)} cut off "
                     f"(minority {len(minority)}/{self.node_count})")
            self.engine.schedule(sched["partition_start"], label,
                                 lambda: self._set_partition(minority))
            self.engine.schedule(sched["partition_heal"],
                                 "partition HEALS",
                                 lambda: self._set_partition(None))
        pause_node = sched["pause_node"]
        if sched.get("pause_enabled", True):
            self.engine.schedule(
                sched["pause_start"],
                f"PAUSE node {pause_node} freezes (long GC pause)",
                lambda: self._pause(pause_node, sched["pause_end"]))
            self.engine.schedule(
                sched["pause_end"], f"node {pause_node} WAKES from pause",
                lambda: self._wake(pause_node))
        if sched["corruption_enabled"]:
            self.engine.schedule(
                sched["corruption_at"],
                f"DISK CORRUPTION node {sched['corruption_node']} WAL",
                lambda: self._corrupt(sched["corruption_node"]))
        if sched.get("crash_enabled", True):
            self.engine.schedule(sched["crash_at"],
                                 f"crash node {victim}",
                                 lambda: self._crash(victim))
            self.engine.schedule(sched["restart_at"],
                                 f"restart node {victim}",
                                 lambda: self._restart(victim))
        # Final sync after everything settles (latest arrival ~650ms,
        # queued bursts and replication well before this; fault-window
        # overrides in targeted tests can push it later). A long chain
        # profile issues payments past the standard window (10ms per
        # link), so the sync also waits for the last payment to have
        # arrived and settled -- for standard workloads (last issue
        # <= ~610ms even under hunt retiming) this term stays under
        # 1500 and existing runs are unchanged.
        last_issue = max((p.at_ms for p in self.workload), default=0)
        sync_at = max(1500, sched["pause_end"] + 500,
                      sched["restart_at"] + 500,
                      sched["partition_heal"] + 500,
                      last_issue + 800)
        # Periodic anti-entropy gossip: reachable replicas exchange
        # missing entries every 100ms. Without it a buggy replica that
        # missed one replication message would stay stale forever,
        # which no real eventually-consistent system does; with it,
        # staleness is a window (partition, pause, crash) -- and the
        # history checker catches reads inside that window.
        gossip_at = 100
        while gossip_at < min(sync_at, 5000):
            self.engine.schedule(gossip_at, "anti-entropy gossip",
                                 self._gossip)
            gossip_at += 100
        self.engine.schedule(sync_at, "final sync (anti-entropy)", self._sync)

    def _gossip(self) -> str:
        if self.faults.get("replication_drop_all"):
            return "gossip dropped (fault override)"
        repaired = 0
        # Every node on the same side of a partition reaches the same
        # peer set, so its WAL union is the same set of entries --
        # repairing peers from it only copies entries already in the
        # union. Computing the union (and checksum-verifying every
        # WAL entry in it) once per peer set instead of once per node
        # removes most of gossip's cost; the repairs, their order,
        # and the count are unchanged.
        unions: dict[tuple[int, ...],
                     tuple[list[Entry], set[str]]] = {}
        for node in self.nodes:
            if not node.alive or node.paused:
                continue
            peers = self.reachable(node.node_id)
            key = tuple(peer.node_id for peer in peers)
            cached = unions.get(key)
            if cached is None:
                union = {e.payment_id: e for peer in peers
                         for e in peer.wal if e.checksum_ok()}
                entries = sorted(union.values(), key=attrgetter("seq"))
                cached = (entries, set(union))
                unions[key] = cached
            entries, union_pids = cached
            for peer in peers:
                missing_pids = union_pids - peer.applied
                if missing_pids:
                    for entry in entries:
                        if entry.payment_id in missing_pids:
                            peer.apply(entry, idempotent=True)
                            repaired += 1
        if repaired:
            self.features.add("anti-entropy-gossip")
        return f"gossip repaired {repaired} missing entries"

    def _announce_skew(self, skews: list[int],
                       synced_skews: list[int]) -> str:
        self.features.add("clock-skew")
        if any(abs(s) >= 150 for s in skews):
            self.features.add("clock-skew-large")
        return (f"raw offsets {skews}ms; "
                f"after sync (fixed mode) {synced_skews}ms")

    def _pause(self, node_id: int, until: int) -> str:
        self.features.add("node-paused")
        self.nodes[node_id].paused = True
        return f"node {node_id} frozen until t={until}ms, messages will queue"

    def _wake(self, node_id: int) -> str:
        node = self.nodes[node_id]
        node.paused = False
        queued = node.pause_queue
        node.pause_queue = []
        if queued:
            self.features.add("pause-wake-burst")
        # Burst delivery in arrival order, 1ms apart.
        for i, (name, action) in enumerate(queued):
            self.engine.schedule(self.engine.now + i, name, action)
        return f"node {node_id} awake, {len(queued)} queued messages burst out"

    def _queue_if_paused(self, node: Node, name: str,
                         action: Callable[[], str], feature: str) -> bool:
        """Queue a message for a frozen node. Returns True if queued."""
        if not node.paused:
            return False
        self.features.add(feature)
        self.engine.stats["queued"] += 1
        node.pause_queue.append((name, action))
        return True

    def _corrupt(self, node_id: int) -> str:
        """Flip one WAL entry's amount on one node's disk.

        The entry's checksum is left untouched, so it no longer matches
        the fields -- detectable by anyone who checks, invisible to
        anyone who does not.
        """
        node = self.nodes[node_id]
        if not node.wal:
            self.features.add("corruption-noop")
            return f"node {node_id} WAL empty, nothing to corrupt"
        rng = self.engine.rng_for("corruption")
        entry = node.wal[rng.randrange(len(node.wal))]
        old = entry.amount
        entry.amount = old + 500
        self.features.add("disk-corruption")
        self.engine.stats["corrupted"] += 1
        return (f"node {node_id} WAL entry {entry.payment_id} amount "
                f"{old} -> {entry.amount} on disk (checksum now stale)")

    def _crash(self, node_id: int) -> str:
        self.features.add("crash")
        self.engine.stats["crashes"] += 1
        if self.partition is not None:
            self.features.add("crash-during-partition")
        return self.nodes[node_id].crash()

    def _restart(self, node_id: int) -> str:
        node = self.nodes[node_id]
        self.features.add("restart-recovery" if node.wal else "restart-empty")
        message, corrupted = node.restart(verify_checksum=self.fixed)
        if corrupted and self.fixed:
            # Checksum caught the disk corruption: the bad entry was
            # quarantined, now fetch the true entry from peers.
            self.features.add("checksum-mismatch-detected")
            recovered = 0
            for bad in corrupted:
                true_entry = self.committed.get(bad.payment_id)
                if true_entry is None:
                    continue
                peers = [n for n in self.reachable(node_id)
                         if n is not node
                         and bad.payment_id in n.applied]
                if peers:
                    node.apply(true_entry, idempotent=True)
                    recovered += 1
            if recovered:
                self.features.add("corruption-recovered-from-peers")
            message += (f"; checksum mismatch detected, recovered "
                        f"{recovered}/{len(corrupted)} from peers")
        elif corrupted:
            # Buggy mode never checks: the corrupted amount was replayed
            # into balances and this replica now disagrees with the rest.
            self.features.add("corruption-replayed")
            message += (f"; replayed {len(corrupted)} corrupted entries "
                        f"unchecked")
        return message

    def _set_partition(self, partition: set[int] | None) -> str:
        if partition is None and self.partition is not None:
            self.features.add("partition-healed")
        self.partition = partition
        if partition:
            self.engine.stats["partitioned"] += 1
        return f"partition={partition}"

    # -- payment path --------------------------------------------------
    def _answer(self, hist: PaymentHistory, status: str,
                seq: int | None = None, detail: str = "") -> None:
        """Record what the client was told, and when."""
        hist.status = status
        hist.response_ms = self.engine.now
        hist.seq = seq
        hist.detail = detail

    def _receive(self, pid: str, sender: str, receiver: str, amount: int,
                 node_id: int, deadline_ms: int,
                 hist: PaymentHistory) -> str:
        # Input validation, same in both modes: a malformed payment is
        # rejected cleanly and never reaches the ledger. (A negative
        # amount would otherwise run the transfer backwards and create
        # money for the sender; an unknown account used to crash.)
        invalid = None
        if amount <= 0:
            invalid = f"amount must be positive, got {amount}"
        elif sender not in ACCOUNTS or receiver not in ACCOUNTS:
            invalid = f"unknown account {sender!r}->{receiver!r}"
        elif sender == receiver:
            invalid = "self-payment is not allowed"
        if invalid is not None:
            self.rejected += 1
            self._answer(hist, "rejected", detail=f"invalid: {invalid}")
            return f"invalid payment rejected: {invalid}"
        node = self.nodes[node_id]
        if node.paused:
            # Frozen node: the message queues and is only seen on wake,
            # by which time it may be expired and the world has moved on.
            name = (f"client->{node_id} {pid} {sender}->{receiver} "
                    f"{amount} (queued during pause)")
            self._queue_if_paused(
                node, name,
                lambda: self._receive(pid, sender, receiver, amount,
                                      node_id, deadline_ms, hist),
                "payment-queued-pause")
            return f"node {node_id} paused, payment queued"
        self.features.add("payment-received")
        if pid in self._seen_pids:
            self.features.add("duplicate-payment-received")
        self._seen_pids.add(pid)
        if amount >= 700:
            self.features.add("big-payment")
        if self.partition is not None:
            self.features.add("partition-payment")
            self.features.add("partitioned-node-payment"
                              if node_id in self.partition
                              else "majority-side-payment")
        if not node.alive:
            self.features.add("node-down-reject")
            self.rejected += 1
            self._answer(hist, "lost", detail=f"node {node_id} is down")
            return f"node {node_id} is down, payment lost"
        if self.fixed:
            return self._receive_fixed(pid, sender, receiver, amount, node,
                                       deadline_ms, hist)
        return self._receive_buggy(pid, sender, receiver, amount, node,
                                   deadline_ms, hist)

    def _receive_fixed(self, pid, sender, receiver, amount, node,
                       deadline_ms: int, hist: PaymentHistory) -> str:
        peers = self.reachable(node.node_id)
        if len(peers) < self.quorum:
            self.features.add("quorum-reject")
            self.rejected += 1
            self._answer(hist, "rejected",
                         detail=f"no quorum ({len(peers)}/{self.node_count} reachable)")
            return (f"no quorum ({len(peers)}/{self.node_count} reachable), "
                    f"rejected safely")
        if pid in self.committed:
            self.features.add("duplicate-ignored")
            self._answer(hist, "duplicate-ignored",
                         seq=self.committed[pid].seq,
                         detail="idempotency key")
            return "duplicate ignored (idempotency key)"
        # Expiry from the quorum's time interval, never one clock: each
        # synced reading is within the level's synced-skew bound of
        # true time (20ms at normal intensity, wider when brutal), so
        # true time lies in [latest reading - bound,
        # earliest reading + bound]. Commit only if even the latest
        # possible true time is before the deadline; if the interval
        # straddles the deadline, reject safely rather than guess.
        readings = [peer.local_now(self.engine.now, synced=True)
                    for peer in peers]
        earliest = max(readings) - self.synced_skew_bound
        latest = min(readings) + self.synced_skew_bound
        if latest > deadline_ms:
            self.rejected += 1
            self.engine.stats["expiry_rejected"] += 1
            if earliest > deadline_ms:
                self.features.add("expiry-reject-quorum")
                self._answer(hist, "rejected", detail="expired (quorum)")
                return (f"expired: quorum time interval "
                        f"[{earliest},{latest}] past deadline {deadline_ms}")
            self.features.add("expiry-uncertain-reject")
            self._answer(hist, "rejected",
                         detail="expiry uncertain (quorum interval)")
            return (f"expiry uncertain: quorum time interval "
                    f"[{earliest},{latest}] straddles deadline "
                    f"{deadline_ms}, rejected safely")
        # Quorum catch-up: peers exchange WALs before deciding, so the
        # balance check sees every previously committed entry. Any two
        # quorums intersect, so no committed entry can be missing here.
        # (Checking the "most applied" node's balance alone would be a
        # stale-read bug: it can miss the one entry that drained the
        # account while having applied many others.)
        missing = self._quorum_catch_up(peers)
        # Same seq-gap guard as the quorum read: if the union is
        # missing a committed entry (its intersecting copy was
        # corrupted), the balance check below would decide from
        # state that silently omits that payment -- an overdraft
        # waiting to happen. Reject safely; gossip/sync repairs.
        if missing:
            self.features.add("quorum-reject")
            self.rejected += 1
            self._answer(hist, "rejected",
                         detail=f"quorum state incomplete "
                                f"(missing seq {missing})")
            return (f"quorum state incomplete (missing seq "
                    f"{missing}), rejected safely")
        leader = peers[0]
        if leader.balances[sender] < amount:
            self.features.add("insufficient-reject")
            self.rejected += 1
            self._answer(hist, "rejected",
                         detail=f"insufficient balance "
                                f"{leader.balances[sender]}")
            return f"rejected, {sender} balance {leader.balances[sender]} < {amount}"
        self._seq += 1
        entry = Entry(self._seq, pid, sender, receiver, amount)
        self.committed[pid] = entry
        if self.engine.now > deadline_ms:  # interval check forbids this
            self.features.add("expired-committed")
            self.expired_committed.append(pid)
        for peer in peers:
            peer.apply(entry, idempotent=True)
        self.features.add("payment-committed")
        self.features.add(f"quorum-{len(peers)}")
        if self.partition is not None:
            self.features.add("commit-during-partition")
        # Ack only now: quorum committed, seq assigned, entry durable
        # on the quorum's WALs. That is what ack honesty means.
        self._answer(hist, "committed", seq=entry.seq,
                     detail=f"quorum {len(peers)}/{self.node_count}")
        return (f"committed with quorum {len(peers)}/"
                f"{self.node_count} (seq {entry.seq})")

    def _receive_buggy(self, pid, sender, receiver, amount, node,
                       deadline_ms: int, hist: PaymentHistory) -> str:
        # Bug 1: check now, debit later. Bug 2: no idempotency.
        # Bug 3: any node accepts alone, partition or not.
        # Bug 4: expiry decided by this node's own skewed clock. A clock
        # running behind accepts payments that already expired; a clock
        # running ahead rejects payments that are still valid.
        local_now = node.local_now(self.engine.now, synced=False)
        truly_expired = self.engine.now > deadline_ms
        if local_now > deadline_ms:
            self.features.add("expiry-reject-local-clock")
            if not truly_expired:
                self.features.add("valid-rejected-skew")
            self.rejected += 1
            self.engine.stats["expiry_rejected"] += 1
            self._answer(hist, "rejected",
                         detail="expired by local clock")
            return (f"rejected as expired by local clock "
                    f"(local {local_now}ms, deadline {deadline_ms}ms, "
                    f"skew {node.clock_skew_ms:+d}ms)")
        if truly_expired:
            self.features.add("expired-accepted-skew")
            self.engine.stats["expired_accepted"] += 1
        if node.balances[sender] < amount:
            self.features.add("insufficient-reject")
            self.rejected += 1
            self._answer(hist, "rejected",
                         detail=f"insufficient local balance "
                                f"{node.balances[sender]}")
            return f"rejected, local balance {node.balances[sender]} < {amount}"
        # This payment's own RNG: its delay/duplicate fate is decided by
        # (seed, payment_id) alone, so shrinking other payments out of
        # the workload cannot change what happens to this one.
        rng = self.engine.rng_for(f"payment:{pid}")
        delay = rng.randint(*self.fault_params["debit_delay"])
        # The client is answered when the debit lands (settlement
        # confirmation), not at approval -- so the history ack below
        # is recorded in _buggy_apply, with the seq assigned there.
        self.engine.after(
            delay, f"node {node.node_id} debits {pid}",
            lambda: self._buggy_apply(pid, sender, receiver, amount, node, 0,
                                      truly_expired, hist),
        )
        # The network may also deliver this payment a second time.
        if rng.random() < self.fault_params["duplicate_p"]:
            self.features.add("duplicate-delivered")
            self.engine.stats["duplicated"] += 1
            self.engine.after(
                delay + rng.randint(1, 20),
                f"node {node.node_id} debits {pid} (duplicate delivery)",
                lambda: self._buggy_apply(pid, sender, receiver, amount,
                                          node, 1, truly_expired),
            )
        return f"approved on local balance {node.balances[sender]}, debit in {delay}ms"

    def _buggy_apply(self, pid, sender, receiver, amount, node,
                     apply_index: int, truly_expired: bool = False,
                     hist: PaymentHistory | None = None) -> str:
        if node.paused:
            # The debit itself freezes with the node and bursts out on
            # wake, acting on the stale approval from before the pause.
            self._queue_if_paused(
                node, f"node {node.node_id} debits {pid} (queued in pause)",
                lambda: self._buggy_apply(pid, sender, receiver, amount,
                                          node, apply_index, truly_expired,
                                          hist),
                "debit-queued-pause")
            return f"node {node.node_id} paused, debit queued"
        if not node.alive:
            self.features.add("debit-lost-node-down")
            if hist is not None:
                self._answer(hist, "lost",
                             detail=f"node {node.node_id} down at debit")
            return f"node {node.node_id} down, debit lost"
        self._seq += 1
        entry = Entry(self._seq, pid, sender, receiver, amount)
        self.committed.setdefault(pid, entry)
        if hist is not None:
            # Settlement ack: the debit landed on this one node. No
            # quorum was consulted -- the history checker judges what
            # that means for the customer's later reads.
            self._answer(hist, "committed", seq=entry.seq,
                         detail=f"single node {node.node_id}, no quorum")
        if truly_expired:
            self.features.add("expired-committed")
            self.expired_committed.append(pid)
        result = node.apply(entry, idempotent=False)
        self.features.add("payment-committed")
        if self.partition is not None:
            self.features.add("commit-during-partition")
        # Best-effort replication: messages can be dropped. Each
        # (payment, apply, peer) decision has its own RNG, so which
        # peers happen to be reachable cannot shift another peer's fate.
        # Messages are sent to every peer on this side of a partition,
        # even a paused or down one -- a paused peer queues them and
        # they burst in on wake, acting on stale state.
        for peer in self.nodes:
            if peer is node:
                continue
            if self.partition is not None and \
                    (node.node_id in self.partition) != \
                    (peer.node_id in self.partition):
                continue
            rng = self.engine.rng_for(
                f"payment:{pid}:apply:{apply_index}:replicate:{peer.node_id}")
            # Fault override for targeted tests: drop every replication
            # message, so replicas stay stale until final sync.
            if self.faults.get("replication_drop_all") or \
                    rng.random() < self.fault_params["replication_drop_p"]:
                self.features.add("replication-dropped")
                self.engine.stats["dropped"] += 1
                continue
            delay = rng.randint(*self.fault_params["replication_delay"])
            self.engine.after(
                delay, f"replicate {pid} -> node {peer.node_id}",
                lambda peer=peer, entry=entry: self._replicate(peer, entry),
            )
        return result

    def _replicate(self, peer, entry) -> str:
        if peer.paused:
            self._queue_if_paused(
                peer,
                f"replicate {entry.payment_id} -> node {peer.node_id} "
                f"(queued in pause)",
                lambda: self._replicate(peer, entry),
                "replication-queued-pause")
            return f"peer {peer.node_id} paused, replication queued"
        if not peer.alive:
            self.features.add("replication-lost-peer-down")
            return "peer down, replication lost"
        result = peer.apply(entry, idempotent=False)
        self.features.add("duplicate-ignored"
                          if result.startswith("duplicate")
                          else "replication-delivered")
        return result

    def _sync(self) -> str:
        """Anti-entropy: every live node learns every committed entry."""
        entries = sorted(self.committed.values(), key=attrgetter("seq"))
        notes = []
        for node in self.nodes:
            if self.fixed:
                # WAL scrub: a corrupted on-disk copy that never went
                # through a restart is still caught by its checksum and
                # replaced with the committed entry.
                for bad in [e for e in node.wal if not e.checksum_ok()]:
                    self.features.add("checksum-mismatch-detected")
                    node.discard_wal_entry(bad)
                    # Same quarantine memory as restart: until a
                    # valid copy is back on disk (append_wal clears
                    # it), this seq is known-missing.
                    node.known_missing_seqs.add(bad.seq)
                    true_entry = self.committed.get(bad.payment_id)
                    if true_entry is not None and \
                            not node.has_wal_entry(true_entry):
                        node.append_wal(true_entry.copy())
                        self.features.add("corruption-recovered-from-peers")
                    elif any(e.seq == bad.seq and e.checksum_ok()
                             for e in node.wal):
                        node.known_missing_seqs.discard(bad.seq)
            if not node.alive:
                # Same restart path as the scheduled restart, checksum
                # verification included; sync below then repairs any
                # quarantined entry from the committed set.
                self._restart(node.node_id)
            for entry in entries:
                if entry.payment_id not in node.applied:
                    self.features.add("sync-repaired")
                    node.apply(entry, idempotent=True)
            notes.append(f"node{node.node_id}={node.balances}")
        return "; ".join(notes)

    # -- run + verdict -------------------------------------------------
    def _observe(self) -> None:
        """Coverage observed after every event (divergence is transient:
        replicas may disagree mid-run and still converge by the end).

        Runs per event, so it stays O(nodes): balance dicts compare
        in C, min() scans values in C, and double-apply reads the
        node's maintained max_apply_count instead of scanning every
        count. Same features as the snapshot-tuple version.
        """
        distinct: list[dict[str, int]] = []
        for node in self.nodes:
            balances = node.balances
            if balances not in distinct:
                distinct.append(balances)
            if min(balances.values()) < 0:
                self.features.add("negative-balance")
            if node.max_apply_count > 1:
                self.features.add("double-apply")
        if len(distinct) > 1:
            self.features.add("replica-divergence")
        if len(distinct) >= 3:
            self.features.add("divergence-3way")

    def run(self) -> dict:
        self.engine.run(after_each=self._observe)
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
            for entry in node.wal:
                if not entry.checksum_ok():
                    problems.append(
                        f"node {node.node_id}: WAL entry "
                        f"{entry.payment_id} checksum mismatch "
                        f"(disk corruption undetected)")
        for pid in sorted(set(self.expired_committed)):
            problems.append(
                f"expired payment {pid} committed after its deadline")
        snapshots = [tuple(sorted(n.balances.items())) for n in self.nodes]
        if len(set(snapshots)) != 1:
            self.features.add("convergence-failure")
            problems.append("replicas did not converge to the same balances")
        else:
            self.features.add("converged")
        # Client history: what the customer was told must be true.
        # Requests still unanswered at end of run are lost.
        for entry in self.history:
            if entry.status == "pending":
                entry.status = "lost"
                entry.detail = "no response by end of run"
        max_apply_count: dict[str, int] = {}
        for node in self.nodes:
            for pid, count in node.apply_count.items():
                max_apply_count[pid] = max(
                    max_apply_count.get(pid, 0), count)
        history_problems = check_history(
            self.history,
            {pid: e.seq for pid, e in self.committed.items()},
            max_apply_count,
            START_BALANCE)
        if history_problems:
            self.features.add("history-violation")
            problems.extend(f"history: {p}" for p in history_problems)
        reads = [e for e in self.history if isinstance(e, ReadHistory)]
        return {
            "mode": self.mode,
            "seed": self.engine.seed,
            "nodes": self.node_count,
            "quorum": self.quorum,
            "profile": self.profile,
            "intensity": self.intensity,
            "ok": not problems,
            "problems": problems,
            "history_problems": history_problems,
            "history": {
                "payments": len(self.history) - len(reads),
                "reads": len(reads),
                "reads_ok": sum(1 for r in reads if r.status == "ok"),
            },
            "committed": len(self.committed),
            "rejected": self.rejected,
            "trace_hash": self.engine.trace_hash(),
            "stats": self.engine.stats,
            "features": sorted(self.features),
            "faults": {
                "partition_nodes": self.faults["partition_nodes"],
                "partition_enabled":
                    self.faults.get("partition_enabled", True),
                "crash_enabled": self.faults.get("crash_enabled", True),
                "pause_enabled": self.faults.get("pause_enabled", True),
                "corruption_enabled":
                    self.faults.get("corruption_enabled", False),
                "clock_skews": self.faults["clock_skews"],
                "pause_node": self.faults["pause_node"],
                "pause_window": [self.faults["pause_start"],
                                 self.faults["pause_end"]],
                "corruption_node": self.faults["corruption_node"],
                "corruption_at": self.faults["corruption_at"],
            },
            "final_balances": self.nodes[0].balances,
        }

"""SDK: run YOUR OWN Python service inside the Software Time Machine.

Write a service as a plain class. Each public method is a handler that
receives a context first, then the operation's arguments::

    class Counter:
        def __init__(self):
            self.n = 0
        def inc(self, ctx):
            self.n += 1
            return self.n

    from sdk import Machine, Op, search

    workload = [Op("inc", at_ms=i * 10) for i in range(30)]
    def no_lost_increments(replicas, history):
        acked = {h["op_id"] for h in history if h["status"] == "ok"}
        if any(r.n != len(acked) for r in replicas):
            return f"replicas {[r.n for r in replicas]} != {len(acked)} acked"
    result = Machine(Counter, nodes=3, seed=0).run(workload, [no_lost_increments])
    found = search(Counter, workload, [no_lost_increments], seeds=200)

The machine runs N replicas of your service and delivers client
operations as messages through the deterministic engine, injecting
faults from the seed: network delay, dropped messages, duplicate
delivery, a network partition that later heals, a long node pause
(messages queue and burst out on wake), and crash/restart.

Crash/restart and disk: after every successful handler the machine
persists a snapshot of the replica to its simulated disk. On restart a
fresh instance is created and the snapshot is restored. By default the
snapshot is a deep copy of ``__dict__``; implement ``snapshot()`` /
``restore(state)`` on your service to control exactly what survives
(e.g. exclude volatile caches).

Context (``ctx``) given to every handler:

- ``ctx.now()`` -- virtual time in ms. Never use the wall clock.
- ``ctx.node_id`` -- which replica is running this handler.
- ``ctx.request_id`` / ``ctx.client`` -- identity of the client
  operation being delivered (use ``request_id`` as an idempotency key).
  ``None`` for replica-to-replica messages and timers.
- ``ctx.rng(label)`` -- a seeded ``random.Random`` stream, stable per
  (seed, node, label). Never use the global ``random`` module.
- ``ctx.send(node, method, *args)`` -- async message to another replica,
  subject to delay/drop/duplicate/partition faults.
- ``ctx.query(node, method, *args)`` -- synchronous RPC to another
  replica; raises :class:`NodeUnavailable` if the peer is down, paused,
  partitioned away, or the message is dropped. This is how a service
  implements quorum reads/writes.
- ``ctx.reachable_peers()`` -- node ids currently reachable (alive, not
  paused, same side of any partition), including self.
- ``ctx.after(delay_ms, method, *args)`` -- local timer on this replica
  (for gossip / anti-entropy loops). Timers stop at the run horizon.

A service may define ``on_start(ctx)``; it is called on every replica
at virtual time 0 (schedule your first gossip timer there).

Invariants are functions ``fn(replicas, history) -> problem | None``
checked at the end of the run. ``history`` is the client-visible record:
one dict per delivered/lost operation with op_id, client, method, args,
node, invoke_at, response_at, status ("ok" / "lost" / "error") and
result. Temporal properties (read-your-writes, no stale reads) are
checked against the history; state properties against the replicas.

Determinism: same seed + same workload -> identical trace and trace
hash. All randomness comes from seeded streams derived from the seed.

Honest scope: this is single-process deterministic simulation of
Python services written against this API. It is not a hypervisor and
cannot run arbitrary binaries or unmodified production code -- the
service must use ctx for time, randomness, and messaging.
"""

from __future__ import annotations

import copy
import random
from dataclasses import dataclass, field
from typing import Any, Callable

from engine import Engine, derive_seed


class NodeUnavailable(Exception):
    """Raised by ctx.query when the peer cannot be reached."""


@dataclass
class Op:
    """One client operation: call ``method(*args)`` at ``at_ms``.

    ``node=None`` lets the seed route it to a replica; set ``node`` to
    pin it. ``client`` names the caller in the history.
    """

    method: str
    args: tuple = ()
    at_ms: int = 0
    client: str = "client"
    node: int | None = None


@dataclass
class Faults:
    """Fault model. Defaults: a bit of everything, windows derived
    from the seed and healed well before the run horizon."""

    delay_ms: tuple[int, int] = (1, 30)
    drop_p: float = 0.05
    duplicate_p: float = 0.05
    partition: bool = True   # one node cut off, then heals
    pause: bool = True       # one node freezes, messages queue
    crash: bool = True       # one node crashes and restarts from disk

    def __post_init__(self) -> None:
        for name in ("drop_p", "duplicate_p"):
            value = getattr(self, name)
            if not 0.0 <= value <= 1.0:
                raise ValueError(f"{name} must be in [0, 1], got {value}")
        lo, hi = self.delay_ms
        if lo < 0 or hi < lo:
            raise ValueError(
                f"delay_ms must be (lo, hi) with 0 <= lo <= hi, "
                f"got {self.delay_ms}")


@dataclass
class Result:
    ok: bool
    problems: list[str]
    history: list[dict]
    trace: list[str]
    trace_hash: str
    features: list[str]
    replicas: list[Any]
    seed: int
    stats: dict = field(default_factory=dict)


@dataclass
class SearchResult:
    seed: int | None          # first failing seed, or None
    result: Result | None     # the failing run
    searched: int             # how many seeds were tried
    _replay: Callable[[], Result] | None = field(default=None, repr=False)

    def replay(self) -> Result:
        """Re-run the failing seed; trace hash must match exactly."""
        if self._replay is None:
            raise ValueError("no failing seed to replay")
        return self._replay()


class Service:
    """Optional base class. Plain classes work too; subclassing only
    documents the snapshot/restore hooks."""

    def snapshot(self) -> Any:
        return copy.deepcopy(self.__dict__)

    def restore(self, state: Any) -> None:
        self.__dict__ = copy.deepcopy(state)


class Context:
    """The ``ctx`` handed to every handler. See module docstring."""

    def __init__(self, machine: "Machine", node_id: int,
                 request_id: int | None, client: str | None) -> None:
        self._machine = machine
        self.node_id = node_id
        self.request_id = request_id
        self.client = client

    def now(self) -> int:
        return self._machine.engine.now

    def rng(self, label: str) -> random.Random:
        return self._machine._rng_stream(self.node_id, label)

    def send(self, node: int, method: str, *args: Any) -> None:
        self._machine._send(self.node_id, node, method, args)

    def query(self, node: int, method: str, *args: Any) -> Any:
        return self._machine._query(self.node_id, node, method, args)

    def reachable_peers(self) -> list[int]:
        return self._machine._reachable(self.node_id)

    def after(self, delay_ms: int, method: str, *args: Any) -> None:
        if delay_ms < 0:
            raise ValueError(f"delay_ms must be >= 0, got {delay_ms}")
        self._machine._timer(self.node_id, delay_ms, method, args)


@dataclass
class _Node:
    service: Any
    disk: Any = None
    alive: bool = True
    paused_until: int = -1


class Machine:
    """Run N replicas of a service under deterministic faults.

    ``service_factory`` is called once per replica (and again on every
    restart, before the disk snapshot is restored), so it must return
    a fresh instance: pass the class itself or a lambda.
    """

    def __init__(self, service_factory: Callable[[], Any], nodes: int = 3,
                 seed: int = 0, faults: Faults | None = None) -> None:
        if nodes < 1:
            raise ValueError("nodes must be >= 1")
        self.factory = service_factory
        self.node_count = nodes
        self.seed = seed
        self.faults = faults or Faults()
        self.engine = Engine(seed)
        self._partition: set[int] | None = None
        self._history: list[dict] = []
        self._problems: list[str] = []
        self._features: set[str] = set()
        self._nodes = [_Node(factory()) for factory in
                       [service_factory] * nodes]
        for node_id, node in enumerate(self._nodes):
            node.disk = self._snapshot_or_problem(node_id, node.service)
        self._rng_streams: dict[tuple[int, str], random.Random] = {}
        self._msg_counter = 0
        self._query_counter: dict[tuple[int, int, str], int] = {}

    # -- public --------------------------------------------------------
    def run(self, workload: list[Op],
            invariants: list[Callable] | None = None,
            settle_ms: int = 1000) -> Result:
        """Deliver ``workload``, let the system settle for ``settle_ms``
        past the last operation (gossip/repair window), then check
        ``invariants`` against final replicas + client history."""
        self._schedule_faults()
        for i, op in enumerate(workload):
            if op.node is not None and not 0 <= op.node < self.node_count:
                raise ValueError(
                    f"op-{i} {op.method}: node {op.node} out of range "
                    f"0..{self.node_count - 1}")
            node = op.node
            if node is None:
                node = self.engine.rng_for(f"op:{i}:route").randrange(
                    self.node_count)
            self.engine.schedule(
                op.at_ms, f"client {op.client} op-{i} {op.method} -> node {node}",
                lambda i=i, op=op, node=node: self._deliver_client(i, op, node))
        for node_id in range(self.node_count):
            if hasattr(self._nodes[node_id].service, "on_start"):
                self.engine.schedule(
                    0, f"node {node_id} on_start",
                    lambda node_id=node_id: self._call(
                        node_id, "on_start", (), None, None))
        horizon = max((op.at_ms for op in workload), default=0) + settle_ms
        self.engine.run(until=horizon)
        problems = list(self._problems)
        replicas = [node.service for node in self._nodes]
        for invariant in invariants or []:
            try:
                found = invariant(replicas, self._history)
            except Exception as exc:  # invariant itself blew up
                found = f"invariant {invariant.__name__} raised {exc!r}"
            if found:
                problems.extend([found] if isinstance(found, str) else found)
                self._features.add("invariant-failure")
        return Result(
            ok=not problems, problems=problems, history=self._history,
            trace=list(self.engine.trace),
            trace_hash=self.engine.trace_hash(),
            features=sorted(self._features), replicas=replicas,
            seed=self.seed, stats=dict(self.engine.stats))

    # -- fault schedule --------------------------------------------------
    def _schedule_faults(self) -> None:
        f = self.faults
        rng = self.engine.rng_for("faults")
        if f.partition and self.node_count > 1:
            cut = rng.randrange(self.node_count)
            start, heal = rng.randint(50, 150), rng.randint(300, 450)
            self.engine.schedule(start, f"PARTITION node {cut} cut off",
                                 lambda: self._set_partition({cut}))
            self.engine.schedule(heal, "partition HEALS",
                                 lambda: self._set_partition(None))
        if f.pause:
            victim = rng.randrange(self.node_count)
            start, length = rng.randint(80, 250), rng.randint(80, 160)
            self.engine.schedule(start, f"PAUSE node {victim} for {length}ms",
                                 lambda v=victim, length=length:
                                 self._pause(v, length))
        if f.crash:
            victim = rng.randrange(self.node_count)
            at = rng.randint(100, 300)
            back = at + rng.randint(60, 160)
            self.engine.schedule(at, f"CRASH node {victim}",
                                 lambda v=victim: self._crash(v))
            self.engine.schedule(back, f"RESTART node {victim}",
                                 lambda v=victim: self._restart(v))

    def _set_partition(self, partition: set[int] | None) -> str:
        self._partition = partition
        self._features.add("partition" if partition else "partition-heal")
        return f"partition={partition}"

    def _pause(self, node_id: int, length: int) -> str:
        node = self._nodes[node_id]
        node.paused_until = max(node.paused_until, self.engine.now + length)
        self._features.add("pause")
        return f"node {node_id} frozen until t={node.paused_until}ms"

    def _crash(self, node_id: int) -> str:
        self._nodes[node_id].alive = False
        self.engine.stats["crashes"] += 1
        self._features.add("crash")
        return f"node {node_id} down; disk snapshot kept"

    def _restart(self, node_id: int) -> str:
        node = self._nodes[node_id]
        node.service = self.factory()
        try:
            self._restore(node.service, node.disk)
        except Exception as exc:
            # A raising restore() must not crash the machine either:
            # record it, and the node comes up with fresh state.
            self._problems.append(
                f"restore on node {node_id} raised {exc!r}; "
                f"node restarted with fresh state")
            self._features.add("handler-error")
        node.alive = True
        node.paused_until = -1
        self._features.add("restart")
        # A restarted service gets on_start again (re-arm gossip etc.).
        if hasattr(node.service, "on_start"):
            self.engine.after(0, f"node {node_id} on_start (after restart)",
                              lambda: self._call(node_id, "on_start", (),
                                                 None, None))
        return f"node {node_id} restored from disk snapshot"

    # -- snapshot / restore ----------------------------------------------
    @staticmethod
    def _snapshot(service: Any) -> Any:
        if hasattr(service, "snapshot"):
            return copy.deepcopy(service.snapshot())
        return copy.deepcopy(service.__dict__)

    def _snapshot_or_problem(self, node_id: int, service: Any) -> Any:
        """Snapshot for disk. A service whose snapshot() raises must
        not crash the machine: the failure is recorded as a problem
        (the run is not ok) and the previous disk state is kept."""
        try:
            return self._snapshot(service)
        except Exception as exc:
            self._problems.append(
                f"snapshot on node {node_id} raised {exc!r}; "
                f"disk state not updated")
            self._features.add("handler-error")
            return self._nodes[node_id].disk

    @staticmethod
    def _restore(service: Any, state: Any) -> None:
        if hasattr(service, "restore"):
            service.restore(copy.deepcopy(state))
        else:
            service.__dict__ = copy.deepcopy(state)

    # -- delivery ----------------------------------------------------------
    def _reachable(self, from_node: int) -> list[int]:
        out = []
        for node_id, node in enumerate(self._nodes):
            if not node.alive or self.engine.now < node.paused_until:
                continue
            if self._partition is not None and (
                    (from_node in self._partition)
                    != (node_id in self._partition)):
                continue
            out.append(node_id)
        return out

    def _call(self, node_id: int, method: str, args: tuple,
              request_id: int | None, client: str | None) -> Any:
        node = self._nodes[node_id]
        handler = getattr(node.service, method, None)
        if handler is None:
            raise AttributeError(
                f"service has no handler {method!r} (node {node_id})")
        ctx = Context(self, node_id, request_id, client)
        result = handler(ctx, *args)
        # Persist after handler; a raising snapshot() is a recorded
        # problem, not a machine crash, and the handler result stands.
        node.disk = self._snapshot_or_problem(node_id, node.service)
        return result

    def _deliver_client(self, op_id: int, op: Op, node_id: int) -> str:
        self._features.add("client-op")
        rng = self.engine.rng_for(f"op:{op_id}:network")
        if rng.random() < self.faults.drop_p:
            self.engine.stats["dropped"] += 1
            self._features.add("dropped-message")
            self._record(op_id, op, node_id, "lost", None)
            return "message DROPPED, client got no response"
        copies = 1
        if rng.random() < self.faults.duplicate_p:
            copies = 2
            self.engine.stats["duplicated"] += 1
            self._features.add("duplicate-delivery")
        delay = rng.randint(*self.faults.delay_ms)
        for copy_no in range(copies):
            at = self.engine.now + delay + copy_no * rng.randint(1, 20)
            self.engine.schedule(
                at, f"deliver op-{op_id} {op.method} -> node {node_id}"
                    + (" (duplicate)" if copy_no else ""),
                lambda: self._handle_client(op_id, op, node_id))
        return f"in flight, delay {delay}ms" + (", duplicated" if copies > 1 else "")

    def _handle_client(self, op_id: int, op: Op, node_id: int) -> str:
        node = self._nodes[node_id]
        if not node.alive:
            self._record(op_id, op, node_id, "lost", None)
            return f"node {node_id} is down, op-{op_id} lost"
        if self.engine.now < node.paused_until:
            wake = node.paused_until
            self.engine.schedule(
                wake, f"deliver op-{op_id} {op.method} -> node {node_id} (after pause)",
                lambda: self._handle_client(op_id, op, node_id))
            self._features.add("pause-queue")
            return f"node {node_id} paused, queued until t={wake}ms"
        try:
            result = self._call(node_id, op.method, op.args, op_id, op.client)
        except Exception as exc:
            self._record(op_id, op, node_id, "error", repr(exc))
            self._problems.append(
                f"op-{op_id} {op.method} on node {node_id} raised {exc!r}")
            self._features.add("handler-error")
            return f"handler raised {exc!r}"
        self._record(op_id, op, node_id, "ok", result)
        return f"op-{op_id} -> {result!r}"

    def _record(self, op_id: int, op: Op, node_id: int,
                status: str, result: Any) -> None:
        self._history.append({
            "op_id": op_id, "client": op.client, "method": op.method,
            "args": op.args, "node": node_id, "invoke_at": op.at_ms,
            "response_at": self.engine.now, "status": status,
            "result": result})

    def _send(self, from_node: int, to_node: int, method: str,
              args: tuple) -> None:
        self._features.add("replica-message")
        self._msg_counter += 1
        msg = self._msg_counter
        rng = self.engine.rng_for(f"msg:{msg}:{from_node}->{to_node}:{method}")
        if self._partition is not None and (
                (from_node in self._partition) != (to_node in self._partition)):
            self.engine.stats["dropped"] += 1
            self._features.add("partition-drop")
            self.engine.trace.append(
                f"t={self.engine.now:>5}ms  send {method} {from_node}->{to_node}"
                f"                            DROPPED by partition")
            return
        if rng.random() < self.faults.drop_p:
            self.engine.stats["dropped"] += 1
            self._features.add("dropped-message")
            return
        copies = 2 if rng.random() < self.faults.duplicate_p else 1
        if copies > 1:
            self.engine.stats["duplicated"] += 1
            self._features.add("duplicate-delivery")
        for copy_no in range(copies):
            delay = rng.randint(*self.faults.delay_ms) + copy_no * rng.randint(1, 20)
            self.engine.after(
                delay, f"deliver {method} {from_node}->{to_node}"
                       + (" (duplicate)" if copy_no else ""),
                lambda: self._handle_replica(to_node, method, args))

    def _handle_replica(self, node_id: int, method: str, args: tuple) -> str:
        node = self._nodes[node_id]
        if not node.alive:
            return f"node {node_id} down, {method} lost"
        if self.engine.now < node.paused_until:
            wake = node.paused_until
            self.engine.schedule(
                wake, f"deliver {method} -> node {node_id} (after pause)",
                lambda: self._handle_replica(node_id, method, args))
            self._features.add("pause-queue")
            return f"node {node_id} paused, queued until t={wake}ms"
        try:
            result = self._call(node_id, method, args, None, None)
        except Exception as exc:
            self._problems.append(
                f"replica message {method} on node {node_id} raised {exc!r}")
            self._features.add("handler-error")
            return f"handler raised {exc!r}"
        return f"{method} -> {result!r}"

    def _timer(self, node_id: int, delay_ms: int, method: str,
               args: tuple) -> None:
        self.engine.after(
            delay_ms, f"timer {method} on node {node_id}",
            lambda: self._handle_replica(node_id, method, args))

    def _query(self, from_node: int, to_node: int, method: str,
               args: tuple) -> Any:
        self._features.add("query")
        if to_node not in self._reachable(from_node):
            self._features.add("query-unavailable")
            raise NodeUnavailable(
                f"node {to_node} unreachable from node {from_node}")
        if to_node != from_node:
            key = (from_node, to_node, method)
            occurrence = self._query_counter.get(key, 0)
            self._query_counter[key] = occurrence + 1
            rng = self.engine.rng_for(
                f"query:{from_node}->{to_node}:{method}:{occurrence}")
            if rng.random() < self.faults.drop_p:
                self.engine.stats["dropped"] += 1
                self._features.add("dropped-message")
                raise NodeUnavailable(
                    f"query {method} {from_node}->{to_node} dropped")
        return self._call(to_node, method, args, None, None)

    def _rng_stream(self, node_id: int, label: str) -> random.Random:
        key = (node_id, label)
        if key not in self._rng_streams:
            self._rng_streams[key] = random.Random(
                derive_seed(self.seed, f"ctx:node{node_id}:{label}"))
        return self._rng_streams[key]


def search(service_factory: Callable[[], Any],
           workload: list[Op] | Callable[[int], list[Op]],
           invariants: list[Callable] | None = None,
           seeds: int | range = 200, nodes: int = 3,
           faults: Faults | None = None,
           settle_ms: int = 1000) -> SearchResult:
    """Try seeds in order; return the first that breaks an invariant,
    with a ``replay()`` that reproduces it exactly."""
    if isinstance(seeds, int) and seeds < 0:
        raise ValueError(f"seeds must be >= 0, got {seeds}")
    seed_range = range(seeds) if isinstance(seeds, int) else seeds

    def run_one(seed: int) -> Result:
        ops = workload(seed) if callable(workload) else workload
        return Machine(service_factory, nodes=nodes, seed=seed,
                       faults=faults).run(ops, invariants, settle_ms)

    searched = 0
    for seed in seed_range:
        searched += 1
        result = run_one(seed)
        if not result.ok:
            return SearchResult(seed=seed, result=result, searched=searched,
                                _replay=lambda seed=seed: run_one(seed))
    return SearchResult(seed=None, result=None, searched=searched)

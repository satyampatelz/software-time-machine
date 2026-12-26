"""Deterministic simulation engine.

One seed controls everything: virtual time, event order, network delay,
drops, duplicates, partitions, and crashes. Same seed -> same run ->
same trace hash. That is what makes every failure replayable exactly.

Determinism is *compositional*: there is no single shared RNG stream.
Every random decision draws from its own seeded RNG derived from
(seed, label) -- for example one RNG per payment -- and event
tie-breaking is a hash of (seed, time, event name, occurrence).
Removing one payment from a workload therefore cannot change any other
payment's fault decisions, which is what makes trace shrinking
(delta debugging) possible.
"""

from __future__ import annotations

import hashlib
import heapq
import random
from dataclasses import dataclass, field
from typing import Callable


def derive_seed(seed: int, label: str) -> int:
    """Stable integer seed for one labelled decision stream."""
    digest = hashlib.sha256(f"{seed}:{label}".encode()).digest()
    return int.from_bytes(digest[:8], "big")


@dataclass(order=True)
class Event:
    at: int
    seq: int
    name: str = field(compare=False)
    action: Callable[[], str] = field(compare=False, repr=False)


class Engine:
    def __init__(self, seed: int) -> None:
        self.seed = seed
        self.now = 0
        self._queue: list[Event] = []
        self._occurrences: dict[tuple[int, str], int] = {}
        self.trace: list[str] = []
        self.stats = {"events": 0, "dropped": 0, "duplicated": 0,
                      "partitioned": 0, "crashes": 0}

    def rng_for(self, label: str) -> random.Random:
        """An independent RNG for one labelled stream of decisions."""
        return random.Random(derive_seed(self.seed, label))

    def schedule(self, at: int, name: str, action: Callable[[], str]) -> None:
        # Tie-break derived from the event's identity, not from how many
        # events were scheduled before it: removing an unrelated event
        # leaves this event's position among same-time events unchanged.
        key = (at, name)
        occurrence = self._occurrences.get(key, 0)
        self._occurrences[key] = occurrence + 1
        seq = derive_seed(self.seed, f"event:{at}:{name}:{occurrence}")
        heapq.heappush(self._queue, Event(at, seq, name, action))

    def after(self, delay: int, name: str, action: Callable[[], str]) -> None:
        self.schedule(self.now + delay, name, action)

    def run(self, after_each: Callable[[], None] | None = None,
            until: int | None = None) -> None:
        while self._queue:
            if until is not None and self._queue[0].at > until:
                break
            event = heapq.heappop(self._queue)
            self.now = event.at
            detail = event.action()
            self.stats["events"] += 1
            self.trace.append(f"t={event.at:>5}ms  {event.name:<42} {detail}")
            if after_each is not None:
                after_each()

    def trace_hash(self) -> str:
        return hashlib.sha256("\n".join(self.trace).encode()).hexdigest()[:16]

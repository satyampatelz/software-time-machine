"""Deterministic simulation engine.

One seed controls everything: virtual time, event order, network delay,
drops, duplicates, partitions, and crashes. Same seed -> same run ->
same trace hash. That is what makes every failure replayable exactly.
"""

from __future__ import annotations

import hashlib
import heapq
import random
from dataclasses import dataclass, field
from typing import Callable


@dataclass(order=True)
class Event:
    at: int
    seq: int
    name: str = field(compare=False)
    action: Callable[[], str] = field(compare=False, repr=False)


class Engine:
    def __init__(self, seed: int) -> None:
        self.seed = seed
        self.rng = random.Random(seed)
        self.now = 0
        self._queue: list[Event] = []
        self.trace: list[str] = []
        self.stats = {"events": 0, "dropped": 0, "duplicated": 0,
                      "partitioned": 0, "crashes": 0}

    def schedule(self, at: int, name: str, action: Callable[[], str]) -> None:
        seq = self.rng.randrange(1_000_000_000)
        heapq.heappush(self._queue, Event(at, seq, name, action))

    def after(self, delay: int, name: str, action: Callable[[], str]) -> None:
        self.schedule(self.now + delay, name, action)

    def run(self, after_each: Callable[[], None] | None = None) -> None:
        while self._queue:
            event = heapq.heappop(self._queue)
            self.now = event.at
            detail = event.action()
            self.stats["events"] += 1
            self.trace.append(f"t={event.at:>5}ms  {event.name:<42} {detail}")
            if after_each is not None:
                after_each()

    def trace_hash(self) -> str:
        return hashlib.sha256("\n".join(self.trace).encode()).hexdigest()[:16]

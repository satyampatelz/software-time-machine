"""Deterministic simulator core for Software Time Machine.

Everything random comes from one seed, and time is virtual. That is the
whole trick: the same seed always produces the same run, so any bug the
machine finds can be replayed exactly, event by event.
"""

from __future__ import annotations

import hashlib
import heapq
import random
from dataclasses import dataclass, field
from typing import Callable


@dataclass(order=True)
class Event:
    """One thing that happens at one virtual moment."""

    at: int  # virtual time (milliseconds)
    seq: int  # tie-breaker, shuffled by the seed
    name: str = field(compare=False)
    action: Callable[[], str] = field(compare=False, repr=False)


class Simulator:
    """A tiny deterministic world: virtual clock + seeded event order."""

    def __init__(self, seed: int) -> None:
        self.seed = seed
        self.rng = random.Random(seed)
        self.now = 0
        self._queue: list[Event] = []
        self.trace: list[str] = []

    def schedule(self, at: int, name: str, action: Callable[[], str]) -> None:
        if not isinstance(at, int) or isinstance(at, bool) or at < 0:
            raise ValueError(f"event time must be an integer >= 0, got {at!r}")
        # Events at the same virtual time run in a seed-shuffled order.
        # That shuffle is how rare race conditions get explored.
        seq = self.rng.randrange(1_000_000)
        heapq.heappush(self._queue, Event(at=at, seq=seq, name=name, action=action))

    def run(self, after_each: Callable[[str], None] | None = None) -> list[str]:
        while self._queue:
            event = heapq.heappop(self._queue)
            self.now = event.at
            detail = event.action()
            line = f"t={event.at:>4}ms  {event.name:<28} {detail}"
            self.trace.append(line)
            if after_each is not None:
                after_each(line)
        return self.trace

    def trace_hash(self) -> str:
        """Fingerprint of the whole run; equal hash = exact replay."""
        return hashlib.sha256("\n".join(self.trace).encode()).hexdigest()[:16]

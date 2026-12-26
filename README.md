# Software Time Machine

A deterministic simulation testing prototype: run software inside a fake
world where time, event order, and faults are controlled by one seed --
so any bug the machine finds can be **replayed exactly**, event by event.

## The example bug

Ram has 1000. Two payments of 700 arrive at the same moment. The buggy
payment system *checks* the balance first and *debits* later, so both
payments can pass the check before either debit lands. Ram pays 1400
from a 1000 balance: money created from nothing.

Normal testing almost never catches this, because it needs one rare
ordering of events. The time machine tries ordering after ordering
(seed after seed) until a rule breaks, then replays that exact seed.

## Run it

```bash
python3 demo.py
python3 -m unittest test_time_machine -v
```

No dependencies. Python 3.10+.

## How it works

1. `simulator.py` -- virtual clock + seeded event queue. Same seed,
   same run, every time. Each run gets a trace hash as its fingerprint.
2. `payment.py` -- the system under test, in buggy and fixed modes.
   Fixed mode makes check-and-debit atomic and uses idempotency keys
   so duplicated messages cannot settle twice.
3. `checker.py` -- invariants checked after every event: no negative
   balance, money is never created or destroyed.
4. `demo.py` -- searches seeds, prints the breaking trace, proves the
   replay is identical, then runs the fixed system 1000 times.

## Why this matters

Rare ordering bugs are the ones that crash payment systems, double-charge
customers, and corrupt databases in production -- and they are nearly
impossible to reproduce after the fact. Deterministic simulation turns
"it happened once, nobody knows why" into "seed 42, here is the exact
moment it broke."

## Roadmap

- [ ] Network faults: delay, drop, reorder, partition
- [ ] Crash/restart of a node mid-payment
- [ ] Multi-node ledger with replication
- [ ] Search guided by coverage instead of blind seeds
- [ ] SDK so a real service can run inside the machine

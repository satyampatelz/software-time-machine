# Software Time Machine

Deterministic simulation testing for payment systems: run a replicated
ledger inside a fake world where time, event order, network faults, and
crashes are all controlled by one seed -- so any bug the machine finds
can be **replayed exactly**, event by event.

## What is real here

- A **3-node replicated payment ledger** (`cluster.py`) with a
  write-ahead log (WAL) per node. A crashed node restarts and recovers
  its exact state by replaying its WAL.
- A **deterministic engine** (`engine.py`): virtual clock, seeded event
  ordering, and a trace hash fingerprinting every run.
- **Fault injection from the seed**: network delay, dropped messages,
  duplicate delivery, a network partition that later heals, node
  crash/restart, **clock skew** (each node's clock off by up to
  ±200ms, payments carry an expiry deadline), a **long node pause**
  (GC-style freeze; messages queue and burst out on wake), and **disk
  corruption** (one WAL entry's amount flipped on one node's disk just
  before it crashes).
- **Invariant checking** after the run: no negative balance, money is
  never created or destroyed, no payment applied twice, no expired
  payment committed, no corrupted WAL entry left undetected, and all
  replicas converge to identical balances after sync.
- A **CLI** (`cli.py`) to search seeds, replay a failure, write a JSON
  report with the full trace, and compare buggy vs fixed.
- A **trace shrinker** (`shrink.py`): delta-debugging minimization that
  reduces a failing 40-payment workload to the smallest reproducing
  case (seed 2 shrinks 40 -> 1 payment). This works because every
  payment's fault decisions come from its own seeded RNG, so removing
  payments cannot change the fate of the ones that remain.
- A **coverage-guided hunt** (`hunt.py`): every run reports which of 49
  coverage features it exercised (partition overlap, crash window,
  duplicate delivery, quorum reject, replica divergence, negative
  balance, clock-skew expiry, pause queueing, checksum detection, ...). The hunt keeps a corpus of (seed, workload) genomes
  that discovered new features and mutates them -- payments retimed
  into the partition window, routed to the cut-off node, client-retry
  duplicates, same-sender bursts. Mutating the seed integer alone
  cannot work: a seed is hashed into its world, so seed+1 is unrelated;
  the workload is the structured part a fuzzer can climb.

## Buggy vs fixed

Same workload, same faults, two implementations:

- `buggy` -- any node accepts a payment alone: check the balance now,
  debit later, replicate best-effort, no idempotency key, trust its own
  skewed clock for payment expiry, and replay its WAL on restart
  without checking it. This is how real systems double-spend during a
  partition, double-charge on a duplicated message, accept expired
  payments, and resurrect corrupted disk state.
- `fixed` -- a payment commits only with a quorum (2 of 3 nodes
  reachable), check-and-debit is atomic, every payment carries an
  idempotency key, clocks are synced and expiry is decided from the
  quorum's time interval (commit only when even the latest possible
  true time is before the deadline), and every WAL entry carries a
  checksum verified on restart -- corrupted entries are quarantined
  and recovered from peers.

Measured on this machine (500 seeds, 40 payments each):

```
buggy: 294/500 seeds broke a rule
fixed:   0/500 seeds broke a rule
```

Hunt vs blind search, same budget of 200 cluster runs, buggy mode
(hunt searches a wider input space -- mutated workloads, not just
standard ones -- which is exactly the point of coverage guidance, and
is stated here so the comparison is honest):

```
blind sequential:  130 failures, 38/49 features
hunt (guided):     173 failures, 40/49 features
```

Features only the hunt reached: `duplicate-payment-received`,
`negative-balance`. In fixed mode the hunt found 0 failures in 200
runs at 32/49 feature coverage. (Buggy failure counts rose from the
previous batch's 132/500 because the three new faults -- clock skew,
long pause, disk corruption -- each break buggy mode in ways the old
fault set could not; fixed mode still breaks in 0/500.)

## Run it

```bash
python3 cli.py compare --seeds 500          # buggy vs fixed
python3 cli.py search  --mode buggy --seeds 200
python3 cli.py replay  --mode buggy --seed 2   # exact trace, twice
python3 cli.py shrink  --mode buggy --seed 2   # 40 payments -> smallest case
python3 cli.py hunt    --mode buggy --budget 200 --compare
python3 cli.py run     --mode fixed --seed 42 --payments 60 --report report.json
python3 demo.py                              # the original 1-node example
python3 -m unittest test_time_machine test_cluster test_shrink test_hunt test_faults -v
```

No dependencies. Python 3.10+.

## Files

1. `engine.py` -- deterministic scheduler, virtual time, trace hash.
2. `cluster.py` -- 3-node ledger, quorum vs buggy mode, faults, WAL recovery.
3. `cli.py` -- search / run / replay / compare / shrink / hunt, JSON reports.
4. `shrink.py` -- delta-debugging workload minimization.
5. `hunt.py` -- coverage-guided corpus + workload mutations.
6. `simulator.py`, `payment.py`, `checker.py`, `demo.py` -- the original
   single-node example: Ram has 1000, two payments of 700, balance -400.
7. `test_cluster.py`, `test_time_machine.py`, `test_shrink.py`,
   `test_hunt.py`, `test_faults.py` -- 36 tests, including fixed mode
   surviving 500 seeds, replay being bit-identical, hunt beating blind
   search on coverage, and targeted scenarios for each new fault
   (expired payment accepted under clock skew, pause-burst overdraft,
   corrupted WAL replayed vs checksum-detected and recovered).

## Why this matters

Rare ordering bugs crash payment systems, double-charge customers, and
corrupt databases in production -- and afterwards nobody can reproduce
them. Deterministic simulation turns "it happened once, nobody knows
why" into "seed 2, one payment, here is the exact moment it broke."

## Roadmap

- [x] Network faults: delay, drop, duplicate, partition + heal
- [x] Crash/restart with WAL recovery
- [x] Clock skew + payment expiry, long pause, disk corruption with
      per-entry WAL checksums
- [x] Multi-node ledger with quorum commit
- [x] Coverage-guided seed search instead of blind seeds
- [ ] SDK so a real service can run inside the machine
- [x] Shrink a failing trace to the smallest reproducing case

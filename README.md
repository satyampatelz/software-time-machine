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
  duplicate delivery, a network partition that later heals, and node
  crash/restart.
- **Invariant checking** after the run: no negative balance, money is
  never created or destroyed, no payment applied twice, and all
  replicas converge to identical balances after sync.
- A **CLI** (`cli.py`) to search seeds, replay a failure, write a JSON
  report with the full trace, and compare buggy vs fixed.
- A **trace shrinker** (`shrink.py`): delta-debugging minimization that
  reduces a failing 40-payment workload to the smallest reproducing
  case (seed 2 shrinks 40 -> 1 payment). This works because every
  payment's fault decisions come from its own seeded RNG, so removing
  payments cannot change the fate of the ones that remain.
- A **coverage-guided hunt** (`hunt.py`): every run reports which of 31
  coverage features it exercised (partition overlap, crash window,
  duplicate delivery, quorum reject, replica divergence, negative
  balance, ...). The hunt keeps a corpus of (seed, workload) genomes
  that discovered new features and mutates them -- payments retimed
  into the partition window, routed to the cut-off node, client-retry
  duplicates, same-sender bursts. Mutating the seed integer alone
  cannot work: a seed is hashed into its world, so seed+1 is unrelated;
  the workload is the structured part a fuzzer can climb.

## Buggy vs fixed

Same workload, same faults, two implementations:

- `buggy` -- any node accepts a payment alone: check the balance now,
  debit later, replicate best-effort, no idempotency key. This is how
  real systems double-spend during a partition or double-charge on a
  duplicated message.
- `fixed` -- a payment commits only with a quorum (2 of 3 nodes
  reachable), check-and-debit is atomic, and every payment carries an
  idempotency key.

Measured on this machine (500 seeds, 40 payments each):

```
buggy: 132/500 seeds broke a rule
fixed:   0/500 seeds broke a rule
```

Hunt vs blind search, same budget of 200 cluster runs, buggy mode
(hunt averaged over 5 hunt seeds; it searches a wider input space --
mutated workloads, not just standard ones -- which is exactly the
point of coverage guidance, and is stated here so the comparison is
honest):

```
blind sequential:  55 failures, 23/31 features
hunt (guided):    105-169 failures (avg 128), 26-27/31 features
```

Features only the hunt reached: `duplicate-payment-received`,
`insufficient-reject`, `negative-balance`, `restart-empty`. In fixed
mode the hunt found 0 failures in 200 runs and still widened coverage
from 18/31 (blind) to 22/31.

## Run it

```bash
python3 cli.py compare --seeds 500          # buggy vs fixed
python3 cli.py search  --mode buggy --seeds 200
python3 cli.py replay  --mode buggy --seed 2   # exact trace, twice
python3 cli.py shrink  --mode buggy --seed 2   # 40 payments -> smallest case
python3 cli.py hunt    --mode buggy --budget 200 --compare
python3 cli.py run     --mode fixed --seed 42 --payments 60 --report report.json
python3 demo.py                              # the original 1-node example
python3 -m unittest test_time_machine test_cluster test_shrink test_hunt -v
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
   `test_hunt.py` -- 22 tests, including fixed mode surviving 500 seeds,
   replay being bit-identical, and hunt beating blind search on coverage.

## Why this matters

Rare ordering bugs crash payment systems, double-charge customers, and
corrupt databases in production -- and afterwards nobody can reproduce
them. Deterministic simulation turns "it happened once, nobody knows
why" into "seed 2, one payment, here is the exact moment it broke."

## Roadmap

- [x] Network faults: delay, drop, duplicate, partition + heal
- [x] Crash/restart with WAL recovery
- [x] Multi-node ledger with quorum commit
- [x] Coverage-guided seed search instead of blind seeds
- [ ] SDK so a real service can run inside the machine
- [x] Shrink a failing trace to the smallest reproducing case

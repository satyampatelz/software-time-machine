# Tutorial: Software Time Machine, step by step

This tutorial takes you from zero to testing your own service, in 10
steps. Every command below was run and checked; the output shown is
the real output (trimmed where it is long). Numbers like trace hashes
and failure counts are deterministic -- on your machine they should
match exactly, because one seed always builds the same world.

## The idea, with one worked example

Ram has 1000. Two payments of 700 leave his account at the same
moment: pay-1 to Asha, pay-2 to Vikram. Each payment has two steps:
**authorize** (check the balance) and **settle** (take the money).

- Safe order: authorize pay-1, settle pay-1 (balance 300), authorize
  pay-2 sees 300 and is rejected. Ram ends at 300.
- Dangerous order: authorize pay-1 (sees 1000, approved), authorize
  pay-2 (also sees 1000, approved), settle both. Ram ends at **-400**.

In a real system that dangerous order happens once in a while --
network delay decides it -- and you cannot reproduce it after. This
machine makes the order come from a **seed**: a number that controls
virtual time, message order, and every fault. Try seeds until a rule
breaks, then replay that seed and the bug happens again, identically,
event by event. That is the whole idea. Everything else (3-node
ledger, partitions, crashes, clock skew, disk corruption) is the
same idea at a bigger scale.

Two modes appear everywhere below:

- **buggy** -- a ledger with realistic mistakes (local balance
  approval, single-replica reads, trusts its own clock).
- **fixed** -- the same ledger done properly (majority quorum,
  quorum reads, checksummed write-ahead log, safe rejection when
  state is incomplete).

## Step 1: Clone and install

You need Python 3.10 or newer. No other dependencies.

```bash
git clone https://github.com/satyampatelz/software-time-machine
cd software-time-machine
pip install .
time-machine --version
```

Expected output of the last command:

```
time-machine 0.5.0
```

Installing is optional: every command below also works from the clone
as `python3 cli.py ...` instead of `time-machine ...`, with identical
results. This tutorial uses the `python3 cli.py` form so it works
either way.

## Step 2: The Ram example

```bash
python3 demo.py
```

Expected output:

```
=== Software Time Machine ===
Ram has 1000. Two payments of 700 arrive together.
Searching seeds for a broken rule...

Bug found at seed 0 (searched 1 orderings). Trace:
  t=  10ms  authorize pay-1 ram->asha 700 approved (saw balance 1000)
  t=  10ms  authorize pay-2 ram->vikram 700 approved (saw balance 1000)
  t=  22ms  settle pay-1                 debited 700 from ram, balance now 300
  t=  23ms  settle pay-2                 debited 700 from ram, balance now -400
  RULE BROKEN -> balance-never-negative: ram balance is -400
  Final balances: {'ram': -400, 'asha': 700, 'vikram': 700}

Replay seed 0: hash 4cde22cba3b89c1e == 4cde22cba3b89c1e -> True

Fixed system, 1000 seeds:
Fixed system failures: 0 / 1000
```

Read it top to bottom: both payments were approved against the same
1000, both settled, Ram went to -400. The replay line is the point
of the machine -- same seed, same trace, same hash fingerprint. The
fixed version survives all 1000 seeds.

## Step 3: One buggy world, then replay it

Now the real system: 3 ledger nodes, 40 payments, and faults from
the seed (partition, crash, pause, clock skew, dropped messages).

```bash
python3 cli.py run --mode buggy --seed 0
```

This prints a JSON verdict. The important fields (output trimmed):

```json
{
  "mode": "buggy",
  "seed": 0,
  "nodes": 3,
  "ok": false,
  "problems": [
    "expired payment pay-12 committed after its deadline",
    "history: read-your-writes: client kabir was told pay-0 committed, then read a balance that does not reflect it: ...",
    "history: serializability: ack seq order is not a valid total order: ..."
  ],
  "committed": 39,
  "rejected": 1,
  "trace_hash": "db6cfd18b78a85e0"
}
```

`ok: false` means a rule broke, and the command exits with code 1
(that is deliberate -- scripts and CI can detect it). Note the
`trace_hash`: it fingerprints the entire run.

Replay the same seed to see the full event trace, twice, and prove
it is identical:

```bash
python3 cli.py replay --mode buggy --seed 0
```

The trace starts like this (trimmed):

```
t=    0ms  clock skew offsets                         raw offsets [-76, 44, -43]ms; ...
t=   35ms  client->1 pay-5 ram->kabir 500 (deadline 231ms) approved on local balance 10000, debit in 2ms
t=   50ms  PARTITION node 2 cut off                   partition={2}
t=  122ms  PAUSE node 1 freezes (long GC pause)       node 1 frozen until t=237ms, messages will queue
```

and ends with:

```
replay identical: db6cfd18b78a85e0 == db6cfd18b78a85e0 -> True
```

Same hash as Step 3's verdict. One seed = one exact world, forever.

Try the fixed mode on the same seed:
`python3 cli.py run --mode fixed --seed 0` -- `ok: true`, no
problems, exit code 0.

## Step 4: Compare buggy vs fixed over 100 worlds

```bash
python3 cli.py compare --seeds 100
```

Expected output:

```
nodes=3 (quorum 2) profile=uniform intensity=normal
buggy: 96/100 seeds broke a rule (history violations: 90/100) (first: seed 0)
fixed: 0/100 seeds broke a rule (history violations: 0/100)
```

In 96 of 100 seeded worlds the buggy ledger breaks some rule --
double-apply, expired payment committed, customer shown a stale
balance, replicas disagreeing. The fixed ledger breaks none. (The
big measured runs -- 500, 2000 and 10000 seeds -- are in
[RESULTS.md](RESULTS.md): buggy 455/500 and 9356/10000, fixed 0 in
both.)

## Step 5: Shrink a failure to its smallest case

A failing world has 40 payments; most of them are innocent. The
shrinker removes payments one at a time (delta debugging) while the
failure survives:

```bash
python3 cli.py shrink --mode buggy --seed 2
```

Expected output (problem text trimmed):

```
mode=buggy seed=2 nodes=3 profile=uniform intensity=normal
original workload: 40 payments
shrunk workload:   3 payments (20 replay runs)
remaining payments:
  t=215ms  pay-30   ram->kabir 200 via node 0
  t=275ms  pay-32   ram->priya 700 via node 2
  t=256ms  pay-34   kabir->asha 500 via node 0
broken rule(s):
  history: read-your-writes: client ram was told pay-32 committed, then read a balance that does not reflect it: ...
  history: serializability: ack seq order is not a valid total order: ...
```

40 payments down to 3, and the bug is still there. This works
because every payment's fault decisions come from its own seeded
random stream, so removing payments cannot change the fate of the
ones that remain. A 3-payment reproduction is something you can
actually debug.

## Step 6: Hunt -- let the machine search smarter

Trying seeds 0, 1, 2, ... is blind search. The hunt instead keeps a
corpus of worlds that reached new situations (60 coverage features:
partition overlap, crash window, duplicate delivery, negative
balance, ...) and mutates them -- payments retimed into the
partition window, routed to the cut-off node, duplicated like a
client retry.

```bash
python3 cli.py hunt --mode buggy --budget 200 --compare
```

This takes roughly half a minute. Expected output (trimmed):

```
hunt mode=buggy budget=200 hunt-seed=0 nodes=3 profile=uniform intensity=normal
runs tried:      200
failures found:  183
  seed 897877 (seed, 40 payments): node 2: WAL entry pay-15 checksum mismatch (disk corruption undetected)
  seed 565696 (seed, 40 payments): node 0: pay-15 applied 2 times
  ...
feature coverage: 47/60
corpus size:     110

blind sequential, same budget 200:
failures found:  190
feature coverage: 44/60
features only hunt reached: duplicate-payment-received, insufficient-reject, negative-balance
```

Honest reading: blind search found more failures here (190 vs 183 --
the buggy ledger fails so often that any search trips over bugs),
but the hunt reached more distinct situations (47/60 vs 44/60),
including negative balance, which blind seeds at this budget never
produced. Coverage is what you want when failures are rare.

## Step 7: See one world as an HTML report

```bash
python3 cli.py run --mode buggy --seed 0 --html report.html
```

The verdict JSON prints as in Step 3, `html report written to
report.html` appears, and the exit code is 1 (buggy seed 0 breaks
rules -- that is the point). Now open `report.html` in any browser.
It is one self-contained file (no internet needed) showing:

1. The verdict: FAIL, seed, mode, trace hash, and the exact command
   to replay this world.
2. The problems, grouped by kind.
3. The fault timeline: when the partition cut node 2 off, when
   node 1 paused, each node's clock skew.
4. Final balances per node, with diverged cells highlighted.
5. The client history: what each customer was told, and what their
   balance reads showed.
6. Which coverage features this world exercised.

`report.html` is generated output; it is gitignored, so it will not
pollute your clone.

## Step 8: Change the shape of the world

Three flags change what kind of world the seed builds. Each command
below compares 100 worlds:

```bash
python3 cli.py compare --seeds 100 --profile hot-account
python3 cli.py compare --seeds 100 --intensity brutal
python3 cli.py compare --seeds 100 --nodes 5
```

Expected output:

```
nodes=3 (quorum 2) profile=hot-account intensity=normal
buggy: 98/100 seeds broke a rule (history violations: 86/100) (first: seed 0)
fixed: 0/100 seeds broke a rule (history violations: 0/100)
nodes=3 (quorum 2) profile=uniform intensity=brutal
buggy: 99/100 seeds broke a rule (history violations: 92/100) (first: seed 0)
fixed: 0/100 seeds broke a rule (history violations: 0/100)
nodes=5 (quorum 3) profile=uniform intensity=normal
buggy: 91/100 seeds broke a rule (history violations: 84/100) (first: seed 0)
fixed: 0/100 seeds broke a rule (history violations: 0/100)
```

What each flag does:

1. `--profile` -- the payment shape: `uniform` (default), `bursty`
   (payments land in bursts), `hot-account` (~80% touch one draining
   account), `chain` (A->B->C->... dependent payments), `whale`
   (a few huge payments among small ones).
2. `--intensity` -- how bad the faults are: `mild` (faults fire in
   ~30% of worlds, short windows), `normal` (default), `brutal`
   (everything fires, long windows, big clock skew, frequent disk
   corruption). Fixed mode stays safe at brutal but commits far
   fewer payments -- safety by refusing. That trade-off is measured
   in [RESULTS.md](RESULTS.md).
3. `--nodes` -- cluster size. Quorum is the majority,
   `floor(N/2)+1`: 5 nodes need 3, 7 need 4. Even sizes work but
   waste a node (4 needs a quorum of 3, same as 5).

The flags combine, and they work on `run`, `replay`, `search`,
`compare`, `shrink`, `hunt` and `breakdown` -- for example
`python3 cli.py compare --seeds 100 --profile whale --intensity brutal --nodes 5`.

## Step 9: Test your own service with the SDK

Now your code. Create a file `my_counter.py` in the clone with
exactly this content -- a counter service with a classic bug: each
replica only counts the increments it personally saw, so replicas
disagree and increments get lost:

```python
from sdk import Machine, Op, search


class Counter:
    """Buggy counter: each replica only counts what it personally saw."""

    def __init__(self):
        self.n = 0

    def inc(self, ctx):
        self.n += 1
        return self.n


workload = [Op("inc", at_ms=i * 10) for i in range(30)]


def no_lost_increments(replicas, history):
    acked = {h["op_id"] for h in history if h["status"] == "ok"}
    if any(r.n != len(acked) for r in replicas):
        return f"replicas {[r.n for r in replicas]} != {len(acked)} acked"


result = Machine(Counter, nodes=3, seed=0).run(workload, [no_lost_increments])
print("seed 0 ok:", result.ok)
print("seed 0 problems:", result.problems)
print("seed 0 trace hash:", result.trace_hash)

found = search(Counter, workload, [no_lost_increments], seeds=200)
print("first failing seed:", found.seed)
if found.seed is not None:
    replay = found.replay()
    print("replay hash matches:", replay.trace_hash == found.result.trace_hash)
```

Run it:

```bash
python3 my_counter.py
```

Expected output:

```
seed 0 ok: False
seed 0 problems: ['replicas [8, 11, 9] != 27 acked']
seed 0 trace hash: d9d1ac8b19e495bc
first failing seed: 0
replay hash matches: True
```

What happened: 30 increments were sent, 27 were acknowledged to
clients, but the three replicas ended at 8, 11 and 9 -- each only
saw the increments routed to it, and faults (drops, partition,
crash) ate the rest. Your invariant caught it, `search` found a
failing seed, and `replay()` reproduced it exactly.

How the SDK works, in short:

1. Your class is the service. Each method is a handler; the machine
   runs `nodes` replicas of it and delivers client operations
   (`Op`) as messages with delay, drop, duplicate, partition,
   pause and crash/restart faults from the seed.
2. Handlers receive `ctx`: virtual time (`ctx.now()`), seeded
   randomness (`ctx.rng(label)`), the operation's idempotency key
   (`ctx.request_id`), async messages to replicas (`ctx.send`),
   synchronous quorum RPC (`ctx.query`), timers (`ctx.after(...)`
   from an optional `on_start(ctx)` hook), and coverage marks
   (`ctx.feature("name")`).
3. Crash/restart restores a disk snapshot taken after every handler
   (deep copy of `__dict__` by default, or your own
   `snapshot()`/`restore(state)` to choose what survives).
4. An invariant is a function `(replicas, history)` returning a
   problem string, or `None` if all is well. `history` is what
   clients were told -- that is what your promises are checked
   against.

Fixing this counter (idempotency keys + gossip repair) is
`example_counter.py` -- run it and the other twelve examples:

```bash
python3 example_counter.py
python3 example_kv.py
python3 example_queue.py
python3 example_election.py
python3 example_inventory.py
python3 example_lock.py
python3 example_outbox.py
python3 example_ratelimit.py
python3 example_cache.py
python3 example_twopc.py
python3 example_session.py
python3 example_saga.py
python3 example_breaker.py
```

Each prints buggy vs fixed failure counts over 200 seeds (counter
buggy 200/200, fixed 0/200; KV buggy 186/200 stale reads, fixed
0/200; queue buggy 199/200 broke exactly-once, fixed 0/200;
election buggy 75/200 had two leaders in one term, fixed 0/200;
inventory buggy 197/200 oversold a 10-unit flash sale, fixed
0/200 with avg 9.9 of 10 units still sold; lock buggy 195/200
stale-holder overwrites, fixed 0/200; outbox buggy 200/200 broke
exactly-once, fixed 0/200; rate limiter buggy 200/200 broke the
limit of 20 (avg 33.7 admitted), fixed 0/200 (avg 20.0); cache
buggy 194/200 served a stale price, fixed 0/200; two-phase commit
buggy 200/200 broke atomicity, fixed 0/200; session revocation
buggy 196/200 accepted a revoked token, fixed 0/200; saga
compensation buggy 200/200 broke atomicity, fixed 0/200; circuit
breaker buggy 200/200 broke breaker safety (avg 86.5 downstream
calls), fixed 0/200). Read the fixed
versions to see the patterns: idempotency keys, quorum write/read,
leases with expiry reclaim, one persisted vote per term, quorum
slot reservation, fencing tokens, atomic outbox + consumer dedup,
quorum admission, versioned values + read-repair, a
majority-logged commit decision, quorum revocation epochs,
majority-persisted saga log with idempotent compensation, and
majority-recorded breaker epochs with a single fenced probe.

Honest scope: this is single-process simulation of Python services
written against this API -- your service must use `ctx` for time,
randomness and messaging. It is not a hypervisor and cannot run
arbitrary binaries or unmodified production code. See
[ARCHITECTURE.md](ARCHITECTURE.md) for the full model and limits.

## Step 10: Run the test suite

```bash
python3 -m unittest discover -p 'test_*.py'
```

Expected ending (the time varies with your machine):

```
Ran 375 tests in ...s

OK
```

375 tests cover determinism and replay, every fault, the history
and serializability checkers, profiles, intensities, node counts,
the shrinker, hunt, parallel search, the SDK and its examples,
hardening (invalid input is rejected cleanly, never a crash), and
the HTML report. CI runs the same suite on Python 3.10, 3.11 and
3.12 on every push.

## Where to go next

1. [README.md](README.md) -- the measured numbers and every command.
2. [RESULTS.md](RESULTS.md) -- the 10000-seed soak and what
   fixed 0/10000 does and does not prove.
3. [ARCHITECTURE.md](ARCHITECTURE.md) -- how determinism, the fault
   model, the checkers and the SDK work, and the honest limits.
4. [CONTRIBUTING.md](CONTRIBUTING.md) -- determinism rules and
   checklists for adding a fault, feature or invariant.

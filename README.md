# Software Time Machine

[![Tests](https://github.com/satyampatelz/software-time-machine/actions/workflows/tests.yml/badge.svg)](https://github.com/satyampatelz/software-time-machine/actions/workflows/tests.yml)

Deterministic simulation testing for payment systems: run a replicated
ledger inside a fake world where time, event order, network faults, and
crashes are all controlled by one seed -- so any bug the machine finds
can be **replayed exactly**, event by event.

New here? Start with [TUTORIAL.md](TUTORIAL.md) -- 10 steps from
clone to testing your own service, every command with its real
expected output.

## What is real here

- An **N-node replicated payment ledger** (`cluster.py`, default
  3 nodes; `--nodes 5` / `--nodes 7` for larger clusters, quorum =
  majority `floor(N/2)+1`) with a write-ahead log (WAL) per node. A
  crashed node restarts and recovers its exact state by replaying its
  WAL. Even sizes are allowed but waste a node (4 nodes need a quorum
  of 3, exactly like 5); `--nodes 1` is a degenerate single node that
  cannot be partitioned.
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
  replicas converge to identical balances after sync. Replicas also
  run periodic anti-entropy gossip (every 100ms), so staleness is a
  window -- partition, pause, crash -- not a permanent state.
- A **client history checker** (`history.py`): every payment request
  and balance read is recorded with invoke time, response, and
  response time, then checked for what the customer was promised --
  read-your-writes (after a commit ack, your next balance read
  reflects it), monotonic reads (successive reads never go back in
  time, by committed-seq watermark), no phantom commits (acked
  committed = in the final set exactly once; acked rejected/lost =
  never appears), ack honesty (a committed ack carries the commit
  seq assigned before it was sent), read consistency (the balance
  shown matches the state the node claimed to reflect), and
  **serializability**: a single total order of committed payments and
  reads, extending real-time order, must explain every balance as a
  prefix of that order -- and the ack seq order itself must be such
  an order, because the seq is the system's own claim of one. The seq
  order is checked directly; if it fails, a bounded search (5000-step
  cap, inconclusive reported as inconclusive) decides whether any
  other order explains the history. Buggy reads hit a single possibly
  stale replica; fixed reads are quorum reads with WAL catch-up, and
  reject safely if the quorum union is missing a committed seq --
  a seq gap, or a seq a peer knows was quarantined as corrupted
  (real fixed-mode bugs this checker caught under brutal faults:
  seed 145, then seed 566 in the 10000-seed soak).
- A **CLI** (`cli.py`) to search seeds, replay a failure, write a JSON
  report with the full trace or a standalone HTML report of one run,
  and compare buggy vs fixed.
- **Parallel seed search** (`parallel.py`): seeds are independent
  worlds, so `compare`/`search` evaluate seed ranges across worker
  processes with deterministic aggregation -- identical counts and the
  same first failing seed for any worker count, proven by tests.
- An **SDK** (`sdk.py`): your own Python service class runs as N
  replicas under the same faults, with invariants checked against
  replicas + client history, seed search with exact replay, and a
  coverage-guided hunt over mutated faults/workloads (see the SDK
  section below).
- A **trace shrinker** (`shrink.py`): delta-debugging minimization that
  reduces a failing 40-payment workload to the smallest reproducing
  case (seed 2 shrinks 40 -> 3 payments). This works because every
  payment's fault decisions come from its own seeded RNG, so removing
  payments cannot change the fate of the ones that remain.
- A **coverage-guided hunt** (`hunt.py`): every run reports which of 60
  coverage features it exercised (partition overlap, crash window,
  duplicate delivery, quorum reject, replica divergence, negative
  balance, clock-skew expiry, pause queueing, checksum detection,
  stale reads, history violations, ...). The hunt keeps a corpus of (seed, workload) genomes
  that discovered new features and mutates them -- payments retimed
  into the partition window, routed to the cut-off node, client-retry
  duplicates, same-sender bursts. Mutating the seed integer alone
  cannot work: a seed is hashed into its world, so seed+1 is unrelated;
  the workload is the structured part a fuzzer can climb.
- **Workload profiles** (`--profile` on run/replay/search/compare/
  shrink/hunt/breakdown): `uniform` (default; every pre-profile seed
  is bit-identical), `bursty` (bursts of 8 payments land within ~5ms),
  `hot-account` (~80% of payments touch one draining account -- large
  sends, small receives), `chain` (A->B->C->... dependent payments of
  3000-5000), and `whale` (~15% huge payments of 6000-12000 among
  small ones). Same faults, same invariants, different contention
  shape. The profile is a hunt-level choice, not a mutation dimension:
  `hunt --profile whale` hunts whale-shaped workloads, and comparing
  profiles means one hunt per profile.
- **Fault intensity** (`--intensity` on the same commands): `mild`
  (partition/crash/pause fire in ~30% of seeds, short windows, raw
  clock skew up to ±60ms, corruption in ~1% of seeds, rare
  drop/duplicate), `normal` (default; the original fault model,
  bit-identical for every seed), and `brutal` (everything fires,
  early and long -- partition window averaging ~700ms, pause up to
  500ms, raw skew up to ±400ms, corruption in ~83% of seeds, 50%
  replication drop, 5% duplicate delivery, heavy transit tail).
  Same labelled RNG streams at every level, only thresholds and
  ranges change, so a seed is the same world with the dial turned --
  and a fault that fires at `mild` fires at `brutal` for that seed.
  Like profile, intensity is a hunt-level choice, not a mutation
  dimension.

## Buggy vs fixed

Same workload, same faults, two implementations:

- `buggy` -- any node accepts a payment alone: check the balance now,
  debit later, replicate best-effort, no idempotency key, trust its own
  skewed clock for payment expiry, and replay its WAL on restart
  without checking it. This is how real systems double-spend during a
  partition, double-charge on a duplicated message, accept expired
  payments, and resurrect corrupted disk state.
- `fixed` -- a payment commits only with a quorum (a majority of
  nodes reachable; 2 of 3 by default, 3 of 5, 4 of 7), check-and-debit is atomic, every payment carries an
  idempotency key, clocks are synced and expiry is decided from the
  quorum's time interval (commit only when even the latest possible
  true time is before the deadline), and every WAL entry carries a
  checksum verified on restart -- corrupted entries are quarantined
  and recovered from peers. If a quorum's WAL union is missing a
  committed seq (its only copy of an entry was corrupted, including
  a trailing loss a peer remembers quarantining), reads and
  payments reject safely rather than decide from incomplete state.

Measured on this machine (40 payments each; full tables, failure-kind
breakdown, hunt-vs-blind at budget 1000, and what the numbers do and
do not prove are in [RESULTS.md](RESULTS.md)):

```
500 seeds:   buggy 455/500 broke a rule (history violations: 430/500)
             fixed   0/500
2000 seeds:  buggy 1853/2000 broke a rule (92.7%, history: 1765/2000)
             fixed    0/2000
10000 seeds: buggy 9356/10000 broke a rule (93.6%, history: 8882/10000)
             fixed    0/10000
500 seeds, 5 nodes:  buggy 458/500 (history: 435/500), fixed 0/500
500 seeds, 7 nodes:  buggy 478/500 (history: 453/500), fixed 0/500
2000 seeds, brutal:      buggy 1858/2000 (history: 1746/2000), fixed 0/2000
2000 seeds, hot-account: buggy 1941/2000 (history: 1741/2000), fixed 0/2000
2000 seeds, 5 nodes:     buggy 1884/2000 (history: 1811/2000), fixed 0/2000
```

The 10000-seed soak also caught a real fixed-mode bug the smaller
tables could not see (brutal seed 566: a quarantined corrupted
entry erased the evidence a committed seq existed, and a quorum
read answered stale). It is fixed -- nodes remember
quarantined/corrupted seqs and reject safely -- the affected soak
was re-run clean, and RESULTS.md tells the whole story, including
what 0/10000 does and does not prove (rule-of-three bound ~0.03%
per seed, for this workload and fault model; not a proof).

Workload profiles, 500 seeds each, 3 nodes (full table in RESULTS.md):

```
uniform:     buggy 455/500 (history: 430/500), fixed 0/500
bursty:      buggy 449/500 (history: 423/500), fixed 0/500
hot-account: buggy 478/500 (history: 424/500), fixed 0/500
chain:       buggy 464/500 (history: 439/500), fixed 0/500
whale:       buggy 455/500 (history: 417/500), fixed 0/500
```

Fault intensity, 500 seeds each, 3 nodes (full table in RESULTS.md):

```
mild:   buggy 260/500 (history: 254/500), fixed 0/500
normal: buggy 455/500 (history: 430/500), fixed 0/500
brutal: buggy 463/500 (history: 437/500), fixed 0/500
```

Fixed is clean at every intensity -- safety holds even when brutal
faults make a majority unavailable for most of the run. What brutal
costs fixed is liveness, and that is measured too: fixed commits an
average of 37.8 of 40 payments per seed at `mild`, 23.3 at `normal`,
and only 7.1 at `brutal`, safely rejecting the rest (no quorum, or
expiry uncertain under the wider synced-clock bound). Rejecting is
the correct behaviour when the alternative is committing unsafely;
the numbers show the price.

Fixed is clean under every shape. The profiles earn their keep in
*which* rules buggy breaks: negative balances never fired in 2000
uniform seeds, but under `hot-account` they fire in 346/500 buggy
seeds (whale 125/500, chain 62/500) -- the draining account is
exactly the contention shape the uniform workload cannot produce.

History violations are most of the buggy total: a system that acks a
payment on one node and then answers balance reads from any single
replica will show the customer a balance that does not reflect their
own committed payment in most seeds (read-your-writes alone:
345/500), even with anti-entropy gossip repairing replicas every
100ms -- the partition, pause, and crash windows are enough. The
single biggest class is now serializability (409/500 seeds): no total
order consistent with the ack seqs explains the balances customers
were shown; in 379 of those seeds no total order explains the history
at all, in 25 another order does (the seq numbering lied), and in 5
the bounded search was inconclusive. (Buggy totals rose from
430/500 to 455/500 when the serializability checker landed, because
it judges a stricter thing than the earlier history properties --
cross-client stale reads included. The buggy system did not get
worse; the checker got stronger. Fixed stayed at 0/500.)

Hunt vs blind search, same budget of 200 cluster runs, buggy mode
(hunt searches a wider input space -- mutated workloads, not just
standard ones -- which is exactly the point of coverage guidance, and
is stated here so the comparison is honest):

```
blind sequential:  190 failures, 44/60 features
hunt (guided):     183 failures, 47/60 features
```

Features only the hunt reached: `duplicate-payment-received`,
`insufficient-reject`, `negative-balance`. The hunt now wins on
coverage but not on failure count, and that is stated plainly:
history violations make even blind search fail ~95% of seeds, near
the ceiling, so failure count no longer discriminates -- coverage
does. In fixed mode the hunt found 0 failures in 200 runs at 35/60
feature coverage.

## Speed

Measured with `python3 cli.py bench --seeds 150` (150 seeds per mode,
40 payments per run, pool startup included), median of 3 runs on the
build VM (4 vCPUs, shared/throttled -- numbers vary run to run):

```
workers  seeds/sec  events/sec  speedup
      1       71        7400    1.00x
      2       84        8700    1.24x
      4      99       10400    1.56x
```

These timings include the serializability checker on every run:
fixed mode takes its fast path (the seq order is a valid
serialization, checked directly), buggy mode usually runs the
bounded alternative-order search as well. Honest reading: this VM's
CPUs are shared, so parallel speedup here
is well below the worker count (observed 1.0x-1.6x across runs); the
parallel code itself adds no synchronization -- seeds are independent
-- so dedicated cores should scale much closer to linear. That last
part is an expectation, not a measurement. (An earlier session on a
quieter VM measured 94 seeds/sec at 1 worker; the table above is the
current session's median, and the before/after comparison below was
measured back-to-back in one session so the ratio is meaningful
even though the absolute numbers drift with VM load.)

Two optimization passes are measured. First, gossip used to
recompute every WAL entry's sha256 checksum on every round (1.28M
calls per 400 runs in the profile); memoizing the verdict per entry,
keyed by the checksummed fields so disk corruption still
invalidates it, took sequential throughput from ~29 to ~45
seeds/sec (buggy) and ~41 to ~61 (fixed). Second, a profile-driven
pass over the whole run path: the WAL union in gossip is computed
once per reachable peer set instead of once per node, duplicate
replication is answered from a per-node WAL seq index instead of a
list scan with dataclass equality, the per-event coverage observer
is O(nodes) with a maintained max apply count, quorum catch-up
returns the seq gaps from its own scan instead of rescanning,
seed derivation is cached (buggy/fixed and hunt/shrink replays
re-derive the same streams), and the serializability search keeps
balances in an indexed list. Function calls per 300 runs fell from
8.5M to 3.6M in the profile. Same-session medians: bench
1 worker 42 -> 71 seeds/sec, 2 workers 61 -> 84, 4 workers
68 -> 99; an interleaved old-vs-new sequential A/B (300 runs,
alternating, median of 3 each) measured 49 -> 79 runs/sec, about
1.6x. Verdicts, features, and trace hashes are bit-identical:
compare 500 still buggy 455/500 (history 430/500), fixed 0/500,
and the full test suite passes unchanged.

## HTML report: debug one seed visually

```bash
python3 cli.py run    --mode buggy --seed 0 --html report.html
python3 cli.py shrink --mode buggy --seed 2 --html report.html
```

`--html PATH` writes one self-contained file for a single run:
verdict (PASS/FAIL) with seed/mode/nodes/payments/trace hash, the
problems grouped by failure class, the fault timeline in virtual
milliseconds (partition, crash/restart, pause, corruption, clock
skew), final balances per node with diverged cells highlighted, the
client history table (every payment/read, its outcome, and what the
customer was told), and the coverage features hit. The shrink variant
reports the shrunk run, so the smallest reproducing case is also the
one you look at.

The file has inline CSS only -- no JavaScript, no external assets,
nothing fetched -- so it opens offline and prints cleanly. Rendering
is deterministic: the same run produces byte-identical HTML, so two
reports can be diffed. (`report.html` is gitignored; it is a generated
artifact, not source.)

## SDK: run your own service inside the machine

`sdk.py` lets you put your own Python service under the same fault
model. Write a plain class; each method is a handler receiving a
context (`ctx`) first. The machine runs N replicas, delivers client
operations as messages with delay/drop/duplicate/partition/pause/
crash-restart faults from the seed, and checks your invariants against
the final replicas plus the client-visible history.

```python
from sdk import Machine, Op, hunt, search

class Counter:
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
found = search(Counter, workload, [no_lost_increments], seeds=200)
if found.seed is not None:
    replay = found.replay()   # identical trace hash, guaranteed
guided = hunt(Counter, workload, [no_lost_increments], budget=200)
print(guided.failure_count, len(guided.features))  # failures, coverage
```

The context gives handlers virtual time (`ctx.now()`), seeded
randomness (`ctx.rng(label)`), the operation's idempotency key
(`ctx.request_id`), async replica messages (`ctx.send`), synchronous
quorum RPC (`ctx.query`, raises `NodeUnavailable` when a peer is down,
paused, partitioned away, or dropped), reachable-peer discovery
(`ctx.reachable_peers()`), local timers for gossip
(`ctx.after(...)`, armed from an optional `on_start(ctx)` hook), and
coverage marks (`ctx.feature("lease-reclaimed")` -- name the
interesting situations your service reaches; the machine also records
automatic features for faults fired, drops/duplicates, query
unavailability and its reason, crash/restart, snapshot/restore, and
activity during a partition, all in `result.features`).
Crash/restart restores a disk snapshot taken after every handler --
deep copy of `__dict__` by default, or your own
`snapshot()`/`restore(state)` to control what survives. Snapshots use
`sdk.copy_state`: plain data (dict/list/set/tuple of scalars) takes a
fast path, anything else falls back to `copy.deepcopy`, isolation
semantics identical either way. That took the queue example from
deepcopy-dominated (~80% of its profile) to ~2.1x faster end-to-end
(interleaved old-vs-new, median of 3: fixed queue 50 seeds 7.02s ->
3.39s; fixed counter 100 seeds 3.31s -> 2.47s, ~1.3x; fixed KV 200
seeds 1.29s -> 1.10s, ~1.2x; shared VM, ratios are the claim).
Example numbers and hunt results are unchanged.

Thirteen runnable examples, buggy vs fixed, measured over 200 seeds each
under the full fault model:

```
python3 example_counter.py
buggy: 200/200 seeds broke the invariant (lost/double increments)
fixed:   0/200 seeds broke the invariant   (idempotency keys + gossip)

python3 example_kv.py
buggy: 186/200 seeds had a stale read      (broadcast + local read)
fixed:   0/200 seeds had a stale read      (quorum write + quorum read)

python3 example_queue.py
buggy: 199/200 seeds broke exactly-once    (claim = pop + in-memory ack;
                                            lost in 87 seeds, duplicated in 198)
fixed:   0/200 seeds broke exactly-once    (quorum lease + expiry reclaim
                                            + idempotent completion record)

python3 example_election.py
buggy:  75/200 seeds broke election safety  (votes for anyone, twice in
                                            one term; two leaders in one
                                            term in all 75)
fixed:   0/200 seeds broke election safety  (one persisted vote per term
                                            + majority + leader lease;
                                            also 0/100 at 5 nodes, where
                                            buggy broke 64/100)

python3 example_inventory.py
buggy: 197/200 seeds broke no-oversell     (10 units, 30 buyers + retries;
                                            oversold in 161 seeds, same
                                            key confirmed twice in 91,
                                            negative stock in 172; avg
                                            12.7 buyers confirmed)
fixed:   0/200 seeds broke no-oversell     (quorum slot reservation +
                                            idempotency key persisted;
                                            avg 9.9 of 10 units sold)

python3 example_lock.py
buggy: 195/200 seeds broke no-stale-write  (24 clients, 150ms lease,
                                            work 50-190ms; a holder
                                            paused/slow past its lease
                                            wakes and overwrites the
                                            newer value; avg 19.2
                                            writes accepted)
fixed:   0/200 seeds broke no-stale-write  (quorum-issued fencing
                                            token, storage rejects
                                            stale tokens; avg 10.0
                                            writes accepted)

python3 example_outbox.py
buggy: 200/200 seeds broke exactly-once    (16 orders + retries;
                                            save-then-publish, no
                                            outbox, no consumer dedup;
                                            lost event in 197 seeds,
                                            double charge/email in
                                            195; avg 9.5/15.9 confirmed
                                            orders completed)
fixed:   0/200 seeds broke exactly-once    (order + outbox event
                                            atomic, majority commit,
                                            at-least-once relay,
                                            consumer dedup by event
                                            id; avg 15.8/15.8 confirmed
                                            orders completed)

python3 example_ratelimit.py
buggy: 200/200 seeds broke the limit       (limit 20/window, 40
                                            requests + retries;
                                            local counters + periodic
                                            sync, no dedup;
                                            over-admitted in 200
                                            seeds, same request
                                            admitted twice in 200;
                                            avg 33.7 distinct
                                            requests admitted)
fixed:   0/200 seeds broke the limit       (quorum admission
                                            recorded on a majority
                                            before answering,
                                            request-id dedup
                                            persisted, minority
                                            rejects; avg 20.0
                                            distinct requests
                                            admitted)

python3 example_cache.py
buggy: 194/200 seeds served a stale price  (8 price writes, 6 buyer
                                            sessions x 12 reads;
                                            async invalidation lost/
                                            delayed, old update
                                            regresses cache; stale
                                            read in 194 seeds,
                                            session regression in
                                            152; avg 69.7/72 reads
                                            served)
fixed:   0/200 seeds served a stale price  (versioned values,
                                            majority write + quorum
                                            read with read-repair,
                                            minority refuses rather
                                            than serve stale; avg
                                            63.8/72 reads served,
                                            avg 6.7/8 writes acked)

python3 example_twopc.py
buggy: 200/200 seeds broke atomicity       (16 transfers + retries,
                                            debit-then-credit, no
                                            prepare/log/dedup;
                                            partial transfer in 200
                                            seeds, applied twice in
                                            200, money total wrong
                                            in 200; avg 15.9/16
                                            transfers committed)
fixed:   0/200 seeds broke atomicity       (2PC: persisted prepare
                                            votes, majority-logged
                                            decision before apply,
                                            txn-id dedup, recovery
                                            re-drives decisions;
                                            avg 15.7/16 transfers
                                            committed)

python3 example_session.py
buggy: 196/200 seeds accepted a revoked    (4 users, logout x2,
       token                                24 legit + 24 stolen-
                                            token requests; local
                                            revocation list + async
                                            broadcast lost/delayed,
                                            old login resurrects;
                                            avg 7.4/24 stolen-token
                                            requests accepted)
fixed:   0/200 seeds accepted a revoked    (epoch majority-recorded
       token                                + persisted before ack,
                                            quorum validate with
                                            read-repair, minority
                                            refuses; avg 18.8/24
                                            legit requests accepted)

python3 example_saga.py
buggy: 200/200 seeds broke saga atomicity  (12 trip bookings +
                                            retries: flight ->
                                            hotel -> charge, hotel
                                            sold out / card declined
                                            on half; timer steps,
                                            no saga log/dedup;
                                            orphan/partial in 88
                                            seeds, effect twice in
                                            200)
fixed:   0/200 seeds broke saga atomicity  (majority-persisted saga
                                            log, idempotent steps +
                                            reverse compensations,
                                            recovery re-drives;
                                            avg 11.8/12 sagas
                                            finished, 5.9 booked)

python3 example_breaker.py
buggy: 200/200 seeds broke breaker safety  (36 requests + 2
                                            retries each, downstream
                                            down t=400-1750ms; local
                                            failure counts, no dedup,
                                            all nodes probe half-open
                                            at once; overload in 200
                                            seeds, executed twice in
                                            200, multiple probes in
                                            200; avg worst window
                                            20.1/12 calls)
fixed:   0/200 seeds broke breaker safety  (majority-recorded
                                            breaker epochs, single
                                            fenced half-open probe,
                                            retry budget + request-id
                                            dedup, fail-fast open;
                                            avg worst window 7.0/12,
                                            avg 10.5/12 post-recovery
                                            requests succeeded)
```

`hunt(...)` is the coverage-guided search for services: a corpus of
runs that discovered new features (or failed) is mutated -- new fault
seed, fault probabilities/delays, fault toggles, ops retimed into the
fault windows, duplicated ops (client retries), ops pinned to one
node, bursts, spliced workloads. `blind_hunt(...)` is the unguided
baseline over the same budget; both are deterministic, and a hunt
failure replays exactly (`guided.replay()`). Resizing the cluster
during mutation is opt-in (`node_choices=(3, 5)`) because services
often hardcode their cluster size. Measured, budget 200, hunt seed 0:

```
counter buggy:  blind 200/200 failures, 21 features | hunt 200/200, 21
counter fixed:  blind   0/200 failures, 23 features | hunt   0/200, 23
kv buggy:       blind 186/200 failures, 21 features | hunt 188/200, 21
kv fixed:       blind   0/200 failures, 21 features | hunt   0/200, 21
queue buggy:    blind 199/200 failures, 22 features | hunt 198/200, 22
queue fixed:    blind   0/200 failures, 27 features | hunt   0/200, 27
```

Honest reading: on these examples coverage saturates within the first
seeds (the automatic features all fire quickly) and buggy failure
rates sit near the ceiling, so the hunt does not beat blind on
coverage here -- kv buggy +2 failures, queue buggy -1, counter tied.
What the hunt does prove is the fixed services surviving 200 runs of
*mutated* faults and workloads, a wider input space than sequential
seeds. Coverage guidance earns its keep when a service marks rare
paths with `ctx.feature(...)` that blind seeds seldom reach. The hunt
also caught an example bug: the KV invariant assumed workload order
was write order, so duplicated/retimed puts manufactured 37/200
"stale reads" in the fixed store; the invariant now checks
explainability by an acknowledged put, and versions are stamped by
arrival time (blind numbers unchanged: buggy 186/200, fixed 0/200).

Honest scope: this is single-process deterministic simulation of
Python services written against this API -- the service must use
`ctx` for time, randomness, and messaging. It is not a hypervisor
and cannot run arbitrary binaries or unmodified production code.

## Install

```bash
git clone https://github.com/satyampatelz/software-time-machine
cd software-time-machine
pip install .            # no runtime dependencies, Python 3.10+
time-machine compare --seeds 500
```

Installing provides the `time-machine` console script (same commands
as `python3 cli.py ...` below). The layout is flat top-level modules
listed in `pyproject.toml`, so running from a clone without installing
works exactly the same.

## Run it

```bash
python3 cli.py --version                    # 0.5.0
python3 cli.py compare --seeds 500          # buggy vs fixed (parallel)
python3 cli.py compare --seeds 500 --nodes 5   # 5-node cluster (quorum 3)
python3 cli.py compare --seeds 2000 --workers 4
python3 cli.py compare --seeds 500 --profile hot-account  # draining hot account
python3 cli.py hunt    --mode buggy --budget 200 --profile whale --compare
python3 cli.py compare --seeds 500 --intensity mild    # faults rarer/shorter
python3 cli.py compare --seeds 500 --intensity brutal  # everything fires, long
python3 cli.py search  --mode buggy --seeds 500 --workers 4
python3 cli.py bench   --seeds 150          # seeds/sec vs worker count
python3 cli.py replay  --mode buggy --seed 2   # exact trace, twice
python3 cli.py shrink  --mode buggy --seed 2   # 40 payments -> smallest case
python3 cli.py hunt    --mode buggy --budget 200 --compare
python3 cli.py breakdown --mode buggy --seeds 2000 --workers 4  # which rules break
python3 cli.py run     --mode fixed --seed 42 --payments 60 --report report.json
python3 cli.py run     --mode buggy --seed 0 --history   # what the customer saw
python3 cli.py run     --mode buggy --seed 0 --html report.html  # visual report
python3 cli.py shrink  --mode buggy --seed 2 --html report.html  # shrunk run, visual
python3 demo.py                              # the original 1-node example
python3 example_counter.py                   # SDK: buggy vs fixed counter
python3 example_kv.py                        # SDK: buggy vs fixed KV store
python3 example_queue.py                     # SDK: buggy vs fixed job queue
python3 example_election.py                  # SDK: buggy vs fixed leader election
python3 example_inventory.py                 # SDK: buggy vs fixed flash-sale inventory
python3 example_lock.py                      # SDK: buggy vs fixed lock + fencing token
python3 example_outbox.py                    # SDK: buggy vs fixed transactional outbox
python3 example_ratelimit.py                 # SDK: buggy vs fixed rate limiter
python3 example_cache.py                     # SDK: buggy vs fixed cache invalidation
python3 example_twopc.py                     # SDK: buggy vs fixed two-phase commit
python3 example_session.py                   # SDK: buggy vs fixed session revocation
python3 example_saga.py                      # SDK: buggy vs fixed saga compensation
python3 example_breaker.py                   # SDK: buggy vs fixed circuit breaker
python3 -m unittest discover -p 'test_*.py' -v
```

No dependencies. Python 3.10+.

Malformed input is rejected cleanly, never a crash and never a silent
no-op: negative counts (`--seeds`, `--payments`, `--budget`,
`--workers`) are usage errors (exit 2), while `--seed` accepts any
integer. Invalid payments (non-positive amount, unknown account,
self-payment) are rejected before they reach the ledger in both modes.

## Files

1. `engine.py` -- deterministic scheduler, virtual time, trace hash.
2. `cluster.py` -- N-node ledger (default 3), majority quorum vs buggy
   mode, faults, WAL recovery, workload profiles (`uniform`, `bursty`,
   `hot-account`, `chain`, `whale`), fault intensities (`mild`,
   `normal`, `brutal`).
3. `cli.py` -- search / run / replay / compare / shrink / hunt / bench /
   breakdown, JSON reports, standalone HTML reports (`--html`).
4. `parallel.py` -- multiprocessing seed evaluation, deterministic
   aggregation, benchmark.
5. `shrink.py` -- delta-debugging workload minimization.
6. `hunt.py` -- coverage-guided corpus + workload mutations.
7. `history.py` -- client-visible history recording + checker
   (read-your-writes, monotonic reads, phantom commits, ack honesty,
   read consistency, serializability total-order check with bounded
   alternative-order search).
8. `sdk.py` -- run your own Python service inside the machine:
   replicas, fault-injected message delivery, ctx (virtual time,
   seeded RNG, send/query/timers/feature marks), disk
   snapshot/restore on crash, invariants over replicas + client
   history, seed search + replay, coverage-guided hunt + blind
   baseline over mutated faults/workloads.
   `example_counter.py` / `example_kv.py` / `example_queue.py` /
   `example_election.py` / `example_inventory.py` /
   `example_lock.py` / `example_outbox.py` /
   `example_ratelimit.py` / `example_cache.py` /
   `example_twopc.py` / `example_session.py` /
   `example_saga.py` / `example_breaker.py`
   -- buggy vs fixed services
   with measured failure rates.
9. `simulator.py`, `payment.py`, `checker.py`, `demo.py` -- the original
   single-node example: Ram has 1000, two payments of 700, balance -400.
10. `test_cluster.py`, `test_time_machine.py`, `test_shrink.py`,
   `test_hunt.py`, `test_faults.py`, `test_history.py`,
   `test_parallel.py`, `test_sdk.py`, `test_hardening.py`,
   `test_results.py`, `test_nodes.py`, `test_report.py`,
   `test_profiles.py`, `test_queue.py`, `test_intensity.py`,
   `test_serializability.py`, `test_sdk_hunt.py`,
   `test_copy_state.py`, `test_election.py`,
   `test_inventory.py`, `test_lock.py`,
   `test_outbox.py`, `test_ratelimit.py`,
   `test_cache.py`, `test_twopc.py`,
   `test_session.py`, `test_saga.py`,
   `test_breaker.py`, `test_checker.py`, `test_engine.py`,
   `test_simulator.py` -- 394 tests,
   including fixed mode surviving 500 seeds with a clean client
   history, replay being bit-identical, hunt beating blind search on
   coverage, targeted scenarios for each fault (expired payment
   accepted under clock skew, pause-burst overdraft, corrupted WAL
   replayed vs checksum-detected and recovered), parallel results
   matching sequential exactly, and a targeted
   stale-read scenario (buggy breaks read-your-writes and monotonic
   reads, fixed quorum read does not).
11. `pyproject.toml` -- packaging: `pip install .` + `time-machine`
    console script, flat `py-modules` layout, zero dependencies.
    `.github/workflows/tests.yml` -- CI on every push/PR: Python
    3.10/3.11/3.12, installs the package, runs the full test suite,
    a compare smoke test, and the examples. `LICENSE` -- MIT.
12. `TUTORIAL.md` -- step-by-step for a new user: clone, Ram demo,
    one buggy seed + replay, compare, shrink, hunt, HTML report,
    profile/intensity/nodes flags, write your own SDK service, run
    the tests; every command with verified expected output.
    `ARCHITECTURE.md` -- how determinism, faults, invariants, hunt,
    shrinker, and the SDK work, and the honest limits vs hypervisor
    DST. `CONTRIBUTING.md` -- setup, tests, determinism rules,
    checklists for adding a fault/feature/invariant.
    `CHANGELOG.md` -- release history with measured numbers.
    `RESULTS.md` -- the measured runs up to the 10000-seed soak:
    compare tables, failure-kind breakdowns, spot soaks (brutal,
    hot-account, 5 nodes at 2000 seeds), hunt vs blind at budget
    1000, and an honest reading of what fixed 0/10000 does and does
    not prove.
    `results.py` -- the breakdown aggregation behind it
    (`cli.py breakdown`).
13. `report.py` -- standalone HTML report for one run (`run --html`,
    `shrink --html`): classified problems, fault timeline, per-node
    balances with divergence highlighted, client history, coverage.
    Inline CSS, no JS, no external assets, byte-identical re-renders.

## Why this matters

Rare ordering bugs crash payment systems, double-charge customers, and
corrupt databases in production -- and afterwards nobody can reproduce
them. Deterministic simulation turns "it happened once, nobody knows
why" into "seed 2, three payments, here is the exact moment it broke."

How it works under the hood — determinism, the fault model, invariants,
hunt/shrinker/SDK design, and honest limitations vs hypervisor-based
DST — is in [ARCHITECTURE.md](ARCHITECTURE.md). Contributing rules
(especially the determinism rules) are in
[CONTRIBUTING.md](CONTRIBUTING.md); release history in
[CHANGELOG.md](CHANGELOG.md).

## Roadmap

- [x] Network faults: delay, drop, duplicate, partition + heal
- [x] Crash/restart with WAL recovery
- [x] Clock skew + payment expiry, long pause, disk corruption with
      per-entry WAL checksums
- [x] Multi-node ledger with quorum commit, generalized to N nodes
      (3/5/7 measured, majority quorum, default-3 runs bit-identical)
- [x] Coverage-guided seed search instead of blind seeds
- [x] Client history checker: what the customer saw must be true
- [x] SDK so a real service can run inside the machine
- [x] Shrink a failing trace to the smallest reproducing case
- [x] Packaging (`pip install .`, `time-machine` command) + CI on
      Python 3.10/3.11/3.12
- [x] Docs: ARCHITECTURE.md, CONTRIBUTING.md, CHANGELOG.md
- [x] Hardening: edge cases + input validation (90 tests)
- [x] Standalone HTML report for one seed (`run --html`, `shrink --html`)
- [x] Workload profiles (`--profile`): bursty / hot-account / chain /
      whale, fixed 0/500 under every shape, uniform bit-identical
- [x] Fault intensity levels (`--intensity`): mild / normal / brutal,
      fixed 0/500 at every level (brutal costs liveness, not safety),
      normal bit-identical
- [x] Serializability checker: total order over committed payments +
      reads, ack seq order verified as a serialization, bounded
      alternative-order search (inconclusive stated, never guessed);
      caught a real fixed-mode seq-gap bug under brutal faults
- [x] SDK coverage + hunt: `ctx.feature(...)` marks, automatic
      features, coverage-guided hunt over mutated faults/workloads
      with blind baseline; fixed examples 0/200 under hunt
- [x] v0.2.0 release: N-node clusters, workload profiles, fault
      intensity, serializability checker, SDK hunt, HTML reports,
      ~1.6x performance pass, 197 tests
- [x] v0.3.0 release: 10000-seed soak (buggy 9356/10000, fixed
      0/10000), quarantine-memory fix, TUTORIAL.md, SDK snapshot
      fast path (~2.1x queue example), leader-election and
      inventory-oversell examples, 235 tests
- [x] v0.4.0 release: distributed lock (fencing token),
      transactional outbox, rate limiter, cache invalidation and
      two-phase-commit examples -- ten SDK examples, every fixed
      version 0/200, 317 tests
- [x] v0.5.0 release: session revocation, saga compensation and
      circuit-breaker examples -- thirteen SDK examples, every
      fixed version 0/200, 375 tests

Not done, stated plainly:

- [ ] Run unmodified production code: this is single-process
      simulation of Python services written against the SDK, not a
      hypervisor (Antithesis-style DST runs real binaries). Closing
      that gap is a different, much larger project.
- [ ] A real user: no external service has been tested with this
      yet, and there is no payer proof -- the measured results are
      on the built-in ledger and the thirteen SDK examples.
- [ ] Richer fault timing in the SDK: `ctx.query` models
      reachability, not latency; snapshot-after-every-handler is
      simple but not free (plain-data `copy_state` fast path cut the
      queue example ~2.1x, but a snapshot still happens per handler).

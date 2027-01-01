# Measured results

Big measured run, **2026-12-27**. Every number below was produced by
the command shown next to it, on the build VM (shared, 4 vCPUs,
Python 3.12.3). Wall times on a shared VM vary run to run; failure
counts do not -- every run is deterministic from its seed, and
parallel aggregation is identical for any worker count.

Setup for all runs unless stated: 3-node replicated ledger,
40 payments per run, `uniform` workload profile, seeds `0..N-1`,
full fault model (partition +
heal, crash/restart, pause, clock skew, disk corruption, dropped /
duplicated / delayed messages), ledger invariants + client-history
checker both active.

## Compare: buggy vs fixed, 2000 seeds

```bash
python3 cli.py compare --seeds 2000 --workers 4
```

| mode  | seeds broke a rule | history violations | first failing seed |
|-------|-------------------:|-------------------:|-------------------:|
| buggy | **1853/2000 (92.7%)** | 1765/2000 (88.3%) | 0 |
| fixed | **0/2000 (0%)** | 0/2000 (0%) | -- |

Wall time 31.1s for 4000 runs (both modes) on the shared VM; wall
times vary, counts do not. For reference, the 500-seed subset of the
same run is the headline: buggy 455/500 (91.0%), fixed 0/500. The
2000-seed buggy rate (92.7%) is close to the 500-seed rate, so the
headline was not a small-sample fluke. These totals rose from
1768/2000 (430/500) when the serializability checker landed: it
judges a stricter property than the earlier history checks, so more
buggy seeds are caught. The buggy system did not change; fixed
stayed at 0.

## Speed: bench, before/after the performance pass

```bash
python3 cli.py bench --seeds 150 --workers 1,2,4
```

150 seeds per mode x 2 modes, 40 payments per run, pool startup
included, median of 3 runs each, measured back-to-back in one
session on the shared 4-vCPU VM (absolute numbers drift with VM
load -- an earlier quieter session saw 94 seeds/sec at 1 worker --
so the before/after ratio is the claim, not the absolutes):

| workers | before seeds/sec | after seeds/sec |
|--------:|-----------------:|----------------:|
| 1 | 42 | 71 |
| 2 | 61 | 84 |
| 4 | 68 | 99 |

An interleaved old-vs-new sequential A/B (300 runs = 150 seeds x
both modes, alternating old/new code, median of 3 each) measured
49 -> 79 runs/sec, about 1.6x. Profile function calls per 300 runs
fell from 8.5M to 3.6M. What changed: gossip computes its WAL union
once per reachable peer set instead of once per node; duplicate
replication is answered from a per-node WAL seq index instead of a
list scan; the per-event coverage observer is O(nodes); quorum
catch-up returns seq gaps from its own scan; seed derivation is
cached; the serializability search uses indexed list balances.
Behaviour is bit-identical: trace hashes for seeds 0/42 in both
modes unchanged, compare 500 still buggy 455/500 (history
430/500), fixed 0/500, full suite 196/196 pass.

## Failure-kind breakdown, buggy, 2000 seeds

```bash
python3 cli.py breakdown --mode buggy --seeds 2000 --workers 4
python3 cli.py breakdown --mode fixed --seeds 2000 --workers 4   # all zero
```

One seed can break several classes, so class seed counts overlap and
do not sum to 1853. "Instances" counts every individual problem
reported (e.g. one seed can double-apply several payments).

| failure class | seeds | % of seeds | % of failing | instances | first seed |
|---------------|------:|-----------:|-------------:|----------:|-----------:|
| history:serializability | 1673 | 83.7% | 90.3% | 1673 | 0 |
| history:read-your-writes | 1427 | 71.3% | 77.0% | 4191 | 0 |
| expired-committed | 754 | 37.7% | 40.7% | 1248 | 0 |
| convergence | 735 | 36.8% | 39.7% | 735 | 1 |
| double-apply | 500 | 25.0% | 27.0% | 910 | 2 |
| history:phantom-commit | 500 | 25.0% | 27.0% | 574 | 2 |
| wal-checksum-corruption | 368 | 18.4% | 19.9% | 368 | 1 |
| history:read-consistency | 330 | 16.5% | 17.8% | 429 | 1 |
| history:monotonic-reads | 125 | 6.2% | 6.7% | 131 | 25 |
| negative-balance | 0 | 0% | 0% | 0 | -- |
| money-conservation | 0 | 0% | 0% | 0 | -- |
| history:ack-honesty | 0 | 0% | 0% | 0 | -- |

Wall time 17.2s buggy, 11.2s fixed on the shared VM (buggy runs
also pay for the bounded serializability search on most seeds; fixed
takes the seq-order fast path). Wall times vary run to run.

Reading the table honestly:

- The dominant buggy failure is customer-visible, and the strongest
  checker sees the most of it: in 83.7% of seeds no total order
  consistent with the ack seqs explains the balances customers were
  shown (serializability). On the 500-seed subset the bounded search
  split that class honestly: 379 seeds where no total order explains
  the history at all, 25 where another order does (the seq numbering
  lied), 5 inconclusive at the 5000-step cap. Read-your-writes alone
  fires in 71.3%. Ledger-internal damage (convergence, double-apply,
  corruption replayed) is less frequent but common.
- Three classes never fired in 2000 buggy seeds. That is a property
  of this workload, not proof those bugs are impossible: starting
  balances (10000) are large next to payment amounts, so accounts
  rarely go negative; transfers conserve money by construction even
  when applied twice; and buggy acks, while premature, still carry a
  commit seq. The coverage-guided hunt below *does* reach
  `negative-balance` as a feature by mutating workloads -- the class
  exists, the standard workload just does not trigger it. The
  workload profiles below trigger it without any mutation:
  `hot-account` reaches negative balances in 346/500 buggy seeds.

## Soak: 10000 seeds, plus spot soaks

```bash
python3 cli.py compare --seeds 10000 --workers 4
python3 cli.py breakdown --mode buggy --seeds 10000 --workers 4
python3 cli.py breakdown --mode fixed --seeds 10000 --workers 4   # all zero
python3 cli.py compare --seeds 2000 --workers 4 --intensity brutal
python3 cli.py compare --seeds 2000 --workers 4 --profile hot-account
python3 cli.py compare --seeds 2000 --workers 4 --intensity brutal --profile hot-account
python3 cli.py compare --seeds 2000 --workers 4 --nodes 5
python3 cli.py compare --seeds 1000 --workers 4 --nodes 7
```

The biggest run yet, same setup (3 nodes, 40 payments, uniform,
normal intensity unless stated). The soak earned its keep: its
first brutal spot run found fixed mode failing 1/2000 seeds
(seed 566, below), a real bug the 500-seed tables could not see.
The numbers here are after that fix; the affected brutal soak was
re-run, and fixed breakdown 10000 was re-run on the fixed code
(buggy paths do not touch the changed code -- buggy 455/500 and
brutal buggy 463/500 are unchanged, trace hashes unchanged).

| run | buggy broke a rule | buggy history | fixed broke a rule |
|-----|-------------------:|--------------:|-------------------:|
| compare 10000 | **9356/10000 (93.6%)** | 8882/10000 (88.8%) | **0/10000** |
| brutal, 2000 | 1858/2000 (92.9%) | 1746/2000 | **0/2000** |
| hot-account, 2000 | 1941/2000 (97.1%) | 1741/2000 | **0/2000** |
| brutal + hot-account, 2000 | 1865/2000 (93.3%) | 1746/2000 | **0/2000** |
| 5 nodes, 2000 | 1884/2000 (94.2%) | 1811/2000 | **0/2000** |
| 7 nodes, 1000 | 961/1000 (96.1%) | 909/1000 | **0/1000** |

First failing buggy seed is 0 in every row. Wall times on the
shared VM (counts are deterministic, times are not): compare
10000 took 158s for 20000 runs (~126 runs/sec), breakdown buggy
10000 164s, breakdown fixed 10000 96s; spot soaks 29s (brutal),
47s (hot-account), 51s (5 nodes). A second measured pass on the
same shared VM (heavier load) got the same counts with compare
10000 in 213s, brutal 33s, hot-account 45s, brutal + hot-account
33s, 7 nodes (1000 seeds) 36s -- counts reproduce, wall times do
not.

Failure-kind breakdown, buggy, 10000 seeds (classes overlap, as
before; the three classes that never fired in 2000 seeds --
negative-balance, money-conservation, ack-honesty -- still never
fire in 10000 uniform seeds, for the workload reasons above):

| failure class | seeds | % of seeds | % of failing | instances | first seed |
|---------------|------:|-----------:|-------------:|----------:|-----------:|
| history:serializability | 8343 | 83.4% | 89.2% | 8343 | 0 |
| history:read-your-writes | 7215 | 72.2% | 77.1% | 20757 | 0 |
| expired-committed | 3853 | 38.5% | 41.2% | 6710 | 0 |
| convergence | 3761 | 37.6% | 40.2% | 3761 | 1 |
| double-apply | 2613 | 26.1% | 27.9% | 4841 | 2 |
| history:phantom-commit | 2614 | 26.1% | 27.9% | 3009 | 2 |
| wal-checksum-corruption | 1831 | 18.3% | 19.6% | 1831 | 1 |
| history:read-consistency | 1657 | 16.6% | 17.7% | 2114 | 1 |
| history:monotonic-reads | 629 | 6.3% | 6.7% | 656 | 25 |
| negative-balance | 0 | 0% | 0% | 0 | -- |
| money-conservation | 0 | 0% | 0% | 0 | -- |
| history:ack-honesty | 0 | 0% | 0% | 0 | -- |

Fixed breakdown over the same 10000 seeds: every class zero.

The bug the soak caught, honestly: brutal seed 566 committed seq 1
on nodes {1,2}; node 2's copy was disk-corrupted, node 2 crashed
and quarantined it on restart (recovery from peers failed -- node 1
was partitioned away, node 0 never had it), and a later {0,2}
quorum read answered a stale balance. The B16 seq-gap guard could
not see it: quarantine had erased the evidence seq 1 existed, so
an empty WAL union looked like a short history instead of a lost
entry -- a trailing loss, the same shape as the old nodes=1
highest-seq losses. Fix: nodes remember quarantined/corrupted
seqs as disk metadata (`known_missing_seqs`, cleared when a valid
copy lands back on disk), and quorum decisions treat any seq up
to the highest known one that is absent from the checksum-valid
union as missing, rejecting safely. Seed 566 now rejects the read
and the next payment, then heals; pinned by a regression test.
The same trailing-loss shape also fired at brutal + hot-account
seed 1763 (fixed 1/2000 before the fix, 0/2000 after, in the
table above).
Side effect, also measured: single-node fixed mode went from
3/200 failing seeds to 0/200 -- safety by refusing to work after
corruption, since there is no replica to recover from (see the
cluster-size section).

Updated bound: 0 failures in 10000 iid seeds puts the per-seed
fixed failure rate under ~0.03% at 95% confidence (rule of three:
3/10000), *for this workload and fault model*. That is a bound on
how often this model can break the fixed design, not a proof and
not a production guarantee -- and seed 566 is the standing
reminder that the bound was ~0.15% at 2000 seeds while a real bug
sat at brutal seed 566, outside the headline configuration. The
spot soaks exist because the headline configuration is not where
the remaining bugs were.

## Coverage-guided hunt vs blind search

```bash
python3 cli.py hunt --mode buggy --budget 1000 --compare
python3 cli.py hunt --mode fixed --budget 500
```

| search | mode | budget (runs) | failures | feature coverage |
|--------|------|--------------:|---------:|-----------------:|
| hunt (guided) | buggy | 1000 | **949** | **47/60** |
| blind sequential | buggy | 1000 | 910 | 44/60 |
| hunt (guided) | fixed | 500 | **0** | 37/60 |

Features only the hunt reached (buggy): `duplicate-payment-received`,
`insufficient-reject`, `negative-balance`. Wall time 32.0s for the
buggy hunt+blind pair (2000 sequential runs), 4.1s for the fixed
hunt, on the shared VM.

Caveat, stated plainly: the hunt searches a wider input space than
blind search -- mutated workloads, not just standard seeds at
40 payments. That is exactly what coverage guidance is for, but it
means "949 vs 910" is not a same-inputs race; the coverage gap
(47 vs 44 of 60 features) is the cleaner claim. At budget 200 the
hunt won coverage but not failure count (183 vs 190); at budget 1000
it wins both.

## What "fixed 0/2000" does and does not prove

Does prove, within this model:

- Across 2000 independently seeded worlds -- each with a partition,
  a crash/restart, a pause, clock skew, possible disk corruption, and
  dropped/duplicated/delayed messages -- the fixed design (quorum
  commit, atomic check-and-debit, idempotency keys, quorum-interval
  expiry, WAL checksums with peer recovery, quorum reads) never broke
  a ledger invariant or a client-history property.
- The coverage-guided hunt, actively steering toward unexplored
  fault combinations, also found nothing in 500 fixed runs while
  reaching 37/60 features. (The remaining features are mostly
  buggy-only behaviours, e.g. `expired-committed`, that fixed mode
  cannot exhibit by construction.)
- As a rough statistical bound: 0 failures in 2000 iid seeds puts the
  per-seed failure rate under ~0.15% at 95% confidence (rule of
  three), *for this workload and fault model*.

Does not prove:

- Correctness in general. This is simulation testing, not a proof:
  seeds sample the space, they do not exhaust it.
- Anything outside the model: five workload profiles (below, 500
  seeds each; the 2000-seed run is `uniform`), 40 payments,
  5 accounts, 3 nodes for the headline numbers, single-process
  Python simulation of the
  ledger logic -- not the real network, disk, OS, or a production
  binary. Real systems also fail in ways this fault model does not
  contain (Byzantine behaviour, correlated failures, operator error).
- That the invariant set is complete. The checker judges the rules
  it knows; a bug that breaks an unlisted rule passes silently.

The honest one-line summary: **the buggy design breaks in 92.7% of
simulated worlds and the fixed design in 0 of 2000, under a fault
model harsh enough to break the buggy one almost every time.** That
is strong evidence the fixes address the modelled failure modes --
and it is not a guarantee about production.

## Cluster size: 3 vs 5 vs 7 nodes, 500 seeds each

```bash
python3 cli.py compare --seeds 500 --workers 4            # 3 nodes (quorum 2)
python3 cli.py compare --seeds 500 --workers 4 --nodes 5  # quorum 3
python3 cli.py compare --seeds 500 --workers 4 --nodes 7  # quorum 4
```

| nodes | quorum | buggy broke a rule | buggy history | fixed broke a rule |
|------:|-------:|-------------------:|--------------:|-------------------:|
| 3 | 2 | 455/500 (91.0%) | 430/500 | **0/500** |
| 5 | 3 | 458/500 (91.6%) | 435/500 | **0/500** |
| 7 | 4 | 478/500 (95.6%) | 453/500 | **0/500** |

The partition fault cuts off a seed-chosen minority subset (smaller
than a quorum), so the majority side can still commit in fixed mode
and the minority side provably cannot -- pinned by a targeted test at
5 nodes. Buggy gets *worse* as the cluster grows: more replicas means
more stale single-replica reads and more chances for a payment acked
on one node to be missing from the replica a customer reads. Fixed
stays at zero at every size. Default 3-node trace hashes are
bit-identical to before the generalization (pinned by regression
tests in `test_nodes.py`); the failure totals moved only because
the serializability checker is stricter than the checks before it.

Degenerate sizes, measured honestly: `--nodes 4` (quorum 3, same as 5
-- even sizes waste a node) gives buggy 93/100, fixed 0/100.
`--nodes 1` (quorum 1, partition impossible) gives buggy 112/200 and
fixed 0/200. That zero is safety by refusing to work: with one node
there is no replica to recover a corrupted WAL entry from, so once
an entry is quarantined the node remembers its seq
(`known_missing_seqs`) and rejects every later read and payment
rather than decide from incomplete state -- the acked payment's
data is still gone (final sync restores it from the simulator's
committed set; a real single node has no such oracle). The measured
history: 19/200 fixed failures before the seq-gap guard, 3/200
after it (highest-seq losses left no gap to detect), 0/200 after
the quarantine-memory fix the B21 soak provoked. With corruption
disabled, fixed single-node is also 0/200. Replication is what
turns that refusal back into service; nodes=1 is a sanity mode,
not a safe deployment.

## Workload profiles, 500 seeds each

```bash
python3 cli.py compare --seeds 500 --workers 4 --profile uniform
python3 cli.py compare --seeds 500 --workers 4 --profile bursty
python3 cli.py compare --seeds 500 --workers 4 --profile hot-account
python3 cli.py compare --seeds 500 --workers 4 --profile chain
python3 cli.py compare --seeds 500 --workers 4 --profile whale
python3 cli.py breakdown --mode buggy --seeds 500 --workers 4 --profile hot-account
```

Same fault model, same invariants, same client reads; only the
payment shape changes. `uniform` is the original workload and is
bit-identical to before profiles existed (same trace hashes --
pinned by regression tests in `test_profiles.py`; failure totals
moved only because the serializability checker is stricter).

| profile | shape | buggy broke a rule | buggy history | fixed |
|---------|-------|-------------------:|--------------:|------:|
| uniform | amounts 100-700, times 0-400ms | 455/500 (91.0%) | 430/500 | **0/500** |
| bursty | bursts of 8 within ~5ms | 449/500 (89.8%) | 423/500 | **0/500** |
| hot-account | ~80% touch one draining account | 478/500 (95.6%) | 424/500 | **0/500** |
| chain | A->B->C->..., 3000-5000, 10ms apart | 464/500 (92.8%) | 439/500 | **0/500** |
| whale | ~15% payments of 6000-12000 | 455/500 (91.0%) | 417/500 | **0/500** |

Fixed is 0/500 under every shape: quorum commit with atomic
check-and-debit does not care how contention is shaped, which is the
point of measuring it. Buggy totals move modestly (history
violations dominate everywhere), but *which* ledger rules break
changes completely. Negative-balance seeds in buggy mode, from
`breakdown --seeds 500` per profile:

| profile | negative-balance seeds | instances | first seed |
|---------|-----------------------:|----------:|-----------:|
| uniform (2000 seeds) | 0/2000 | 0 | -- |
| bursty | 0/500 | 0 | -- |
| hot-account | **346/500 (69.2%)** | 1029 | 0 |
| chain | 62/500 (12.4%) | 179 | 0 |
| whale | 125/500 (25.0%) | 400 | 2 |

That is the honest value of the profiles: a failure class the
standard workload never reaches in 2000 seeds is the *majority*
outcome under the shape real payment systems actually fear -- one
hot account draining while replicas disagree about its balance.
Seed 0 under `hot-account` already ends with the hot account at
-5100 on every replica; `python3 cli.py shrink --mode buggy
--seed 0 --profile hot-account` minimizes it like any other failure.

## Fault intensity, 500 seeds each

```bash
python3 cli.py compare --seeds 500 --workers 4 --intensity mild
python3 cli.py compare --seeds 500 --workers 4 --intensity normal
python3 cli.py compare --seeds 500 --workers 4 --intensity brutal
```

Same workload, same invariants; only fault severity changes.
`normal` is the original fault model and is bit-identical to before
intensities existed (same trace hashes -- pinned by regression tests
in `test_intensity.py`; failure totals moved only because the
serializability checker is stricter). The same labelled RNG
streams are drawn in the same order at every level; only thresholds
and ranges change, so fault occurrence is monotone per seed (a fault
that fires at `mild` fires at `brutal` for that seed).

How often each fault actually fired, of 500 seeds:

| fault | mild | normal | brutal |
|-------|-----:|-------:|-------:|
| partition | 151 | 500 | 500 |
| crash | 136 | 500 | 500 |
| long pause | 138 | 500 | 500 |
| disk corruption | 6 | 97 | 416 |

Severity when they fire (averages over the 500 seeds): partition
window 153ms (mild) / 279ms (normal) / 707ms (brutal); pause 76 /
173 / 397ms; raw clock skew capped at ±60 / ±200 / ±400ms (synced
residual ±5 / ±20 / ±60ms, with the quorum expiry interval bound
widened to match). Network: replication drop 5% / 25% / 50%,
duplicate delivery 0.2% / 1% / 5%, transit slow tail 1% / 5% / 20%.

| intensity | buggy broke a rule | buggy history | fixed | fixed avg committed /40 | fixed avg rejected /40 |
|-----------|-------------------:|--------------:|------:|------------------------:|-----------------------:|
| mild | 260/500 (52.0%) | 254/500 | **0/500** | 37.8 | 2.2 |
| normal | 455/500 (91.0%) | 430/500 | **0/500** | 23.3 | 16.7 |
| brutal | 463/500 (92.6%) | 437/500 | **0/500** | 7.1 | 32.9 |

(The committed/rejected averages are the mean of the verdict counts
over the same 500 fixed seeds; `compare` prints the failure counts,
the averages come from aggregating `Cluster(seed, "fixed",
intensity=...).run()` verdicts.)

The honest brutal finding is about liveness, not safety. Under
brutal faults a majority is often unavailable (long partition +
crash + freeze overlapping) and the synced-clock bound is wide, so
fixed mode safely rejects most payments -- no quorum, or expiry
uncertain -- committing only ~7 of 40 per seed. It never commits
unsafely to stay available: 0/500 safety or history violations --
including serializability, after the seq-gap guard the checker
itself provoked (brutal seed 145: a quorum read had answered a
balance omitting a committed payment whose only quorum copy was
disk-corrupted; fixed now rejects safely on a seq gap instead) and
the quarantine-memory fix the soak provoked (brutal seed 566, in
the soak section above -- outside this 500-seed table, which is
why the table alone did not catch it).
That is the correct trade for a payment ledger, and the table puts
a number on its price. Buggy mode, which never rejects for safety,
commits more and breaks a rule in 463/500 seeds.

Even at `mild` -- faults in only ~30% of seeds, small skew, rare
corruption -- buggy breaks a rule in 260/500 seeds, almost all of
them history violations (254/500): a single stale replica answering
a balance read is enough, no dramatic fault required.

## SDK examples, 200 seeds each (counter/KV/queue from the start; election + inventory at v0.3.0; lock, outbox, rate-limiter, cache and two-phase-commit at v0.4.0; session revocation, saga compensation and circuit breaker at v0.5.0)

Thirteen runnable services written against the SDK, buggy vs fixed,
full fault model (delay/drop/duplicate/partition/pause/crash),
200 seeds each unless stated:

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

| example | invariant | buggy broke it | fixed broke it |
|---------|-----------|---------------:|---------------:|
| counter | no lost/double increments | 200/200 | **0/200** |
| KV store | no stale reads | 186/200 | **0/200** |
| job queue | exactly-once | 199/200 (lost 87, duplicated 198) | **0/200** |
| leader election | one leader per term, distinct majority | 75/200 (two leaders in all 75); 64/100 at 5 nodes | **0/200**; 0/100 at 5 nodes |
| inventory | confirmed <= stock, no key twice, stock >= 0 | 197/200 (oversold 161, same key twice 91, negative stock 172; avg 12.7 buyers confirmed for 10 units) | **0/200** (avg 9.9 of 10 units sold) |
| distributed lock | no stale holder overwrites a newer write (fencing order) | 195/200 (24 clients, 150ms lease, work 50-190ms; avg 19.2 writes accepted) | **0/200** (avg 10.0 writes accepted) |
| transactional outbox | every confirmed order charged + emailed exactly once, no phantom effect | 200/200 (16 orders + retries; lost event 197, double charge/email 195; avg 9.5/15.9 confirmed orders completed) | **0/200** (avg 15.8/15.8 confirmed orders completed) |
| rate limiter | <= 20 distinct requests admitted per key/window, no request id admitted twice | 200/200 (limit 20, 40 requests + retries; over-admitted in 200, same request twice in 200; avg 33.7 distinct admitted) | **0/200** (avg 20.0 distinct admitted) |
| cache invalidation | no read older than a write acked before it started; no session price regression | 194/200 (8 price writes, 72 reads; stale read in 194, session regression in 152; avg 69.7/72 reads served) | **0/200** (avg 63.8/72 reads served, avg 6.7/8 writes acked) |
| two-phase commit | both shards exactly once or neither, money total conserved, committed applied on majority, aborted applied nowhere | 200/200 (16 transfers + retries; partial in 200, applied twice in 200, money total wrong in 200; avg 15.9/16 told committed) | **0/200** (avg 15.7/16 transfers committed) |
| session revocation | no request accepted with token epoch older than a logout acked before it started | 196/200 (4 users, logout x2, 24 legit + 24 stolen-token requests; avg 7.4/24 stolen-token requests accepted, avg 7.3/8 logouts acked) | **0/200** (avg 18.8/24 legit requests accepted, avg 5.5/8 logouts acked; stolen tokens accepted only when the logout was never acked before the request) |
| saga compensation | final state fully booked (flight+hotel+charge once) or fully compensated (refund/cancels exactly once), no orphan/double | 200/200 (12 trips + retries, hotel sold out / card declined on half; orphan/partial in 88, effect twice in 200) | **0/200** (avg 11.8/12 sagas finished, 5.9 booked) |
| circuit breaker | downstream calls per 500ms window <= 12, at most one probe per half-open epoch, no request id executed twice | 200/200 (36 requests + 2 retries each, downstream down t=400-1750ms; overload in 200, executed twice in 200, multiple probes in 200; avg 86.5 downstream calls, avg worst window 20.1/12) | **0/200** (avg 21.2 downstream calls, avg worst window 7.0/12, avg 10.5/12 post-recovery requests succeeded) |

Fixed-mode liveness is part of the claim, not an afterthought:
election had a leader present at the end of every run checked
(100/100 seeds), inventory still sold avg 9.9 of 10 units, and
the fenced lock still accepted avg 10.0 writes per run, and the
outbox saga completed avg 15.8 of 15.8 confirmed orders, and the
rate limiter admitted avg 20.0 distinct requests against a limit
of 20, and the versioned cache still served avg 63.8 of 72 reads
(the rest honestly refused without a quorum instead of serving a
stale price), and two-phase commit still committed avg 15.7 of
16 transfers, and session revocation still accepted avg 18.8
of 24 legit requests, and the saga still finished avg 11.8 of
12 trips (5.9 booked, the rest compensated), and the circuit
breaker still let avg 10.5 of 12 post-recovery requests succeed
-- safety was not bought by refusing to work. The full suite at v0.3.0 was 235 tests; at v0.4.0, with
the lock, outbox, rate-limiter, cache and two-phase-commit
examples, it was 317 tests; with session revocation it was 337;
with saga compensation it was 356; at v0.5.0, with session
revocation, saga compensation and the circuit breaker, it was
375 tests; with the input-validation hardening below, it is
394 tests.

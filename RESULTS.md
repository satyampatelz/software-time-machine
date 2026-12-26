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
fixed 3/200 -- every fixed failure is a disk-corruption seed: with
one node there is no replica to recover a corrupted WAL entry from,
so an acked payment can be lost. It was 19/200 before the seq-gap
guard: most losses now leave a detectable seq gap and reject safely
instead, and the remaining 3 lose the highest-seq entry, which
leaves no gap to detect. With corruption disabled, fixed
single-node is 0/200. That is exactly the failure replication exists
to prevent; nodes=1 is a sanity mode, not a safe deployment.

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
disk-corrupted; fixed now rejects safely on a seq gap instead).
That is the correct trade for a payment ledger, and the table puts
a number on its price. Buggy mode, which never rejects for safety,
commits more and breaks a rule in 463/500 seeds.

Even at `mild` -- faults in only ~30% of seeds, small skew, rare
corruption -- buggy breaks a rule in 260/500 seeds, almost all of
them history violations (254/500): a single stale replica answering
a balance read is enough, no dramatic fault required.

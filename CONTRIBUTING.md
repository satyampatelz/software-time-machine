# Contributing

Thanks for looking. This is a small, dependency-free Python project; the
whole thing is meant to be readable end to end. Read
[ARCHITECTURE.md](ARCHITECTURE.md) first — especially the determinism
rules below, which are the one place a casual change can silently break
everything.

## Setup

Python 3.10+. No runtime dependencies, nothing to install to run from a
clone:

```bash
git clone https://github.com/satyampatelz/software-time-machine
cd software-time-machine
python3 cli.py compare --seeds 50     # smoke test
```

Optional: `pip install .` provides the `time-machine` console script
(same commands as `python3 cli.py ...`).

## Run the tests

```bash
python3 -m unittest discover -v
# or explicitly:
python3 -m unittest test_time_machine test_cluster test_shrink test_hunt \
    test_faults test_history test_parallel test_sdk -v
```

68 tests, roughly half a minute. CI runs the same suite on Python
3.10/3.11/3.12 plus a compare smoke test and the examples. A change is
not done until the full suite passes — several tests assert exact
measured behaviour (fixed mode surviving 500 seeds with a clean client
history, replay bit-identical, parallel results matching sequential
exactly), so a red test usually means behaviour changed, not that the
test is wrong. If behaviour *should* change, update the test and the
README numbers in the same commit and say why.

Quick manual checks worth running after touching the cluster, hunt, or
shrinker:

```bash
python3 cli.py compare --seeds 500            # buggy 455/500, fixed 0/500
python3 cli.py hunt --mode buggy --budget 200 --compare
python3 cli.py shrink --mode buggy --seed 2   # 40 -> 3 payments
python3 example_counter.py && python3 example_kv.py
```

## Determinism rules (non-negotiable)

A run must be a pure function of `(seed, workload)`. In simulation paths
(`engine.py`, `cluster.py`, `history.py`, `hunt.py`, `shrink.py`,
`sdk.py`, and any service written against the SDK):

1. **No wall clock.** Never `time.time()`, `datetime.now()`, or
   `perf_counter()` to decide simulated behaviour. Virtual time comes
   from the engine (`engine.now`, `ctx.now()`). (`parallel.py` timing a
   benchmark is the one legitimate exception — it measures the machine,
   it does not feed the simulation.)
2. **No global randomness.** Never the module-level `random` functions.
   Every decision draws from a labelled seeded stream:
   `engine.rng_for("label")`, `ctx.rng("label")`, or
   `random.Random(derive_seed(seed, "label"))`.
3. **New decision, new label.** Do not draw extra values from an
   existing stream — that reshuffles every later decision in that stream
   and changes every existing seed's world. Add a new labelled stream
   instead (this is how clock skew / pause / corruption were added
   without moving the original partition/crash timeline).
4. **Per-payment fate stays per-payment.** Anything decided about one
   payment (transit, duplicate, replication drop) must come from that
   payment's own stream (`payment:<id>...`), never a shared one —
   compositional determinism is what makes shrinking sound.
5. **No iteration-order dependence.** Do not let `set`/`dict` iteration
   order, hash randomization (`PYTHONHASHSEED`), or object identity
   decide event order or outcomes. Sort before iterating when order can
   matter. Event tie-breaking is hash-derived from event identity; keep
   event names stable and meaningful.
6. **No I/O, threads, or environment reads** in simulation paths. A run
   must not depend on the machine it runs on.

If you break one of these, replay stops being exact and the trace hash
stops meaning anything. The replay tests will usually catch it; a change
that alters trace hashes for existing seeds needs an explicit reason in
the commit message.

## Adding a fault

Checklist, using clock skew / pause / disk corruption as the template:

- [ ] Draw its schedule from a **new labelled stream** (or append draws
      at the end of the `"faults"` stream in `fault_schedule()`), so
      existing seeds' other fault windows do not move.
- [ ] Heal/end the fault well before the final sync, so a correct
      system can still converge and the checker can demand it.
- [ ] Make `buggy` actually vulnerable and `fixed` actually safe — if
      both behave the same, the fault tests nothing. State the
      mechanism in a code comment.
- [ ] Add coverage features to `cluster.FEATURES` for: fault occurred,
      fault bit the buggy mode, fixed mode defended. (Feature count is
      quoted in the README/hunt output — update both.)
- [ ] Support a fault override (the `faults=` dict on `Cluster`) so a
      targeted test can aim the fault exactly instead of hunting seeds.
- [ ] Tests: one targeted scenario per mode (buggy breaks, fixed
      survives the identical setup), plus the 500-seed fixed-survival
      test must still pass.
- [ ] Update the fault table in ARCHITECTURE.md and the fault list +
      measured numbers in README.md (re-run `compare --seeds 500`).

## Adding a coverage feature

- [ ] Add the name to `cluster.FEATURES` (kebab-case, describes the
      situation, not the outcome alone: `crash-during-partition`, not
      `bad-crash`).
- [ ] Emit it at the moment the situation is observed. Transient states
      (divergence, negative balance) belong in `Cluster._observe()`,
      which runs after every event.
- [ ] Check the hunt can plausibly reach it; if only a mutation can,
      consider whether a new operator is warranted (below).
- [ ] Update the feature count wherever quoted (README, ARCHITECTURE).

## Adding an invariant

- [ ] Ledger/state invariants go in `Cluster.verdict()`; client-visible
      properties go in `history.check_history()`. SDK invariants are
      user functions — new *example* invariants belong in the examples.
- [ ] The problem string must name the exact node/payment/history
      entries involved. "Invariant violated" with no evidence is a bug
      report nobody can replay.
- [ ] Prove it can fail: a targeted test where buggy mode violates it.
      Prove it does not false-alarm: fixed mode over 500 seeds stays
      clean.
- [ ] If it changes failure counts, re-measure and update README +
      CHANGELOG numbers. Never quote a number you did not just run.

## Adding a hunt mutation operator

- [ ] Operators take `(rng, genome, corpus)` and return a new `Genome`;
      all randomness from the passed `rng`.
- [ ] Aim at structure: read `fault_schedule(genome.seed)` and shape the
      workload toward a window, rather than random noise. Random
      mutation is what blind search already does.
- [ ] Keep workload size bounded (the hunt truncates at
      `payments + 15`); a mutation that doubles run cost breaks the
      budget comparison.
- [ ] Register it in `OPERATORS`, keep hunt determinism (same hunt seed
      → same result), and re-run the budget-200 comparison for the
      README if numbers move.

## Commit style

- One genuine change per commit; no padding, no "misc fixes" bundles.
  A feature, its tests, and its doc updates may be separate commits —
  that is the history this repo already has.
- Subject line: imperative, specific, says what and why it matters.
  Examples from this repo:
  - `Add deterministic engine with virtual time and trace hash`
  - `Add cluster tests: fixed mode survives 500 seeds`
  - `Update README for the real cluster version with measured results`
- If a commit changes measured numbers, put the new numbers in the
  commit body and update README/CHANGELOG in the same batch.
- Docs-only commits are welcome and should say so.

## Code style

- Flat top-level modules in the repo root; new modules must be added to
  `py-modules` in `pyproject.toml` or `pip install .` will miss them.
- Type hints on public functions; `from __future__ import annotations`
  at the top, matching existing files.
- Comments explain *why* (the mechanism, the bug shape, the measured
  reason), not what the next line does. The existing code is the style
  guide.
- No new runtime dependencies. The zero-dependency property is a
  feature; test-only needs should still be argued for.
- Honest claims only: no number in docs that was not measured by a
  command a reader can re-run, and limitations stated next to the claim
  they qualify (see the Speed and hunt sections of the README).

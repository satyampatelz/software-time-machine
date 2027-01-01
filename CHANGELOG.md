# Changelog

All notable changes to this project. Numbers are measured on the build
VM with the commands in the README; failure counts are seeds (of 500,
40 payments each) in which buggy mode broke at least one rule, with
fixed mode at 0/500 in every entry unless stated otherwise.

## [Unreleased]

### Fixed

- Input validation hardening (suite 375 -> 394 tests): non-integer
  payment amounts (floats, bools) are rejected by `PaymentSystem`;
  the invariant checker validates integer balances and starting
  total; `Engine` and `Simulator` reject negative/non-integer
  virtual times; failure aggregation counts unknown classes as
  `other` instead of crashing and breakdown formatting survives
  zero failure totals; `shrink`, parallel search, `hunt` and
  `blind_search` validate mode/budget/worker/seed/payment counts
  as integers in range. New `test_checker.py`, `test_engine.py`
  and `test_simulator.py` cover the previously untested modules.

## [0.5.0] - 2026-12-31

Fifth release: three new SDK examples join the ten at v0.4.0 --
session token revocation, saga compensation, and circuit breaker
with retry storm -- for thirteen runnable buggy vs fixed services,
each measured over 200 seeds under the full fault model. Buggy
session revocation accepted a stolen token after an acked logout
in 196/200 seeds, buggy saga broke atomicity in 200/200, and the
buggy circuit breaker broke breaker safety in 200/200 (avg 86.5
downstream calls against a 12-per-window budget); every fixed
version broke its invariant in 0/200 and stayed live (avg 18.8/24
legit requests accepted, avg 11.8/12 sagas finished, avg 10.5/12
post-recovery requests succeeded). Suite: 375 tests. Testing
caught one fixed-mode saga bug (seed 79, effect without outcome
record never cancelled), fixed and regression-tested.

### Added

- **SDK example 13: circuit breaker + retry storm**
  (`example_breaker.py`, `test_breaker.py`, suite 356 -> 375):
  36 client requests (+2 retries each, same request id)
  through 3 gateways to a downstream that is down
  t=400-1750ms, budget 12 downstream calls per 500ms window,
  full fault model. Buggy breaker keeps a local, memory-only
  failure count with no request-id dedup, and a failed
  half-open probe merely counts as one failure and closes it
  again, so all gateways probe at once and retries multiply
  load on the sick downstream -- measured 200/200 seeds broke
  breaker safety (overload in 200, a request executed twice
  in 200, multiple probes in one epoch in 200; avg 86.5
  downstream calls, avg worst window 20.1/12; first seed 0:
  14 calls in window 0). Fixed breaker majority-records
  breaker epochs (persisted, first transition wins), claims
  the single half-open probe as an epoch-fenced lease,
  reserves each downstream call against the window retry
  budget on a majority deduped by request id, and fails fast
  while open / probe-claimed / budget-spent / no-quorum --
  0/200 broke safety, avg 21.2 downstream calls, avg worst
  window 7.0/12, avg 10.5/12 post-recovery requests
  succeeded (liveness). Stated price: fail-fast rejects some
  requests the downstream might have answered, a minority
  partition cannot call downstream, and recovery waits for
  the single probe.

- **SDK example 12: saga compensation / trip booking**
  (`example_saga.py`, `test_saga.py`, suite 337 -> 356): 12 trip
  bookings (+1 retry each, same saga id), flight -> hotel ->
  charge, with the hotel sold out or the card declined on half
  the trips, 3 nodes, full fault model. Buggy saga runs steps
  and compensations from memory-only timers with no saga log
  and no idempotency (crash mid-saga loses the refund/cancel,
  retry re-books and re-charges, duplicated compensation
  refunds twice) -- measured 200/200 seeds broke saga
  atomicity (orphan/partial in 88 seeds, an effect applied
  twice in 200; first seed 0: trip-0 flight/hotel/charge each
  applied twice). Fixed saga majority-persists every step
  outcome and the booked/compensate decision (first decision
  wins) before acking, applies steps and reverse
  compensations idempotently by saga id, and a recovery tick
  re-drives unfinished sagas from the log -- 0/200 broke
  atomicity, avg 11.8/12 sagas finished (5.9 booked, the rest
  compensated exactly once). Stated price: compensation is
  not rollback (a charge and refund may both be visible), and
  a minority partition cannot book trips. Testing caught one
  fixed-mode bug: a replica holding a flight effect without
  its outcome record was treated as terminal and never
  cancelled it (seed 79) -- recovery now compensates
  effect-known steps too, regression-tested.

- **SDK example 11: session token revocation / logout
  everywhere** (`example_session.py`, `test_session.py`, suite
  317 -> 337): 4 users log in (token epoch 1), revoke every
  session (epoch 2), log in again, revoke again (epoch 3),
  while an attacker retries stolen old-epoch tokens -- 24
  legit + 24 stolen-token requests on 3 auth nodes, full fault
  model. Buggy auth trusts stateless tokens against a local,
  memory-only revocation list and broadcasts revocations
  async (lost/delayed/partitioned broadcast = stolen token
  keeps working; delayed old login/revoke rewinds the epoch
  and resurrects tokens; crash forgets every logout) --
  measured 196/200 seeds accepted a revoked token (avg 7.4/24
  stolen-token requests accepted, avg 7.3/8 logouts acked;
  first seed 0: epoch1 token accepted after logout to epoch2
  was acked). Fixed auth majority-records the revocation
  epoch (persisted, monotonic) before acking the logout,
  majority-records issued sessions at login (superseded-epoch
  login refused), and quorum-validates every protected
  request with read-repair, refusing without a majority --
  0/200 accepted a revoked token, avg 18.8/24 legit requests
  accepted and 5.5/8 logouts acked. Stated price/limit:
  minority partitions refuse legit requests and logouts
  instead of trusting a local list; a minority-recorded
  login/revoke may later surface in a quorum (revoke fails
  closed; a rejected login may validate, never at an epoch
  an acked revocation superseded).

## [0.4.0] - 2026-12-30

Fourth release: five new SDK examples join counter, KV, queue,
leader election and inventory -- distributed lock with fencing
token, transactional outbox, distributed rate limiter, cache
invalidation, and two-phase commit -- for ten runnable buggy vs
fixed services, each measured over 200 seeds under the full fault
model. 317 tests, zero runtime dependencies. Headline measured
results at release: lock buggy 195/200 stale-write seeds, fixed
0/200; outbox buggy 200/200 broke exactly-once, fixed 0/200;
rate limiter buggy 200/200 broke the limit (avg 33.7 distinct
admitted against a limit of 20), fixed 0/200 (avg 20.0); cache
buggy 194/200 served a stale price, fixed 0/200; two-phase
commit buggy 200/200 broke atomicity, fixed 0/200. Every fixed
example stays live (avg writes/orders/admissions/reads/transfers
in RESULTS.md) -- safety was not bought by refusing to work.

### Added

- **SDK example 10: two-phase commit / atomic transfer across
  shards** (`example_twopc.py`, `test_twopc.py`, suite 300 ->
  317): 16 transfers (+1 retry each, same transaction id) from
  shard A to shard B on 3 nodes that are each a coordinator
  replica plus a replica of both shards, full fault model.
  Buggy transfer debits A locally, broadcasts the debit, then
  credits B from a memory-only timer, with no prepare, no
  decision log, and no transaction-id dedup -- measured 200/200
  seeds broke atomicity (partial transfer in 200 seeds, applied
  twice in 200, money total wrong in 200; avg 15.9/16 transfers
  told committed; first seed 0: replica total 6160 != 6000).
  Fixed transfer is two-phase commit: persisted prepare votes
  hold the debit amount, the commit/abort decision is
  majority-logged (first decision wins per replica) before any
  participant applies, applying moves both shards in one handler
  deduped by transaction id, and a recovery tick re-adopts and
  re-drives known decisions so a coordinator crashing
  mid-commit is finished by a survivor -- 0/200 broke atomicity,
  avg 15.7/16 transfers committed. Stated price: 2PC blocks
  without a majority and prepared holds tie up shard A's
  available balance until the decision lands.

- **SDK example 9: cache invalidation / stale price reads**
  (`example_cache.py`, `test_cache.py`, suite 281 -> 300): one
  product, 8 versioned price writes, 6 buyer sessions x 12 reads
  on 3 nodes that are each a DB replica plus a cache, full fault
  model. Buggy cache acks the write locally and fires async
  invalidation at peers, applies updates unconditionally, and
  reloads from its local DB replica on TTL expiry -- measured
  194/200 seeds served a stale price (stale read in 194 seeds,
  session price regression in 152, avg 69.7/72 reads served;
  first seed 0: buyer charged price 100 after v1 price 125 was
  acked). Fixed cache versions every value, records a write on
  a majority (persisted, monotonic -- older versions never
  regress a replica) before acking, quorum-reads the newest
  version before serving, read-repairs stale replicas, and
  refuses reads/writes without a majority instead of serving
  the cache on faith -- 0/200 served stale, avg 63.8/72 reads
  served and 6.7/8 writes acked. Stated limit: a write rejected
  after reaching only a minority may later become visible via a
  quorum read; versions never regress and no acked write is
  ever hidden.

- **SDK example 8: distributed rate limiter**
  (`example_ratelimit.py`, `test_ratelimit.py`, suite 264 -> 281):
  one hot API key, limit 20 admitted requests per window, 40
  unique requests (+1 retry each, same request id) on a 3-node
  limiter, full fault model. Buggy limiter checks a local counter
  and syncs counts periodically (120ms), with no request-id
  dedup and the counter memory-only -- measured 200/200 seeds
  broke the limit (over-admitted in 200 seeds, same request
  admitted twice in 200, avg 33.7 distinct requests admitted
  against a limit of 20; first seed 0: 38 admitted). Fixed
  limiter gathers admitted ids from a majority (majorities
  intersect, so the union holds every majority-recorded
  admission), records a new admission on a majority, persisted,
  before answering, dedups retries by request id, and rejects
  without recording when it cannot reach a majority -- 0/200
  broke the limit, avg 20.0 distinct requests admitted (the
  full limit used). A stray minority copy from an interrupted
  record round can never become admission 21: a retry finding
  one copy in a union already larger than the limit is
  rejected, while two or more copies prove a majority-recorded
  admission and still dedup; regression-tested.

- **SDK example 7: transactional outbox / exactly-once saga**
  (`example_outbox.py`, `test_outbox.py`, suite 248 -> 264):
  16 orders (+1 retry each) on a 3-node order service, every
  confirmed order must be charged exactly once and emailed
  exactly once, full fault model. Buggy saga saves the order
  locally, confirms, then publishes to payment/email consumers
  with no outbox and no consumer dedup, the pending publish a
  memory-only timer -- measured 200/200 seeds broke exactly-once
  (lost event in 197 seeds, double charge/email in 195, avg
  9.5/15.9 confirmed orders completed; first seed 0). Fixed saga
  records order + outbox event atomically, marks the event
  committed on a majority before confirming (a minority rejects
  without recording, and the relay verifies the majority commit
  before delivering, so a rejected order is never charged
  later), relays at-least-once until charge and email are each
  recorded on a majority, and consumers dedup by event id
  persisted in the disk snapshot -- 0/200 broke exactly-once,
  avg 15.8/15.8 confirmed orders completed. A unit test caught
  the first fixed draft recording on a minority before rejecting;
  the commit-mark design above is the fix, regression-tested.

- **SDK example 6: distributed lock with fencing token**
  (`example_lock.py`, `test_lock.py`, suite 235 -> 248): Kleppmann's
  classic lease problem -- 24 clients (+1 retry each) hold a 150ms
  lease from a 3-node lock service, work 50-190ms, then write to
  shared storage, full fault model. Buggy lock checks local state,
  grants locally, broadcasts "locked", writes unconditionally and
  releases without checking the holder, with holder/write-log
  memory-only -- measured 195/200 seeds broke no-stale-write (a
  holder paused or slow past its lease wakes and overwrites the
  newer value; avg 19.2 writes accepted, first seed 0). Fixed lock
  issues a strictly increasing fencing token from a majority
  (grant record + counter persisted in the disk snapshot), storage
  records a write on a majority only if its token beats every
  accepted token and fences off stale holders, and release only
  clears a matching token -- 0/200 broke no-stale-write, avg 10.0
  writes accepted (safety not bought by rejecting everyone).

## [0.3.0] - 2026-12-28

Third release: the ledger survives a 10000-seed soak (buggy
9356/10000 broke a rule, fixed 0/10000) after the soak itself
caught and fixed one fixed-mode bug, a 10-step TUTORIAL.md lands,
SDK snapshots get a plain-data fast path, and two new SDK examples
-- leader election and flash-sale inventory -- join counter, KV
and queue. 235 tests, zero runtime dependencies. Headline measured
results at release: ledger buggy 455/500 (9356/10000 in the soak),
fixed 0/500 (0/10000); election buggy 75/200 two-leader seeds,
fixed 0/200; inventory buggy 197/200 oversold, fixed 0/200 with
avg 9.9 of 10 units sold.

### Fixed

- **Quarantine memory for corrupted WAL entries**
  (`Node.known_missing_seqs` in `cluster.py`; regression tests in
  `test_serializability.py` / `test_nodes.py`, suite 208 -> 209):
  the 10000-seed soak's brutal spot run found fixed mode failing
  1/2000 seeds (seed 566). Seq 1 committed on nodes {1,2}, node
  2's copy was disk-corrupted and quarantined on restart, node 1
  was partitioned away, and a {0,2} quorum read answered a stale
  balance: quarantine had erased the evidence seq 1 existed, so
  the seq-gap guard saw an empty union and called it a short
  history. Nodes now remember quarantined/corrupted seqs as disk
  metadata (cleared when a valid copy lands back on disk), and
  quorum reads/payments reject safely if any seq up to the
  highest known one is absent from the checksum-valid union --
  trailing losses included. Brutal soak re-run: fixed 0/2000.
  Single-node fixed mode went 3/200 -> 0/200 failing seeds
  (safety by refusing to work after corruption; the acked data
  is still gone). Headline numbers unchanged: buggy 455/500,
  fixed 0/500, trace hashes unchanged, brutal fixed avg committed
  still 7.1/40.

### Added

- **SDK example 5: inventory reservation / oversell**
  (`example_inventory.py`, `test_inventory.py`, suite 222 -> 235):
  flash sale -- 10 units, 30 buyers plus 10 client retries with the
  same idempotency key, 3 nodes, full fault model. Buggy inventory
  checks local stock, decrements locally, broadcasts "decrement"
  and confirms immediately, with no idempotency anywhere and the
  confirmed-buyer list memory-only -- measured 197/200 seeds broke
  no-oversell (oversold in 161 seeds, same key confirmed as two
  reservations in 91, negative stock in 172; avg 12.7 distinct
  buyers confirmed for 10 units, first seed 0 with 16). Fixed
  inventory makes every unit a numbered slot: reserve checks a
  majority for an already-committed idempotency key (retry replays
  the answer, never a second unit), records a leased hold on a
  majority, commits it on a majority, and only then confirms;
  uncommitted holds expire and release the slot, committed slots
  persist in the disk snapshot and gossip after a partition heals
  -- 0/200 seeds broke no-oversell, avg 9.9 of 10 units still sold
  (safety is not "confirm nobody"). Invariant: confirmed
  reservations <= stock, no key confirmed twice, stock never
  negative. Added to `pyproject.toml` py-modules, the CI examples
  smoke test, and the README examples/files/run-it lists.
- **SDK example 4: leader election** (`example_election.py`,
  `test_election.py`, suite 209 -> 222): 3/5 nodes, terms, vote
  requests and heartbeats on SDK timers/messages under the full
  fault model. Buggy election votes for anyone (no term check, no
  memory of a vote already cast in the term), counts duplicated
  vote replies, never steps down, and keeps term/role volatile
  across crash -- measured 75/200 seeds with two leaders in one
  term at 3 nodes, 64/100 at 5 nodes (leader without a distinct
  majority in 5 of those). Fixed election is Raft-style: one vote
  per term recorded in the disk snapshot before replying, monotonic
  persisted terms, distinct-voter majority, step-down on a higher
  term, and a leader lease that expires without majority heartbeat
  acks -- 0/200 at 3 nodes, 0/100 at 5 nodes, with a leader present
  at the end of every run checked (100/100 seeds). Invariant: at
  most one leader per term, every leader voted in by a distinct
  majority. Added to `pyproject.toml` py-modules, the CI examples
  smoke test, and the README examples/files/run-it lists.
- **TUTORIAL.md**: 10-step walkthrough for a new user -- clone and
  install, the Ram demo (1000, two payments of 700, balance -400),
  one buggy seed + exact replay, compare 100 (buggy 96/100, fixed
  0/100), shrink seed 2 (40 -> 3 payments), hunt budget 200 with
  blind comparison (183 failures, 47/60 coverage vs blind 190,
  44/60), HTML report, profile/intensity/nodes flags, writing a
  tiny buggy counter service with the SDK and searching it, and
  running the 209-test suite. Every command was run and its real
  output shown (trimmed); the SDK snippet was extracted from the
  tutorial and executed as written. Linked from the README intro
  and files list.
- **10000-seed soak results** (RESULTS.md soak section, README
  headline): compare 10000 seeds buggy 9356/10000 broke a rule
  (93.6%, history 8882/10000), fixed 0/10000; buggy failure-kind
  breakdown at 10000 (serializability 8343 seeds, read-your-writes
  7215, negative-balance/money-conservation/ack-honesty still
  0/10000 under the uniform workload), fixed breakdown all zero.
  Spot soaks at 2000 seeds: brutal buggy 1858/2000 fixed 0/2000,
  hot-account buggy 1941/2000 fixed 0/2000, brutal + hot-account
  buggy 1865/2000 fixed 0/2000 (1/2000 before the fix above, seed
  1763), 5 nodes buggy 1884/2000 fixed 0/2000, 7 nodes (1000
  seeds) buggy 961/1000 fixed 0/1000. Rule-of-three bound updated: 0/10000
  puts the per-seed fixed failure rate under ~0.03% at 95%
  confidence for this workload and fault model -- a bound, not a
  proof, with seed 566 as the reminder of why.

### Performance

- **SDK snapshot copy fast path** (`sdk.copy_state`, used by the
  machine's disk snapshot/restore and the `Service` base class;
  `test_copy_state.py` adds 11 tests): snapshotting after every
  handler made `copy.deepcopy` ~80% of the fixed-queue example's
  profile. Plain data (exact-type dict/list/set/tuple, scalar leaves
  inline) now takes a lean memoised recursive copy -- shared
  references stay shared, cycles survive -- and anything else falls
  back to `copy.deepcopy` with the same memo. Isolation semantics
  are identical: mutating live state after a snapshot never leaks
  into disk, restore never aliases disk, a custom `snapshot()`
  result is still copied. Interleaved old-vs-new, median of 3:
  fixed queue 50 seeds 7.02s -> 3.39s (~2.1x), fixed counter 100
  seeds 3.31s -> 2.47s (~1.3x), fixed KV 200 seeds 1.29s -> 1.10s
  (~1.2x), buggy queue 200 seeds ~1.1x (shared VM; ratios are the
  claim). Example numbers unchanged (counter 200/200 vs 0/200, KV
  186/200 vs 0/200, queue 199/200 vs 0/200) and a pinned hunt
  result (KV buggy, budget 100, hunt seed 0: 95 failures, corpus
  30, first trace hash `0ca0d6c2ebc4feef`) is identical.

## [0.2.0] - 2026-12-27

Second release: the ledger generalizes to N nodes, workload shape
and fault severity become dials, the history checker grows a
serializability check (which caught a real fixed-mode bug), the SDK
gains coverage-guided hunt, and a profile-driven performance pass
makes runs ~1.6x faster with bit-identical behaviour. 197 tests,
zero runtime dependencies. Headline measured results at release:
buggy 455/500 seeds broke a rule (1853/2000), fixed 0/500 and
0/2000; fixed also 0/500 at 5 and 7 nodes, under every workload
profile, and at every fault intensity.

### Added

- **SDK coverage + hunt for user services** (`ctx.feature(name)`
  marks, `sdk.AUTO_FEATURES`, `sdk.hunt(...)` / `sdk.blind_hunt(...)`;
  `test_sdk_hunt.py` adds 14 tests): automatic
  features for faults fired, drops/duplicates, query unavailability
  and its reason, crash/restart, disk snapshot/restore, handler
  errors, and activity during a partition, plus service-marked
  features (`duplicate-ignored`, `gossip-repair`, `read-repair`,
  `lease-expiry-seen`, ... in the examples). Feature marks never
  change the run (same trace hash, tested). The hunt mutates
  (seed, faults, ops) genomes from a coverage corpus -- fault
  probabilities/delays/toggles, ops retimed into fault windows,
  duplicated ops, pinned nodes, bursts, splice; cluster resizing is
  opt-in via `node_choices` -- deterministic given `hunt_seed`,
  first failure replays exactly, budget accounting identical to the
  blind baseline. Measured budget 200, hunt seed 0: counter buggy
  blind 200/200 failures 21 features vs hunt 200/200 21; kv buggy
  186/200 21 vs hunt 188/200 21; queue buggy 199/200 22 vs hunt
  198/200 22; all three fixed services 0/200 under both (features
  23/21/27). Coverage saturates early on the examples, so the hunt
  does not beat blind on coverage here -- stated plainly in the
  README; its value is fixed services surviving mutated faults and
  workloads. The hunt caught a KV example bug: the invariant assumed
  workload order was write order, manufacturing 37/200 stale reads
  in the fixed store under duplicated/retimed puts; invariant now
  checks explainability by an acknowledged put, versions are
  arrival-stamped, blind numbers unchanged (buggy 186/200, fixed
  0/200, counter 200/200 vs 0/200, queue 199/200 vs 0/200).

- **Serializability checker** (history property 6 in `history.py`;
  `test_serializability.py` adds 15 tests, suite now 182): a single
  total order of acked-committed payments + successful reads must
  explain the history -- extending real-time order, every read
  balance equal to its prefix balance -- and the ack seq order
  itself must be such an order, because the seq is the system's own
  claim of one. The seq order is verified directly as a candidate
  serialization (polynomial; fixed mode always passes here); if it
  fails, a bounded Wing-Gong-style search (5000-step cap, dead-state
  memoization, forward checking) decides whether any other order
  explains the history, reporting inconclusive honestly at the cap
  instead of guessing. New breakdown class
  `history:serializability`. Measured: buggy serializability
  violations in 409/500 seeds (379 no explaining order, 25 seq-only
  lies, 5 inconclusive), so buggy totals rose 430/500 -> 455/500
  (history 387 -> 430) and 1768/2000 -> 1853/2000 -- the checker got
  stricter, the buggy system did not change; fixed stayed 0/500 and
  0/2000. Spot checks: buggy brutal 192/200, hot-account 194/200;
  fixed brutal and hot-account 0/200 each. Hunt budget 200: buggy
  183 failures 47/60 vs blind 190, 44/60; budget 1000: 949 vs 910.
  Shrink seed 2 still 40 -> 3 payments.
- **Fault intensity levels** (`--intensity` on run/replay/search/
  compare/shrink/hunt/breakdown; `Cluster(intensity=...)`,
  `fault_schedule(..., intensity=...)`): `mild` (partition/crash/
  pause fire in ~30% of seeds, short windows, raw skew up to
  ±60ms, corruption ~1% of seeds, 5% replication drop), `normal`
  (default, bit-identical to pre-intensity runs -- same trace
  hashes, same 430/500), `brutal` (everything fires early and long:
  partition window averaging ~700ms, pause up to 500ms, raw skew up
  to ±400ms with the synced expiry bound widened to ±60ms,
  corruption in 416/500 seeds, 50% replication drop, 5% duplicates,
  20% transit slow tail). Same labelled RNG streams and draw order
  at every level -- only thresholds/ranges change -- so fault
  occurrence is monotone per seed. Measured 500 seeds per level:
  buggy mild 201/500 (history 195), normal 430 (387), brutal 454
  (417); fixed 0/500 at every level. Brutal's cost to fixed is
  liveness, measured: average committed payments per seed 37.8/40
  (mild), 23.3 (normal), 7.1 (brutal), the rest safely rejected.
  Intensity is a hunt-level choice like profile; shrink replays
  under the chosen level; the HTML report shows the level and marks
  faults the intensity roll skipped. `test_intensity.py` adds 17
  tests (suite now 167).

- **SDK example 3: replicated job queue** (`example_queue.py`,
  `test_queue.py` adds 8 tests; suite now 150). 12 jobs, 3 worker
  nodes, full fault model, 200 seeds: buggy (claim = pop from local
  queue, ack in memory only) broke exactly-once in 199/200 seeds
  (jobs lost in 87 seeds, duplicated in 198); fixed (quorum-stored
  submit, majority lease with expiry reclaim, completion committed
  by majority "done" record before the side effect counts, ack in
  the disk snapshot, committed-only gossip) 0/200. Building the
  fixed queue surfaced two real protocol bugs the machine caught:
  stray minority done records gossiping into a false "finished"
  (24/200 lost), then claim livelock from failed claims writing
  self-leases (4/200 lost) -- both fixed with check phases and
  rollback, documented in the example.

- **Workload profiles** (`--profile` on run/replay/search/compare/
  shrink/hunt/breakdown; `Cluster(profile=...)`,
  `generate_workload(..., profile=...)`): `uniform` (default,
  bit-identical to pre-profile runs -- same trace hashes, same
  430/500), `bursty` (bursts of 8 payments within ~5ms),
  `hot-account` (~80% of payments touch one draining account),
  `chain` (A->B->C->... dependent payments of 3000-5000), `whale`
  (~15% payments of 6000-12000 among small ones). New profiles draw
  each payment from its own seeded stream, so payment i is
  independent of the total count; shrink/hunt/breakdown/parallel all
  carry the profile, and the HTML report shows it. Measured 500
  seeds per profile: fixed 0/500 under every shape; buggy uniform
  430, bursty 434, hot-account 466, chain 441, whale 434 (of 500).
  Negative-balance seeds in buggy mode: uniform 0/2000, bursty
  0/500, hot-account 346/500, chain 62/500, whale 125/500.
  `test_profiles.py` adds 17 tests (suite now 142).

- **Standalone HTML report** (`report.py`, `run --html PATH`,
  `shrink --html PATH`): one self-contained file per run -- verdict
  with seed/mode/nodes/payments/trace hash, problems grouped by
  failure class, fault timeline in virtual ms, final balances per
  node with divergence highlighted, client history table, coverage
  features. Inline CSS, no JavaScript, no external assets;
  byte-identical on re-render; unwritable path is a clean error
  (exit 2). `test_report.py` adds 15 tests (suite now 125).
  Measured results unchanged: buggy 430/500, fixed 0/500.

- **N-node clusters** (`Cluster(nodes=3)`, `--nodes` on run/replay/
  search/compare/hunt/shrink/bench/breakdown): quorum is a majority
  (`floor(N/2)+1`), the partition cuts a seed-chosen minority subset,
  and crash/pause/corruption victims, clock skews, and workload/read
  routing are all N-aware. Default 3-node runs are bit-identical to
  before (same trace hashes, same numbers -- pinned by tests). Even
  sizes are allowed but waste a node (4 needs a quorum of 3, like 5).
  Measured 500 seeds: 5 nodes buggy 458/500 (history 435), fixed
  0/500; 7 nodes buggy 478/500 (history 453), fixed 0/500 -- buggy
  gets worse as the cluster grows (more stale single-replica reads).
  `--nodes 1` runs as a degenerate single node (no partition
  possible); fixed there fails only on disk-corruption seeds with no
  replica to recover from (3/200 after the seq-gap guard below).
  Coverage features grew 55 -> 60 (`quorum-1/4/5/6/7`).
  `test_nodes.py` adds 12 tests.
- **Failure-kind breakdown + RESULTS.md** (`results.py`,
  `cli.py breakdown`): every problem classified into a failure class
  (ledger classes plus history sub-classes, now including
  `history:serializability`), aggregated deterministically over seed
  ranges in parallel -- identical counts for any worker count.
  RESULTS.md records the 2000-seed measured run with a reproduce
  command per number and an honest reading of fixed 0/2000 (a
  rule-of-three ~0.15% upper bound under this fault model and
  workload, not a proof). At 2000 seeds the largest buggy classes
  are serializability (1673 seeds) and read-your-writes (1427);
  negative-balance, money-conservation, and ack-honesty never fire
  under the uniform workload, which the profiles above then fix.
  `test_results.py` adds 8 tests.
- **`--version`** on the CLI (prints the package version, kept in
  sync with `pyproject.toml` by a test).

### Changed

- **Headline buggy numbers rose because the checker got stricter,
  not because the buggy system changed**: 430/500 -> 455/500 and
  1768/2000 -> 1853/2000 when the serializability check landed
  (see Added). Fixed stayed 0/500 and 0/2000 throughout. Tables in
  README.md and RESULTS.md carry the current numbers; the 0.1.0
  entry below keeps its original measured block.
- **Coverage denominator 55 -> 60 features** with the N-node quorum
  features, so hunt coverage fractions are not directly comparable
  to 0.1.0's (hunt budget 200 buggy: 183 failures, 47/60, vs blind
  190, 44/60; fixed hunt 0 failures, 35/60).

### Performance

- **Profile-driven performance pass, zero behaviour change**
  (`engine.py`, `cluster.py`, `history.py`): gossip computes its
  checksum-valid WAL union once per reachable peer set instead of
  once per node; duplicate replication is answered from a per-node
  WAL seq index instead of a list scan with dataclass equality
  (full-equality confirmation only on a seq hit, so a corrupted
  copy still does not count as having the entry); WAL copies are
  constructed manually instead of `dataclasses.replace`; the
  per-event coverage observer is O(nodes) via a maintained max
  apply count; quorum catch-up returns seq gaps from its own scan
  instead of rescanning every WAL; `derive_seed` is LRU-cached
  (buggy/fixed and hunt/shrink replays re-derive the same streams);
  the serializability search uses indexed list balances and skips
  its cycle graph when no response precedes its invoke; hot
  dataclasses use `slots=True`. Profile function calls per 300
  runs: 8.5M -> 3.6M. Same-session bench medians
  (`bench --seeds 150 --workers 1,2,4`, median of 3): 1 worker
  42 -> 71 seeds/sec, 2 workers 61 -> 84, 4 workers 68 -> 99;
  interleaved old-vs-new sequential A/B median 49 -> 79 runs/sec
  (~1.6x) on the shared VM, whose absolute numbers drift with load.
  Bit-identical behaviour: trace hashes seeds 0/42 both modes
  unchanged, compare 500 buggy 455/500 (history 430/500), fixed
  0/500, full suite 196/196 pass.

### Fixed

- **Fixed-mode seq-gap guard** (`cluster.py`): the serializability
  checker caught a real fixed-mode bug under brutal faults (seed
  145) -- a quorum read answered a balance omitting a committed
  payment whose only quorum copy was the disk-corrupted one, so
  checksum-filtered catch-up silently left a gap. Fixed reads and
  payments now reject safely when the quorum WAL union has a seq
  gap (seqs are contiguous from 1, so a gap is provably incomplete
  state) instead of deciding from it. Fixed stayed 0/500 at every
  intensity/profile/cluster size; single-node fixed corruption
  failures dropped 19/200 -> 3/200 (the rest lose the highest-seq
  entry, which leaves no gap to detect).
- **Hardening pass** (`test_hardening.py`, 22 tests; suite now 90):
  invalid payments (zero/negative amount, unknown account,
  self-payment) are rejected cleanly in both modes -- previously a
  negative amount ran the transfer backwards and created money for
  the sender, and an unknown account crashed the run. CLI counts
  (`--seeds`/`--payments`/`--budget`/`--show`/`--workers`, including
  the bench comma list) validate with a clean usage error (exit 2)
  instead of silently doing nothing or tracebacking; `--seed` still
  accepts any integer. SDK `snapshot()`/`restore()` raising is
  recorded as a run problem instead of crashing the machine.
  Measured results unchanged: buggy 430/500, fixed 0/500.

## [0.1.0] - 2026-12-27

First packaged release: `pip install .`, `time-machine` console script,
CI on Python 3.10/3.11/3.12, 68 tests, zero runtime dependencies.

### Added

- **Deterministic engine** (`engine.py`): virtual millisecond clock,
  hash-derived event ordering, labelled seeded RNG streams
  (`derive_seed(seed, label)`), compositional determinism (per-payment
  fault streams, so removing a payment never changes another payment's
  fate), and a SHA-256 trace hash fingerprinting every run for exact
  replay.
- **3-node replicated payment ledger** (`cluster.py`) in `buggy` and
  `fixed` modes over the same workload and faults. Buggy: single-node
  accept, check-now-debit-later, best-effort replication, no idempotency,
  trusts its skewed clock, replays WAL unchecked, single-replica reads.
  Fixed: quorum commit (2 of 3), atomic check-and-debit, idempotency
  keys, synced clocks with TrueTime-style quorum-interval expiry,
  per-entry WAL checksums with quarantine + peer recovery, quorum reads
  with WAL catch-up, anti-entropy gossip every 100 ms.
- **Fault model**, all seed-derived and healed before final sync:
  network delay (95% transit 0–100 ms, 5% slow tail 100–320 ms),
  replication drop (25%), duplicate delivery (~1%), network partition
  + heal, crash/restart with WAL recovery, clock skew (±200 ms raw,
  ±20 ms after sync) with payment expiry (220 ms TTL), long node pause
  (100–250 ms freeze, queued messages burst on wake), and disk
  corruption (one WAL amount flipped before the crash, ~1/5 of seeds).
- **Invariant checking** on every run: no negative balance, money
  conserved, no double-apply, no undetected WAL checksum mismatch, no
  expired payment committed, replica convergence.
- **Client history checker** (`history.py`): every payment and balance
  read recorded as the client saw it; read-your-writes, monotonic
  reads, no phantom commits, ack honesty, and read consistency checked
  (linearizability-style properties, not a full linearizability proof).
- **Trace shrinker** (`shrink.py`): delta-debugging minimization to a
  1-minimal failing workload (seed 2: 40 → 3 payments).
- **Coverage-guided hunt** (`hunt.py`): 55 coverage features, corpus of
  `(seed, workload)` genomes, 9 workload mutation operators aimed at
  the fault timeline, budget counted in cluster runs like the blind
  baseline.
- **Parallel seed search** (`parallel.py`): multiprocessing evaluation
  with deterministic aggregation (identical counts and first failing
  seed for any worker count); `bench` command reporting seeds/sec,
  events/sec, and speedup with pool startup included.
- **SDK** (`sdk.py`): run your own Python service class as N replicas
  under the same faults — `ctx` with virtual time, seeded RNG,
  idempotency key, async `send`, synchronous `query` (raises
  `NodeUnavailable`), reachable peers, timers/`on_start`, disk
  snapshot/restore on crash (deepcopy `__dict__` default or custom
  `snapshot()`/`restore()`), invariants over replicas + client history,
  and `search()` with exact `replay()`.
- **Examples**: `demo.py` (single-node double-spend, balance −400,
  replay hash identical, fixed 0/1000), `example_counter.py` (buggy
  200/200 seeds broke the invariant, fixed 0/200), `example_kv.py`
  (buggy 186/200 stale reads, fixed 0/200).
- **CLI** (`cli.py`, console script `time-machine`): `run` (with
  `--trace`, `--history`, JSON `--report`), `search`, `replay`,
  `shrink`, `hunt --compare`, `compare`, `bench`; `--workers` on
  search/compare.
- **Packaging**: `pyproject.toml` (flat `py-modules` layout, Python
  ≥3.10, MIT license), GitHub Actions CI (install, full test suite,
  compare smoke, examples smoke on 3.10/3.11/3.12).
- **Docs**: README with measured results, ARCHITECTURE.md (determinism,
  fault model, invariants, hunt/shrinker/SDK design, limitations vs
  hypervisor DST), CONTRIBUTING.md (determinism rules and checklists).

### Measured at release

```
compare --seeds 500:   buggy 430/500 broke a rule (history 387/500)
                       fixed   0/500 (history 0/500)
hunt budget 200:       buggy 175 failures, 47/55 features
                       blind 182 failures, 44/55 features
                       fixed hunt 0 failures, 35/55 features
shrink seed 2:         40 -> 3 payments, 1-minimal
bench --seeds 150:     ~58 seeds/sec (1 worker) on the shared build VM;
                       parallel speedup 1.0x-1.6x observed there
tests:                 68/68 passing
```

Failure-count history, for honesty about what each addition changed:
168/500 (first cluster) → 132/500 (compositional-determinism refactor)
→ 294/500 (clock skew / pause / disk corruption faults) → 430/500
(client history checker; history violations alone 387/500). Fixed mode
stayed at 0/500 throughout.

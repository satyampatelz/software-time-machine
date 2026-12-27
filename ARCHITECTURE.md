# Architecture

How Software Time Machine works, why it is built this way, and where its
honest limits are. For measured results see the README; this document is
about mechanism.

## The idea in one paragraph

A deterministic simulation test (DST) runs a system inside a fake world
where every source of nondeterminism — time, event ordering, network
delay, message loss, crashes — is decided by one seed. A run is therefore
a pure function of `(seed, workload)`: run it again and you get the
identical event trace, bit for bit. That turns the hardest part of
distributed-systems debugging — reproducing a rare ordering bug — into
"give me the seed".

This project has two systems under test:

1. A built-in **N-node replicated payment ledger** (`cluster.py`,
   default 3 nodes, `--nodes` for other sizes, quorum = majority
   `floor(N/2)+1`) with a deliberately `buggy` implementation and a
   `fixed` one, so the machine
   can be measured: how often does it catch the buggy one, and does it
   ever false-alarm on the fixed one?
2. **Your own Python service** via the SDK (`sdk.py`), run as N replicas
   under the same fault model.

Both sit on the same deterministic engine (`engine.py`).

## Determinism

### Seeded streams, not one shared RNG

There is no single global random stream. Every random decision draws
from its own `random.Random` derived from `(seed, label)`:

```python
def derive_seed(seed, label):
    digest = hashlib.sha256(f"{seed}:{label}".encode()).digest()
    return int.from_bytes(digest[:8], "big")
```

Labels in use include `"workload"` (the generated payments), `"faults"`
(the partition/crash/pause/skew timeline), `"reads"`, `"corruption"`,
and one stream **per payment**: `payment:<payment_id>` for its
duplicate-delivery and replication-drop decisions, and
`payment:<payment_id>:transit` for its network transit time. The hunt
has its own stream (`derive_seed(hunt_seed, "hunt")`), and SDK services
get `ctx.rng(label)` streams keyed by `(seed, node, label)`.

### Hash-derived event ordering

Virtual time is an integer millisecond clock advanced by a priority
queue. Events scheduled for the same virtual instant need a tie-break;
that tie-break is a hash of the event's identity —
`derive_seed(seed, f"event:{at}:{name}:{occurrence}")` — **not** a
counter of how many events were scheduled before it.

### Compositional determinism (why shrinking works)

These two choices make determinism *compositional*: removing one payment
from a workload cannot change any other payment's fault decisions, its
transit time, or its position among same-time events, because none of
those ever depended on the removed payment. The fault timeline likewise
depends only on the seed, never on workload size.

This is the load-bearing property for the trace shrinker: it can replay
arbitrary subsets of a failing workload and the remaining payments behave
exactly as they did in the original run. With one shared RNG stream,
removing payment #3 would reshuffle every later decision and the
"shrunk" case would be a different world, not a smaller version of the
same bug.

### Trace and trace hash

Every event appends one line to the trace
(`t=<ms>  <event name>  <what happened>`). The trace hash is the first 16
hex chars of the SHA-256 of the joined trace. Same seed + same workload
must produce the same hash; tests assert this, the `replay` CLI command
runs a seed twice and compares, and SDK `search(...).replay()` does the
same. If a change alters any run's behaviour, its trace hash changes —
which is also how optimizations here are proven behaviour-preserving
(see Performance).

## The ledger under test

Three replicas, five accounts starting at 10,000 each. A workload is a
list of payments (sender, receiver, amount, target node, issue time,
expiry deadline). Clients also issue balance reads interleaved with
payments (4 reads per 40 payments by default). Every replica keeps a
write-ahead log (WAL) of applied entries; each entry carries a checksum
over its fields.

The workload shape is a profile (`cluster.PROFILES`, `--profile` on the
CLI): `uniform` (the original amounts/times, drawn from the single
`"workload"` stream so every pre-profile seed is bit-identical),
`bursty` (bursts of 8 payments within ~5 ms), `hot-account` (~80% of
payments touch one seed-chosen account that drains — large sends,
small receives), `chain` (A->B->C->... links of 3000–5000 every 10 ms,
each depending on the previous), and `whale` (~15% payments of
6000–12000, near or over the starting balance, among small ones). The
new profiles draw each payment from its own labelled stream
(`workload:<profile>:pay-<i>`), so payment *i* does not depend on how
many payments follow it. Client reads stay uniform under every
profile — the profile shapes payments only, which keeps profile
comparisons attributable to the payment shape. A long chain issues
payments past the standard window (10 ms per link), so the final sync
waits for the last issue time; for standard workloads that term never
binds and existing runs are unchanged. Measured (500 seeds each):
fixed 0/500 under every profile; buggy 455–478/500, with
negative-balance seeds going from 0/2000 under `uniform` to 346/500
under `hot-account` (RESULTS.md). Replicas run anti-entropy gossip every 100 virtual ms —
reachable replicas exchange missing WAL entries (checksum-valid ones
only) — plus a final sync after all fault windows close.

### Buggy vs fixed

| Aspect | `buggy` | `fixed` |
|---|---|---|
| Accept rule | Any single node accepts alone | Quorum: majority of nodes reachable (2 of 3, 3 of 5, 4 of 7) |
| Balance check | Check now, debit 0–30 ms later | Atomic check-and-debit at commit |
| Idempotency | None; a duplicated delivery debits again | Payment id is the idempotency key; duplicates ignored |
| Replication | Best-effort, 25% of replication messages dropped | Applied to the reachable quorum at commit; gossip + catch-up repair the rest |
| Clock / expiry | Trusts its own clock (raw skew up to ±200 ms) | Synced clocks (residual ≤ ±20 ms) + quorum time-interval expiry (below) |
| WAL on restart | Replayed unchecked | Checksum verified; corrupted entries quarantined and recovered from peers |
| Balance reads | Single, possibly stale, replica | Quorum read with WAL catch-up before answering; a committed seq missing from the quorum union (corrupted intersecting copy, incl. remembered quarantines) rejects safely |

The buggy mode is not a strawman of one bug; it is the compound of the
classic mistakes, so each fault below has something real to break.

## Fault model

All fault windows are drawn from the seed's `"faults"` stream
(`fault_schedule(seed)` is a pure function of the seed, which the hunt
uses to aim mutations at the windows). One of each fault per run, healed
well before the final sync, so a correct system can always converge.

| Fault | How it is injected | What it breaks in `buggy` | Why `fixed` survives |
|---|---|---|---|
| Network delay | Each payment's transit is seed-chosen: 95% arrive in 0–100 ms, a 5% slow tail takes 100–320 ms; replication 0–40 ms | Check-then-debit race: two payments both pass the balance check before either debits | Atomic check-and-debit; delay only reorders commits |
| Message drop | 25% of buggy replication messages dropped (SDK: 5% of deliveries) | Replicas permanently diverge until gossip; stale reads inside the window | Quorum apply + gossip/catch-up; a drop delays repair, never loses a commit |
| Duplicate delivery | ~1% of payments delivered twice (client retry shape); SDK 5% | Double debit — no idempotency key | Payment id checked against the applied set; second delivery is a no-op |
| Network partition | One node cut off from t=50–150 ms until t=300–450 ms, then heals | Both sides accept payments against the same balance (double-spend); isolated node acks commits the majority never saw | Minority side has no quorum and rejects safely; majority keeps committing |
| Crash / restart | One node crashes at t=80–250 ms, restarts 50–150 ms later, recovers by replaying its WAL | Payments to the down node are lost after being approved locally; debit queued before the crash never lands | Committed = on a quorum's WALs; restart replays checksummed WAL and catches up from peers |
| Clock skew + expiry | Raw node clocks off by up to ±200 ms. Payments expire 220 ms after issue; the transit slow tail crosses that, so some genuinely arrive expired | Node with a slow clock accepts expired payments; fast clock rejects valid ones | Synced clocks (≤ ±20 ms residual) and interval expiry: commit only when even the latest possible true time is before the deadline; uncertain cases reject |
| Long pause | One node freezes 100–250 ms (GC-pause shape); client, debit, and replication messages queue and burst out 1 ms apart on wake | Stale approvals debit in a burst against a balance that moved on — overdraft | Quorum + idempotency: queued work is revalidated at commit; duplicates in the burst are no-ops |
| Disk corruption | In ~1/5 of seeds, one WAL entry's amount is flipped (+500) on the crash victim's disk just before it crashes; checksum left stale | Restart replays the corrupted amount unchecked; replica diverges with invented money | Checksum mismatch detected on restart; entry quarantined, true entry recovered from peers |

SDK runs use the same shapes (delay 1–30 ms, drop 5%, duplicate 5%,
partition, pause, crash/restart) with windows derived from the seed;
each can be switched off via `Faults(...)`.

### Fault intensity (`--intensity mild|normal|brutal`)

The table above is the `normal` level: the original fault model,
default everywhere, bit-identical for every seed (pinned by
regression hashes). `mild` and `brutal` scale the same model:
whether the partition/crash/pause fire at all (enable rolls on a
separate `faults:intensity` stream, compared against per-level
probabilities -- 0.3 at mild, 1.0 at normal and brutal), window
lengths, raw and synced clock-skew caps, corruption probability
(0.05 / 0.2 / 0.8, gated on the crash firing, as corruption is
modelled just before it), and the network parameters (transit slow
tail, debit delay, duplicate probability, replication drop and
delay). Design choices that keep this honest:

- **Same streams, same draw order.** Intensity changes thresholds
  and ranges, never stream layout, so a seed is the same world at
  every level and fault occurrence is monotone in intensity for a
  given seed. The enable rolls live on their own stream precisely
  so `normal` (probability 1.0, the original always-fires model)
  needs no new draws on the `faults` stream.
- **The expiry bound scales with synced skew.** Brutal synced
  clocks are only within ±60 ms, so the quorum time-interval bound
  widens to 60 ms; safety still never depends on one clock, it just
  rejects more often as expiry-uncertain. The bound is also widened
  automatically if a fault override injects larger synced skews.
- **Safety vs liveness is the measured output.** Fixed is 0/500 at
  every level; what brutal costs is committed payments (average
  7.1 of 40 per seed, the rest safely rejected). See RESULTS.md.
- Like profile, intensity is a hunt-level choice carried on the
  genome, not a mutation dimension, and no per-level coverage
  feature is added (it would be trivially discovered and would make
  cross-level coverage misleading). Mutation operators read the
  genome level's fault schedule, so they aim at the right windows.
- A fault override that aims a fault (its node/window) implies it
  fires, even if the seed's mild enable roll said no; an explicit
  `*_enabled` override always wins. Targeted tests never silently
  no-op.

## Invariants

Checked at the end of every ledger run (`Cluster.verdict()`); any
violation makes `ok=False` and names the exact node/payment involved.

**Ledger invariants**

1. No balance is ever negative on any replica.
2. Money is conserved: each replica's balances sum to the starting total.
3. No payment is applied more than once by any replica.
4. No WAL entry with a bad checksum is left undetected.
5. No expired payment is committed (true time past its deadline).
6. Convergence: after heal + gossip + final sync, all replicas hold
   identical balances.

**Client-history invariants** (`history.py`)

Every payment request and balance read is recorded as the client saw it:
invoke time, response (committed / rejected / lost / duplicate-ignored,
with commit seq), response time; reads record the balance shown, the
serving node's applied-seq watermark, and the set of payments reflected.
Six properties are checked:

1. **Read-your-writes** — after a client is acked "committed", its next
   read of the sender account reflects that payment.
2. **Monotonic reads** — a later read never goes back in time relative
   to an earlier completed read (watermark and seen-set never regress).
3. **No phantom commits** — acked committed ⇔ in the final committed
   set exactly once; acked rejected/lost never appears there (a rejected
   *retry* of a payment that committed via another request is fine).
4. **Ack honesty** — a committed ack carries the commit seq assigned
   before it was sent; rejected/lost acks carry no seq; no response
   before its invoke.
5. **Read consistency** — the balance shown equals the balance implied
   by the state the serving node claimed to reflect, and the watermark
   covers every reflected commit.
6. **Serializability (total order)** — one total order of the
   acked-committed payments and successful reads explains the whole
   history: it extends real-time order (responded-before-invoked comes
   first), every read's balance equals the prefix balance from applying
   exactly the payments before it, and the ack seq order itself is such
   an order. The seq is the system's own claim of a total order, so a
   history that only some *other* order explains still fails: the
   numbering lied to the customer.

Property 6 is checked in two stages. First the seq order is verified
directly as a candidate serialization — polynomial: real-time order
between payments by sweep line, each read placed at a prefix position
of the seq order inside its real-time bounds where the prefix balance
matches, read positions monotone in real-time order (greedy
smallest-first is optimal because positions only constrain successors
from below). Fixed mode always passes here, so its checking stays fast
and exact. If the seq order fails, that violation is already proven;
a bounded backtracking search (Wing-Gong style: place operations
respecting real-time precedence, read balances checked at placement,
dead-state memoization on the placed set, forward checking that each
unplaced read's balance is still reachable, 5000-step cap) then decides
whether *any* total order explains the history, so the report
distinguishes "seq numbering lied, history explainable" from "no order
explains what the customer saw". Hitting the cap is reported as
inconclusive, never as a pass or a proof — measured at B16, 5 of 500
buggy seeds were inconclusive, 379 had no explaining order at all, and
25 were seq-only lies. Reductions keep the search exact: payments
affecting no read account, payments forced after every read, and
payments forced before every read (applied up front) are removed,
because each can always be re-inserted respecting real-time order
without changing any read balance.

What this proves and does not: for *this* ledger's operation set
(payments + balance reads), property 6 is a genuine total-order /
linearizability-style check over the recorded history, strictly
stronger than properties 1–5 — it catches cross-client stale reads
(e.g. the *receiver* reading after the sender's ack) that
read-your-writes does not cover. It is not a general linearizability
checker for arbitrary operations or user services, rejected/lost
payments are judged by properties 3–4 rather than placed in the order,
and a balance that coincidentally matches a prefix passes even if the
serving node's seen set was not that prefix (property 5 judges the
seen set separately). It is also where most buggy failures now come
from: acking on one node and reading from any single replica breaks
serializability in 409/500 seeds even with gossip repairing replicas
every 100 ms, because the partition/pause/crash windows are enough.

The checker also earned its keep on fixed mode: under `brutal`
intensity it caught a quorum read answering a balance that omitted a
committed payment (seed 145) — the only quorum copy of that entry was
the disk-corrupted one, so checksum-filtered catch-up left a seq gap
in the quorum union and quorum intersection alone did not save the
read. Fixed mode now detects the gap (seqs are contiguous from 1, so
a union holding seq *k* but missing a lower seq is provably
incomplete) and rejects the read — and, by the same guard, a payment
whose balance check would decide from incomplete state — safely
instead of answering from it. Safety over liveness, again measured in
RESULTS.md. The 10000-seed soak found the guard's blind spot (brutal
seed 566): when the corrupted copy is quarantined on restart and
the surviving copy is partitioned away, the quorum union can be
*empty* — no gap to detect, because quarantine erased the evidence
the seq existed. Nodes now remember quarantined/corrupted seqs as
disk metadata (`known_missing_seqs`, cleared when a valid copy
lands back on disk), and the guard treats every seq up to the
highest known one that is absent from the checksum-valid union as
missing. Trailing losses reject safely too.

## Coverage features and the hunt

Every run reports which of **60 coverage features** it exercised
(`cluster.FEATURES`): partition overlap shapes, quorum sizes and rejects,
duplicate delivered vs ignored, crash-during-partition, restart-empty,
replica divergence (including 3-way), negative balance, double-apply,
convergence failure, the B3 fault features (expired-accepted-skew,
pause-queueing, checksum detection, corruption replayed/recovered), and
the history features (stale read, history violation, gossip repair).
Transient states count: divergence is observed after every event, because
replicas may disagree mid-run and still converge.

The hunt (`hunt.py`) is coverage-guided search over **genomes**
`(seed, workload)`. Mutating the seed integer alone cannot work — a seed
is hashed into its world, so seed+1 is an unrelated world with no
locality to climb. The workload is the structured part a fuzzer can
shape. Nine mutation operators aim payments at the genome's own fault
timeline (read via `fault_schedule(seed)`):

- retime payments into the partition window / onto the cut-off node
- retime payments into the crash window / onto the crash victim
- client-retry duplicate of an existing payment
- same-sender burst of large payments via different nodes (double-spend shape)
- raise amounts
- push all payments after the restart (empty-WAL restart corner)
- same workload, new fault seed
- splice two corpus workloads
- add a fresh payment inside the partition, on the cut-off node

Corpus admission: a genome is kept if it discovered new coverage, found a
new *kind* of failure, or (sampled at 25%) failed at all. Parents are
chosen weighted by new features found and failure. Budget is counted in
cluster runs, exactly like the blind baseline, so comparisons are
apples-to-apples — with the honest caveat, stated in the README, that the
hunt searches a wider input space (mutated workloads), which is the
point of coverage guidance. Everything is deterministic given the hunt
seed. The workload profile is a hunt-level choice, not a mutation
dimension: genomes carry the profile their seed workload was generated
under, mutations reshape payments within it, and `hunt --profile whale`
therefore hunts whale-shaped workloads (blind comparison included).
Comparing profiles means one hunt per profile, so every failure a hunt
reports is attributable to the shape the user asked about.

Measured (budget 200, buggy): hunt 183 failures at 47/60 features vs
blind 190 failures at 44/60. The hunt wins coverage, not failure count —
history violations make even blind search fail ~95% of seeds, near the
ceiling, so coverage is the discriminating metric. In fixed mode the
hunt found 0 failures in 200 runs at 35/60 coverage: it is also a
false-alarm check on the fixed implementation.

## Trace shrinker

`shrink.py` is delta debugging over the workload: try removing chunks of
payments (granularity doubling when no chunk removal works), keep a
removal only while the run still breaks a rule, then a final greedy
single-removal pass. The result is **1-minimal**: removing any one
remaining payment makes the failure disappear. Example: seed 2 shrinks
40 payments → 3, and the remaining trace names the exact broken promise
(a read-your-writes violation). It relies entirely on compositional
determinism above; reads and the fault timeline are seed-derived and
unchanged by shrinking, so the shrunk case is the same world with fewer
payments in it.

## SDK model

`sdk.py` runs a user service class as N replicas on the same engine.

- **Handlers** are plain methods receiving `ctx` first. `ctx.now()` is
  virtual time; `ctx.rng(label)` is a seeded stream; `ctx.request_id` is
  the client operation's idempotency key (`None` for replica messages
  and timers); `ctx.send(node, method, *args)` is async messaging under
  the fault model; `ctx.after(delay_ms, method, *args)` arms a local
  timer (gossip loops), with an optional `on_start(ctx)` hook at t=0.
- **Disk** is a snapshot taken after every successful handler. On
  restart a fresh instance is created and the snapshot restored. Default
  snapshot is a deep copy of `__dict__`; implementing
  `snapshot()`/`restore(state)` controls exactly what survives a crash
  (e.g. exclude volatile caches). State mutated outside a handler, or
  held in globals/class attributes, is *not* on disk — that is the
  model, and it catches real bugs of the "forgot to persist" kind.
  Copies go through `sdk.copy_state`: exact-type plain data
  (dict/list/set/tuple, scalar leaves checked inline) takes a lean
  recursive path with a memo, so shared references stay shared and
  dict/list/set cycles survive; anything else (custom objects,
  subclasses, `__deepcopy__`/`__getstate__`) falls back to
  `copy.deepcopy` with the same memo, preserving aliasing across the
  boundary. Isolation is identical to deepcopy — mutating live state
  after a snapshot never leaks into disk, and restore copies again so
  a service never aliases its own disk snapshot. This mattered:
  snapshot deepcopy was ~80% of the fixed-queue example's profile
  (36,548 snapshots per 50 seeds); interleaved old-vs-new medians:
  queue fixed 50 seeds 7.02s -> 3.39s (~2.1x), counter fixed 100
  seeds ~1.3x, KV fixed 200 seeds ~1.2x, buggy queue ~1.1x (its
  snapshot is a small custom dict). Example numbers and a pinned
  hunt result are unchanged, proven by test.
- **Invariants** are `fn(replicas, history) -> problem | None`, checked
  at end of run against final replica objects plus the client-visible
  history (op id, client, method, args, node, invoke/response times,
  status ok/lost/error, result). Temporal properties (no stale reads)
  are checked against the history; state properties against replicas.
- **`search(...)`** runs seeds until the first failure and returns it
  with a `replay()` that must reproduce the identical trace hash.
- **Coverage features** come from two sources: automatic features the
  machine records itself (`sdk.AUTO_FEATURES` -- faults fired,
  dropped/duplicated messages, query unavailability *and its reason*
  (peer down/paused/partitioned), crash/restart, disk
  snapshot/restore, handler errors, activity while a partition is
  active), and service marks via `ctx.feature(name)` for the rare
  paths only the service knows about (`"lease-reclaimed"`,
  `"duplicate-ignored"`, `"read-repair"` in the examples). Marking a
  feature never changes the run -- same seed, same trace hash, proven
  by test. There is no fixed denominator: coverage is distinct
  situations seen, not a percentage.
- **`hunt(...)` / `blind_hunt(...)`** bring the cluster hunt to
  services. A genome is (seed, nodes, faults, ops); the corpus keeps
  genomes that discovered new features, found a new kind of failure,
  or (sampled) failed, plus a small sampled admission so the corpus
  does not collapse to one parent when coverage saturates early.
  Operators: new fault seed, fault probability scaling, delay range,
  fault toggles, ops retimed into the fault windows, duplicated ops
  (client retries with a fresh op id), ops pinned to one node,
  bursts, workload splice. Cluster resizing is opt-in
  (`node_choices`) because services commonly hardcode cluster size
  (majority, peer loops) and resizing those manufactures failures.
  Budget is counted in runs, identical accounting to blind, and the
  first failure replays exactly. Measured on the examples (budget
  200): coverage identical hunt vs blind on all six variants --
  automatic features saturate in the first seeds and buggy failure
  rates are near the ceiling (counter 200/200 both, kv buggy hunt
  188 vs blind 186, queue buggy hunt 198 vs blind 199). The hunt's
  value here is assurance over a wider input space: all three fixed
  services survived 200 mutated runs with 0 failures. It also caught
  a real example bug -- the KV invariant assumed workload order was
  write order, manufacturing 37/200 stale reads under duplicated /
  retimed puts; the invariant now checks explainability by an
  acknowledged put and versions are arrival-stamped.

### The `ctx.query` abstraction and its limits

`ctx.query(node, method, *args)` is synchronous RPC: it calls the peer's
handler immediately (in virtual time) or raises `NodeUnavailable` if the
peer is down, paused, partitioned away, or the message is dropped. This
is how the example KV store implements quorum write/read + read repair.

Be clear about what this abstracts away: a real RPC has latency during
which the caller is blocked and the world moves on; `query` has zero
virtual latency and no interleaving. It models *reachability and
failure*, not *timing*. A service that is correct under `query` could
still have a race that only appears when a quorum read takes 20 ms while
a write lands in between. For timing-sensitive logic, use `ctx.send`
with explicit reply handlers, which goes through the full
delay/drop/duplicate model. This is the SDK's sharpest known fidelity
limit.

## Performance design

A run is small (40 payments, ~100 events), so the design goal is many
seeds per second with zero behavioural drift:

- **Checksum memoization.** Profiling showed anti-entropy gossip
  recomputing every WAL entry's SHA-256 checksum on every round (1.28M
  calls per 400 runs). The verdict is now memoized keyed by the
  checksummed fields themselves, so disk corruption (which changes a
  field) still invalidates it. Sequential throughput went from ~29 to
  ~45 seeds/sec (buggy) and ~41 to ~61 (fixed), with verdicts, features,
  and trace hashes bit-identical over 200 seeds per mode — the trace
  hash is the regression oracle.
- **Hot-path indexes, not scans.** A later profile (300 runs,
  8.5M function calls) found the costs spread across gossip,
  replication, the per-event coverage observer, seed derivation,
  and the serializability search rather than in one place. The
  fixes are all derived-state indexes maintained where the state
  changes: gossip computes its checksum-valid WAL union once per
  reachable peer set (nodes on the same side of a partition reach
  the same peers, and repairing from the union cannot change it);
  each node keeps a WAL seq index so duplicate replication is an
  O(1) "no" plus a confirming scan only on a seq hit (a corrupted
  copy has the same seq but is not equal, and must not count);
  the coverage observer reads a maintained max apply count and
  compares balance dicts in C instead of building snapshot tuples
  and scanning counts per event; quorum catch-up returns the seq
  gaps from its own union scan (applying valid entries cannot
  change the union's seq set) instead of rescanning every WAL;
  `derive_seed` is LRU-cached because buggy/fixed runs of a seed
  and hunt/shrink replays re-derive identical streams; the
  serializability search indexes accounts once and keeps balances
  in a list, and skips its precedence-cycle graph when no response
  precedes its invoke (invoke times then strictly increase along
  every edge, so no cycle can exist). Calls per 300 runs fell to
  3.6M; same-session bench medians went 42 -> 71 seeds/sec at
  1 worker (61 -> 84 at 2, 68 -> 99 at 4), and an interleaved
  old-vs-new sequential A/B measured 49 -> 79 runs/sec (~1.6x) on
  the shared VM. Trace hashes, verdicts, features, and compare
  numbers (buggy 455/500, fixed 0/500) are bit-identical -- the
  trace hash is still the regression oracle.
- **Parallel seed evaluation** (`parallel.py`). Seeds are independent
  worlds, so ranges are chunked across worker processes (fork) with
  **deterministic aggregation**: counts and first-failing-seed are
  identical for any worker count, proven by tests, because aggregation
  is over per-seed summaries combined order-independently (sums and
  min). Small ranges and `workers=1` fall back to sequential. On the
  shared 4-vCPU build VM, measured speedup is 1.0×–1.6× (pool startup
  included); the code adds no synchronization, so dedicated cores should
  scale closer to linear — an expectation, not a measurement, and the
  README says so.

## Design decisions

- **Majority quorum as the fixed accept rule** (2 of 3 by default;
  the cluster generalizes to N nodes with quorum `floor(N/2)+1`, and
  the partition fault cuts off a seed-chosen minority subset smaller
  than a quorum). The smallest rule that makes partition double-spend
  impossible: any two quorums intersect, so a committed payment is
  always visible to the next quorum. It also gives the minority side
  a clean behaviour — reject safely — instead of acking and hoping.
  Even cluster sizes are allowed but waste a node (4 nodes need a
  quorum of 3, like 5). A single node (`--nodes 1`, quorum 1) cannot
  be partitioned and cannot recover from disk corruption -- there
  is no replica to recover a corrupted WAL entry from. It keeps
  safety only by refusing to work afterwards: the quarantined seq
  is remembered (`known_missing_seqs`) and every later read/payment
  rejects safely. Measured fixed-mode failures: 19/200 seeds
  before the seq-gap guard, 3/200 after it (highest-seq losses),
  0/200 after quarantine memory -- with the acked data still gone,
  which final sync masks by restoring from the simulator's
  committed set. Generalizing to N kept default-3
  runs bit-identical (same trace hashes), pinned by `test_nodes.py`.
- **TrueTime-style interval expiry.** No single clock is trusted. Fixed
  mode syncs clocks to a ±20 ms residual bound and commits only when the
  quorum's time interval proves the deadline has not passed; uncertainty
  rejects. Safety never depends on a clock being right, only on the
  bound holding — the same shape as Spanner's commit-wait, at toy scale.
- **Anti-entropy gossip every 100 ms.** Without it, one dropped
  replication message makes a buggy replica stale forever, which no real
  eventually-consistent system does, and every history check saturates.
  With it, staleness is a *window* (partition, pause, crash) — which is
  both realistic and the interesting case for the history checker.
- **Per-entry WAL checksums.** Corruption must be *detectable by anyone
  who checks and invisible to anyone who doesn't* — that asymmetry is
  the bug/fix pair. The checksum covers the entry's fields; the corrupt
  amount (+500) leaves it stale.
- **Flat module layout.** Top-level modules in the repo root, listed in
  `pyproject.toml` as `py-modules`. `python3 cli.py`, the examples, and
  unittest discovery work from a clone with no install; `pip install .`
  adds the `time-machine` console script. Zero runtime dependencies.
- **Measured claims only.** Every number in the README is reproducible
  by a command next to it, including the unflattering ones (hunt losing
  on failure count, parallel speedup on shared CPUs).

## Honest limitations vs hypervisor DST

Antithesis-style DST runs *unmodified production binaries* inside a
deterministic hypervisor: it controls thread scheduling, system calls,
disk, and network at the instruction level, and can explore interleavings
inside a single process. This project does none of that:

- **Simulation, not virtualization.** The ledger and SDK services are
  Python models written against this API. The service must use `ctx`
  for time, randomness, and messaging; a stray `time.time()` or global
  `random` call silently breaks determinism (see CONTRIBUTING.md).
- **No intra-process concurrency.** Handlers run to completion; there
  are no threads, locks, or preemption points inside a handler. Races
  *within* a handler are out of scope; races *between* messages are the
  whole point.
- **`ctx.query` has zero latency** (above). Real quorum protocols have
  timing races this abstraction cannot express.
- **One fault of each kind per run**, in seed-chosen windows, always
  healed before the end. Compound disasters (partition + corruption +
  crash on the same node at the same moment, permanent node loss,
  Byzantine behaviour) are not modelled; convergence is always
  achievable, so the checker can demand it.
- **The fixed ledger is a teaching implementation**, not a consensus
  protocol: quorum apply is atomic in virtual time, there is no leader
  election, log matching, or membership change. It demonstrates why the
  buggy shape fails and what property fixes it; it is not Raft.
- **History checking is ledger-specific**: properties 1–5 are
  real-time properties and property 6 is a total-order check, but
  only over this ledger's payments and balance reads — not a general
  linearizability checker for arbitrary operations or SDK services
  (above).
- **Coverage is hand-defined features**, not code coverage. A feature
  nobody wrote down is a corner the hunt cannot aim at.

What it does have, in common with the real thing: one seed reproduces
any failure exactly, faults are injected systematically rather than
hoped for, invariants are checked on every run including what the
client saw, and search is guided by coverage with shrinking to a
minimal case. That loop — find, replay, shrink, fix, re-run 500 seeds —
is the actual DST workflow, at a scale one person can read end to end.

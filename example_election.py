"""Example: leader election safety, buggy vs fixed, inside the machine.

Run:  python3 example_election.py

3 (or 5) nodes elect a leader per term. Candidates ask peers for
votes; the leader sends heartbeats; a follower that hears no
heartbeat before its election deadline starts a new election in a
higher term. Client "probe" operations just observe (role, term,
leader) -- the election itself runs on timers and replica messages
under delay/drop/duplicate/partition/pause/crash faults.

Buggy election: the classic mistakes.

- a voter grants EVERY vote request: no term check, no memory of
  having already voted in that term -- so two candidates in the
  same term can both collect a majority from the same voters;
- a candidate counts every vote reply, including duplicated
  deliveries, towards its majority;
- a leader never steps down, whatever term a heartbeat carries;
- term and role are volatile: the disk snapshot keeps only the
  leaders log, so a restarted node forgets its term and can help
  elect a second leader in a term that already had one.

Fixed election: Raft-style voting rules.

- one vote per term, recorded in the disk snapshot before the
  reply is sent, so a crash/restart cannot make a node vote twice
  in the same term;
- terms are monotonic and persisted; a stale-term request is
  refused, a higher-term request or heartbeat makes any leader or
  candidate step down;
- a candidate counts distinct voters only, and declares itself
  leader only with a majority of them -- majorities intersect, and
  the intersecting voter voted only once, so two leaders in one
  term are impossible;
- the leader holds a lease: it steps down if heartbeat acks from a
  majority stop arriving (e.g. it is partitioned away), so the
  majority side can elect a successor in a higher term.

Invariant: at most one leader per term, and every leader was voted
in by a majority of distinct voters.
"""

from sdk import Machine, Op, search

NODES = 3
TICK_MS = 25
HEARTBEAT_MS = 40
LEASE_MS = 220
SETTLE_MS = 600
PROBES = 12


def majority(nodes):
    return nodes // 2 + 1


class _Election:
    """Shared election machinery; subclasses flip the safety rules."""

    FIXED = False

    def __init__(self, nodes=NODES):
        self.nodes = nodes
        self.current_term = 0
        self.voted_for = {}      # term -> candidate (fixed: persisted)
        self.role = "follower"   # follower | candidate | leader
        self.leader_id = None
        self.votes = []          # replies counted this candidacy
        self.leaders_log = []    # [term, leader, [voters...]] claims
        self.deadline = None     # election deadline (virtual ms)
        self.last_majority_ack = 0
        self.heartbeat_acks = set()

    # -- disk ---------------------------------------------------------
    def snapshot(self):
        if self.FIXED:
            # Everything survives, above all voted_for and the term:
            # forgetting either is how a restarted node votes twice.
            return dict(self.__dict__)
        # Buggy: only the leaders log is persisted. Term, votes and
        # role are volatile and reset on restart.
        return {"leaders_log": [list(entry) for entry in self.leaders_log],
                "nodes": self.nodes}

    def restore(self, state):
        if self.FIXED:
            self.__dict__.update(state)
            # Volatile timing state is re-armed by on_start.
            self.deadline = None
            self.heartbeat_acks = set()
        else:
            self.leaders_log = [list(entry)
                                 for entry in state["leaders_log"]]
            self.nodes = state["nodes"]

    # -- timers ---------------------------------------------------------
    def on_start(self, ctx):
        # Staggered deadlines: node 0 usually campaigns first, but
        # delay/pause/partition can easily make candidacies overlap.
        self.deadline = ctx.now() + 90 + ctx.node_id * 5 \
            + ctx.rng("election").randint(0, 30)
        ctx.after(TICK_MS, "tick")

    def _reset_deadline(self, ctx):
        self.deadline = ctx.now() + 130 + ctx.node_id * 5 \
            + ctx.rng("election").randint(0, 40)

    def tick(self, ctx):
        now = ctx.now()
        if self.role == "leader":
            if self.FIXED and now - self.last_majority_ack > LEASE_MS:
                # Lease expired: a majority has not acked recently,
                # so this leader may be partitioned away from the
                # cluster that is electing its successor. Step down.
                ctx.feature("leader-lease-expired")
                self.role = "follower"
                self.leader_id = None
                self._reset_deadline(ctx)
            else:
                self.heartbeat_acks = {ctx.node_id}
                for peer in range(self.nodes):
                    if peer != ctx.node_id:
                        ctx.send(peer, "heartbeat", self.current_term,
                                 ctx.node_id)
                ctx.after(HEARTBEAT_MS, "tick")
                return "leader heartbeat"
        if self.deadline is not None and now >= self.deadline:
            self._start_election(ctx)
        ctx.after(TICK_MS, "tick")
        return self.role

    def _start_election(self, ctx):
        self.current_term += 1
        self.role = "candidate"
        self.leader_id = None
        self.votes = [ctx.node_id]  # vote for self
        if self.FIXED:
            self.voted_for[self.current_term] = ctx.node_id
        self._reset_deadline(ctx)
        for peer in range(self.nodes):
            if peer != ctx.node_id:
                ctx.send(peer, "request_vote", self.current_term,
                         ctx.node_id)
        self._maybe_become_leader(ctx)

    def _maybe_become_leader(self, ctx):
        counted = len(set(self.votes)) if self.FIXED else len(self.votes)
        if self.role == "candidate" \
                and counted >= majority(self.nodes):
            self.role = "leader"
            self.leader_id = ctx.node_id
            self.last_majority_ack = ctx.now()
            self.heartbeat_acks = {ctx.node_id}
            claim = [self.current_term, ctx.node_id, list(self.votes)]
            if claim not in self.leaders_log:
                self.leaders_log.append(claim)
            ctx.feature("leader-elected")
            for peer in range(self.nodes):
                if peer != ctx.node_id:
                    ctx.send(peer, "heartbeat", self.current_term,
                             ctx.node_id)

    def _step_down(self, ctx, term):
        if self.role != "follower":
            ctx.feature("stepped-down")
        self.role = "follower"
        self.current_term = max(self.current_term, term)
        self.votes = []

    # -- voting ---------------------------------------------------------
    def request_vote(self, ctx, term, candidate):
        if not self.FIXED:
            # Buggy: grant everyone, every time. No term check, no
            # memory of a vote already cast in this term.
            ctx.send(candidate, "vote_reply", term, ctx.node_id, True)
            return "granted (buggy: always)"
        if term < self.current_term:
            ctx.feature("stale-vote-refused")
            ctx.send(candidate, "vote_reply", term, ctx.node_id, False)
            return "refused: stale term"
        if term > self.current_term:
            self._step_down(ctx, term)
            self.leader_id = None
        already = self.voted_for.get(term)
        if already is not None and already != candidate:
            ctx.feature("second-vote-refused")
            ctx.send(candidate, "vote_reply", term, ctx.node_id, False)
            return f"refused: already voted for {already} in term {term}"
        if already == candidate:
            ctx.feature("duplicate-vote-request")
        # Record BEFORE replying: the machine snapshots after this
        # handler, so the vote is on disk before the candidate can
        # count it -- a crash cannot erase it.
        self.voted_for[term] = candidate
        self._reset_deadline(ctx)
        ctx.send(candidate, "vote_reply", term, ctx.node_id, True)
        return "granted"

    def vote_reply(self, ctx, term, voter, granted):
        if not granted or self.role != "candidate":
            return "ignored"
        if self.FIXED and term != self.current_term:
            ctx.feature("stale-vote-reply-ignored")
            return "ignored: stale term"
        # Buggy counts duplicates (and replies for old terms);
        # fixed counts distinct voters in the current term only.
        self.votes.append(voter)
        self._maybe_become_leader(ctx)
        return f"votes={self.votes}"

    # -- heartbeats -------------------------------------------------------
    def heartbeat(self, ctx, term, leader):
        if self.FIXED:
            if term < self.current_term:
                ctx.feature("stale-heartbeat-refused")
                ctx.send(leader, "heartbeat_reply", self.current_term,
                         ctx.node_id)
                return "refused: stale term"
            if self.role == "leader" and leader != ctx.node_id:
                # A leader in our term or higher exists; with one
                # vote per term it must hold the majority we lack.
                self._step_down(ctx, term)
            elif term > self.current_term:
                self._step_down(ctx, term)
            else:
                self.role = "follower"
                self.votes = []
        else:
            # Buggy: a leader never steps down; everyone else just
            # follows whoever heartbeats, whatever the term.
            if self.role != "leader":
                self.role = "follower"
                self.current_term = max(self.current_term, term)
        if self.role != "leader":
            self.leader_id = leader
            self._reset_deadline(ctx)
        ctx.send(leader, "heartbeat_reply", self.current_term,
                 ctx.node_id)
        return f"following {leader} term {term}"

    def heartbeat_reply(self, ctx, term, voter):
        if self.FIXED and term > self.current_term \
                and self.role == "leader":
            # A peer has moved to a higher term: a successor is
            # being elected. Step down instead of split-brain.
            self._step_down(ctx, term)
            self.leader_id = None
            self._reset_deadline(ctx)
            return "stepped down: higher term seen"
        if self.role == "leader" and term == self.current_term:
            self.heartbeat_acks.add(voter)
            if len(self.heartbeat_acks) >= majority(self.nodes):
                self.last_majority_ack = ctx.now()
        return "ack"

    # -- client observation ----------------------------------------------
    def probe(self, ctx):
        return (self.role, self.current_term, self.leader_id)


class BuggyElection(_Election):
    FIXED = False


class FixedElection(_Election):
    FIXED = True


def workload():
    return [Op("probe", at_ms=200 + i * 200) for i in range(PROBES)]


def leader_claims(replicas):
    """term -> {leader: [voters counted]} from every replica's log."""
    claims = {}
    for replica in replicas:
        for term, leader, votes in replica.leaders_log:
            claims.setdefault(term, {})[leader] = list(votes)
    return claims


def election_safety(replicas, history):
    nodes = len(replicas)
    problems = []
    for term, leaders in sorted(leader_claims(replicas).items()):
        if len(leaders) > 1:
            problems.append(
                f"term {term} had {len(leaders)} leaders: "
                f"{sorted(leaders)}")
        for leader, votes in sorted(leaders.items()):
            distinct = sorted(set(votes))
            if len(distinct) < majority(nodes):
                problems.append(
                    f"leader {leader} in term {term} claimed "
                    f"leadership with votes {votes} "
                    f"({len(distinct)} distinct, majority is "
                    f"{majority(nodes)} of {nodes})")
        # A voter supporting two leaders in one term is the smoking
        # gun even if one of them fell short of a majority claim.
        seen = {}
        for leader, votes in leaders.items():
            for voter in set(votes):
                if voter in seen and seen[voter] != leader:
                    problems.append(
                        f"node {voter} voted for both {seen[voter]} "
                        f"and {leader} in term {term}")
                seen[voter] = leader
    return problems or None


def measure(factory, seeds=200, nodes=NODES):
    failures = split_brain_seeds = no_majority_seeds = 0
    first = None
    for seed in range(seeds):
        result = Machine(lambda: factory(nodes), nodes=nodes,
                         seed=seed).run(workload(), [election_safety],
                                        settle_ms=SETTLE_MS)
        if not result.ok:
            failures += 1
            claims = leader_claims(result.replicas)
            if any(len(leaders) > 1 for leaders in claims.values()):
                split_brain_seeds += 1
            if any(len(set(votes)) < majority(nodes)
                   for leaders in claims.values()
                   for votes in leaders.values()):
                no_majority_seeds += 1
            if first is None:
                first = (seed, result.problems[0])
    return failures, split_brain_seeds, no_majority_seeds, first


def main():
    print("=== Leader election inside the time machine ===")
    print(f"{NODES} nodes, terms + votes + heartbeats, "
          f"delay/drop/duplicate/partition/pause/crash faults, "
          f"200 seeds each\n")
    for name, factory in [("buggy", BuggyElection),
                          ("fixed", FixedElection)]:
        failures, split, no_majority, first = measure(factory)
        print(f"{name:>5}: {failures}/200 seeds broke election safety "
              f"(two leaders in one term in {split} seeds, "
              f"leader without majority in {no_majority})"
              + (f"\n       first: seed {first[0]}: {first[1]}"
                 if first else ""))
    print("\n5 nodes, 100 seeds each:")
    for name, factory in [("buggy", BuggyElection),
                          ("fixed", FixedElection)]:
        failures, split, no_majority, first = measure(
            factory, seeds=100, nodes=5)
        print(f"{name:>5}: {failures}/100 seeds broke election safety "
              f"(two leaders in one term in {split} seeds, "
              f"leader without majority in {no_majority})")
    found = search(lambda: BuggyElection(NODES), workload(),
                   [election_safety], seeds=200, settle_ms=SETTLE_MS)
    if found.seed is not None:
        replay = found.replay()
        print(f"\nsearch found failing seed {found.seed}; replay hash "
              f"{found.result.trace_hash} == {replay.trace_hash} -> "
              f"{found.result.trace_hash == replay.trace_hash}")


if __name__ == "__main__":
    main()

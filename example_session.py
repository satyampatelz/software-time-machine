"""Example: session token revocation, buggy vs fixed.

Run:  python3 example_session.py

"Logout everywhere" / password change: 4 users log in (token
epoch 1), make requests, then revoke every session (epoch bump
to 2) -- while an attacker holding a stolen epoch-1 token keeps
trying it. Each user logs in again (epoch 2), revokes again
(epoch 3), and the attacker retries both stolen tokens. 3 auth
nodes validate every request. This is the classic "I changed my
password, why does the stolen token still work?" problem.

Buggy auth: tokens are stateless (signature checks out, epoch is
just a claim) and each node keeps a LOCAL revocation list.

- revoke updates the local list, acks "logged out everywhere"
  at once, and broadcasts the revocation async. If that message
  is dropped, delayed, or partitioned away, the peer never
  heard about the logout and keeps accepting the stolen token;
- login/revoke broadcasts are applied unconditionally, so a
  delayed duplicate of an OLD login (or an old revoke) landing
  after a newer revoke rewinds the local epoch and resurrects
  tokens that were already revoked;
- the revocation list is memory only, so a crash/restart
  forgets every logout and the stolen token works again.

Fixed auth: revocation is a quorum decision, recorded before
it is acked.

- every user has a minimum valid epoch. Revoke records the new
  epoch on a majority (persisted in the disk snapshot,
  monotonic -- an older epoch never rewinds a replica) before
  the user is told "logged out everywhere";
- login records the issued (user, epoch) session on a majority
  before acking, and refuses to issue an epoch a quorum says
  is already superseded;
- a protected request gathers the epoch + issued sessions from
  a majority before answering. Majorities intersect, so that
  quorum always contains a copy of every acked revocation: a
  token older than an acked logout is rejected on every node,
  and the request read-repairs the newest epoch onto stale
  replicas so they heal instead of waiting for a broadcast
  that may never come;
- a node that cannot reach a majority refuses the protected
  request ("rejected: no quorum") rather than trusting its
  local list. That is the honest price: during a partition
  the cut-off node's legit users get an error, not a stolen
  token getting in.
- one stated limit: a login/revoke whose record round reaches
  only a minority is rejected to the caller, but a stray copy
  can survive and a later quorum may see it. For a revoke that
  fails closed (old tokens rejected sooner); for a login the
  session may validate even though the login was rejected --
  but never at an epoch an acked revocation has superseded.

Invariant (client-visible, checked against the history): no
request is accepted with a token epoch older than a revocation
epoch that was acked before the request started. Legit
current-epoch requests still being accepted is measured
separately (liveness), so safety cannot be bought by refusing
everyone.
"""

from sdk import Machine, NodeUnavailable, Op, copy_state, search

NODES = 3
MAJORITY = NODES // 2 + 1
USERS = 4
SETTLE_MS = 700


class BuggyAuth:
    def __init__(self):
        # Local revocation list + sessions, memory only: the
        # snapshot is empty, so a crash forgets every logout.
        self.min_epoch = {}   # user -> oldest epoch still valid
        self.sessions = set()  # (user, epoch) seen locally

    def snapshot(self):
        return {}

    def restore(self, state):
        self.min_epoch = {}
        self.sessions = set()

    def login(self, ctx, user, epoch):
        self.sessions.add((user, epoch))
        self.min_epoch[user] = epoch
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "apply_login", user, epoch)
        return f"token epoch{epoch}"

    def apply_login(self, ctx, user, epoch):
        # Unconditional: a delayed old login rewinds the local
        # epoch and resurrects revoked tokens.
        self.sessions.add((user, epoch))
        self.min_epoch[user] = epoch
        return "ok"

    def revoke(self, ctx, user, epoch):
        # Local update + immediate ack; peers find out async,
        # if the broadcast survives delay/drop/partition.
        self.min_epoch[user] = epoch
        for peer in range(NODES):
            if peer != ctx.node_id:
                ctx.send(peer, "apply_revoke", user, epoch)
        return f"revoked epoch{epoch}"

    def apply_revoke(self, ctx, user, epoch):
        # Unconditional: a delayed duplicate of an OLD revoke
        # landing after a newer one rewinds the epoch.
        self.min_epoch[user] = epoch
        return "ok"

    def request(self, ctx, user, epoch):
        # Stateless token + local list only: if this node never
        # heard about the logout, the stolen token is fine.
        if epoch >= self.min_epoch.get(user, 1):
            return f"accepted epoch{epoch}"
        return "rejected: revoked"


class FixedAuth:
    def __init__(self):
        # Persisted: min valid epoch per user + issued sessions.
        self.min_epoch = {}
        self.sessions = []    # [[user, epoch], ...]

    def snapshot(self):
        return copy_state(self.__dict__)

    def restore(self, state):
        self.__dict__ = copy_state(state)

    # -- replica RPCs -------------------------------------------------
    def epoch_state(self, ctx, user):
        return (self.min_epoch.get(user, 1),
                [epoch for name, epoch in self.sessions
                 if name == user])

    def record_epoch(self, ctx, user, epoch):
        # Monotonic: only a higher epoch moves the replica, so
        # delayed/duplicated old revokes cannot resurrect tokens.
        if epoch > self.min_epoch.get(user, 1):
            self.min_epoch[user] = epoch
        return self.min_epoch.get(user, 1)

    def record_session(self, ctx, user, epoch):
        if [user, epoch] not in self.sessions:
            self.sessions.append([user, epoch])
        return "recorded"

    # -- client ops ---------------------------------------------------
    def _gather(self, ctx, user):
        """(answers, max epoch, issued epochs, peers) from a quorum."""
        peers = ctx.reachable_peers()
        if len(peers) < MAJORITY:
            return 0, 1, set(), peers
        answers = 0
        max_epoch = 1
        issued = set()
        for peer in peers:
            try:
                epoch, sessions = ctx.query(peer, "epoch_state",
                                            user)
            except NodeUnavailable:
                continue
            answers += 1
            max_epoch = max(max_epoch, epoch)
            issued.update(sessions)
        return answers, max_epoch, issued, peers

    def login(self, ctx, user, epoch):
        answers, max_epoch, _issued, peers = self._gather(ctx, user)
        if answers < MAJORITY:
            ctx.feature("login-rejected-no-quorum")
            return "rejected: no quorum"
        if epoch < max_epoch:
            # A quorum says this epoch is already logged out:
            # never issue a token that is born revoked.
            ctx.feature("login-superseded-rejected")
            return "rejected: superseded"
        acks = 0
        for peer in peers:
            try:
                if ctx.query(peer, "record_session", user,
                             epoch) == "recorded":
                    acks += 1
            except NodeUnavailable:
                continue
        if acks < MAJORITY:
            ctx.feature("login-rejected-no-quorum")
            return "rejected: no quorum"
        return f"token epoch{epoch}"

    def revoke(self, ctx, user, epoch):
        peers = ctx.reachable_peers()
        if len(peers) < MAJORITY:
            # Reject before recording: a minority must not ack a
            # logout the next quorum might never see.
            ctx.feature("revoke-rejected-no-quorum")
            return "rejected: no quorum"
        acks = 0
        for peer in peers:
            try:
                if ctx.query(peer, "record_epoch", user,
                             epoch) >= epoch:
                    acks += 1
            except NodeUnavailable:
                continue
        if acks < MAJORITY:
            ctx.feature("revoke-rejected-no-quorum")
            return "rejected: no quorum"
        return f"revoked epoch{epoch}"

    def request(self, ctx, user, epoch):
        answers, max_epoch, issued, peers = self._gather(ctx, user)
        if answers < MAJORITY:
            # Never trust the local list alone: a stolen token
            # getting in is worse than an honest error.
            ctx.feature("request-rejected-no-quorum")
            return "rejected: no quorum"
        if max_epoch > self.min_epoch.get(user, 1):
            ctx.feature("stale-epoch-repaired")
        # Read-repair: heal every reachable replica to the
        # quorum's newest epoch (and this session, if issued).
        for peer in peers:
            try:
                ctx.query(peer, "record_epoch", user, max_epoch)
                if epoch in issued:
                    ctx.query(peer, "record_session", user, epoch)
            except NodeUnavailable:
                continue
        if epoch < max_epoch:
            ctx.feature("revoked-token-rejected")
            return "rejected: revoked"
        if epoch not in issued:
            return "rejected: unknown token"
        return f"accepted epoch{epoch}"


def workload():
    ops = []
    for i in range(USERS):
        user = f"user-{i}"
        base = i * 45
        # Login epoch 1, legit requests, then logout everywhere
        # (epoch 2) while the attacker retries the stolen token.
        ops.append(Op("login", args=(user, 1), at_ms=base + 10,
                      client=user))
        # One client retry of each login, same epoch: a login
        # rejected without quorum must not lock the legit user
        # out for the whole epoch.
        ops.append(Op("login", args=(user, 1), at_ms=base + 40,
                      client=user))
        for at in (70, 130):
            ops.append(Op("request", args=(user, 1),
                          at_ms=base + at, client=f"{user}-legit"))
        ops.append(Op("revoke", args=(user, 2), at_ms=base + 190,
                      client=user))
        for at in (215, 250, 310):
            ops.append(Op("request", args=(user, 1),
                          at_ms=base + at,
                          client=f"{user}-attacker"))
        # Fresh login epoch 2, legit requests, password change
        # (epoch 3), attacker retries both stolen tokens.
        ops.append(Op("login", args=(user, 2), at_ms=base + 370,
                      client=user))
        ops.append(Op("login", args=(user, 2), at_ms=base + 400,
                      client=user))
        for at in (430, 490):
            ops.append(Op("request", args=(user, 2),
                          at_ms=base + at, client=f"{user}-legit"))
        ops.append(Op("revoke", args=(user, 3), at_ms=base + 550,
                      client=user))
        for at, epoch in ((575, 2), (610, 1), (670, 2)):
            ops.append(Op("request", args=(user, epoch),
                          at_ms=base + at,
                          client=f"{user}-attacker"))
        # Login epoch 3: legit users must still get in.
        ops.append(Op("login", args=(user, 3), at_ms=base + 730,
                      client=user))
        ops.append(Op("login", args=(user, 3), at_ms=base + 760,
                      client=user))
        for at in (790, 850):
            ops.append(Op("request", args=(user, 3),
                          at_ms=base + at, client=f"{user}-legit"))
    return ops


LEGIT_REQUESTS = sum(1 for op in workload()
                     if op.client.endswith("-legit"))
ATTACKER_REQUESTS = sum(1 for op in workload()
                        if op.client.endswith("-attacker"))


def acked_revokes(history):
    """[(user, epoch, response_at), ...] logouts the user saw acked."""
    out = []
    for h in history:
        if h["method"] != "revoke" or h["status"] != "ok":
            continue
        if isinstance(h["result"], str) and \
                h["result"].startswith("revoked epoch"):
            out.append((h["args"][0],
                        int(h["result"].split("epoch")[1]),
                        h["response_at"]))
    return out


def accepted_requests(history):
    """[(client, user, invoke_at, epoch), ...]"""
    out = []
    for h in history:
        if h["method"] != "request" or h["status"] != "ok":
            continue
        if isinstance(h["result"], str) and \
                h["result"].startswith("accepted epoch"):
            out.append((h["client"], h["args"][0],
                        h["invoke_at"],
                        int(h["result"].split("epoch")[1])))
    return out


def no_revoked_token_accepted(replicas, history):
    problems = []
    revokes = acked_revokes(history)
    for client, user, invoke_at, epoch in \
            accepted_requests(history):
        # Newest logout acked before this request even started:
        # an older token must never be accepted after it.
        acked_before = [e for name, e, done_at in revokes
                        if name == user and done_at < invoke_at]
        if acked_before and epoch < max(acked_before):
            problems.append(
                f"revoked token accepted: {client} used "
                f"{user} epoch{epoch} token after logout to "
                f"epoch{max(acked_before)} was already acked")
            break
    return problems or None


def measure(factory, seeds=200):
    failures = revoked_seeds = 0
    legit_total = attacker_total = revoke_total = 0
    first = None
    for seed in range(seeds):
        result = Machine(factory, nodes=NODES, seed=seed).run(
            workload(), [no_revoked_token_accepted],
            settle_ms=SETTLE_MS)
        accepted = accepted_requests(result.history)
        legit_total += sum(1 for c, *_ in accepted
                           if c.endswith("-legit"))
        attacker_total += sum(1 for c, *_ in accepted
                              if c.endswith("-attacker"))
        revoke_total += len(acked_revokes(result.history))
        if not result.ok:
            failures += 1
            if any("revoked token accepted" in p
                   for p in result.problems):
                revoked_seeds += 1
            if first is None:
                first = (seed, result.problems[0])
    return (failures, revoked_seeds, legit_total / seeds,
            attacker_total / seeds, revoke_total / seeds, first)


def main():
    print("=== Session revocation inside the time machine ===")
    print(f"{USERS} users, login/revoke x2 + fresh login, "
          f"{LEGIT_REQUESTS} legit + {ATTACKER_REQUESTS} stolen-"
          f"token requests, 3 nodes, delay/drop/duplicate/"
          f"partition/pause/crash faults, 200 seeds each\n")
    for name, factory in [("buggy", BuggyAuth),
                          ("fixed", FixedAuth)]:
        failures, revoked, avg_legit, avg_attacker, \
            avg_revokes, first = measure(factory)
        print(f"{name:>5}: {failures}/200 seeds accepted a "
              f"revoked token (revoked token accepted in "
              f"{revoked} seeds; avg {avg_legit:.1f}/"
              f"{LEGIT_REQUESTS} legit requests accepted, avg "
              f"{avg_attacker:.1f}/{ATTACKER_REQUESTS} stolen-"
              f"token requests accepted, avg {avg_revokes:.1f}/"
              f"{USERS * 2} logouts acked)"
              + (f"\n       first: seed {first[0]}: {first[1]}"
                 if first else ""))
    found = search(BuggyAuth, workload(),
                   [no_revoked_token_accepted], seeds=200,
                   settle_ms=SETTLE_MS)
    if found.seed is not None:
        replay = found.replay()
        print(f"\nsearch found failing seed {found.seed}; replay "
              f"hash {found.result.trace_hash} == "
              f"{replay.trace_hash} -> "
              f"{found.result.trace_hash == replay.trace_hash}")


if __name__ == "__main__":
    main()

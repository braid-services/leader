// Raft's election without the log, as internal/core has it: a set of
// voters elects a leader per term; the leader stamps the state it holds
// with its term, replicates it with its heartbeats, and starts the singleton
// once a majority holds it; the singleton's checkpoints go out the same way.
// The voter set is part of the state: the leader changes it one voter at a
// time, as Raft's single-server changes do. See README.md for what each
// action stands for and what is left out.
//
// The network is a set of messages that only grows: a message may be
// delivered any number of times, in any order, or never.
module election {
  // The code as it is: BUG is "". Otherwise one bug put back, by the name
  // of its variant at the end of this file.
  const BUG: str
  const N: int        // nodes, 0 to N - 1
  const INIT: int     // the first voters, 0 to INIT - 1: the set a Store that holds nothing starts from
  const MAX_TERM: int // no campaign past it
  const MAX_SEQ: int  // checkpoints per term
  // The model TLC checks: no pre-votes, leases, quorum checks or backoff,
  // and two steps the code never takes, Adopt and StepDown. Every step of
  // the whole model is one of the abstract model's, or none, on what the
  // properties read, so what holds there holds here (README.md).
  const ABSTRACT: bool
  // Resign and the hand-over.
  const RESIGN: bool
  // Changes to the voter set.
  const CHANGES: bool

  // A state's version: the term of the leader that wrote it, and its
  // checkpoint in that term (0: the state it was elected with).
  type Version = { term: int, seq: int }
  // A version a state went through: a checkpoint, or a change to the
  // voter set, which keeps the singleton's state as it was.
  type Entry = { version: Version, change: bool }
  // The versions a state went through, in order: what the singleton's
  // state, and its voter set, stand for.
  type Lineage = List[Entry]
  // What a voter's Store holds.
  type Saved = { term: int, vote: int, version: Version, value: Lineage, voters: Set[int] }

  type Voter = {
    term: int,
    vote: int,            // the candidate it voted for in term, or NONE
    role: str,            // follower, precandidate, candidate, leader
    leader: int,          // the leader of term it follows, or NONE
    heard: bool,          // a follower heard its leader since its election timer last fired
    backoff: bool,        // it campaigns only once the backoff has elapsed
    version: Version,
    value: Lineage,
    preVotes: Set[int],   // a pre-candidate's pre-votes, its own among them
    votes: Set[int],      // a candidate's votes, its own among them
    // A leader's:
    holds: int -> Version, // the newest version each voter's acks say it holds
    acked: Set[int],       // the voters it heard from since its last quorum check
    commit: Version,       // the newest version of its term a majority holds
    singleton: str,        // none (not started), running, stopping, stopped
    resigning: bool,
    changed: Version,      // the version of its last change to the voter set in term, or Zero
    voters: Set[int],      // the voter set of the state it holds
    saved: Saved,
  }

  type Msg = {
    kind: str, // prevote, prevoteReply, vote, voteReply, heartbeat, ack, timeoutNow
    src: int,
    dst: int,
    term: int,
    granted: bool,  // a reply's
    transfer: bool, // a vote request after a TimeoutNow
    hasState: bool, // a heartbeat that carries the state
    version: Version,
    value: Lineage,
    voters: Set[int], // a heartbeat's state's voter set
  }

  type Election = { term: int, leader: int, value: Lineage }
  type Cast = { voter: int, term: int, cand: int }
  type Held = { version: Version, value: Lineage }

  // No ghost variables: what the properties read of the past, the
  // messages tell, since none is ever removed (see the properties).
  type State = {
    v: int -> Voter,
    msgs: Set[Msg],
  }

  pure val NONE = -1
  pure val VOTERS = 0.to(N - 1) // every node, a voter or not
  pure val FIRST = 0.to(INIT - 1)
  pure val Zero: Version = { term: 0, seq: 0 }
  pure val Empty: Saved = { term: 0, vote: NONE, version: Zero, value: [], voters: FIRST }
  pure val Blank: Msg = {
    kind: "", src: NONE, dst: NONE, term: 0,
    granted: false, transfer: false, hasState: false, version: Zero, value: [], voters: Set(),
  }

  var s: State

  // ---------- helpers ----------

  pure def newer(a: Version, b: Version): bool = a.term > b.term or (a.term == b.term and a.seq > b.seq)
  pure def atLeast(a: Version, b: Version): bool = not(newer(b, a))
  pure def later(a: Version, b: Version): Version = if (newer(a, b)) a else b
  pure def least(xs: Set[int]): int = xs.fold(N, (a, x) => if (x < a) x else a)
  pure def isPrefix(a: Lineage, b: Lineage): bool =
    a.length() <= b.length() and a.indices().forall(i => a[i] == b[i])

  pure def majority(vs: Voter): int = vs.voters.size() / 2 + 1
  pure def others(vs: Voter, v: int): Set[int] = vs.voters.exclude(Set(v))

  // A voter started from what its Store holds.
  pure def fresh(sv: Saved): Voter = {
    term: sv.term, vote: sv.vote, version: sv.version, value: sv.value,
    role: "follower", leader: NONE, heard: false, backoff: false,
    preVotes: Set(), votes: Set(),
    holds: VOTERS.mapBy(_ => Zero), acked: Set(), commit: Zero,
    singleton: "none", resigning: false, changed: Zero,
    voters: sv.voters, saved: sv,
  }

  // The Store saves the term, the vote and the state before anything that
  // tells of them goes out: a step and its save are one.
  pure def persist(vs: Voter): Voter =
    if (BUG == "noStore") vs
    else { ...vs, saved: {
      term: vs.term,
      vote: if (BUG == "unsavedVote") NONE else vs.vote,
      version: vs.version,
      value: vs.value,
      voters: vs.voters,
    } }

  // Not the leader, nor campaigning: what a leader's own fields held goes.
  pure def stepDown(vs: Voter): Voter = {
    ...vs, role: "follower", leader: NONE, heard: false,
    preVotes: Set(), votes: Set(),
    holds: VOTERS.mapBy(_ => Zero), acked: Set(), commit: Zero,
    singleton: "none", resigning: false, changed: Zero,
  }

  // A newer term: a follower in it, with no vote.
  pure def adopt(vs: Voter, t: int): Voter = { ...stepDown(vs), term: t, vote: NONE }

  pure def upd(st: State, v: int, vs: Voter): State = { ...st, v: st.v.set(v, vs) }
  pure def send(st: State, ms: Set[Msg]): State = { ...st, msgs: st.msgs.union(ms.filter(kept)) }

  // The abstract model sends only the messages that can do more than pass
  // on a term, which Adopt does.
  pure def kept(m: Msg): bool = or {
    not(ABSTRACT),
    m.kind == "vote",
    m.kind == "timeoutNow",
    m.kind == "voteReply" and m.granted,
    m.kind == "heartbeat" and m.hasState,
    m.kind == "ack" and m.version.term == m.term,
  }

  // A leader's heartbeat to f carries the state unless f's acks say it holds it.
  pure def heartbeat(v: int, vs: Voter, f: int): Msg = {
    val has = newer(vs.version, vs.holds.get(f))
    { ...Blank, kind: "heartbeat", src: v, dst: f, term: vs.term, hasState: has,
      version: if (has) vs.version else Zero, value: if (has) vs.value else [],
      voters: if (has) vs.voters else Set() }
  }

  // A leader's heartbeats, and, resigning once its singleton stopped, a
  // TimeoutNow to the first voter that holds its state.
  pure def broadcast(v: int, vs: Voter): Set[Msg] = {
    val hbs = others(vs, v).map(f => heartbeat(v, vs, f))
    val ready = others(vs, v).filter(f => vs.holds.get(f) == vs.version)
    if (vs.resigning and vs.singleton == "stopped" and ready != Set())
      hbs.union(Set({ ...Blank, kind: "timeoutNow", src: v, dst: least(ready), term: vs.term }))
    else hbs
  }

  // How many voters hold x or newer, the leader among them.
  pure def holders(vs: Voter, v: int, x: Version): int =
    1 + others(vs, v).filter(f => atLeast(vs.holds.get(f), x)).size()

  // The newest version of its own term a majority holds.
  pure def committed(vs: Voter, v: int): Version =
    others(vs, v).map(f => vs.holds.get(f)).union(Set(vs.version))
      .filter(x => x.term == vs.term and holders(vs, v, x) >= majority(vs))
      .fold(vs.commit, (a, x) => later(a, x))

  // A leader whose commit moved answers the checkpoints up to it; the
  // first time, it starts the singleton from the state it was elected with.
  // Only a leader calls it.
  pure def advance(st: State, v: int): State = {
    val vs = st.v.get(v)
    val c = committed(vs, v)
    if (c == vs.commit) st
    else {
      val start = vs.singleton == "none"
      upd(st, v, { ...vs, commit: c, singleton: if (start) "running" else vs.singleton })
    }
  }

  // Elected: the state it holds becomes version (term, 0), and goes out.
  pure def lead(st: State, v: int): State = {
    val vs = st.v.get(v)
    val early = BUG == "startUncommitted"
    val ls = {
      ...vs, role: "leader", leader: v, heard: false, preVotes: Set(), votes: Set(),
      version: { term: vs.term, seq: 0 },
      holds: VOTERS.mapBy(_ => Zero), acked: Set(), commit: Zero,
      singleton: if (early) "running" else "none", resigning: false, changed: Zero,
    }
    upd(st, v, ls).send(broadcast(v, ls)).advance(v)
  }

  // A new term, its own vote in it, and a vote request to every other voter.
  pure def campaign(st: State, v: int, transfer: bool): State = {
    val vs = st.v.get(v)
    val cs = { ...vs, term: vs.term + 1, vote: v, role: "candidate", leader: NONE,
      heard: false, preVotes: Set(), votes: Set(v) }
    val reqs = others(cs, v).map(f =>
      { ...Blank, kind: "vote", src: v, dst: f, term: cs.term, transfer: transfer, version: cs.version })
    val st1 = upd(st, v, cs).send(reqs)
    if (cs.votes.size() >= majority(cs)) lead(st1, v) else st1
  }

  // A majority would vote for it: it campaigns.
  pure def preVoted(st: State, v: int): State =
    if (BUG == "preVoteLeader") {
      val c = campaign(st, v, false)
      if (c.v.get(v).role == "leader") c else lead(c, v)
    } else campaign(st, v, false)

  // Would the others vote for it, were it to campaign? Nothing changes for them.
  pure def preCampaign(st: State, v: int): State = {
    val vs = st.v.get(v)
    val ps = { ...vs, role: "precandidate", leader: NONE, heard: false, preVotes: Set(v), votes: Set() }
    val reqs = others(ps, v).map(f =>
      { ...Blank, kind: "prevote", src: v, dst: f, term: ps.term, version: ps.version })
    val st1 = upd(st, v, ps).send(reqs)
    if (ps.preVotes.size() >= majority(ps)) preVoted(st1, v) else st1
  }

  // ---------- messages ----------

  // A candidate may have its vote only if it holds this voter's state or newer.
  pure def upToDate(m: Msg, vs: Voter): bool = BUG == "olderStateVote" or atLeast(m.version, vs.version)

  pure def onPreVote(st: State, v: int, m: Msg): State = {
    val vs = st.v.get(v)
    val grant = m.term >= vs.term and upToDate(m, vs)
    st.send(Set({ ...Blank, kind: "prevoteReply", src: v, dst: m.src, term: vs.term, granted: grant }))
  }

  pure def onVote(st: State, v: int, m: Msg): State = {
    val vs0 = st.v.get(v)
    val vs = if (BUG == "sameTermClearsVote" and m.term == vs0.term) { ...vs0, vote: NONE } else vs0
    val grant = m.term == vs.term and (vs.vote == NONE or vs.vote == m.src) and upToDate(m, vs)
    val vs1 = if (grant) { ...vs, vote: m.src } else vs
    upd(st, v, vs1).send(Set({ ...Blank, kind: "voteReply", src: v, dst: m.src, term: vs1.term, granted: grant }))
  }

  pure def onPreVoteReply(st: State, v: int, m: Msg): State = {
    val vs = st.v.get(v)
    if (vs.role == "precandidate" and m.granted and m.term == vs.term) {
      val ps = { ...vs, preVotes: vs.preVotes.union(Set(m.src)) }
      val st1 = upd(st, v, ps)
      if (ps.preVotes.size() >= majority(ps)) preVoted(st1, v) else st1
    } else st
  }

  pure def onVoteReply(st: State, v: int, m: Msg): State = {
    val vs = st.v.get(v)
    val ofTerm = m.term == vs.term or (BUG == "staleVoteCounted" and m.term < vs.term)
    if (vs.role == "candidate" and m.granted and ofTerm) {
      val cs = { ...vs, votes: vs.votes.union(Set(m.src)) }
      val st1 = upd(st, v, cs)
      if (cs.votes.size() >= majority(cs)) lead(st1, v) else st1
    } else st
  }

  // A follower takes the state a heartbeat carries only if it is newer.
  pure def takes(m: Msg, vs: Voter): bool =
    m.hasState and (if (BUG == "olderState") m.version != vs.version else newer(m.version, vs.version))

  pure def onHeartbeat(st: State, v: int, m: Msg): State = {
    val vs = st.v.get(v)
    if (m.term < vs.term)
      // The ack tells an older term's leader of this one.
      st.send(Set({ ...Blank, kind: "ack", src: v, dst: m.src, term: vs.term, version: vs.version }))
    else if (vs.role == "leader") st
    else {
      val take = takes(m, vs)
      val fs = { ...vs, role: "follower", leader: m.src, heard: true, preVotes: Set(), votes: Set(),
        version: if (take) m.version else vs.version, value: if (take) m.value else vs.value,
        voters: if (take) m.voters else vs.voters }
      upd(st, v, fs).send(Set({ ...Blank, kind: "ack", src: v, dst: m.src, term: fs.term, version: fs.version }))
    }
  }

  pure def onAck(st: State, v: int, m: Msg): State = {
    val vs = st.v.get(v)
    if (vs.role == "leader" and m.term == vs.term)
      upd(st, v, { ...vs,
        holds: vs.holds.set(m.src, later(m.version, vs.holds.get(m.src))),
        acked: vs.acked.union(Set(m.src)),
      }).advance(v)
    else st
  }

  // Its term's leader hands over: it campaigns at once, if it votes.
  pure def onTimeoutNow(st: State, v: int, m: Msg): State = {
    val vs = st.v.get(v)
    if (m.term == vs.term and (vs.role == "follower" or vs.role == "precandidate") and v.in(vs.voters))
      if (BUG == "transferSkipsVote") {
        val c = campaign(st, v, true)
        if (c.v.get(v).role == "leader") c else lead(c, v)
      } else campaign(st, v, true)
    else st
  }

  // A vote request a voter ignores, its term with it: it is the leader, or
  // heard from its leader since its election timer last fired, and the
  // request is not a hand-over's.
  pure def leased(vs: Voter, m: Msg): bool =
    not(ABSTRACT) and (m.kind == "prevote" or m.kind == "vote") and not(m.transfer)
      and (vs.role == "leader" or (vs.role == "follower" and vs.heard))

  // Replies and acks count only from the voters of the state the voter
  // holds. Requests, heartbeats and TimeoutNow come from anyone: a voter
  // the set gained hears its leader, and asks for votes, before every
  // voter holds the set that has it.
  pure def deliver(st: State, v: int, m: Msg): State = {
    val vs0 = st.v.get(v)
    val answer = m.kind.in(Set("prevoteReply", "voteReply", "ack"))
    if (leased(vs0, m) or (answer and not(m.src.in(vs0.voters)))) st
    else {
      val st1 = if (m.term > vs0.term) upd(st, v, adopt(vs0, m.term)) else st
      if (m.kind == "prevote") onPreVote(st1, v, m)
      else if (m.kind == "vote") onVote(st1, v, m)
      else if (m.kind == "prevoteReply") onPreVoteReply(st1, v, m)
      else if (m.kind == "voteReply") onVoteReply(st1, v, m)
      else if (m.kind == "heartbeat") onHeartbeat(st1, v, m)
      else if (m.kind == "ack") onAck(st1, v, m)
      else onTimeoutNow(st1, v, m)
    }
  }

  // ---------- inputs ----------

  // Whether the election timer has v ask for pre-votes: it votes, and is
  // not the leader, nor a follower backing off.
  pure def campaigns(vs: Voter, v: int): bool =
    v.in(vs.voters) and vs.role != "leader" and not(vs.role == "follower" and vs.backoff)

  // The election timer, which the shell restarts whenever a follower hears
  // from its leader: a leader checks it heard from a majority since the
  // last time, and steps down if not; any other voter asks for pre-votes,
  // unless it backs off. Either way the follower's lease is over.
  pure def timeout(st: State, v: int): State = {
    val vs = st.v.get(v)
    if (vs.role == "leader")
      if (not(ABSTRACT) and vs.acked.size() + 1 >= majority(vs)) upd(st, v, { ...vs, acked: Set() })
      else upd(st, v, stepDown(vs))
    else if (ABSTRACT and v.in(vs.voters)) campaign(st, v, false)
    else if (campaigns(vs, v)) preCampaign(st, v)
    else upd(st, v, { ...vs, heard: false })
  }

  pure def heartbeatTimer(st: State, v: int): State = {
    val vs = st.v.get(v)
    if (vs.role == "leader") st.send(broadcast(v, vs)) else st
  }

  // A hand-over that did not happen in time: the leader steps down anyway.
  pure def handOverTimer(st: State, v: int): State = {
    val vs = st.v.get(v)
    if (vs.role == "leader" and vs.resigning and vs.singleton == "stopped") upd(st, v, { ...stepDown(vs), backoff: true })
    else st
  }

  pure def backoffTimer(st: State, v: int): State = upd(st, v, { ...st.v.get(v), backoff: false })

  // The singleton checkpoints: the state's next version goes out at once.
  pure def checkpoint(st: State, v: int): State = {
    val vs = st.v.get(v)
    if (vs.role == "leader" and vs.singleton.in(Set("running", "stopping"))) {
      val x = { term: vs.term, seq: vs.version.seq + 1 }
      val ls = { ...vs, version: x, value: vs.value.append({ version: x, change: false }) }
      upd(st, v, ls).send(broadcast(v, ls)).advance(v)
    } else st
  }

  // The singleton exited: by itself, which ends the leadership and backs
  // off; or told to, for a hand-over.
  pure def singletonExit(st: State, v: int): State = {
    val vs = st.v.get(v)
    if (vs.role == "leader" and vs.singleton == "running") upd(st, v, { ...stepDown(vs), backoff: true })
    else if (vs.role == "leader" and vs.singleton == "stopping") upd(st, v, { ...vs, singleton: "stopped" })
    else st
  }

  // Whether the leader may change the voter set: it holds a majority's
  // state of its own term, and its last change, if any, is committed.
  pure def settled(vs: Voter): bool = and {
    BUG == "changeBeforeTermCommit" or vs.commit.term == vs.term,
    BUG == "changePending" or atLeast(vs.commit, vs.changed),
  }

  // The leader adds a voter, or removes one other than itself: the state's
  // next version, with the new set, goes out at once, and counts the new
  // set's majority from then on.
  pure def change(st: State, v: int, nv: Set[int]): State = {
    val vs = st.v.get(v)
    val apart = vs.voters.union(nv).exclude(vs.voters.intersect(nv)).size()
    val shape = if (BUG == "twoAtOnce") apart.in(Set(1, 2)) else apart == 1
    if (vs.role == "leader" and not(vs.resigning) and settled(vs) and shape and v.in(nv)) {
      val x = { term: vs.term, seq: vs.version.seq + 1 }
      val ls = { ...vs, version: x, value: vs.value.append({ version: x, change: true }),
        voters: nv, changed: x, acked: vs.acked.intersect(nv) }
      upd(st, v, ls).send(broadcast(v, ls)).advance(v)
    } else st
  }

  // Resign: the singleton is told to stop, and none starts.
  pure def resign(st: State, v: int): State = {
    val vs = st.v.get(v)
    if (vs.role == "leader" and not(vs.resigning))
      upd(st, v, { ...vs, resigning: true,
        singleton: if (vs.singleton == "running") "stopping" else if (vs.singleton == "none") "stopped" else vs.singleton })
    else st
  }

  // ---------- actions ----------

  // The abstract model's voter holds nothing of what it leaves out, nor
  // what no step reads: a leader's record of a version of an earlier term.
  pure def norm(vs: Voter): Voter =
    if (ABSTRACT) { ...vs, leader: NONE, heard: false, backoff: false, preVotes: Set(), acked: Set(),
      holds: vs.holds.keys().mapBy(f => if (vs.holds.get(f).term == vs.term) vs.holds.get(f) else Zero) }
    else vs

  // A step of voter v, saved as one.
  action go(st: State, v: int): bool = {
    val vs = norm(persist(st.v.get(v)))
    s' = upd(st, v, vs)
  }

  action init = s' = {
    v: VOTERS.mapBy(_ => fresh(Empty)),
    msgs: Set(),
  }

  // The bounds disable a step that would pass them, and change no step.
  action Timeout(v: int): bool = all {
    not(campaigns(s.v.get(v), v) and s.v.get(v).term >= MAX_TERM),
    go(timeout(s, v), v),
  }
  action Heartbeat(v: int): bool = go(heartbeatTimer(s, v), v)
  action HandOverTimeout(v: int): bool = all { RESIGN, go(handOverTimer(s, v), v) }
  action BackoffDone(v: int): bool = go(backoffTimer(s, v), v)
  action Checkpoint(v: int): bool = all {
    s.v.get(v).version.seq < MAX_SEQ,
    go(checkpoint(s, v), v),
  }
  action SingletonExit(v: int): bool = go(singletonExit(s, v), v)
  action Resign(v: int): bool = all { RESIGN, go(resign(s, v), v) }
  action ChangeVoters(v: int, nv: Set[int]): bool = all {
    CHANGES,
    s.v.get(v).version.seq < MAX_SEQ,
    go(change(s, v, nv), v),
  }
  // A crash and a restart: only what the Store holds is left.
  action Restart(v: int): bool = go(upd(s, v, fresh(s.v.get(v).saved)), v)
  // Blank stands for no message, so that the pick is never from an empty set.
  action Deliver(m: Msg): bool = all {
    m != Blank,
    not(m.kind == "timeoutNow" and m.term >= MAX_TERM),
    go(deliver(s, m.dst, m), m.dst),
  }
  // The abstract model's own steps. Its receiver takes the term of a
  // message, and does nothing more: what a pre-vote or a reply to one of a
  // later term does. A candidate gives up: what its next pre-vote does.
  action Adopt(m: Msg): bool = all {
    ABSTRACT,
    m != Blank,
    m.term > s.v.get(m.dst).term,
    go(upd(s, m.dst, adopt(s.v.get(m.dst), m.term)), m.dst),
  }
  action StepDown(v: int): bool = all {
    ABSTRACT,
    s.v.get(v).role == "candidate",
    go(upd(s, v, stepDown(s.v.get(v))), v),
  }

  // The set with x in it if it was not, and out of it if it was.
  pure def toggle(vs: Set[int], x: int): Set[int] = if (x.in(vs)) vs.exclude(Set(x)) else vs.union(Set(x))

  // TLC tries every set; a simulation, mostly sets one voter apart.
  action step = {
    nondet v = VOTERS.oneOf()
    nondet m = s.msgs.union(Set(Blank)).oneOf()
    any {
      Timeout(v),
      Heartbeat(v),
      HandOverTimeout(v),
      BackoffDone(v),
      Checkpoint(v),
      SingletonExit(v),
      Resign(v),
      {
        nondet nv = VOTERS.powerset().oneOf()
        ChangeVoters(v, nv)
      },
      {
        nondet x = VOTERS.oneOf()
        ChangeVoters(v, toggle(s.v.get(v).voters, x))
      },
      {
        nondet x = VOTERS.oneOf()
        ChangeVoters(v, toggle(s.v.get(v).voters, x))
      },
      Restart(v),
      Deliver(m),
      Adopt(m),
      StepDown(v),
    }
  }

  // The step of the traces the core replays (internal/core's conformance
  // test): every step changes something, and a die makes deliveries and a
  // leader's inputs likelier than timers, and restarts rare, so that a
  // trace gets far. step's traces stand still where the model does, and
  // the core must too.
  action mbtStep = {
    nondet v = VOTERS.oneOf()
    nondet m = s.msgs.filter(x => deliver(s, x.dst, x) != s).union(Set(Blank)).oneOf()
    nondet x = VOTERS.oneOf()
    val nv = toggle(s.v.get(v).voters, x)
    nondet die = 0.to(9).oneOf()
    any {
      Deliver(m),
      Deliver(m),
      Deliver(m),
      Deliver(m),
      all { die < 3, timeout(s, v) != s, Timeout(v) },
      all { heartbeatTimer(s, v) != s, Heartbeat(v) },
      all { die < 5, handOverTimer(s, v) != s, HandOverTimeout(v) },
      all { backoffTimer(s, v) != s, BackoffDone(v) },
      all { checkpoint(s, v) != s, Checkpoint(v) },
      all { checkpoint(s, v) != s, Checkpoint(v) },
      all { die < 2, singletonExit(s, v) != s, SingletonExit(v) },
      all { die < 5, resign(s, v) != s, Resign(v) },
      all { change(s, v, nv) != s, ChangeVoters(v, nv) },
      all { change(s, v, nv) != s, ChangeVoters(v, nv) },
      all { die == 0, fresh(s.v.get(v).saved) != s.v.get(v), Restart(v) },
    }
  }

  // ---------- properties ----------

  // What the past was, as the messages tell it. Every leader elected, with
  // the state it was elected with: its first heartbeats carry it, as
  // version (term, 0).
  def elected: Set[Election] = s.msgs
    .filter(m => m.kind == "heartbeat" and m.hasState and m.version == { term: m.term, seq: 0 })
    .map(m => { term: m.term, leader: m.src, value: m.value })
  // Every vote cast: granted, or a candidate's own.
  def cast: Set[Cast] = s.msgs
    .filter(m => m.kind == "voteReply" and m.granted).map(m => { voter: m.src, term: m.term, cand: m.dst })
    .union(s.msgs.filter(m => m.kind == "vote").map(m => { voter: m.src, term: m.term, cand: m.src }))
  // The voters whose acks of term to l say they hold x or newer.
  def ackers(l: int, t: int, x: Version): Set[int] =
    s.msgs.filter(m => m.kind == "ack" and m.dst == l and m.term == t and atLeast(m.version, x)).map(m => m.src)
  // Every state a majority of its own voter set held in its leader's term:
  // the leader, and the voters of that set that acked it. The checkpoints
  // and changes a leader answered are among them, and so are those whose
  // acks never reached it.
  def durable: Set[Held] = s.msgs
    .filter(m => m.kind == "heartbeat" and m.hasState and m.version.term == m.term
      and ackers(m.src, m.term, m.version).intersect(m.voters).union(Set(m.src)).size() >= m.voters.size() / 2 + 1)
    .map(m => { version: m.version, value: m.value })
  // The states singletons started from: of version (term, 0), once a
  // majority held them; with startUncommitted, on election.
  def started: Set[Held] =
    if (BUG == "startUncommitted") elected.map(e => { version: { term: e.term, seq: 0 }, value: e.value })
    else durable.filter(d => d.version.seq == 0)

  // At most one leader per term.
  // Guards I01.
  val ElectionSafety: bool = elected.forall(a => elected.forall(b => a.term == b.term implies a.leader == b.leader))
  // A voter votes for one candidate per term.
  // Guards I02.
  val VoteOnce: bool = cast.forall(a => cast.forall(b =>
    (a.voter == b.voter and a.term == b.term) implies a.cand == b.cand))
  // A state a majority held in its leader's term (a checkpoint answered)
  // is in the state of every leader of a later term.
  // Guards I03, I22.
  val CommittedSurvives: bool = durable.forall(d => elected.forall(e =>
    e.term > d.version.term implies isPrefix(d.value, e.value)))
  // So is the state every singleton started from.
  // Guards I03.
  val StartedSurvives: bool = started.forall(d => elected.forall(e =>
    e.term > d.version.term implies isPrefix(d.value, e.value)))
  // A singleton runs only once a majority holds the state it started from.
  // Guards I04.
  val SingletonCommitted: bool = VOTERS.forall(x => {
    val vs = s.v.get(x)
    (vs.role == "leader" and vs.singleton.in(Set("running", "stopping"))) implies vs.commit.term == vs.term
  })
  // A leader is among the voters of the state it holds.
  // Guards I21.
  val LeaderVotes: bool = VOTERS.forall(x => s.v.get(x).role == "leader" implies x.in(s.v.get(x).voters))
  val Safety: bool = ElectionSafety and VoteOnce and CommittedSurvives and StartedSurvives and SingletonCommitted
    and LeaderVotes

  // ---------- witnesses ----------

  val LeaderElected: bool = elected != Set()
  val SingletonStarted: bool = VOTERS.exists(x => s.v.get(x).singleton == "running")
  // A leader elected in the term it began on a TimeoutNow.
  val HandedOver: bool = elected.exists(e =>
    s.msgs.exists(m => m.kind == "vote" and m.transfer and m.src == e.leader and m.term == e.term))
  val CheckpointCarried: bool = durable.exists(d => d.version.seq > 0 and elected.exists(e => e.term > d.version.term))
  val ReElected: bool = elected.exists(a => elected.exists(b => a.leader == b.leader and a.term < b.term))
  // A change to the voter set that a majority of the new set held.
  val ChangeCommitted: bool = durable.exists(d => d.value.foldl(false, (a, e) => a or e.change))
  // A voter the set gained, elected.
  val JoinedLeads: bool = elected.exists(e => e.leader >= INIT)

  // ---------- traces, for replay.qnt ----------

  // The one message that fits, or Blank, which Deliver refuses.
  def one(ms: Set[Msg]): Msg = if (ms.size() == 1) ms.fold(Blank, (a, m) => m) else Blank
  def msg(kind: str, src: int, dst: int, term: int): Msg =
    one(s.msgs.filter(m => m.kind == kind and m.src == src and m.dst == dst and m.term == term))
  def ans(kind: str, src: int, dst: int, term: int, granted: bool): Msg =
    one(s.msgs.filter(m => m.kind == kind and m.src == src and m.dst == dst and m.term == term and m.granted == granted))
  // A heartbeat of term carrying the state of version (term, seq).
  def hb(src: int, dst: int, term: int, seq: int): Msg =
    one(s.msgs.filter(m => m.kind == "heartbeat" and m.src == src and m.dst == dst and m.term == term
      and m.hasState and m.version == { term: term, seq: seq }))
  // An ack of term saying the voter holds version (vterm, seq).
  def ackOf(src: int, dst: int, term: int, vterm: int, seq: int): Msg =
    one(s.msgs.filter(m => m.kind == "ack" and m.src == src and m.dst == dst and m.term == term
      and m.version == { term: vterm, seq: seq }))
  def role(v: int): str = s.v.get(v).role
  def leaderOf(t: int): Set[int] = elected.filter(e => e.term == t).map(e => e.leader)

  // 0 wins term 1 with 1's vote; 1 takes its state and acks it, so 0's
  // singleton starts.
  run electZero =
    init
      .then(Timeout(0))
      .then(Deliver(msg("prevote", 0, 1, 0)))
      .then(Deliver(msg("prevoteReply", 1, 0, 0)))
      .expect(role(0) == "candidate" and s.v.get(0).term == 1)
      .then(Deliver(msg("vote", 0, 1, 1)))
      .then(Deliver(msg("voteReply", 1, 0, 1)))
      .expect(role(0) == "leader" and s.v.get(0).version == { term: 1, seq: 0 })
      .then(Deliver(hb(0, 1, 1, 0)))
      .then(Deliver(ackOf(1, 0, 1, 1, 0)))
      .expect(s.v.get(0).singleton == "running" and s.v.get(0).commit == { term: 1, seq: 0 })

  // electZero, then a checkpoint 1 acks: a majority holds it.
  run checkpointed =
    electZero
      .then(Checkpoint(0))
      .then(Deliver(hb(0, 1, 1, 1)))
      .then(Deliver(ackOf(1, 0, 1, 1, 1)))
      .expect(durable.exists(d => d.version == { term: 1, seq: 1 }))

  // Two pre-candidates, 0 and 2, each with 1's pre-vote.
  run twoPreCandidates =
    init
      .then(Timeout(0))
      .then(Timeout(2))
      .then(Deliver(msg("prevote", 0, 1, 0)))
      .then(Deliver(msg("prevote", 2, 1, 0)))

  // ...and each campaigning for term 1; 1 votes for 0.
  run twoCandidates =
    twoPreCandidates
      .then(Deliver(msg("prevoteReply", 1, 0, 0)))
      .then(Deliver(msg("prevoteReply", 1, 2, 0)))
      .expect(role(0) == "candidate" and role(2) == "candidate")
      .then(Deliver(msg("vote", 0, 1, 1)))
      .expect(s.v.get(1).vote == 0)

  // 0 campaigns in term 1 and has 1's vote, which it does not get in time;
  // it campaigns again in term 2. 2 wins term 2 with 1's vote.
  run staleVote =
    init
      .then(Timeout(0))
      .then(Deliver(msg("prevote", 0, 1, 0)))
      .then(Deliver(msg("prevoteReply", 1, 0, 0)))
      .then(Deliver(msg("vote", 0, 1, 1)))
      .then(Timeout(0))
      .then(Deliver(msg("prevote", 0, 1, 1)))
      .then(Deliver(msg("prevoteReply", 1, 0, 1)))
      .expect(role(0) == "candidate" and s.v.get(0).term == 2)
      .then(Timeout(2))
      .then(Deliver(msg("prevote", 2, 1, 0)))
      .then(Deliver(msg("prevoteReply", 1, 2, 1)))
      .then(Timeout(2))
      .then(Deliver(msg("prevote", 2, 1, 1)))
      .then(Deliver(ans("prevoteReply", 1, 2, 1, true)))
      .then(Deliver(msg("vote", 2, 1, 2)))
      .then(Deliver(msg("voteReply", 1, 2, 2)))
      .expect(leaderOf(2) == Set(2))
      // The vote of term 1 arrives.
      .then(Deliver(msg("voteReply", 1, 0, 1)))

  // A majority holds checkpoint (1,1); 2 holds (1,0). Then 1 is sent the
  // heartbeat with (1,0) again, 0 restarts, 1's and 2's election timers
  // fire, and 2 asks 1 for its pre-vote.
  run duplicateHeartbeat =
    electZero
      .then(Deliver(hb(0, 2, 1, 0)))
      .then(Checkpoint(0))
      .then(Deliver(hb(0, 1, 1, 1)))
      .then(Deliver(ackOf(1, 0, 1, 1, 1)))
      .expect(durable.exists(d => d.version == { term: 1, seq: 1 }))
      .then(Deliver(hb(0, 1, 1, 0)))
      .then(Restart(0))
      .then(Timeout(1))
      .then(Timeout(2))
      .then(Deliver(msg("prevote", 2, 1, 1)))

  // 0 checkpoints (1,1), which nobody acks, and restarts; it wins term 2
  // with 1's vote, and restarts again before any heartbeat goes out.
  run reelectedAlone =
    electZero
      .then(Checkpoint(0))
      .then(Restart(0))
      .then(Timeout(1))
      .then(Timeout(0))
      .then(Deliver(msg("prevote", 0, 1, 1)))
      .then(Deliver(msg("prevoteReply", 1, 0, 1)))
      .then(Deliver(msg("vote", 0, 1, 2)))
      .then(Deliver(msg("voteReply", 1, 0, 2)))
      .expect(leaderOf(2) == Set(0))
      .then(Restart(0))

  // ...then 1 wins term 3 with 2's vote.
  run oneWinsThree =
    reelectedAlone
      .then(Timeout(1))
      .then(Deliver(msg("prevote", 1, 2, 2)))
      .then(Deliver(msg("prevoteReply", 2, 1, 2)))
      .then(Deliver(msg("vote", 1, 2, 3)))
      .then(Deliver(msg("voteReply", 2, 1, 3)))

  // 0 resigns: its singleton stops, and 1, which holds its state, is told
  // to campaign.
  run handOver =
    electZero
      .then(Deliver(hb(0, 2, 1, 0)))
      .then(Resign(0))
      .expect(s.v.get(0).singleton == "stopping")
      .then(SingletonExit(0))
      .then(Heartbeat(0))
      .then(Deliver(msg("timeoutNow", 0, 1, 1)))

  // ...and 2 campaigns too, once 0 gave up the hand-over.
  run handOverRace =
    handOver
      .then(HandOverTimeout(0))
      .expect(role(0) == "follower" and s.v.get(0).backoff)
      .then(Timeout(2))
      .then(Deliver(msg("prevote", 2, 0, 1)))
      .then(Deliver(msg("prevoteReply", 0, 2, 1)))
      .then(Deliver(msg("vote", 2, 0, 2)))
      .then(Deliver(msg("voteReply", 0, 2, 2)))

  // ---------- changes to the voter set: four nodes, three voters at first ----------

  // electZero, then 0 adds 3; 3 and 1 take the new set, and a majority of
  // its four holds it.
  run addThree =
    electZero
      .then(ChangeVoters(0, Set(0, 1, 2, 3)))
      .expect(s.v.get(0).voters == Set(0, 1, 2, 3) and s.v.get(0).version == { term: 1, seq: 1 })
      .then(Deliver(hb(0, 3, 1, 1)))
      .then(Deliver(ackOf(3, 0, 1, 1, 1)))
      .expect(s.v.get(0).commit == { term: 1, seq: 0 })
      .then(Deliver(hb(0, 1, 1, 1)))
      .then(Deliver(ackOf(1, 0, 1, 1, 1)))
      .expect(s.v.get(0).commit == { term: 1, seq: 1 })

  // ...then 0 restarts, and 3 wins term 2 with 0's and 1's votes.
  run threeLeads =
    addThree
      .then(Restart(0))
      .then(Timeout(1))
      .then(Timeout(3))
      .then(Deliver(msg("prevote", 3, 0, 1)))
      .then(Deliver(msg("prevote", 3, 1, 1)))
      .then(Deliver(msg("prevoteReply", 0, 3, 1)))
      .then(Deliver(msg("prevoteReply", 1, 3, 1)))
      .expect(role(3) == "candidate" and s.v.get(3).term == 2)
      .then(Deliver(msg("vote", 3, 0, 2)))
      .then(Deliver(msg("vote", 3, 1, 2)))
      .then(Deliver(msg("voteReply", 0, 3, 2)))
      .then(Deliver(msg("voteReply", 1, 3, 2)))

  // electZero, then 0 removes 2, and 1 takes the new set: two of its two
  // hold it. 2, left out, asks 1 for a pre-vote.
  run removeTwo =
    electZero
      .then(ChangeVoters(0, Set(0, 1)))
      .then(Deliver(hb(0, 1, 1, 1)))
      .then(Deliver(ackOf(1, 0, 1, 1, 1)))
      .expect(s.v.get(0).commit == { term: 1, seq: 1 })
      .then(Timeout(1))
      .then(Timeout(2))
      .then(Deliver(msg("prevote", 2, 1, 0)))

  // electZero, with 2 holding (1,0) too, then 0 asks to take 2 out of the
  // set and 3 into it, in one change.
  run swap =
    electZero
      .then(Deliver(hb(0, 2, 1, 0)))
      .then(ChangeVoters(0, Set(0, 1, 3)))

  // ...which 3 holds; then 2 wins term 2 with 1's vote, two of the old three.
  run swapLost =
    swap
      .then(Deliver(hb(0, 3, 1, 1)))
      .then(Deliver(ackOf(3, 0, 1, 1, 1)))
      .then(Timeout(1))
      .then(Timeout(2))
      .then(Deliver(msg("prevote", 2, 1, 1)))
      .then(Deliver(ans("prevoteReply", 1, 2, 1, true)))
      .then(Deliver(msg("vote", 2, 1, 2)))
      .then(Deliver(msg("voteReply", 1, 2, 2)))

  // electZero, with 2 holding (1,0) too, then 0 adds 3, and at once asks
  // to remove 2, before a majority holds the first change.
  run twoChanges =
    electZero
      .then(Deliver(hb(0, 2, 1, 0)))
      .then(ChangeVoters(0, Set(0, 1, 2, 3)))
      .then(ChangeVoters(0, Set(0, 1, 3)))

  // ...which 3 holds; then 2 wins term 2 with 1's vote, two of the old three.
  run twoChangesLost =
    twoChanges
      .then(Deliver(hb(0, 3, 1, 2)))
      .then(Deliver(ackOf(3, 0, 1, 1, 2)))
      .then(Timeout(1))
      .then(Timeout(2))
      .then(Deliver(msg("prevote", 2, 1, 1)))
      .then(Deliver(ans("prevoteReply", 1, 2, 1, true)))
      .then(Deliver(msg("vote", 2, 1, 2)))
      .then(Deliver(msg("voteReply", 1, 2, 2)))

  // ---------- Raft's bug of 2015: five nodes, four voters at first ----------

  // 0 wins term 1 with 1's, 2's and 3's votes, a majority of its four holds
  // (1,0), and 0 adds 4, which only 4 takes.
  run addFour =
    init
      .then(Timeout(0))
      .then(Deliver(msg("prevote", 0, 1, 0)))
      .then(Deliver(msg("prevote", 0, 2, 0)))
      .then(Deliver(msg("prevoteReply", 1, 0, 0)))
      .then(Deliver(msg("prevoteReply", 2, 0, 0)))
      .then(Deliver(msg("vote", 0, 1, 1)))
      .then(Deliver(msg("vote", 0, 2, 1)))
      .then(Deliver(msg("vote", 0, 3, 1)))
      .then(Deliver(msg("voteReply", 1, 0, 1)))
      .then(Deliver(msg("voteReply", 2, 0, 1)))
      .expect(role(0) == "leader")
      .then(Deliver(hb(0, 1, 1, 0)))
      .then(Deliver(hb(0, 2, 1, 0)))
      .then(Deliver(ackOf(1, 0, 1, 1, 0)))
      .then(Deliver(ackOf(2, 0, 1, 1, 0)))
      .expect(s.v.get(0).commit == { term: 1, seq: 0 })
      .then(ChangeVoters(0, Set(0, 1, 2, 3, 4)))
      .then(Deliver(hb(0, 4, 1, 1)))

  // ...then 1 wins term 2 with 2's and 3's votes, three of the old four,
  // and asks at once to remove 0, before a majority holds a state of its term.
  run newLeaderChanges =
    addFour
      .then(Timeout(1))
      .then(Timeout(2))
      .then(Deliver(msg("prevote", 1, 2, 1)))
      .then(Deliver(msg("prevote", 1, 3, 1)))
      .then(Deliver(ans("prevoteReply", 2, 1, 1, true)))
      .then(Deliver(ans("prevoteReply", 3, 1, 1, true)))
      .then(Deliver(msg("vote", 1, 2, 2)))
      .then(Deliver(msg("vote", 1, 3, 2)))
      .then(Deliver(msg("voteReply", 2, 1, 2)))
      .then(Deliver(msg("voteReply", 3, 1, 2)))
      .expect(leaderOf(2) == Set(1))
      .then(ChangeVoters(1, Set(1, 2, 3)))

  // ...which 2 holds: two of the new three. 0, holding the set with 4,
  // steps down at its second quorum check, learns of term 2, and wins term
  // 3 with 3's and 4's votes, three of its five.
  run zeroWinsThree =
    newLeaderChanges
      .then(Deliver(hb(1, 2, 2, 1)))
      .then(Deliver(ackOf(2, 1, 2, 2, 1)))
      .then(Timeout(0))
      .then(Timeout(0))
      .expect(role(0) == "follower")
      .then(Deliver(msg("vote", 1, 0, 2)))
      .then(Timeout(4))
      .then(Timeout(0))
      .then(Deliver(msg("prevote", 0, 3, 2)))
      .then(Deliver(msg("prevote", 0, 4, 2)))
      .then(Deliver(ans("prevoteReply", 3, 0, 2, true)))
      .then(Deliver(ans("prevoteReply", 4, 0, 2, true)))
      .then(Deliver(msg("vote", 0, 3, 3)))
      .then(Deliver(msg("vote", 0, 4, 3)))
      .then(Deliver(msg("voteReply", 3, 0, 3)))
      .then(Deliver(msg("voteReply", 4, 0, 3)))
}

// The code as it is, abstract (see ABSTRACT), which TLC checks over every
// state within the bounds: without and with Resign.
module safety {
  import election(BUG = "", N = 3, INIT = 3, MAX_TERM = 2, MAX_SEQ = 1, ABSTRACT = true, RESIGN = false, CHANGES = false).*
}
module handover {
  import election(BUG = "", N = 3, INIT = 3, MAX_TERM = 2, MAX_SEQ = 0, ABSTRACT = true, RESIGN = true, CHANGES = false).*
}

// The code as it is, whole: simulated, and replayed (replay.qnt).
module elect {
  import election(BUG = "", N = 3, INIT = 3, MAX_TERM = 3, MAX_SEQ = 1, ABSTRACT = false, RESIGN = true, CHANGES = false).*
}

// The code as it is, with changes to the voter set: TLC checks the
// abstract form on three nodes, two of which vote at first; four, three of
// them voting at first, are simulated.
module members {
  import election(BUG = "", N = 3, INIT = 2, MAX_TERM = 2, MAX_SEQ = 1, ABSTRACT = true, RESIGN = false, CHANGES = true).*
}
module members4 {
  import election(BUG = "", N = 4, INIT = 3, MAX_TERM = 3, MAX_SEQ = 2, ABSTRACT = false, RESIGN = true, CHANGES = true).*
}

// The instances whose traces the core replays.
module mbt3 {
  import election(BUG = "", N = 3, INIT = 3, MAX_TERM = 6, MAX_SEQ = 3, ABSTRACT = false, RESIGN = true, CHANGES = false).*
}
module mbt5 {
  import election(BUG = "", N = 5, INIT = 5, MAX_TERM = 4, MAX_SEQ = 2, ABSTRACT = false, RESIGN = true, CHANGES = false).*
}
module mbt1 {
  import election(BUG = "", N = 1, INIT = 1, MAX_TERM = 4, MAX_SEQ = 3, ABSTRACT = false, RESIGN = true, CHANGES = false).*
}
module mbt4 {
  import election(BUG = "", N = 4, INIT = 3, MAX_TERM = 6, MAX_SEQ = 3, ABSTRACT = false, RESIGN = true, CHANGES = true).*
}

// Bugs, each of which must break the property named.
// No Store: a restart forgets the term, the vote and the state, and votes
// again (VoteOnce).
module noStore {
  import election(BUG = "noStore", N = 3, INIT = 3, MAX_TERM = 2, MAX_SEQ = 1, ABSTRACT = true, RESIGN = false, CHANGES = false).*
}
// A Store without the vote: a restart forgets it, and votes again (VoteOnce).
module unsavedVote {
  import election(BUG = "unsavedVote", N = 3, INIT = 3, MAX_TERM = 2, MAX_SEQ = 1, ABSTRACT = true, RESIGN = false, CHANGES = false).*
}
// A vote for a candidate holding older state (CommittedSurvives).
module olderStateVote {
  import election(BUG = "olderStateVote", N = 3, INIT = 3, MAX_TERM = 2, MAX_SEQ = 1, ABSTRACT = true, RESIGN = false, CHANGES = false).*
}
// A vote of an earlier term counted (ElectionSafety).
module staleVoteCounted {
  import election(BUG = "staleVoteCounted", N = 3, INIT = 3, MAX_TERM = 2, MAX_SEQ = 1, ABSTRACT = true, RESIGN = false, CHANGES = false).*
}
// A pre-candidate that leads on its pre-votes (ElectionSafety).
module preVoteLeader {
  import election(BUG = "preVoteLeader", N = 3, INIT = 3, MAX_TERM = 2, MAX_SEQ = 1, ABSTRACT = false, RESIGN = false, CHANGES = false).*
}
// A vote request of the voter's own term clears its vote (VoteOnce).
module sameTermClearsVote {
  import election(BUG = "sameTermClearsVote", N = 3, INIT = 3, MAX_TERM = 2, MAX_SEQ = 1, ABSTRACT = true, RESIGN = false, CHANGES = false).*
}
// A follower takes any state its leader sends, an older one too (CommittedSurvives).
module olderState {
  import election(BUG = "olderState", N = 3, INIT = 3, MAX_TERM = 2, MAX_SEQ = 1, ABSTRACT = true, RESIGN = false, CHANGES = false).*
}
// The singleton starts on election, before a majority holds its state
// (SingletonCommitted; StartedSurvives, two terms on: see replay.qnt).
module startUncommitted {
  import election(BUG = "startUncommitted", N = 3, INIT = 3, MAX_TERM = 2, MAX_SEQ = 1, ABSTRACT = true, RESIGN = false, CHANGES = false).*
}
// A TimeoutNow makes its receiver the leader of the next term, with no vote (ElectionSafety).
module transferSkipsVote {
  import election(BUG = "transferSkipsVote", N = 3, INIT = 3, MAX_TERM = 2, MAX_SEQ = 1, ABSTRACT = true, RESIGN = true, CHANGES = false).*
}
// A change of two voters at once: a majority of the old set and one of the
// new share no voter (CommittedSurvives).
module twoAtOnce {
  import election(BUG = "twoAtOnce", N = 4, INIT = 3, MAX_TERM = 2, MAX_SEQ = 1, ABSTRACT = true, RESIGN = false, CHANGES = true).*
}
// A change before the last is committed: two changes under way are one of
// two voters (CommittedSurvives).
module changePending {
  import election(BUG = "changePending", N = 4, INIT = 3, MAX_TERM = 2, MAX_SEQ = 2, ABSTRACT = true, RESIGN = false, CHANGES = true).*
}
// A change by a leader before a majority holds a state of its term: the
// bug found in Raft's single-server change in 2015 (CommittedSurvives,
// three terms and five nodes on: see replay.qnt).
module changeBeforeTermCommit {
  import election(BUG = "changeBeforeTermCommit", N = 5, INIT = 4, MAX_TERM = 3, MAX_SEQ = 1, ABSTRACT = false, RESIGN = false, CHANGES = true).*
}

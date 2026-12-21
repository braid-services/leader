# Changes

Each release says what broke and how to move, what was added, and what was
fixed. A change to `braid.leader.v1`, the messages between electors, says
whether voters of the last release and the new one can share an election;
a change to what a `Store` holds says whether the new release loads what
the last one saved.

## v0.7.0 (2026-12-21)

The election messages in `braid.leader.v1` and the `Store` format are
unchanged. Voters on v0.6.0 and v0.7.0 can share an election, and a
voter can load the state it saved on v0.6.0.

Requires [actor v0.7.0](https://github.com/braid-services/actor/releases/tag/v0.7.0).
A singleton told to exit finishes its current handler, not its queue.
Wait for a reply or a committed state change before relying on work
sent just before a handover.

Requires Go 1.27.5 and [proc v0.7.0](https://github.com/braid-services/proc/releases/tag/v0.7.0).
`Receive` now reports an exit before queued mail. To finish queued work,
ask the process to stop with a message rather than calling `Exit`.

```sh
go get braid.services/leader@v0.7.0
```

## v0.6.0 (2026-12-16)

Requires actor v0.6.0. The election messages and Store format are
unchanged. Check state and voter set sizes before upgrading.

Requires [proc v0.6.0](https://github.com/braid-services/proc/releases/tag/v0.6.0).
Its wire is compatible with v0.5.0, but `proc.Info` now contains a slice.
Compare individual fields and use `proc.PID` rather than `proc.Info` as a map key.

```sh
go get braid.services/leader@v0.6.0
```

### Changed

- Set `Spec.MaxMessageSize` on every voter before upgrading if a stored
  or future state exceeds 32 KiB or the encoded voter set exceeds 8 KiB.
  Use the same budget everywhere: at least twice the largest marshalled
  state and eight times the largest encoded voter set, no less than 64 KiB
  and no more than each node's proc message limit. Raise the transport
  limits first if necessary. Oversized updates fail with `ErrTooLarge`;
  a voter with an oversized Store record cannot start. The wire and Store
  formats are unchanged.
- Recovery saves a nonempty record again before acknowledging it. A failed
  directory sync can no longer cost a checkpoint a majority acknowledged.
- The supervisor waits for the singleton to exit before restarting the
  elector, overriding even an anonymous child's shutdown timeout. A
  singleton that never exits prevents that restart.
- A relay's exit restarts the elector instead of losing contact with a
  voter for good.

## v0.5.0 (2026-12-12)

For braid.services/proc v0.5.0, whose wire is new, and actor v0.5.0.
leader's API, the messages of `braid.leader.v1` and what a `Store` holds are
v0.4.1's: a Store v0.4.1 saved loads. Voters of v0.4.1 and v0.5.0 share no
election, as their nodes refuse each other's links.

```sh
go get braid.services/leader@v0.5.0
```

### Breaking

- Requires braid.services/proc v0.5.0 and actor v0.5.0. proc v0.5.0 changed
  the wire: a node of proc v0.5 and one of an earlier release refuse each
  other's links. Stop the cluster and start it again on v0.5, or start v0.5
  nodes as a cluster of their own and move the work to it. [proc's
  notes](https://github.com/braid-services/proc/blob/v0.5.0/CHANGES.md#v050-2026-12-12)
  list what else it breaks.
- `leader.proto` imports `PID` from `braid/proc/v1/pid.proto`, where proc
  v0.5.0 moved it: a program that compiles `leader.proto` itself gives that
  file too. The messages are as they were.

### Fixed

- With leader v0.4.1 and proc v0.5.0, a gRPC reflection client cannot
  resolve `leader.proto`'s descriptor. With v0.5.0 of both it can.

## v0.4.1 (2026-12-10)

For braid.services/proc v0.4.1, whose wire is v0.4.0's, and actor
v0.4.0. leader's API, `braid.leader.v1` and what a `Store` holds are
v0.4.0's: a Store v0.4.0 saved loads. Voters of v0.4.0, on proc v0.3, and
of v0.4.1 share no election, as their nodes refuse each other's links.
From this release, leader's minor version is proc's.

```sh
go get braid.services/leader@v0.4.1
```

- **Breaking:** requires braid.services/proc v0.4.1 and actor v0.4.0.
  proc v0.4.0 changed the wire: a node of proc v0.4 and one of an earlier
  release refuse each other's links. Stop the cluster and start it again
  on proc v0.4, or start nodes of v0.4.1 as a cluster of their own and
  move the work to it, as
  [proc's notes](https://github.com/braid-services/proc/blob/v0.4.0/CHANGES.md#v040-2026-12-10) say.

## v0.4.0 (2026-12-09)

For braid.services/actor v0.3.0, whose handlers take a context and the
message, and proc v0.3.0. leader's API, `braid.leader.v1` and what a
`Store` holds are unchanged: voters of v0.3.0 and v0.4.0 share an
election, and a Store v0.3.0 saved loads.

```sh
go get braid.services/leader@v0.4.0
```

- **Breaking:** requires actor v0.3.0. A singleton's handler moves as
  [actor's notes](https://github.com/braid-services/actor/blob/v0.3.0/CHANGES.md)
  say: `HandleCall(ctx, req)`, and `lease.Checkpoint(ctx, …)` with the
  handler's `ctx`, which ends at the caller's deadline, where it took
  `p.Context()`. The README's and the example's adder do so.

## v0.3.0 (2026-12-08)

The voter set changes while the cluster runs, one node at a time, as
Raft's single-server change does. Voters of v0.2.0 and this release can
share an election, and a Store v0.2.0 saved loads; make no change to the
voter set until every node runs this release, since an elector of v0.2.0
keeps counting the set it started with. Once the set has changed, no node
may go back to v0.2.0, which would ignore the set its Store holds.

```sh
go get braid.services/leader@v0.3.0
```

- **Breaking:** `Info` has `Voters`, a slice, so `Info` values no longer
  compare with `==`.
- **Breaking:** `Start` and `Child` no longer refuse a node outside
  `Cluster.Voters`: it runs an elector that neither campaigns nor counts
  until `AddVoter` adds it, and logs so at start. `Cluster.Voters` is the
  set a node starts from while its Store holds none: the first voters, the
  same on every node for as long as the cluster runs.
- **Added:** `Cluster.AddVoter` and `Cluster.RemoveVoter`, which return
  once a majority of the new set holds the change; `ErrLastVoter`;
  `Info.Voters`, the voter set of the state the node holds.
- **Added** to `braid.leader.v1`: `Peer.voters` and `Saved.voters`, the
  state's voter set; `Status.voters` is that set, no longer
  `Cluster.Voters`; `Change` and `Changed`.
- `Call` and `Status` find the leader from the voter set the caller's own
  elector holds, or `Cluster.Voters`, then from the set of the newest
  state among the answers.

## v0.2.0 (2026-12-08)

For braid.services/proc v0.2.0, whose `Hooks` is a struct of funcs, and
actor v0.2.0. The API, the wire and what a Store holds are v0.1.2's.

```sh
go get braid.services/leader@v0.2.0
```

- **Breaking:** requires braid.services/actor v0.2.0 and
  braid.services/proc v0.2.1. proc v0.2.0 made `Hooks` a struct of funcs
  and removed `NopHooks` and `JoinHooks`: code that implements proc's
  `Hooks`, or uses either, moves as
  [proc's notes](https://github.com/braid-services/proc/blob/v0.2.0/CHANGES.md#v020-2026-12-08)
  say.

## v0.1.2 (2026-12-07)

Nothing breaks: the API, the wire and what a Store holds are v0.1.1's.

- **Fixed:** the followers of a leader whose node stops campaign within
  half an election timeout, also when a heartbeat it sent before it
  stopped reaches them after the news. In v0.1.1 such a heartbeat
  restarted their timers, and they elected after a full election timeout,
  as when a link breaks. A follower's failover is now a deadline that
  heartbeats do not move, and it fires only if the follower still follows
  that leader in that term. A heartbeat that arrives only after the
  follower began to campaign still has it follow that leader again, and,
  where the leader's node is gone, wait out its timer; the window is the
  time the heartbeat waited in the leader's relay.

## v0.1.1 (2026-12-07)

Nothing breaks: the API, the wire and what a Store holds are v0.1.0's.

- **Fixed:** the documentation, which claimed more than the code does;
  the code is v0.1.0's.
  - `Cluster.Resign` on a node that runs no elector for the cluster,
    because it does not vote or its elector is restarting, returns
    `proc.ErrNoProc`, not `ErrNotLeader`.
  - A hand-over tells a follower to campaign at once; the follower may
    still lose the election.
  - The followers of a leader whose node stops campaign within half an
    election timeout only if no heartbeat it sent before it stopped
    reaches them after the news. Such a heartbeat restarts their timers,
    and they elect after an election timeout, as when a link breaks.
- **Tests:** a follower's election timer fires at the jitter's draw after
  the election timeout, and a follower whose leader's node stops between
  heartbeats leads within half an election timeout. Each is checked with
  the jitter fixed, where the tests before caught a break only when
  random draws fell their way. FuzzCluster's corpus keeps an input that
  found each of the three bugs the fuzzer was slowest to find, so that
  the nightly finds each within minutes; from the seeds alone it took up
  to 18 and 30 minutes, and once missed `staleVoteCounted` in 45.

## v0.1.0 (2026-12-06)

The first release of `braid.services/leader`: a fixed set of
braid.services/proc nodes elects a leader, a singleton runs on it, and its
state goes to the next leader by checkpoints. It is Raft's election
without the log, as a pure state machine that a formal model drives.

It is pre-1.0: a minor release may break the API, the wire or what a
`Store` holds, and its notes say how to move. It requires proc v0.1.0 and
actor v0.1.1.

```sh
go get braid.services/leader@v0.1.0
```

[pkg.go.dev/braid.services/leader](https://pkg.go.dev/braid.services/leader)
has the API, [docs/DESIGN.md](docs/DESIGN.md) why each part is as it is,
[docs/INVARIANTS.md](docs/INVARIANTS.md) what the package promises, and
[spec/](spec/) the model.

### Moving from floatdrop/grpcproc v0.17.0

The package is `github.com/floatdrop/grpcproc/leader` at v0.17.0, written
anew. Its election among the nodes each one saw is gone, with what came
with it; a fixed set of voters takes its place. To move:

- **Imports.** Import `braid.services/leader` for
  `github.com/floatdrop/grpcproc/leader`, braid.services/proc for grpcproc
  and braid.services/actor for `grpcproc/actor`, whose own moves their
  notes list
  ([proc](https://github.com/braid-services/proc/blob/v0.1.0/CHANGES.md),
  [actor](https://github.com/braid-services/actor/blob/v0.1.1/CHANGES.md)).
- **A new election.** Electors speak `braid.leader.v1`, not
  `grpcproc.leader.v1`, and the Store holds `braid.leader.v1.Saved`, not
  v0.17.0's `Kept`. Stop every node of v0.17.0's election, and start the
  voters of this one with new files: the terms start again from 0, and
  the singleton from no state. A singleton whose state must survive the
  move checkpoints it again once it runs.
- **The voters are named.** `Spec.Cluster` is a `Cluster`, the election's
  name and its voters:
  `Cluster: leader.Cluster{Name: "sched", Voters: []string{"a", "b", "c"}}`
  for `Cluster: "sched", Voters: []string{"a", "b", "c"}`. `Voters` is
  required, and `Peers`, `Membership`, `MinClusterSize` and `GhostTTL`
  are gone, as is the `Unclustered` role: two nodes whose views differed
  could each count a majority and elect two leaders in a term. A cluster
  whose nodes come and go keeps a fixed set of voters, a StatefulSet in
  Kubernetes, and runs the rest of the application on nodes that do not
  vote and reach the singleton with `Call` (docs/DESIGN.md, Fixed voters).
  Changing the voters while the election runs comes in a later release.
- **A Store is required.** `Spec.Store` was optional, the term and vote
  kept in memory without one; a voter restarted without its vote could
  vote twice in a term. Give `File` for production, or `Memory`, which
  outlives an elector or a node restarted in one process, where memory
  was enough.
- **Functions are methods of `Cluster`.**
  `leader.Call[R, M](ctx, from, "sched", name, req)` is
  `cl.Call[R](ctx, from, name, req)`, and `from` need not run an elector:
  any node calls the singleton. `leader.Status(ctx, n, "sched")` is
  `cl.Status(ctx, from, node)`, which asks the voter `node`, from any
  node. `leader.Resign(ctx, n, "sched")` is `cl.Resign(ctx, n)`.
- **What `Call` asks again.** It calls a node only once that node's
  elector says it leads, its singleton runs and a process is registered
  there as `name`, and waits until then. It asks again only a call that
  never reached the process: a `*proc.LinkError` whose `Unsent` is set, or
  `proc.ErrMailboxFull`. v0.17.0 asked again on `ErrNoProc`, which proc
  also gives for a process that exited after it took the call. When `ctx`
  ends while no leader is found, the error is `ErrNoLeader` with why the
  voters did not answer; while the leader runs no process of that name,
  `proc.ErrNoProc`.
- **Gone, to come back later, each with its part of the model:**
  `Transfer`, `Cordon`, `Uncordon`, `Info.Cordoned` and `Spec.Confirm`.
  `Info.View` and `Info.Quorum` are gone with the view; `Info.Node` names
  the voter that answered.
- **The state is a message type.** `S` was `proto.Message` for any state;
  now `Start` and `Child` refuse an interface, and `*anypb.Any` holds any.
- **`Lease.Save` returns an error**, when the state does not marshal,
  where it logged it.
- **`Follower` is the zero `Role`**, `Unclustered` being gone; compare
  roles by name, not number.
- **`ErrNoSuccessor`'s text** is "leader: stepped down before handing
  over"; match it with `errors.Is`. `Resign` returns it when the leader
  stepped down before a follower held the singleton's last state.

### Since floatdrop/grpcproc v0.17.0

- A follower of a leader whose elector exits campaigns within half an
  election timeout, where it took up to a whole one.
- `Cluster.Call` and `Cluster.Status` work from a node that does not vote.
- The elector answers a caller on another node from a goroutine, so a
  reply that waits for a dial no longer holds up its heartbeats.

# Design

## Layout

| Path | What it holds |
|---|---|
| `leader.go`, `lease.go`, `store.go` | the API: `Cluster`, `Spec`, `Start`, `Child`, `Lease`, `Store` |
| `elector.go` | the shell: the elector process and its relays |
| `proto/braid/leader/v1` | the messages: between electors, and between an elector and its own processes |
| `internal/core` | the election as a pure state machine: one voter's elector, `Step(input) Effects` |
| `spec` | its model in Quint, the checks, and why TLC's abstract model covers the whole one (`spec/README.md`) |
| `scripts/bugs.sh` | each bug of the model's variants put into the core in turn: the core's tests must catch it, or, with `fuzz`, FuzzCluster must |
| `scripts/invariants.sh` | checks `docs/INVARIANTS.md` against the tests and properties marked as its guards |
| `scripts/mutate.sh` | go-mutesting's pass of mutation testing, over the root package or the core; `testdata/mutation/equivalent.txt` lists the mutants judged equivalent |
| `testdata/fuzz/FuzzCluster` | FuzzCluster's corpus: inputs the fuzzer found for the bugs it was slowest to find from the seeds alone, each named for its bug |

## The core decides, the shell carries out

The core (`internal/core`) is Raft's election without the log, for one
voter: terms, one vote per term, pre-votes, leases, the leader's quorum
check, the state the leader stamps with its term and replicates with its
heartbeats, the singleton, its checkpoints, `Resign` and the hand-over. It
reads no clock, does no I/O and starts no goroutine; a step depends on the
elector's state and the input alone. That is what lets the model's traces
drive it step by step (`TestConformance`), and what keeps every decision of
the election in one place, checked against the model.

The shell, the elector process on proc (`elector.go`), turns peers'
messages, timers, the singleton's checkpoints and exit, and `Resign` into
inputs, and carries out the effects. It decides nothing the model covers:
only when timers fire, which the model leaves free.

grpcproc v0.17.0's leader built its roles on a state-machine library, and
kept the rules that make the election safe (one vote per term, to a
candidate whose state is as recent, a majority, a newer term) in that
table's guards and in its enter and exit hooks, beside the timers and the
I/O. One step of the protocol was spread over several hooks, and nothing
checked the table. Here each action of the model is one function of the
core, read beside it, and the model is the checked spec of every
transition.

### Effects, in order

1. `Save`: the Store holds it before anything else is done. What tells of a
   vote, a term or a state the voter holds goes out only once it would
   outlast a crash, as in Raft.
2. `Send`: the messages, in order.
3. `Start` and `Stop`: the singleton. A singleton that exited by itself is
   not told to stop. A `Start` waits while the node's last singleton has not
   exited, and a `Stop` drops a `Start` that waits.
4. `Commit`, `Checkpointed`, `NotLeader`, `Demoted`: answers to the
   singleton's checkpoints and to `Resign`.
5. `ResetElection`, `HandOver`, `Backoff`: timers.

The effects' byte slices are the elector's: the shell reads them and
changes none. The elector copies the values it is given.

### Timers

The election timer runs all the time. It fires a random time between the
election timeout and twice it after it last fired, or after
`ResetElection` restarted it; a leader's fires at the election timeout
itself, and a follower's may fire sooner when its leader's elector exits
(below). On a voter that does not lead it begins a pre-vote round, at once,
unless the voter backs off: a follower that heard its leader had its timer
restarted by the heartbeat. On a leader it is the quorum check: a leader
that heard from no majority since the last check steps down, so one cut
off from the others leads for two election timeouts at most.

The heartbeat timer fires every heartbeat interval while the voter leads.
The hand-over timer bounds a `Resign` once the singleton exits: a leader
whose successor did not campaign in time steps down anyway. The backoff timer keeps a voter whose
singleton failed from campaigning for a while, longer for each failure in a
row, up to a cap.

## The shell's processes

`Start` and `Child` build a one-for-all supervisor of the elector, a
permanent child, and of the singleton, a temporary one: the elector's exit
stops the singleton with it, and the supervisor starts the elector again
from what the Store holds.

The elector sends to each peer through a relay, a process of its own,
linked to it, which also monitors the peer's elector. A send, or a monitor,
that waits for a dial to a node that does not answer holds that relay, for
proc's `DialTimeout`, and never the elector and its heartbeats. A relay's
monitor that fires for an elector that exited (its node stopped, or it
crashed) has a follower of it campaign within half an election timeout, at
a random time, unless its timer fires sooner; one that fires for a link
that broke changes nothing. That deadline is the elector's own, beside
the core's timers: a heartbeat the leader sent before it exited, which
leaves through its relay and so may arrive after the monitor fires,
restarts the election timer but does not move the deadline, nor does
the exit seen again, and the deadline fires the timer only if the
follower still follows that leader in that term. A heartbeat that
arrives only after the deadline fired has the follower follow that
leader again, and its relay watch it again: if the leader's node is gone,
the follower waits out its timer, a window of the time a heartbeat waits
in the leader's relay against a draw of up to half an election timeout;
if only its elector exited, the exit is news again. A
follower grants a pre-vote only once its own election timer has fired, or
it restarted, so the followers that saw the leader go elect one of
themselves once a majority's timers have fired. The first message from the peer has the
relay monitor it again. The elector answers a caller on another node from
a goroutine, as a reply to a node with no link yet waits for the dial.

The elector adds the singleton to the supervisor itself
(`actor.StartChild`), which returns once the singleton is spawned, before
its `Init`; a supervisor stopping the elector answers no call, and the
elector's context ends the call. The elector runs one singleton at a time:
a node that leads again before its last singleton has exited starts the
next once it has, so that one term's never runs beside the last's on a
node, and a singleton's name is free when it starts.

A `PeerDown` counts only from the relay of the peer it names; a
`Checkpoint` only from the elector's own node, where every `Lease` is; and
a `Resign` only from its own node, as `Cluster.Resign` sends it. A `Peer`
of a kind this version does not know is dropped, and a call of a message
the elector answers no call of fails at once.

## Fixed voters

The voters are a fixed set, named in `Cluster.Voters`, the same on every
voter. Raft's safety rests on any two majorities sharing a voter, which
holds only when they are majorities of one set. v0.17.0 elected among the
nodes each one saw (proc's view of the cluster, a minimum size, and
ghosts of nodes gone), and by its own README two nodes whose views
differed could each count a majority and elect two leaders in a term.

So changing `Voters` means stopping every voter first. A cluster whose
nodes come and go keeps a fixed set of voters, which keep their names and
their Stores, as a Kubernetes StatefulSet's pods do, and runs the rest of
the application on nodes that do not vote and reach the singleton with
`Call`. Changing the set while it runs comes as Raft does it: the set in
the replicated state, changed one voter at a time, each change agreed by a
majority before the next. It is modelled first, as Raft's own single-server
change had a bug found after it was published.

## Time

The four promises (`docs/INVARIANTS.md`, I01 to I04) hold whatever the
timers do: the model fires them in any order. Time matters to liveness
and to how long two singletons overlap.

- A leader checks every `ElectionTimeout`, by its own clock, that a
  majority answered its heartbeats since the last check, and steps down
  when none did, so a leader cut off from the others leads for two election
  timeouts at most. A follower campaigns after one to two election
  timeouts without a heartbeat, and a voter grants a pre-vote only once
  its own timer has fired or it restarted, so the others elect a new
  leader no sooner than one election timeout after a majority of them
  last heard the old one, unless its elector exited, it handed over, or
  voters of that majority restarted. The two can overlap, and the old
  singleton's `Terminate` runs after its leader steps down: `Lease.Term`
  is the fencing token for a resource that must refuse the older one.
- Only durations are measured, each on one node: clocks need not agree,
  but they must run at about the same rate.
- An election ends when one voter's timer fires first by more than a round
  trip: hence the random time between one and two election timeouts.
  `HeartbeatInterval` must be shorter than `ElectionTimeout`, and a round
  trip much shorter still, for a leader to keep its followers.
- `Resign` waits for the singleton to exit, if one runs, then four
  election timeouts for a follower to hold its last state; then the leader steps down
  without a successor.
  A singleton that fails has its node back off before it campaigns again:
  two election timeouts after one failure, twice as long after each more
  in a row, up to 64.

## What the model leaves out

`spec/README.md` lists it: changes to the voter set, time, the shell, the
state's bytes (a lineage of versions stands for them), and liveness. So
the shell's work is tested, not modelled: relays, monitors, the
supervisor, the singleton's start and stop, the Store's writes, and
`Call`'s search for the leader. `FuzzCluster` runs them, with the core,
under the model's properties and a bound on electing a leader once the
cluster is whole, and `docs/INVARIANTS.md` names a test for each promise
the shell keeps. TLC checks an abstract form of the model, without
pre-votes, leases, quorum checks and backoff, which `spec/README.md` argues
has every behaviour of the whole one, as the properties see it.

## Verified three ways

`spec/election.qnt` models every field of the core but its count of
failures, which only times the backoff. TLC checks its
abstract form over every state within its bounds; `spec/README.md` argues
that the abstract model has every behaviour of the whole one, as the
properties see it. The whole model is replayed (`spec/replay.qnt`) and
simulated, and its traces are replayed against the core, whose every
voter's state must be the model's after each step. Each of the model's bug
variants, put into the core, fails the core's tests (`scripts/bugs.sh`).

`FuzzCluster` tests the shell and the core together. Its input is a list
of operations on three voters and a node that does not vote: crashes,
restarts, partitions, calls, resignations, the singleton's crashes and
saves, waits, election timers in lockstep, and slow links. A crash loses
the save under way, as a write not yet synced would be lost. After each
step of each voter's core, once its save is done (`Spec.observe`), the
fuzzer checks the model's properties against what the voters did. Once
the cluster is whole again, a leader must be elected within the longest
backoff and an election. The timers' jitter comes from the input
(`Spec.jitter`), so that it can make timers fire together, and a slow link
holds each message of a relay for a time of its own, up to two election
timeouts and more (`Spec.delay`), so that messages overtake each other and
a vote may arrive in a later term. Each timer and each link draws from a
random stream of its own, seeded from the input, so that its draws do not
depend on how the others' interleave. CI runs the seeds and the corpus,
which keeps inputs for the three bugs the fuzzer took longest to find
from the seeds alone, on a runner: `olderState` up to 18 minutes,
`transferSkipsVote` up to 30, and `staleVoteCounted` once not in 45.
Goroutines that wake at the same instant run in any order, so an input
need not replay one run: the first kept for `staleVoteCounted` breaks
the property in one run of five to ten, the second in each, so
`scripts/bugs.sh fuzz` replays the corpus 20 times, and fuzzes only when
every replay passes, as the fuzzer stops at the first input that fails. An
input reaches its bug only by FuzzCluster's operations and the shell's
timing as they are: after v0.1.2's failover the nightly took 26 minutes
to find `staleVoteCounted` from the first input alone. When they change,
the inputs are found anew with their bugs put back. Every night the
fuzzer runs for 45 minutes, and each bug of the model's variants put
back into the core, and a shell that sends before its save is done, must
be found, by the corpus replayed or else by 45 minutes of fuzzing on a
runner's four CPUs (`scripts/bugs.sh fuzz`).

`docs/INVARIANTS.md` maps each promise to the code that keeps it, to the
tests that fail when it is broken on purpose, and to the model's
properties; `scripts/invariants.sh` checks the map against the tests in
CI. Coverage is 100%, which CI checks. Mutation testing, weekly
(`.github/workflows/mutation.yml`), changes operators (gremlins) and
removes statements and branches (go-mutesting, `scripts/mutate.sh`) in the
root package and the core, and fails on a mutant the tests survive that is
not marked equivalent.

# Design

## Layout

| Path | What it holds |
|---|---|
| `leader.go`, `lease.go`, `store.go` | the API: `Cluster`, `Spec`, `Start`, `Child`, `Lease`, `Store` |
| `elector.go` | the shell: the elector process and its relays |
| `proto/braid/leader/v1` | the messages: between electors, and between an elector and its own processes |
| `internal/core` | the election as a pure state machine: one voter's elector, `Step(input) Effects` |
| `spec` | its model in Quint, the checks, and why TLC's abstract model covers the whole one (`spec/README.md`) |
| `scripts/bugs.sh` | each bug of the model's variants put into the core in turn: its tests must catch it |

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
inputs, and carries out the effects. It decides nothing.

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
The hand-over timer bounds a `Resign`: a leader whose successor did not
campaign in time steps down anyway. The backoff timer keeps a voter whose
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
that broke changes nothing. A
follower grants a pre-vote only once its own election timer has fired, so
the followers that saw the leader go elect one of themselves once a
majority's timers have fired. The first message from the peer has the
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

## Verified three ways

`spec/election.qnt` models the core field for field. TLC checks its
abstract form over every state within its bounds; `spec/README.md` argues
that the abstract model has every behaviour of the whole one, as the
properties see it. The whole model is replayed (`spec/replay.qnt`) and
simulated, and its traces are replayed against the core, whose every
voter's state must be the model's after each step. Each of the model's bug
variants, put into the core, fails the core's tests (`scripts/bugs.sh`).
Phase 4's fuzzed cluster simulation tests the shell.

# Design

## Layout

| Path | What it holds |
|---|---|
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

The shell, the elector process on proc (Phase 3), turns peers' messages,
timers, the singleton's checkpoints and exit, and `Resign` into inputs, and
carries out the effects. It decides nothing.

### Effects, in order

1. `Save`: the Store holds it before anything else is done. What tells of a
   vote, a term or a state the voter holds goes out only once it would
   outlast a crash, as in Raft.
2. `Send`: the messages, in order.
3. `Start` and `Stop`: the singleton. A singleton that exited by itself is
   not told to stop.
4. `Commit`, `Checkpointed`, `NotLeader`, `Demoted`: answers to the
   singleton's checkpoints and to `Resign`.
5. `ResetElection`, `HandOver`, `Backoff`: timers.

The effects' byte slices are the elector's: the shell reads them and
changes none. The elector copies the values it is given.

### Timers

The election timer runs all the time. It fires a random time between the
election timeout and twice it after it last fired, or after
`ResetElection` restarted it; a leader's fires at the election timeout
itself. On any other voter it begins a pre-vote round, at once, unless the
voter backs off: a follower that heard its leader had its timer restarted
by the heartbeat. On a leader it
is the quorum check: a leader that heard from no majority since the last
check steps down, so one cut off from the others leads for two election
timeouts at most.

The heartbeat timer fires every heartbeat interval while the voter leads.
The hand-over timer bounds a `Resign`: a leader whose successor did not
campaign in time steps down anyway. The backoff timer keeps a voter whose
singleton failed from campaigning for a while, longer for each failure in a
row, up to a cap.

## Verified three ways

`spec/election.qnt` models the core field for field. TLC checks its
abstract form over every state within its bounds; `spec/README.md` argues
that the abstract model has every behaviour of the whole one, as the
properties see it. The whole model is replayed (`spec/replay.qnt`) and
simulated, and its traces are replayed against the core, whose every
voter's state must be the model's after each step. Each of the model's bug
variants, put into the core, fails the core's tests (`scripts/bugs.sh`).
Phase 4's fuzzed cluster simulation tests the shell.

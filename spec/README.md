# A model of the election

`election.qnt` models, in [Quint](https://quint-lang.org) 0.35.0, the
election as `internal/core` has it: Raft's election without the log, with
pre-votes, leases, the leader's quorum check, the state the leader stamps
and replicates, the voter set in it and its changes, the singleton, its
checkpoints, Resign and the hand-over.
TLC checks an abstract form of it over every state within the bounds; the
whole model is replayed, simulated, and replayed again against the Go core.

| File | What it holds |
|---|---|
| `election.qnt` | the model (module `election`), its properties and witnesses, the traces `replay.qnt` replays, and the instances checked |
| `replay.qnt` | traces replayed step by step, each against a variant with a bug, where it breaks a property, and against the code as it is, where it does not |
| `run.sh` | every check, with the outcome each must have |

A change to a transition of the core changes the model in the same commit.

## What is modelled

`N` nodes, each with its term, vote, role, state and Store; the first
`INIT` vote at first. A state carries its voter set, and each node uses
the set of the newest state it holds. A leader's record of what each voter
holds, its commit, its last change to the voter set, its singleton (none,
running, stopping, stopped) and whether it resigns. A state is its
lineage: the versions it went through, each marked as a checkpoint or a
change of the voter set, so that one state descending from another is a
prefix check. The network is a set of messages that only
grows: a message may be delivered any number of times, in any order, or
never. A step and its save are one, as the core returns a save before the
sends that tell of it.

| Action | Go (`internal/core`) |
|---|---|
| `Timeout(v)` | `Fire{ElectionTimer}`: a leader's quorum check; a pre-vote round otherwise; a follower backing off only ends its lease |
| `Heartbeat(v)` | `Fire{HeartbeatTimer}`: `broadcast`, a hand-over's TimeoutNow with it |
| `HandOverTimeout(v)` | `Fire{HandOverTimer}`: the leader steps down, and backs off |
| `BackoffDone(v)` | `Fire{BackoffTimer}` |
| `Checkpoint(v)` | `Checkpoint{Term, Value}` |
| `SingletonExit(v)` | `Exited{Term}`: a failure, or the stop Resign asked for |
| `Resign(v)` | `Resign{}` |
| `ChangeVoters(v, nv)` | `Change{Voters}`: the leader's change, refused unless one voter apart, with the leader, and settled |
| `Restart(v)` | `New` with what the Store last saved |
| `Deliver(m)` | `Receive{From, Msg}`: `deliver`, and the handler of the message's kind |

The bounds disable a step that would pass them and change no step, so
every step of the model is a step of the core: `MAX_TERM` (no campaign
past it) and `MAX_SEQ` (checkpoints and changes per term). `ChangeVoters`
runs only where `CHANGES` is set.

| Instance | N | First voters | `MAX_TERM` | `MAX_SEQ` | Abstract | Resign | Changes | Checked by |
|---|---|---|---|---|---|---|---|---|
| `safety` | 3 | 3 | 2 | 1 | yes | no | no | TLC |
| `handover` | 3 | 3 | 2 | 0 | yes | yes | no | TLC |
| `members` | 3 | 2 | 2 | 1 | yes | no | yes | TLC |
| `elect` | 3 | 3 | 3 | 1 | no | yes | no | replays, simulation |
| `members4` | 4 | 3 | 3 | 2 | no | yes | yes | simulation |
| `mbt3` | 3 | 3 | 6 | 3 | no | yes | no | simulation, the core's traces |
| `mbt5` | 5 | 5 | 4 | 2 | no | yes | no | simulation, the core's traces |
| `mbt1` | 1 | 1 | 4 | 3 | no | yes | no | simulation, the core's traces |
| `mbt4` | 4 | 3 | 6 | 3 | no | yes | yes | simulation, the core's traces |

`handover` checkpoints nothing: with one checkpoint a term, TLC had found
3.7 million states and was still at depth 23 after 40 minutes on 12
workers. It checks resignations, TimeoutNow and the votes they ask for,
with the state each leader was elected with; a hand-over that carries a
checkpoint is left to the simulations of `elect` and the `mbt` instances.

## The abstract model

The whole model's state space is beyond TLC even at two terms. TLC checks
the abstract model (`ABSTRACT`) instead, which has every behaviour of the
whole one, as the properties see it.

Map a state of the whole model to one of the abstract model: a
pre-candidate is a follower; `leader`, `heard`, `backoff`, `preVotes` and
`acked` are cleared; a leader's record of a version of an earlier term is
`Zero`; and the messages are those `kept`: vote requests, granted vote
replies, heartbeats with the state, acks of a version of their own term, and
TimeoutNow. The properties read only what the map keeps. Each step of the
whole model then maps to a step of the abstract model, or to none:

| Step of the whole model | Step of the abstract model |
|---|---|
| a follower's pre-vote round begins | none |
| a candidate's next round begins, with pre-votes | `StepDown` |
| a pre-candidate has a majority of pre-votes, and campaigns | `Timeout`: it campaigns |
| a quorum check passes; a follower backing off times out; `BackoffDone` | none |
| a quorum check fails | `Timeout` |
| a lease ignores a message | none |
| a pre-vote, a reply to one, a rejected vote reply, a heartbeat without the state, or an ack of an older version is delivered | `Adopt` if its term is newer; `StepDown` if it is a heartbeat that reaches a candidate of its term; none otherwise |
| any other | the same step |

A change of the voter set is the same step in both: it reads the
leader's commit and last change, which the map keeps, and narrows its
`acked`, which the map clears. Both drop a reply or an ack from outside
the receiver's voter set, and neither has a node outside its set
campaign.

`Adopt` needs a kept message of the term to the voter. There is one: the
first voter to reach a term campaigned in it, and sent every other voter a
vote request. A heartbeat goes out without the state only to a voter whose
ack said it holds the version; the ack its delivery sends is either one
that voter sent before, when it took the version, or one of an older
version, which no step reads.

So a state the whole model reaches maps to one the abstract model reaches,
and a property that holds in every state of the abstract model holds in
every state of the whole one. The abstract model has behaviours the whole
one lacks, too: a candidate may give up at any time, and a voter take a
term and do nothing else. A break TLC finds may be one of those; its trace,
replayed in the whole model, tells.

## What is not

- `Cluster.AddVoter` and `RemoveVoter`: the shell's search for the leader,
  and the leader's own removal, which resigns first. `ChangeVoters` takes
  any set; the core refuses the same as the model.
- Time. Timers fire in any order; a lease is a flag the election timer
  clears. So nothing here says two singletons never run at once: a leader
  cut off runs on until its quorum check, while the next one starts.
- The shell: proc, the timers, the Store's I/O and its failures, the
  singleton's process.
- The state's bytes: a lineage of versions stands for them.
- Liveness.
- That a voter's term never goes back, as a property of its own: `VoteOnce`
  is what it is for, and `noStore` breaks it.

## Properties

Each is an invariant of every reachable state; `Safety` is all of them.
Messages are never removed, so what the properties read of the past, they
read from the messages.

| Property | Says |
|---|---|
| `ElectionSafety` | at most one leader per term |
| `VoteOnce` | a voter votes for one candidate per term, across restarts |
| `CommittedSurvives` | a state a majority held in its leader's term (a checkpoint answered) is in the state of every leader of a later term |
| `StartedSurvives` | so is the state every singleton started from |
| `SingletonCommitted` | a leader's singleton runs only once a majority holds the state it started from |
| `LeaderVotes` | a leader is among the voters of the state it holds |

## Witnesses

A property may hold because nothing reaches the states it is about. Each
witness is a state that must be reachable; TLC is asked to find it
(`quint verify --observation`).

| Witness | Instance | The state |
|---|---|---|
| `LeaderElected` | `safety` | a leader |
| `SingletonStarted` | `safety` | a singleton running |
| `CheckpointCarried` | `safety` | a checkpoint a majority held, and a leader of a later term |
| `ReElected` | `safety` | a voter leading two terms |
| `HandedOver` | `handover` | a leader of the term a TimeoutNow began |
| `ChangeCommitted` | `members` | a change of the voter set a majority of the new set held |
| `JoinedLeads` | `members` | a node the set gained, elected |

## Variants

Each puts one bug back, and must fail: TLC finds a state that breaks the
property named, and a trace in `replay.qnt` breaks it in the whole model.
`changeBeforeTermCommit` only the replay: its trace needs five nodes and
three terms of the whole model, beyond TLC.

| Instance | The bug | Must break |
|---|---|---|
| `noStore` | no Store: a restart forgets the term, the vote and the state | `VoteOnce` |
| `unsavedVote` | a Store without the vote | `VoteOnce` |
| `sameTermClearsVote` | a vote request of the voter's own term clears its vote | `VoteOnce` |
| `staleVoteCounted` | a vote of an earlier term counted | `ElectionSafety` |
| `preVoteLeader` | a pre-candidate leads on its pre-votes (whole model) | `ElectionSafety` |
| `transferSkipsVote` | a TimeoutNow makes its receiver leader, with no vote | `ElectionSafety` |
| `olderState` | a follower takes any state its leader sends, an older one too | `CommittedSurvives` |
| `olderStateVote` | a vote for a candidate holding older state | `CommittedSurvives` |
| `startUncommitted` | the singleton starts on election | `SingletonCommitted`; `StartedSurvives` in `replay.qnt` |
| `twoAtOnce` | a change of two voters at once | `CommittedSurvives` |
| `changePending` | a change while the last is not yet held by a majority | `CommittedSurvives` |
| `changeBeforeTermCommit` | a change before a majority holds a state of the leader's term: Raft's single-server change as published, before Ongaro's fix on raft-dev in 2015 (whole model, five nodes, `replay.qnt` only) | `CommittedSurvives` |

## The core

`internal/core`'s `TestConformance` replays traces of `mbt3`, `mbt5`,
`mbt1` and `mbt4` (`quint run --mbt`) against the core, step by step: the input each
step took goes to its voter's elector, and then every voter's fields, what
the step sent, saved, started and stopped must be the model's. Traces of
fixed seeds are in `internal/core/testdata/traces`; for fresh ones:

```sh
spec/run.sh traces /tmp/traces
LEADER_TRACES=/tmp/traces go test -run TestConformance ./internal/core
```

## Running

```sh
spec/run.sh quick   # typecheck, replays, simulation: a minute, Node only
spec/run.sh         # and TLC, which needs Java 17 or later
```

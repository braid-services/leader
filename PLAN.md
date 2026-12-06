# Plan: braid.services/leader

The leader package of floatdrop/grpcproc, written anew on
braid.services/proc and braid.services/actor: Raft's election without the
log among a fixed set of voters, a singleton that runs on the leader, and
its state carried to the next leader by checkpoints. Not an import: the
election is a pure state machine, a formal model of it is checked by TLC,
and traces the model generates are replayed against the Go code step by
step, so the two take the same transitions. The process around it is
tested by a fuzzed simulation of whole clusters. v0.17.0's
`leader/README.md` (de3fcf2) is the reference for the protocol and the API;
its code is not carried over. grpcproc is frozen: no fixes land there.

This file lives at the repository's root until v0.1.0 is tagged, then is
deleted; git keeps it.

## Status

Phase 0 is done (2026-12-06): CI runs on the empty module, and
braid.services serves `braid.services/leader`, which resolves with
`GOPROXY=direct`. Phases 1 and 2 are done (2026-12-06): the model, which
TLC checks in its abstract form (D12), and the core, which replays the
model's traces; TLC's first run in CI passed. Phase 3 is done (2026-12-06):
the shell and the API, a test for each behaviour of v0.17.0's README within
D2, and 100% coverage, which CI checks. Phases 4, 5 and 6 are done
(2026-12-06) but for their first runs in CI: the simulation, which finds
each bug put back within 10 minutes, the map, with both mutation passes
leaving no survivor unexplained, and the documentation, each claim checked
against the code. Phase 7, the release, is next.

## Decisions

| # | Decision | Consequence |
|---|---|---|
| D1 | Module `braid.services/leader`, package `leader` at its root. The repository is github.com/braid-services/leader, and braid.services serves the import path | The site's `src/modules.ts` lists the module, as a prerelease until v0.1.0, and `src/content/strands.ts` no longer does |
| D2 | v0.1.0 has a fixed set of `Voters`, pre-vote, check-quorum step-down, followers that stick to a leader they heard from, hand-over by `Resign`, checkpoints carried to the next leader, and a `Store` of each voter's term, vote and state. It has not v0.17.0's dynamic view (`Peers`, `Membership`, `MinClusterSize`, ghosts, `GhostTTL`), which by v0.17.0's own README elects two leaders when views differ; nor `Cordon`, `Uncordon`, `Transfer` or `Confirm` | Less to model and to get wrong. Each feature left out comes later with its part of the model, in a minor release (After). Changing `Voters` means stopping every voter first; D8 is the way to clusters whose nodes come and go |
| D3 | The election is a pure core: one voter's elector as `Step(state, input) (state, effects)`. Inputs are a peer's message, a timer that fired, a checkpoint, the singleton's exit, `Resign`; effects are a state to save, messages to send, timers to restart or set, the singleton to start or stop. The core reads no clock, does no I/O, starts no goroutine, and iterates no map where order shows. The elector process is the shell around it: it turns messages and timers into inputs and carries out effects, the save first, so that what tells of a vote or an acknowledgement goes out only once it is saved | Nothing outside the core decides the election. The core is what the model drives (D4); the shell is what the simulation tests |
| D4 | Verified three ways. **The model**: `spec/`, in Quint, as proc's `spec/` is: voters whose messages are lost, duplicated and reordered, partitions, crashes and restarts that keep what the Store holds; TLC checks its properties over a bounded state space, its witnesses are reached, and a variant with each known bug breaks the property that names it. **Conformance**: traces `quint run --mbt` generates are replayed against the core, action by action, its state compared with the model's after each step. **Simulation**: a fuzz target reads bytes as operations on a `proctest` cluster in a `testing/synctest` bubble (partitions, kills, restarts, `Resign`, checkpoints, a singleton that fails) and checks the model's properties on what the cluster did, and that a leader is elected once it is whole and quiet. Then, as in proc, actor, etcd and otel: `docs/INVARIANTS.md` with **Guards** and **Model** items, coverage at 100%, mutation testing in two passes | CI checks the model quickly on every push (typecheck, replays, the conformance replay), TLC weekly, as proc's `model.yml` does; the fuzz corpus on every push, the fuzzer nightly. A change to a core transition changes `spec/` in the same commit |
| D5 | Dependencies: the standard library, braid.services/proc, braid.services/actor (the singleton is an `actor.ChildSpec`, the elector runs under a supervisor) and protobuf. Not floatdrop/fsm, which v0.17.0's roles were built on: the model is the checked spec of every transition, and each of its actions is one Go function, read beside it. An fsm table would be a second spec, unchecked, of the roles alone: the rules that keep the election safe (one vote per term, to a candidate whose state is as recent, a majority, a newer term) sat in its guards and actions, and one action of the model was spread over its enter and exit hooks. For the tests, proc's `proctest`. Tools: Quint 0.35.0, and Java 21 for TLC, as proc's | What leader needs of proc or actor is changed there, not worked around here. The README's diagrams of the roles, which fsm drew, go |
| D6 | Written anew, with a fresh history and no import commit. The wire is protobuf package `braid.leader.v1`, which nothing of grpcproc's speaks | v0.17.0's tests are read for the cases they cover, and its README for the behaviour to keep; `CHANGES.md` says how to move from it |
| D7 | The first tag is v0.1.0, and requires proc v0.1.0 and actor v0.1.1 or later | Never tag a version not meant to exist, as the proxy keeps it |
| D8 | The way to clusters whose nodes come and go, as in Kubernetes. With v0.1.0 the voters are a StatefulSet, whose pods keep their names and volumes: `Voters` names them, and `File` keeps each one's term and vote on its volume. The rest of the application, in a Deployment, scales freely, takes no part in the election, and reaches the singleton with `Call`. v0.2.0 changes the voter set as Raft does: the set travels in the replicated state, the leader changes it one voter at a time, each change agreed by a majority before the next, a node joins as a non-voter until it has caught up, and the leader may follow proc's `Membership`. It is modelled first: Raft's own single-server change had a bug found after publication, a leader changing the set before it committed in its own term, which goes into the model as a bug variant | v0.1.0's model and core read a voter's set from what it holds, not from a constant, so v0.2.0 adds actions, not a new shape. `Call` and `Status` work from a node outside `Voters` (Phase 3). With changes, losing a majority of the voters at once stalls the election until an operator acts; v0.17.0's dynamic view elected a leader there, at the price of two |
| D9 | A `Store` is required: `File` for production, and `Memory` for tests and a cluster in one binary, which outlives a node restarted in the same process | Without one a restarted voter forgets its vote and votes twice in a term: the model's `noStore` and `unsavedVote` variants break `VoteOnce`. v0.17.0's wait of an election timeout after a restart, an argument from time, does not come back |
| D10 | What the model promises: at most one leader per term; a voter votes once per term; a state a majority held in its leader's term, a checkpoint answered, is in the state of every later leader; a singleton starts only once a majority holds the state it starts from. Nothing about time | Two singletons can run at once: a deposed leader's runs until its quorum check fails. A leader checks every election timeout exactly (`core.ElectionTimer`), so a cut-off one steps down within two. Phase 6's README says so; `Confirm`, later, is the hook for an external lock |
| D11 | A trace drives the core one step at a time: each model action is one input to one voter's elector (`spec/README.md`), and after each step every voter's fields, and what the step sent, saved, started and stopped, are the model's. Traces of fixed seeds under `internal/core/testdata` always run; CI replays fresh ones | A field or an input added to the core is added to the model, and to the comparison |
| D12 | TLC checks an abstract model: no pre-votes, leases, quorum checks or backoff, only the messages that can do more than pass on a term, and two steps of its own; three voters, two terms, a checkpoint per term, and none with `Resign`, which TLC could not finish with one. The whole model is replayed, simulated, and replayed against the core | The whole model's state space is beyond TLC even at two terms. The abstract one has every behaviour of the whole one, as the properties see it: `spec/README.md` argues it step by step, and a change to a step of the core extends the argument |

## Open questions

A question goes here with its default until decided and the phase that
settles it, and moves to the decisions once settled.

None is open: Q1 is D9, Q2 is D10, Q3 is D11.

## Phase 0: bootstrap

1. `git init` here, and the public GitHub repository `braid-services/leader`.
2. `go.mod`: `module braid.services/leader`, `go 1.27.1`, no requirements
   until code needs them; `doc.go`, the package clause and its doc.
3. `LICENSE` (MIT), otel's `.golangci.yml`, a README that points here.
4. `CLAUDE.md`: the working rules of proc, actor, etcd and otel, and D3's
   and D4's.
5. CI: gofmt, vet, lint and tests.
6. braid.services serves `braid.services/leader` (D1).

Done when: CI runs on the empty module, and
`GOPROXY=direct go list -m braid.services/leader@main` resolves from a
module outside the repository.

## Phase 1: the model

`spec/election.qnt`: a fixed set of voters (three, a parameter), each with
the set as it holds it (D8), its term, its vote, its role (follower, pre-candidate, candidate, leader),
the leader it follows, the version of the state it holds (term and
sequence), the votes and acknowledgements it counted, and what it saved;
the messages in flight as a set, so that any may be lost, duplicated or
delivered out of order. A timer firing is a nondeterministic action, as is
a crash and a restart from what was saved. `Resign` hands over to the
follower holding the latest state; a checkpoint raises the leader's
sequence and returns once a majority holds it.

Properties: at most one leader per term; a voter votes once per term;
a state a majority held in its leader's term is in the state of every
later leader, and so is the state a singleton started from; a singleton
starts only once a majority holds that state. Witnesses: a leader is
elected, a singleton starts, a checkpoint outlives its leader, a voter
leads twice, a hand-over completes. Nine bug variants, each breaking a
property, among them a Store without the vote, a vote for a candidate with
older state, a vote of an earlier term counted, and a singleton started
before its state is committed. That a voter's term never goes back is no
property of its own: `VoteOnce` is what it is for, and `noStore` breaks it.
The variants first planned that are not among the nine: a vote counted
from outside the voters has no place in a model whose every message is a
voter's (the core's `TestIgnored` covers it); a pre-vote that raises the
term, and a follower that keeps its vote across a newer term, harm
liveness, which the model does not check, and not safety. `spec/run.sh`
runs every check with the
outcome it must have, and `.github/workflows/model.yml` runs it, quickly
on every push and TLC weekly. `spec/README.md` says what is modelled and
what is not, and argues that the abstract model TLC checks (D12) has every
behaviour of the whole one.

Done when: TLC checks every property within the bounds, reaches every
witness and fails every bug variant, in CI; Q1 and Q2 are settled.

## Phase 2: the core

The core, its types named for the model's variables, and `Step`. Its
tests: the conformance replay of traces generated with `--mbt` (fresh
seeds in CI, and fixed ones under `testdata/` that always run), and unit
tests of what the traces miss. `scripts/bugs.sh` puts each of Phase 1's
bugs into the core in turn, and its tests must catch it. Coverage of the
core is 100%.

Done when: every generated trace replays with the core's state equal to
the model's at each step, and a core changed by any of Phase 1's bugs
fails its tests; Q3 is settled.

## Phase 3: the shell and the API

The elector process on proc: a relay per peer, which monitors the peer's
elector, so that a send or monitor waiting for a dial holds the relay and
never the elector; timers; the `Store` (`File`, `Memory`), saved before an
effect that tells of it goes out; the singleton under actor's supervisor,
started when this node leads and told to exit with `demoted` when it stops
leading, with a backoff after a singleton that failed. The API: `Spec`,
`Start` and `Child`, `Lease` (`Term`, `Checkpoint`, `Save`), `Call`,
`Status`, `Resign`, and the errors. `Call` and `Status` work from a node
that is not a voter, given the voters' names (D8). Tests on `proctest`
clusters in synctest bubbles.

Done when: v0.17.0's README's behaviour within D2 has a test each, and
coverage is 100%.

## Phase 4: the simulation

`FuzzCluster`: bytes read as operations on a `proctest` cluster of three
voters, and a checker over what the cluster did, as recorded by the
singletons and a test hook: the model's properties, a singleton started
from every checkpoint that returned, and a leader elected within a bound
once the cluster is whole and quiet. Its corpus runs in CI;
`.github/workflows/nightly.yml` fuzzes it.

Done when: the fuzzer runs a night clean, and finds each of Phase 1's bugs
put back into the core, and a shell that sends a vote before its save is
done, within the nightly run.

## Phase 5: the map

`docs/INVARIANTS.md`: every promise with the code that keeps it, its
**Guards** and its **Model** properties, checked by `scripts/invariants.sh`
as proc's map is; breaks on purpose confirm each guard. Mutation testing in
gremlins' and go-mutesting's passes, weekly; coverage at 100% in CI.

Done when: every promise has a guard and a property where the model covers
it, every break is caught, and neither mutation pass leaves a survivor.

## Phase 6: documentation

The README: what the module does, how to start a singleton, checkpoint and
resign, and what the model covers. The package doc. `docs/DESIGN.md`: why a
pure core, why fixed voters, what the model leaves out and what time the
protocol assumes. The site's page for the module.

Done when: each claim of the README, the package doc and
`docs/DESIGN.md` has been checked against the code and the model.

## Phase 7: release

`RELEASING.md`, as otel's, with TLC and the nightly fuzz among the slow
checks. `CHANGES.md` for v0.1.0: how to move from grpcproc's `leader` at
v0.17.0. v0.1.0 is tagged when no question is left open, every check
passes on the commit tagged, and what cites this file stands without it,
since it is deleted at the tag; the site's prerelease note goes.

## After

Changes to the voter set (D8), in v0.2.0. `Cordon` and `Uncordon`,
`Transfer` to a named node, `Confirm` and otel's `ObserveLeader`. Each
with its part of the model, its tests and its release. v0.17.0's dynamic
view does not come back: D8 replaces it.

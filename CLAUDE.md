# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

`braid.services/leader`, package `leader`, elects a leader among a fixed
set of braid.services/proc nodes, runs a singleton on it, and carries the
singleton's state to the next leader by checkpoints: Raft's election
without the log.

It is written anew from floatdrop/grpcproc v0.17.0's leader package, whose
README is the reference for the protocol and the API; grpcproc is frozen:
nothing is fixed there. [`PLAN.md`](PLAN.md) is the plan. Its decisions are
settled; its phases say what comes next and when each is done. Read it
before starting work, and keep it current: an open question that is
settled moves into the decisions table, and a phase's step that changes is
changed there first.

The layout and the architecture arrive with the code, and `docs/DESIGN.md`
with them.

## Working rules

- **The core decides, the shell carries out** (D3). The election is a pure
  `Step(state, input) (state, effects)`: no clock, no I/O, no goroutine, no
  map iterated where order shows. Everything that touches proc, time or
  the disk is in the shell, which decides only when timers fire.
- **The model and the core change together** (D4). A change to a
  transition of the core changes `spec/` in the same commit, and the
  conformance replay and TLC must pass on it.
- **Target modern Go.** Invoke the `modern-go-guidelines:use-modern-go` skill
  before writing Go here, and follow it: prefer `slices`, `maps`, `cmp`,
  range-over-func, and the rest of what Go 1.27 offers over legacy patterns.
  (If the skill is not listed, install it:
  `/plugin install modern-go-guidelines@goland-claude-marketplace`.)
- **Never reimplement the standard library.** No hand-rolled `max`/`min`,
  `slices.Contains`, `slices.SortFunc`, `maps.Keys`, `cmp.Or`, `errors.Join`,
  `sync.OnceValue`. If a builtin or stdlib function does it, call it.
- **Dependencies are the standard library, braid.services/proc,
  braid.services/actor and protobuf** (D5); for the tests, proc's
  `proctest`. What leader needs of proc or actor is changed there, in
  github.com/braid-services, not worked around here.
- **Names on the wire say `braid`, names seen from Go say `leader`:** the
  proto package `braid.leader.v1`; error prefixes `leader: `.
- **Comments are short.** State what the code does or which invariant it
  carries, in one line where possible. Do not narrate the change, justify the
  edit, compare with the previous version, or record history: the deep
  rationale belongs in `docs/DESIGN.md` and in commit messages.
- **Review every change before committing it.** Run the gate below, then run
  the `code-review` skill over the diff, uncommitted changes included, and act
  on its findings; re-run it after a large follow-up change. A change is not
  finished, and not committed, until both pass. Only a trivial edit to prose
  or a test may skip the review.
- **Check behaviour claims against the code.** A README, godoc or DESIGN
  sentence about what the package does is a claim a reviewer verifies line by
  line; write it as one.
- **Before 1.0, prefer the cleaner API and the cleaner wire.** A minor
  release may break either; the release notes say how to move.
- **Before pushing:** fetch `origin/main` and rebase on it, then run the
  gate.

## Commands

```sh
go test -race -count=1 ./...                         # the suite; always with -race
go vet ./... && golangci-lint run ./...              # lint (config in .golangci.yml)
test -z "$(gofmt -l .)"                              # formatting gate
```

The gate, as CI runs it. Run it before committing:

```sh
test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... \
  && go test -race -count=1 ./...
```

To work on leader with proc or actor, a `go.work` (ignored by git) in this
directory with `use . ../proc ../actor` builds against the checkouts
beside it.

## Tooling caveats

- **golangci-lint v2** (CI pins v2.15.0) with `revive`'s `unused-receiver`
  and `unused-parameter` only, and `revive` excluded for `_test.go`.

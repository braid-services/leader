<p align="center"><img src="https://raw.githubusercontent.com/braid-services/.github/main/braid.svg" alt="" width="100%"></p>

# leader

[![CI](https://github.com/braid-services/leader/actions/workflows/ci.yml/badge.svg)](https://github.com/braid-services/leader/actions/workflows/ci.yml)
[![Coverage: 100%](https://img.shields.io/badge/coverage-100%25-brightgreen)](https://github.com/braid-services/leader/actions/workflows/ci.yml)

Leader election for [braid.services/proc](https://github.com/braid-services/proc):
a set of nodes elects a leader, a singleton runs on it, and the
singleton's state goes to the next leader by checkpoints. It is Raft's
election without the log, and the voter set changes while it runs, one
node at a time. Any node can call the singleton, voter or not,
and the call goes to wherever the singleton runs.

```sh
go get braid.services/leader
```

Go 1.27.1 or later, as for proc.

**Pre-1.0.** Until 1.0 a minor release may change the API and the wire;
[CHANGES.md](CHANGES.md) says what changed and how to move, from
floatdrop/grpcproc v0.17.0's `leader` package included.

## Example

A counter that runs on the leader and checkpoints its total before it
answers. Here it runs on one voter, which elects itself:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"braid.services/actor"
	"braid.services/leader"
	"braid.services/proc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Adder adds up what it is called with, and checkpoints the total before
// it answers, so the next leader's Adder goes on from it.
type Adder struct {
	actor.CallsOnly[*wrapperspb.Int64Value]
	lease *leader.Lease[*wrapperspb.Int64Value]
	total int64
}

func (a *Adder) HandleCall(ctx context.Context, n *wrapperspb.Int64Value) (proto.Message, error) {
	a.total += n.GetValue()
	if err := a.lease.Checkpoint(ctx, wrapperspb.Int64(a.total)); err != nil {
		return nil, err
	}
	return wrapperspb.Int64(a.total), nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	node, err := proc.NewNode(proc.Config{Name: "a"})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := node.Stop(context.Background()); err != nil {
			log.Print(err)
		}
	}()

	cluster := leader.Cluster{Name: "sum", Voters: []string{"a"}}
	_, err = leader.Start(node, leader.Spec[*wrapperspb.Int64Value]{
		Cluster: cluster,
		Store:   leader.Memory(),
		Singleton: func(l *leader.Lease[*wrapperspb.Int64Value], state *wrapperspb.Int64Value) (actor.ChildSpec, error) {
			return actor.Child("adder", func() *Adder { return &Adder{lease: l, total: state.GetValue()} }), nil
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	for _, n := range []int64{2, 3} {
		total, err := cluster.Call[*wrapperspb.Int64Value](ctx, node, "adder", wrapperspb.Int64(n))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(total.GetValue())
	}
}
```

It prints `2`, then `5`. `Call` waits until a leader is elected and its
singleton runs, then calls it. In a cluster, every voter runs `Start`
with the same `Cluster` and a `File` of its own. When a leader fails, the
next one starts its `Adder` from the last total whose `Checkpoint`
returned, or a later one.

## What is in it

- `Start` runs a voter's part in the election under a supervisor, and
  `Child` does the same under a supervisor of yours. While the node leads,
  the supervisor also runs the singleton that `Spec.Singleton` builds.
- A `Lease` is the singleton's hold on its term. `Checkpoint` replicates
  its state and returns once a majority of voters holds it. `Save` does the
  same without waiting. `Term` grows with every election, so it serves as a
  fencing token.
- `Cluster.Call` calls a process on whichever node leads, from any node.
  It repeats a call only if the call never reached the process.
  `Cluster.Status` asks a voter what it believes.
- `Cluster.Resign` hands over before a leader's node stops: the singleton
  exits, and a follower that holds its last state is told to campaign at
  once, to start from that state.
- `Cluster.AddVoter` and `Cluster.RemoveVoter` change the voter set, one
  node at a time, and return once a majority of the new set holds the
  change.
- A `Store` keeps each voter's term, vote, state and voter set across
  restarts:
  `File` for production, `Memory` for tests and for voters that run in one
  process.

### Checkpoint size

Set `Spec.MaxMessageSize` alike on every voter, no higher than the smallest
proc message limit in the cluster. The default is 64 KiB: 32 KiB for the
marshalled state, 8 KiB for the encoded voter set, and the rest for the
elector name, framing and metadata. `Checkpoint`, `Save` and `AddVoter`
return `leader.ErrTooLarge` rather than install a state or set over its
limit. Size the budget for existing Stores too: a voter cannot start from
an oversized record.

## What is promised

- At most one leader per term.
- A voter votes once per term, across restarts, from what its `Store` holds.
- A checkpoint that returned is in the state of every later leader.
- A singleton starts only once a majority holds the state it starts from.
- The voter set changes one node at a time, each change held by a
  majority before the next, so the promises above hold across changes.

These hold whatever the network does (messages lost, repeated, delayed or
reordered, partitions, crashes and restarts) as long as each voter's
`Store` keeps what it saved. The protocol promises nothing about time, so
two singletons can run at once. A leader cut off from the others leads
until its quorum check, every election timeout, finds that no majority
answered, so for at most two election timeouts; then it tells its
singleton to exit. If two singletons must never write to a resource at
once, have the resource refuse a write whose `Term` is older than the last
it saw.

The voter set is part of the state the leader replicates, and each
node's `Store` keeps it. `Cluster.Voters` is the set a node starts from
while its `Store` holds none: the first voters, the same on every node for
as long as the cluster runs, also on nodes added later. To add a node,
start it with the same `Cluster` and call `AddVoter`; to retire one, call `RemoveVoter`, then stop
it. A voter whose `Store` is lost must not come back under its name, as it
could vote twice in a term: add a node under a new name, and remove the
old one. In Kubernetes, run the voters as a StatefulSet, whose pods keep
their names and volumes, with a `File` on each volume. The rest of the
application can scale freely in a Deployment and reach the singleton with
`Call`.

## How it is checked

The election is a pure state machine (`internal/core`), apart from the
process that carries out what it decides. A model of it in Quint
([spec/](spec/)) is checked with TLC, and the model's traces are replayed
against the Go code step by step. A fuzzer runs whole clusters through
crashes, partitions, slow links and hand-overs, and checks the model's
properties on what they did. Each bug of the model's variants, put back
into the code, must be caught. Coverage is 100%, and mutation testing
runs every week.

## Documentation

- The guide on braid.services:
  [leaders and singletons](https://braid.services/docs/singletons).
- [pkg.go.dev/braid.services/leader](https://pkg.go.dev/braid.services/leader):
  the API, each identifier with its contract, and a runnable example.
- [docs/DESIGN.md](docs/DESIGN.md): why the election is a pure core, how
  the voter set changes, how the shell carries out the core's decisions,
  and what the model leaves out.
- [docs/INVARIANTS.md](docs/INVARIANTS.md): every promise, where the code
  keeps it, and the tests that fail when it breaks.
- [spec/](spec/): the model, its properties, and why TLC's abstract form
  covers the whole.
- [CHANGES.md](CHANGES.md): what changed, release by release.
- [RELEASING.md](RELEASING.md): how a release is made.

## License

MIT: see [LICENSE](LICENSE).

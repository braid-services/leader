package leader

import (
	"context"
	"errors"
	"fmt"

	"braid.services/proc"
	"google.golang.org/protobuf/proto"

	leaderv1 "braid.services/leader/proto/braid/leader/v1"
)

// Lease is a leader's hold on its term, as its singleton sees it.
type Lease[S proto.Message] struct {
	node    *proc.Node
	elector proc.Addr[proto.Message]
	term    uint64
	limit   int
}

// Term is the term this node leads in. Terms grow with every election, so
// it is a fencing token: a resource that remembers the highest it has seen
// can refuse a deposed leader's writes.
func (l *Lease[S]) Term() uint64 { return l.term }

// Checkpoint replicates state to the other voters, and returns once a
// majority holds it: from then on whichever node leads next starts its
// singleton from it, or from a later one. It fails with ErrNotLeader once
// the term is over, or the elector that gave the lease has ended.
// A state larger than half of Spec.MaxMessageSize fails with ErrTooLarge.
func (l *Lease[S]) Checkpoint(ctx context.Context, state S) error {
	c, err := l.checkpoint(state)
	if err == nil {
		_, err = l.elector.Call[*leaderv1.Checkpointed](ctx, l.node, c)
	}
	if errors.Is(err, proc.ErrNoProc) {
		err = ErrNotLeader
	}
	return err
}

// Save is Checkpoint without the wait, for a caller that must not block:
// state is replicated, and the next leader starts from it if a majority
// held it by then. Once the term is over it is dropped. It fails only if
// state cannot be marshalled or is too large (ErrTooLarge).
func (l *Lease[S]) Save(state S) error {
	c, err := l.checkpoint(state)
	if err == nil {
		err = l.elector.Send(context.Background(), l.node, c)
	}
	return err
}

func (l *Lease[S]) checkpoint(state S) (*leaderv1.Checkpoint, error) {
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("leader: the state does not marshal: %w", err)
	}
	if len(b) > l.limit {
		return nil, ErrTooLarge
	}
	return &leaderv1.Checkpoint{Term: l.term, Value: b}, nil
}

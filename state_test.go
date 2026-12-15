package leader_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"braid.services/actor"
	"braid.services/proc"
	"braid.services/proc/proctest"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/leader"
	leaderv1 "braid.services/leader/proto/braid/leader/v1"
)

// A leader's crash loses nothing a checkpoint returned: the next leader's
// singleton starts from it, in a newer term.
func TestStateOutlivesTheLeader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 5, 5)
		l := w.leaderOf()
		term := w.status(l).Term
		w.c.Kill(l)
		rest := w.others(l)
		w.mustAdd(rest[0], 1, 6)
		next := w.leaderOf(rest...)
		if i := w.status(next); i.Term <= term || w.lease(next).Term() != i.Term {
			t.Fatalf("%+v, lease of term %d, after %s of term %d", i, w.lease(next).Term(), l, term)
		}
	})
}

// Save replicates without the wait: with the heartbeats, a majority holds
// it, and the next leader starts from it.
func TestSave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 1, 1)
		l := w.leaderOf()
		if err := proc.Named[state](l, "counter").Send(t.Context(), w.c.Node(l), wrapperspb.Int64(10)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		w.c.Kill(l)
		w.mustAdd("x", 0, 11)
	})
}

// Once its term is over, a lease's Checkpoint fails with ErrNotLeader, and
// what its Save saves reaches no one.
// Guards I16.
func TestDeposedLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 1, 1)
		l := w.leaderOf()
		lease := w.lease(l)
		w.cut(l)
		time.Sleep(300 * time.Millisecond)
		if err := lease.Checkpoint(t.Context(), wrapperspb.Int64(99)); !errors.Is(err, leader.ErrNotLeader) {
			t.Fatalf("Checkpoint: %v", err)
		}
		if err := lease.Save(wrapperspb.Int64(98)); err != nil {
			t.Fatalf("Save: %v", err)
		}
		w.heal(l)
		time.Sleep(time.Second)
		w.mustAdd("x", 0, 1)

		// So does one whose elector ended, restarted or not.
		l = w.leaderOf()
		lease = w.lease(l)
		pid, _ := w.c.Node(l).Whereis(leader.ElectorName(w.cl.Name))
		if err := w.c.Node(l).Exit(t.Context(), pid, "crash"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := lease.Checkpoint(t.Context(), wrapperspb.Int64(97)); !errors.Is(err, leader.ErrNotLeader) {
			t.Fatalf("Checkpoint, the elector gone: %v", err)
		}
		w.mustAdd("x", 0, 1)
	})
}

// Resign hands over: the singleton stops, its Terminate's checkpoint goes
// to a follower, which campaigns at once, and starts from it.
// Guards I10.
func TestResign(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 5, 5)
		l := w.leaderOf()
		term := w.status(l).Term
		w.last = 100
		start := time.Now()
		if err := w.cl.Resign(t.Context(), w.c.Node(l)); err != nil {
			t.Fatal(err)
		}
		next := w.leaderOf()
		for next == l {
			time.Sleep(10 * time.Millisecond)
			next = w.leaderOf()
		}
		if d := time.Since(start); d >= 150*time.Millisecond {
			t.Fatalf("%s leads after %v", next, d)
		}
		if e := fmt.Sprintf("%s exit %d %s", l, term, leader.ReasonDemoted); !w.recorded(e) {
			t.Fatalf("no %q in %q", e, w.events)
		}
		w.last = 0
		w.mustAdd("x", 0, 100)
	})
}

// A singleton whose last word is a Save, which does not wait, hands over to
// a follower once it holds it.
// Guards I10.
func TestResignAfterASave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 5, 5)
		l := w.leaderOf()
		w.last, w.saveLast = 100, true
		if err := w.cl.Resign(t.Context(), w.c.Node(l)); err != nil {
			t.Fatal(err)
		}
		w.last = 0
		w.mustAdd("x", 0, 100)
		if next := w.leaderOf(); next == l {
			t.Fatalf("%s leads still", l)
		}
	})
}

// A checkpoint waiting for a majority when its leader is deposed fails with
// ErrNotLeader.
// Guards I16.
func TestCheckpointOfADeposedLeader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("x", 1, 1)
		l := w.leaderOf()
		w.cut(l)
		if err := w.lease(l).Checkpoint(t.Context(), wrapperspb.Int64(7)); !errors.Is(err, leader.ErrNotLeader) {
			t.Fatalf("%v", err)
		}
	})
}

// Resign on a node that does not lead is refused; one whose last
// checkpoint no follower holds in time steps down anyway, with
// ErrNoSuccessor.
func TestResignRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		l := w.leaderOf()
		f := w.others(l)[0]
		if err := w.cl.Resign(t.Context(), w.c.Node(f)); !errors.Is(err, leader.ErrNotLeader) {
			t.Fatalf("%s resigned: %v", f, err)
		}
		w.last = 50
		w.cut(l)
		if err := w.cl.Resign(t.Context(), w.c.Node(l)); !errors.Is(err, leader.ErrNoSuccessor) {
			t.Fatalf("%s resigned: %v", l, err)
		}
		if i := w.status(l); i.Role == leader.Leader {
			t.Fatalf("%+v", i)
		}
	})
}

// A cluster that restarts whole, every node at once, starts its singleton
// from the last checkpoint, and its terms go on growing.
func TestWholeClusterRestarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 7, 7)
		term := w.status(w.leaderOf()).Term
		for _, n := range w.cl.Voters {
			w.c.Kill(n)
		}
		for _, n := range w.cl.Voters {
			w.restart(n)
		}
		w.mustAdd("x", 0, 7)
		if i := w.status(w.leaderOf()); i.Term <= term {
			t.Fatalf("term %d after %d", i.Term, term)
		}
	})
}

// A state at the limit travels; one byte more changes neither voter's state.
// Guards I24.
func TestStateLimit(t *testing.T) {
	for _, budget := range []int{0, 64 << 10, 128 << 10} {
		synctest.Test(t, func(t *testing.T) {
			size := max(budget, 64<<10)
			w := newWorldWith(t, []proctest.Option{proctest.WithConfig(func(_ string, cfg *proc.Config) {
				cfg.MaxMessageSize = size
			})}, "a", "b")
			type value = *wrapperspb.BytesValue
			started := make(chan *leader.Lease[value], 1)
			for _, node := range w.cl.Voters {
				_, err := leader.Start(w.c.Node(node), leader.Spec[value]{
					Cluster: w.cl, Store: w.stores[node], MaxMessageSize: budget,
					Singleton: func(l *leader.Lease[value], _ value) (actor.ChildSpec, error) {
						started <- l
						return actor.ChildFunc("", func(p *proc.Process[value]) error {
							_, err := p.Receive()
							return err
						}), nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			ctx := w.ctx()
			var lease *leader.Lease[value]
			select {
			case lease = <-started:
			case <-ctx.Done():
				t.Fatal("no singleton")
			}
			good := wrapperspb.Bytes(make([]byte, size/2-4)) // plus the tag and length
			if err := lease.Checkpoint(ctx, good); err != nil {
				t.Fatal(err)
			}
			l := w.leaderOf()
			f := w.others(l)[0]
			version := w.inspect(l)["state"]
			bad := wrapperspb.Bytes(append(good.GetValue(), 0))
			if err := lease.Checkpoint(ctx, bad); !errors.Is(err, leader.ErrTooLarge) {
				t.Fatalf("Checkpoint: %v", err)
			}
			if err := lease.Save(bad); !errors.Is(err, leader.ErrTooLarge) {
				t.Fatalf("Save: %v", err)
			}
			raw := make([]byte, size/2+1)
			c := &leaderv1.Checkpoint{Term: lease.Term(), Value: raw}
			if _, err := w.elector(l).Call[*leaderv1.Checkpointed](ctx, w.c.Node(l), c); !errors.Is(err, leader.ErrTooLarge) {
				t.Fatalf("local checkpoint: %v", err)
			}
			hb := &leaderv1.Peer{Kind: leaderv1.Kind_KIND_HEARTBEAT, Term: lease.Term(), HasState: true,
				Version: &leaderv1.Version{Term: lease.Term(), Seq: 2}, Value: raw, Voters: w.cl.Voters}
			if err := w.elector(f).Send(ctx, w.c.Node(l), hb); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			for _, n := range w.cl.Voters {
				if got := w.inspect(n)["state"]; got != version {
					t.Fatalf("%s held %s, now holds %s", n, version, got)
				}
			}
			if err := lease.Checkpoint(ctx, good); err != nil {
				t.Fatalf("next checkpoint: %v", err)
			}
		})
	}
}

// A state that does not marshal is refused by Checkpoint and Save alike,
// with leader's error.
func TestStateDoesNotMarshal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		errs := make(chan error, 2)
		_, err := leader.Start(c.Node("a"), leader.Spec[*wrapperspb.StringValue]{
			Cluster: leader.Cluster{Name: "s", Voters: []string{"a"}},
			Store:   leader.Memory(),
			Singleton: func(l *leader.Lease[*wrapperspb.StringValue], _ *wrapperspb.StringValue) (actor.ChildSpec, error) {
				return actor.ChildFunc("s", func(p *proc.Process[*wrapperspb.StringValue]) error {
					bad := wrapperspb.String("\xff") // not UTF-8
					errs <- l.Checkpoint(p.Context(), bad)
					errs <- l.Save(bad)
					_, err := p.Receive()
					return err
				}), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := <-errs; err == nil || errors.Is(err, leader.ErrNotLeader) || !strings.HasPrefix(err.Error(), "leader: ") {
				t.Fatalf("%v", err)
			}
		}
	})
}

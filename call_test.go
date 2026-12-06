package leader_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"braid.services/actor"
	"braid.services/proc"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/leader"
)

// Call works from a node that does not vote, and from inside a process,
// and waits out an election.
func TestCallFrom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c")
		got := make(chan int64, 2)
		for _, n := range []string{"a", "x"} {
			if _, err := w.c.Node(n).Spawn(func(p *proc.Process[state]) error {
				r, err := w.cl.Call[state](w.ctx(), p, "counter", wrapperspb.Int64(1))
				if err != nil {
					t.Error(err)
				}
				got <- r.GetValue()
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(time.Second)
		w.started()
		if a, b := <-got, <-got; a+b != 3 {
			t.Fatalf("%d and %d", a, b)
		}
		i, err := w.cl.Status(t.Context(), w.c.Node("x"), "a")
		if err != nil || i.Leader == "" {
			t.Fatalf("%+v, %v", i, err)
		}
	})
}

// With no majority, no leader is found: Call gives up when its ctx ends,
// with ErrNoLeader and ctx's error.
func TestCallWithoutMajority(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 1, 1)
		l := w.leaderOf()
		for _, n := range w.others(l) {
			w.c.Kill(n)
		}
		time.Sleep(time.Second) // for l to step down
		for _, from := range []string{l, "x"} {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			_, err := w.cl.Call[state](ctx, w.c.Node(from), "counter", wrapperspb.Int64(1))
			cancel()
			if !errors.Is(err, leader.ErrNoLeader) || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("from %s: %v", from, err)
			}
		}
		if _, err := w.cl.Status(t.Context(), w.c.Node("x"), w.others(l)[0]); err == nil {
			t.Fatal("a dead voter answered")
		}
	})
}

// Call waits for the process it names to run on the leader, here one the
// singleton starts a second after it starts; for a name that never runs,
// it ends with ctx, and proc.ErrNoProc.
func TestCallWaitsForTheProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c")
		w.tune = func(_ string, s *leader.Spec[state]) {
			s.Singleton = func(*leader.Lease[state], state) (actor.ChildSpec, error) {
				return actor.ChildFunc("boss", func(p *proc.Process[state]) error {
					time.Sleep(time.Second)
					if _, err := p.Spawn(echo, proc.WithName("worker"), proc.LinkParent()); err != nil {
						return err
					}
					_, err := p.Receive()
					return err
				}), nil
			}
		}
		w.started()
		r, err := w.cl.Call[state](w.ctx(), w.c.Node("x"), "worker", wrapperspb.Int64(7))
		if err != nil || r.GetValue() != 7 {
			t.Fatalf("%v, %v", r, err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err = w.cl.Call[state](ctx, w.c.Node("x"), "nobody", wrapperspb.Int64(1))
		if !errors.Is(err, proc.ErrNoProc) || errors.Is(err, leader.ErrNoLeader) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("a call of no one: %v", err)
		}
	})
}

// echo answers each call with what it was asked.
func echo(p *proc.Process[state]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		_ = m.Reply(m.Body, nil)
	}
}

// A call that never left its node is asked again: x, cut off from the
// leader, reaches the singleton once healed.
func TestCallUnsentIsRepeated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("x", 1, 1)
		l := w.leaderOf()
		w.c.Partition("x", l)
		done := make(chan error, 1)
		go func() {
			_, err := w.add("x", 1)
			done <- err
		}()
		time.Sleep(time.Second)
		select {
		case err := <-done:
			t.Fatalf("returned while cut off: %v", err)
		default:
		}
		w.c.Heal("x", l)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		w.mustAdd("x", 0, 2)
	})
}

// A call that reached the singleton is not repeated: one in flight when the
// leader dies fails with the broken link, one whose singleton exits before
// it answers with proc.ErrNoProc, and one answered with an error returns
// that error.
func TestCallIsNotRepeated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("x", 1, 1)
		if _, err := w.add("x", -1); !errors.Is(err, errFailed) {
			t.Fatalf("an error answered: %v", err)
		}
		l := w.leaderOf()
		done := make(chan error, 1)
		go func() {
			_, err := w.add("x", hold)
			done <- err
		}()
		synctest.Wait()
		w.c.Kill(l)
		err := <-done
		if le, ok := errors.AsType[*proc.LinkError](err); !ok || le.Unsent {
			t.Fatalf("a call in flight: %v", err)
		}
		w.mustAdd("x", 0, 1)

		l = w.leaderOf(w.others(l)...)
		go func() {
			_, err := w.add("x", hold)
			done <- err
		}()
		synctest.Wait()
		pid, _ := w.c.Node(l).Whereis("counter")
		if err := w.c.Node(l).Exit(t.Context(), pid, "crash"); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, proc.ErrNoProc) || errors.Is(err, leader.ErrNoLeader) {
			t.Fatalf("the singleton exited: %v", err)
		}
		w.mustAdd("x", 0, 1)
	})
}

package leader_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"braid.services/proc"
	"google.golang.org/protobuf/proto"

	"braid.services/leader"
	leaderv1 "braid.services/leader/proto/braid/leader/v1"
)

// join starts node outside the voters, with a Store of its own.
func (w *world) join(node string) {
	w.t.Helper()
	w.stores[node] = leader.Memory()
	w.start(node)
}

// elector is node's elector of the world's cluster.
func (w *world) elector(node string) proc.Addr[proto.Message] {
	return proc.Named[proto.Message](node, leader.ElectorName(w.cl.Name))
}

// voters waits until node's elector holds the voter set want.
func (w *world) voters(node string, want ...string) {
	w.t.Helper()
	for range 200 {
		if slices.Equal(w.status(node).Voters, want) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	w.t.Fatalf("%s holds the voters %q, want %q", node, w.status(node).Voters, want)
}

// At the voter set limit, adding even a short name would exceed it.
// Guards I24.
func TestVoterSetLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := strings.Repeat("a", 8<<10-3) // plus the tag and length
		w := newWorld(t, a).started()
		w.mustAdd(a, 1, 1)
		w.join("x")
		if err := w.cl.AddVoter(w.ctx(), w.c.Node(a), "x"); !errors.Is(err, leader.ErrTooLarge) {
			t.Fatalf("AddVoter: %v", err)
		}
		w.voters(a, a)
		w.mustAdd(a, 1, 2)
	})
}

// A node outside the voters hears from no leader, and never campaigns;
// added, it follows the leader, votes, and counts toward the majority.
// Guards I22, I23.
func TestAddVoter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 1, 1)
		l := w.leaderOf()
		w.join("x")
		time.Sleep(time.Second)
		if i := w.status("x"); i.Role != leader.Follower || i.Term != 0 || !slices.Equal(i.Voters, []string{"a", "b", "c"}) {
			t.Fatalf("x: %+v", i)
		}
		if err := w.cl.AddVoter(w.ctx(), w.c.Node("x"), "x"); err != nil {
			t.Fatal(err)
		}
		w.voters(l, "a", "b", "c", "x")
		if w.leaderOf("a", "b", "c", "x") != l {
			t.Fatal("the leader changed")
		}
		w.voters("x", "a", "b", "c", "x")
		if err := w.cl.AddVoter(w.ctx(), w.c.Node("a"), "x"); err != nil {
			t.Fatalf("added again: %v", err)
		}
		// Four vote: three elect, x among them.
		others := slices.DeleteFunc([]string{"a", "b", "c"}, func(n string) bool { return n == l })
		w.c.Stop(l)
		w.c.Stop(others[0])
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if _, err := w.cl.Call[state](ctx, w.c.Node("x"), "counter", nil); !errors.Is(err, leader.ErrNoLeader) {
			t.Fatalf("two of four elected: %v", err)
		}
		w.restart(others[0])
		w.mustAdd("x", 2, 3)
		// x's Store keeps the set: restarted, it votes.
		w.c.Kill("x")
		w.restart("x")
		w.voters("x", "a", "b", "c", "x")
	})
}

// A lone voter adds a second, and then waits for it: two vote.
// Guards I23.
func TestAddVoterToOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a").started()
		w.mustAdd("a", 1, 1)
		w.join("x")
		if err := w.cl.AddVoter(w.ctx(), w.c.Node("x"), "x"); err != nil {
			t.Fatal(err)
		}
		w.voters("a", "a", "x")
		w.voters("x", "a", "x")
		w.c.Stop("x")
		time.Sleep(5 * time.Second)
		if i := w.status("a"); i.Role == leader.Leader || i.Leader != "" {
			t.Fatalf("one of two leads: %+v", i)
		}
	})
}

// A removed voter counts no more: the rest elect without it. The leader
// removed hands over first.
// Guards I19, I21, I22.
func TestRemoveVoter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 1, 1)
		l := w.leaderOf()
		gone := w.others(l)[0]
		if err := w.cl.RemoveVoter(w.ctx(), w.c.Node("x"), gone); err != nil {
			t.Fatal(err)
		}
		if err := w.cl.RemoveVoter(w.ctx(), w.c.Node("x"), gone); err != nil {
			t.Fatalf("removed again: %v", err)
		}
		rest := w.others(gone)
		for _, n := range rest {
			w.voters(n, rest...)
		}
		w.c.Stop(gone)
		// The leader removed, by a hand-over: the one left leads alone.
		if err := w.cl.RemoveVoter(w.ctx(), w.c.Node("x"), l); err != nil {
			t.Fatal(err)
		}
		last := w.others(gone, l)
		w.voters(last[0], last...)
		w.c.Stop(l)
		w.mustAdd("x", 2, 3)
		if err := w.cl.RemoveVoter(w.ctx(), w.c.Node("x"), last[0]); !errors.Is(err, leader.ErrLastVoter) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the last voter, refused at once: %v", err)
		}
	})
}

// AddVoter refuses a node that runs no elector, and RemoveVoter no node;
// an elector, a Change of no node, and a follower's, any Change. With no
// leader, a change gives up when its ctx ends.
func TestChangeRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 1, 1)
		if err := w.cl.AddVoter(w.ctx(), w.c.Node("a"), "x"); !errors.Is(err, proc.ErrNoProc) {
			t.Errorf("x runs no elector: %v", err)
		}
		if err := w.cl.RemoveVoter(w.ctx(), w.c.Node("a"), ""); err == nil || !strings.Contains(err.Error(), "no node to add or remove") {
			t.Errorf("no node removed: %v", err)
		}
		l := w.leaderOf()
		f := w.others(l)[0]
		if _, err := w.elector(l).Call[*leaderv1.Changed](w.ctx(), w.c.Node("x"), &leaderv1.Change{}); err == nil || !strings.Contains(err.Error(), "names no node") {
			t.Errorf("a Change of no node: %v", err)
		}
		for _, ch := range []*leaderv1.Change{{Node: "x"}, {Node: l}} {
			if _, err := w.elector(f).Call[*leaderv1.Changed](w.ctx(), w.c.Node("x"), ch); !errors.Is(err, leader.ErrNotLeader) {
				t.Errorf("a follower's %v: %v", ch, err)
			}
		}
		w.voters("a", "a", "b", "c")
		w.c.Stop(l)
		w.c.Stop(f)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := w.cl.RemoveVoter(ctx, w.c.Node("x"), l); !errors.Is(err, leader.ErrNoLeader) || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("with no leader: %v", err)
		}
	})
}

// The leader refuses a change while the last is not yet held by a
// majority: RemoveVoter asks again until its ctx ends. Its leader deposed,
// the change under way fails, and AddVoter asks the next one.
func TestChangeWhileUnsettled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 1, 1)
		l := w.leaderOf()
		w.join("x")
		for _, o := range w.others(l) {
			w.c.Partition(l, o)
		}
		added := make(chan error, 1)
		go func() { added <- w.cl.AddVoter(w.ctx(), w.c.Node("x"), "x") }()
		w.voters(l, "a", "b", "c", "x")
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		if err := w.cl.RemoveVoter(ctx, w.c.Node("x"), w.others(l)[0]); err == nil || !strings.Contains(err.Error(), "not yet held by a majority") {
			t.Errorf("a change while one is under way: %v", err)
		}
		if err := <-added; err != nil {
			t.Fatal(err)
		}
		w.voters(w.leaderOf(append(w.others(l), "x")...), "a", "b", "c", "x")
	})
}

// A change asked of a leader handing over fails, and is asked again of
// the next leader.
func TestChangeWhileHandingOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.termDelay = time.Second
		w.mustAdd("a", 1, 1)
		l := w.leaderOf()
		w.join("x")
		resigned := make(chan error, 1)
		go func() { resigned <- w.cl.Resign(w.ctx(), w.c.Node(l)) }()
		time.Sleep(100 * time.Millisecond)
		if _, err := w.elector(l).Call[*leaderv1.Changed](w.ctx(), w.c.Node("x"), &leaderv1.Change{Node: "x"}); !errors.Is(err, leader.ErrNotLeader) {
			t.Errorf("a Change while handing over: %v", err)
		}
		if err := w.cl.AddVoter(w.ctx(), w.c.Node("x"), "x"); err != nil {
			t.Fatal(err)
		}
		if err := <-resigned; err != nil {
			t.Fatal(err)
		}
		w.voters("x", "a", "b", "c", "x")
	})
}

package leader_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"braid.services/proc"
	"braid.services/proc/proctest"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/leader"
	leaderv1 "braid.services/leader/proto/braid/leader/v1"
)

// A leader is elected, its singleton runs there and nowhere else, Status
// says where, and a call from any voter reaches it.
func TestElectsAndCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 1, 1)
		w.mustAdd("b", 2, 3)
		w.mustAdd("c", 3, 6)
		l := w.leaderOf()
		i := w.status(l)
		if i.Node != l || i.Role != leader.Leader || i.Leader != l || i.Singleton.Node != l || i.Term == 0 {
			t.Fatalf("%+v", i)
		}
		if pid, _ := w.c.Node(l).Whereis("counter"); pid != i.Singleton {
			t.Fatalf("the counter is %v, Status says %v", pid, i.Singleton)
		}
		for _, f := range w.others(l) {
			if i := w.status(f); i.Role != leader.Follower || i.Leader != l || !i.Singleton.IsZero() {
				t.Errorf("%+v", i)
			}
			_, err := proc.Named[state](f, "counter").Call[state](t.Context(), w.c.Node(f), wrapperspb.Int64(0))
			if !errors.Is(err, proc.ErrNoProc) {
				t.Errorf("a counter on %s: %v", f, err)
			}
		}
	})
}

// One voter elects itself, and after a restart elects itself again in a
// newer term, from the state it saved.
func TestOneVoter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a").started()
		w.mustAdd("a", 4, 4)
		term := w.status("a").Term
		w.c.Kill("a")
		w.restart("a")
		w.mustAdd("a", 1, 5)
		if i := w.status("a"); i.Term <= term {
			t.Fatalf("term %d after %d", i.Term, term)
		}
	})
}

// A majority of the voters elects, whether the others run or not; less
// than a majority elects no one.
func TestMajority(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c")
		w.c.Kill("c")
		w.start("a")
		time.Sleep(time.Second)
		if i := w.status("a"); i.Leader != "" || i.Role == leader.Leader {
			t.Fatalf("one of three elected: %+v", i)
		}
		w.start("b")
		w.mustAdd("a", 2, 2)
	})
}

// A voter cut off from the others pre-votes alone, and its pre-votes come
// to nothing, so its term does not rise: back, it deposes no one.
// Guards I08.
func TestPreVoteKeepsTheLeader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		l := w.leaderOf()
		term := w.status(l).Term
		f := w.others(l)[0]
		w.cut(f)
		time.Sleep(2 * time.Second)
		if i := w.status(f); i.Term != term || i.Role != leader.Follower {
			t.Fatalf("cut off, %s's term rose: %+v", f, i)
		}
		w.heal(f)
		time.Sleep(time.Second)
		if i := w.status(l); i.Role != leader.Leader || i.Term != term {
			t.Fatalf("%s deposed: %+v", l, i)
		}
		if i := w.status(f); i.Leader != l {
			t.Fatalf("%s follows %q", f, i.Leader)
		}
	})
}

// A follower that hears its leader refuses another's campaign: a voter cut
// off from the leader alone cannot depose it through the third.
// Guards I09.
func TestFollowersStick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		l := w.leaderOf()
		term := w.status(l).Term
		f := w.others(l)[0]
		w.c.Partition(l, f)
		time.Sleep(2 * time.Second)
		if i := w.status(l); i.Role != leader.Leader || i.Term != term {
			t.Fatalf("%s deposed: %+v", l, i)
		}
	})
}

// A leader cut off from the others steps down within two election
// timeouts, and tells its singleton to exit with ReasonDemoted; the others
// elect another, which starts from the last checkpoint.
// Guards I07.
func TestCutOffLeaderStepsDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 3, 3)
		l := w.leaderOf()
		term := w.status(l).Term
		w.cut(l)
		time.Sleep(300 * time.Millisecond)
		synctest.Wait()
		if i := w.status(l); i.Role == leader.Leader || !i.Singleton.IsZero() {
			t.Fatalf("still leads: %+v", i)
		}
		if _, ok := w.c.Node(l).Whereis("counter"); ok {
			t.Fatalf("%s's counter runs on", l)
		}
		if e := fmt.Sprintf("%s exit %d %s", l, term, leader.ReasonDemoted); !w.recorded(e) {
			t.Fatalf("no %q in %q", e, w.events)
		}
		w.mustAdd(w.others(l)[0], 1, 4)
		w.heal(l)
		if next := w.leaderOf(); next == l {
			t.Fatalf("%s leads again", l)
		}
	})
}

// A leader whose node stops is seen gone at once: the others campaign
// without waiting out an election timeout.
// Guards I12.
func TestFailoverOnStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		l := w.leaderOf()
		start := time.Now()
		w.c.Stop(l)
		w.leaderOf(w.others(l)...)
		if d := time.Since(start); d >= 150*time.Millisecond {
			t.Fatalf("a new leader after %v", d)
		}
	})
}

// A relay's exit restarts its elector, which can reach the peer again.
// Guards I12.
func TestRelayExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b").started()
		w.mustAdd("a", 1, 1)
		n := w.c.Node(w.leaderOf())
		old, _ := n.Whereis(leader.ElectorName(w.cl.Name))
		for _, p := range n.Processes() {
			if p.Parent == old && p.Label == "leader relay" {
				if err := n.Exit(t.Context(), p.PID, "relay failed"); err != nil {
					t.Fatal(err)
				}
			}
		}
		synctest.Wait()
		if now, ok := n.Whereis(leader.ElectorName(w.cl.Name)); !ok || now == old {
			t.Fatalf("elector %v not replaced: %v", old, now)
		}
		w.mustAdd("x", 1, 2)
	})
}

// A follower campaigns early only when its leader's elector exits: not
// when another voter's does, nor when its link to the leader breaks, which
// may be a partition the leader outlives.
// Guards I12.
func TestFailoverOnlyForTheLeader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		l := w.leaderOf()
		f, g := w.others(l)[0], w.others(l)[1]
		calm := func(d time.Duration) {
			for range d / time.Millisecond {
				if role := w.inspect(f)["role"]; role != "follower" {
					t.Fatalf("%s is a %s", f, role)
				}
				time.Sleep(time.Millisecond)
			}
		}
		w.c.Stop(g)
		calm(200 * time.Millisecond)
		w.c.Kill(l)
		calm(90 * time.Millisecond)
	})
}

// A voter that restarts rejoins as a follower, and its peers' relays reach
// its new elector.
func TestVoterRestarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		l := w.leaderOf()
		f := w.others(l)[0]
		w.c.Stop(f)
		time.Sleep(time.Second)
		w.restart(f)
		time.Sleep(time.Second)
		if i := w.status(f); i.Leader != l || i.Role != leader.Follower {
			t.Fatalf("%+v", i)
		}
		// With the third voter gone, the leader holds on only by f.
		third := w.others(l, f)[0]
		w.c.Kill(third)
		time.Sleep(time.Second)
		if i := w.status(l); i.Role != leader.Leader {
			t.Fatalf("%s lost its majority: %+v", l, i)
		}
	})
}

// A voter whose node does not answer, whose dials hang for proc's
// DialTimeout, holds up only the relays to it: the others' electors go on
// with their heartbeats, and their leader stays.
// Guards I13, I19.
func TestUnansweringVoter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Node.Stop does not end a dial under way: release them before
		// the test ends.
		release := make(chan struct{})
		hang := proctest.WithConfig(func(_ string, cfg *proc.Config) {
			r := cfg.Resolver
			cfg.Resolver = proc.ResolverFunc(func(ctx context.Context, node string) (string, error) {
				if node == "c" {
					select {
					case <-ctx.Done():
						return "", ctx.Err()
					case <-release:
						return "", errors.New("c does not answer")
					}
				}
				return r.Resolve(ctx, node)
			})
		})
		w := newWorldWith(t, []proctest.Option{hang}, "a", "b", "c")
		w.start("a")
		w.start("b")
		w.mustAdd("x", 1, 1)
		l := w.leaderOf("a", "b")
		term := w.status(l).Term
		// A majority's answers are enough to find the leader.
		start := time.Now()
		w.mustAdd("x", 0, 1)
		if d := time.Since(start); d > 0 {
			t.Errorf("x waited %v for c", d)
		}
		time.Sleep(20 * time.Second)
		for _, n := range []string{"a", "b"} {
			if i := w.status(n); i.Leader != l || i.Term != term {
				t.Errorf("%+v, after %s of term %d", i, l, term)
			}
		}
		close(release)
		synctest.Wait()
	})
}

// A caller on a node whose dials hang, for proc's DialTimeout, holds up
// only its own answer: the elector answers it from a goroutine, and goes on
// with its heartbeats.
// Guards I13.
func TestUnansweringCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		hang := proctest.WithConfig(func(_ string, cfg *proc.Config) {
			r := cfg.Resolver
			cfg.Resolver = proc.ResolverFunc(func(ctx context.Context, node string) (string, error) {
				if node == "x" {
					select {
					case <-ctx.Done():
						return "", ctx.Err()
					case <-release:
						return "", errors.New("x does not answer")
					}
				}
				return r.Resolve(ctx, node)
			})
		})
		w := newWorldWith(t, []proctest.Option{hang}, "a", "b", "c").started()
		l := w.leaderOf()
		term := w.status(l).Term
		for range 5 {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			if _, err := w.cl.Status(ctx, w.c.Node("x"), l); err == nil {
				t.Fatal("an answer reached x")
			}
			cancel()
		}
		for _, n := range w.cl.Voters {
			if i := w.status(n); i.Leader != l || i.Term != term {
				t.Errorf("%+v, after %s of term %d", i, l, term)
			}
		}
		close(release)
		synctest.Wait()
	})
}

// A stream of messages that change nothing holds up no heartbeat: the
// leader stays.
// Guards I13.
func TestStrayPeersHoldUpNoHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		l := w.leaderOf()
		term := w.status(l).Term
		stray := &leaderv1.Peer{Kind: leaderv1.Kind_KIND_ACK, Term: term}
		for range 200 {
			if err := proc.Named[proto.Message](l, leader.ElectorName("count")).Send(t.Context(), w.c.Node("x"), stray); err != nil {
				t.Fatal(err)
			}
			time.Sleep(10 * time.Millisecond)
		}
		for _, n := range w.cl.Voters {
			if i := w.status(n); i.Leader != l || i.Term != term {
				t.Fatalf("%+v, after %s of term %d", i, l, term)
			}
		}
	})
}

// The elector takes a PeerDown only from its relay of that peer, a
// checkpoint or a resignation only from its own node, and no peer message
// of a kind it does not know; a call of a message it answers no call of
// fails at once. Strays change nothing.
// Guards I17.
func TestStrayMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("x", 5, 5)
		l := w.leaderOf()
		i := w.status(l)
		elector := proc.Named[proto.Message](l, leader.ElectorName("count"))
		pid, _ := w.c.Node(l).Whereis(leader.ElectorName("count"))
		value, err := proto.Marshal(wrapperspb.Int64(99))
		if err != nil {
			t.Fatal(err)
		}
		checkpoint := &leaderv1.Checkpoint{Term: i.Term, Value: value}
		f := w.others(l)[0]
		for _, from := range []string{"x", l} {
			if err := elector.Send(t.Context(), w.c.Node(from), &leaderv1.PeerDown{Node: f, Reason: proc.ReasonShutdown}); err != nil {
				t.Fatal(err)
			}
		}
		// Naming the leader, to a follower, it would have it campaign before
		// the next heartbeat, at times.
		down := &leaderv1.PeerDown{Node: l, Reason: proc.ReasonShutdown}
		for range 20 {
			if err := proc.Named[proto.Message](f, leader.ElectorName("count")).Send(t.Context(), w.c.Node("x"), down); err != nil {
				t.Fatal(err)
			}
			for range 10 {
				if role := w.inspect(f)["role"]; role != "follower" {
					t.Fatalf("%s is a %s", f, role)
				}
				time.Sleep(time.Millisecond)
			}
		}
		for _, k := range []leaderv1.Kind{leaderv1.Kind_KIND_UNSPECIFIED, leaderv1.Kind_KIND_TIMEOUT_NOW + 1} {
			if err := elector.Send(t.Context(), w.c.Node(f), &leaderv1.Peer{Kind: k, Term: i.Term + 10}); err != nil {
				t.Fatal(err)
			}
		}
		if err := elector.Send(t.Context(), w.c.Node("x"), checkpoint); err != nil {
			t.Fatal(err)
		}
		if _, err := elector.Call[*leaderv1.Checkpointed](t.Context(), w.c.Node("x"), checkpoint); !errors.Is(err, leader.ErrNotLeader) {
			t.Fatalf("a checkpoint from x: %v", err)
		}
		if _, err := elector.Call[*leaderv1.Resigned](t.Context(), w.c.Node("x"), &leaderv1.Resign{}); !errors.Is(err, leader.ErrNotLeader) {
			t.Fatalf("a resignation from x: %v", err)
		}
		for _, m := range []proto.Message{&leaderv1.Peer{Kind: leaderv1.Kind_KIND_HEARTBEAT, Term: i.Term}, wrapperspb.Int64(1)} {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			_, err := elector.Call[*leaderv1.Status](ctx, w.c.Node("x"), m)
			cancel()
			if _, ok := errors.AsType[*proc.RemoteError](err); !ok {
				t.Fatalf("a call of %T: %v", m, err)
			}
		}
		time.Sleep(time.Second)
		if now, _ := w.c.Node(l).Whereis(leader.ElectorName("count")); now != pid {
			t.Fatalf("the elector restarted: %v, then %v", pid, now)
		}
		if now := w.status(l); !reflect.DeepEqual(now, i) {
			t.Fatalf("%+v, then %+v", i, now)
		}
		w.mustAdd("x", 0, 5)
	})
}

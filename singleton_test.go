package leader_test

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"braid.services/actor"
	"braid.services/proc"
	"braid.services/proc/proctest"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/leader"
	leaderv1 "braid.services/leader/proto/braid/leader/v1"
)

// A singleton that crashes ends its node's leadership: the node backs off,
// the others elect one of themselves, and it starts from the last
// checkpoint.
// Guards I11.
func TestSingletonFailureMovesLeadership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 2, 2)
		l := w.leaderOf()
		term := w.status(l).Term
		if err := proc.Named[state](l, "counter").Send(t.Context(), w.c.Node(l), wrapperspb.Int64(-1)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if e := fmt.Sprintf("%s exit %d %s", l, term, errFailed); !w.recorded(e) {
			t.Fatalf("no %q in %q", e, w.events)
		}
		if m := w.inspect(l); m["role"] == "leader" || m["backoff"] == "" {
			t.Fatalf("%s neither stepped down nor backs off: %v", l, m)
		}
		w.mustAdd("x", 0, 2)
		if next := w.leaderOf(); next == l {
			t.Fatalf("%s leads again", l)
		}
	})
}

// A singleton that cannot start ends its node's leadership as a crash does:
// here a's Singleton fails, and b runs a process of the singleton's name
// already, so c leads.
// Guards I11.
func TestStartFailureMovesLeadership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c")
		w.tune = func(node string, s *leader.Spec[state]) {
			if node == "a" {
				s.Singleton = func(*leader.Lease[state], state) (actor.ChildSpec, error) {
					return actor.ChildSpec{}, errors.New("no singleton on a")
				}
			}
		}
		w.blockStart("b")
		w.started()
		w.mustAdd("x", 1, 1)
		if l := w.leaderOf(); l != "c" {
			t.Fatalf("%s leads", l)
		}
	})
}

// A lone voter whose singleton cannot start backs off, campaigns again, and
// starts none: whether its Singleton fails, the name is taken, or the state
// it holds does not unmarshal as S.
// Guards I11.
func TestSingletonCannotStart(t *testing.T) {
	saved, err := proto.Marshal(&leaderv1.Saved{Term: 1, Vote: "a", Version: &leaderv1.Version{Term: 1, Seq: 1}, Value: []byte{0xff}})
	if err != nil {
		t.Fatal(err)
	}
	for name, prepare := range map[string]func(*world){
		"the Singleton fails": func(w *world) {
			w.tune = func(_ string, s *leader.Spec[state]) {
				s.Singleton = func(*leader.Lease[state], state) (actor.ChildSpec, error) {
					return actor.ChildSpec{}, errors.New("no singleton")
				}
			}
		},
		"the name is taken": func(w *world) { w.blockStart("a") },
		"the state does not unmarshal": func(w *world) {
			if err := w.stores["a"].Save(saved); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logs bytes.Buffer
				logger := slog.New(slog.NewTextHandler(&logs, nil))
				w := newWorldWith(t, []proctest.Option{proctest.WithLogger(logger)}, "a")
				prepare(w)
				w.started()
				time.Sleep(2 * time.Second)
				if i := w.status("a"); !i.Singleton.IsZero() || w.recorded("a start") || i.Term < 3 {
					t.Fatalf("%+v, %q", i, w.events)
				}
				synctest.Wait()
				got := logs.String()
				if !strings.Contains(got, "leader: the singleton did not start") {
					t.Errorf("no start failure logged: %s", got)
				}
				if name == "the state does not unmarshal" && !strings.Contains(got, "leader: the state does not unmarshal") {
					t.Errorf("no state error logged: %s", got)
				}
			})
		})
	}
}

// The next elector waits for even an anonymous singleton to exit.
// Guards I06.
func TestElectorRestartWaitsForSingleton(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a")
		w.tune = func(_ string, s *leader.Spec[state]) {
			s.Singleton = func(l *leader.Lease[state], _ state) (actor.ChildSpec, error) {
				return actor.ChildFunc("", func(p *proc.Process[state]) error {
					w.record("start %d", l.Term())
					_, err := p.Receive()
					if l.Term() == 1 {
						time.Sleep(8 * time.Second)
					}
					w.record("exit %d", l.Term())
					return err
				}).WithShutdown(time.Second), nil
			}
		}
		w.started()
		time.Sleep(time.Second)
		n := w.c.Node("a")
		pid, _ := n.Whereis(leader.ElectorName(w.cl.Name))
		if err := n.Exit(t.Context(), pid, "crash"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Second)
		if missing := w.order("start 1", "exit 1", "start 2"); missing != nil {
			t.Fatalf("missing or out of order: %q in %q", missing, w.events)
		}
	})
}

// A node that leads again before its last singleton has exited starts the
// next once it has; if the new term ends first, the next never starts.
// Guards I06.
func TestStartWaitsForThePrevious(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b")
		w.termDelay = 5 * time.Second
		w.tune = func(node string, s *leader.Spec[state]) {
			if node == "b" {
				s.ElectionTimeout = time.Second // a campaigns first
			}
		}
		w.started()
		w.mustAdd("x", 1, 1)
		if l := w.leaderOf(); l != "a" {
			t.Fatalf("%s leads", l)
		}
		// Cut off, a checkpoints a state b never holds, so that b cannot
		// win the next election, and a must.
		depose := func() {
			w.cut("a")
			if _, err := proc.Named[state]("a", "counter").Call[state](t.Context(), w.c.Node("a"), wrapperspb.Int64(1)); err == nil {
				t.Fatal("a checkpoint without a majority")
			}
			w.heal("a")
		}
		term := w.status("a").Term
		depose()
		next := w.waitLeads("a", term)
		if i := w.status("a"); !i.Singleton.IsZero() || w.recorded(fmt.Sprintf("a start %d", next)) {
			t.Fatalf("started beside the last: %+v", i)
		}
		time.Sleep(5 * time.Second)
		if got := w.order(
			fmt.Sprintf("a exit %d %s", term, leader.ReasonDemoted),
			fmt.Sprintf("a start %d", next),
		); got != nil {
			t.Fatalf("%q, in %q", got, w.events)
		}
		w.mustAdd("x", 0, 2)

		depose()
		last := w.waitLeads("a", next)
		w.cut("a")
		time.Sleep(time.Second)
		w.heal("a")
		time.Sleep(10 * time.Second)
		if w.recorded(fmt.Sprintf("a start %d", last)) || !w.recorded(fmt.Sprintf("a exit %d %s", next, leader.ReasonDemoted)) {
			t.Fatalf("%q", w.events)
		}
		w.mustAdd("x", 0, 3)
		w.mu.Lock()
		defer w.mu.Unlock()
		if n := slices.Index(w.events, fmt.Sprintf("a start %d", next)); n < 0 || slices.Contains(w.events[n+1:], w.events[n]) {
			t.Fatalf("term %d's singleton did not start once: %q", next, w.events)
		}
	})
}

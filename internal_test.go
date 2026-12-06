package leader

import (
	"errors"
	"fmt"
	"maps"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"braid.services/actor"
	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/leader/internal/core"
	leaderv1 "braid.services/leader/proto/braid/leader/v1"
)

// Status reports a pre-candidate as a follower: nothing changed for the
// others yet.
func TestRoles(t *testing.T) {
	for r, want := range map[core.Role]Role{
		core.Follower:     Follower,
		core.PreCandidate: Follower,
		core.Candidate:    Candidate,
		core.Leader:       Leader,
	} {
		if got := roleOf(wireRole(r)); got != want {
			t.Errorf("%v: %v", r, got)
		}
	}
}

// The newest term's leader is believed, and of answers of one term, one
// that knows its leader.
// Guards I19.
func TestNewer(t *testing.T) {
	for _, c := range []struct {
		a, b Info
		want bool
	}{
		{Info{Term: 2}, Info{Term: 1, Leader: "a"}, true},
		{Info{Term: 1, Leader: "a"}, Info{Term: 2}, false},
		{Info{Term: 1, Leader: "a"}, Info{Term: 1}, true},
		{Info{Term: 1}, Info{Term: 1, Leader: "a"}, false},
		{Info{Term: 1, Leader: "a"}, Info{Term: 1, Leader: "a"}, false},
		{Info{Term: 1}, Info{Term: 1}, false},
	} {
		if got := newer(c.a, c.b); got != c.want {
			t.Errorf("newer(%+v, %+v) = %v", c.a, c.b, got)
		}
	}
}

// A call is asked again only when it never reached the process: a link
// error that says so, or a full mailbox; an answer never is, whatever its
// text.
// Guards I14.
func TestUnsent(t *testing.T) {
	for err, want := range map[error]bool{
		nil:                                      false,
		proc.ErrMailboxFull:                      true,
		proc.ErrNoProc:                           false,
		proc.ErrNoConnection:                     false,
		&proc.LinkError{Peer: "a", Unsent: true}: true,
		&proc.LinkError{Peer: "a"}:               false,
		fmt.Errorf("call: %w", proc.ErrMailboxFull):         true,
		&proc.RemoteError{Msg: proc.ErrMailboxFull.Error()}: false,
	} {
		if got := unsent(err); got != want {
			t.Errorf("%v: %v", err, got)
		}
	}
}

// The elector wakes for the first timer set, and fires those due.
// Guards I20.
func TestTimers(t *testing.T) {
	t0 := time.Unix(100, 0)
	for _, c := range []struct {
		timers []time.Time
		want   time.Time
	}{
		{[]time.Time{{}, {}}, time.Time{}},
		{[]time.Time{{}, t0.Add(2), t0.Add(1), {}}, t0.Add(1)},
		{[]time.Time{t0.Add(1), t0.Add(2)}, t0.Add(1)},
	} {
		if got := next(c.timers); !got.Equal(c.want) {
			t.Errorf("next(%v) = %v", c.timers, got)
		}
	}
	if due(time.Time{}, t0) || !due(t0, t0) || !due(t0.Add(-1), t0) || due(t0.Add(1), t0) {
		t.Error("due")
	}
}

// A relay tells its elector when the peer's elector exits, and, told to
// watch it again, when it exits again.
// Guards I12.
func TestRelayWatchesAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		peer := func() proc.PID {
			a, err := c.Node("b").Spawn(func(p *proc.Process[proto.Message]) error {
				_, err := p.Receive()
				return err
			}, proc.WithName("peer"))
			if err != nil {
				t.Fatal(err)
			}
			return a.PID()
		}
		pid := peer()
		downs := make(chan string, 4)
		relays := make(chan proc.Addr[proto.Message], 1)
		_, err := c.Node("a").Spawn(func(p *proc.Process[proto.Message]) error {
			r, err := p.Spawn(relay("b", "peer", func(string) time.Duration { return 0 }), proc.LinkParent())
			if err != nil {
				return err
			}
			relays <- r
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				if d, ok := m.Body.(*leaderv1.PeerDown); ok {
					downs <- d.GetReason()
				}
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		r := <-relays
		synctest.Wait()
		for i := range 2 {
			if err := c.Node("b").Exit(t.Context(), pid, "boom"); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			select {
			case reason := <-downs:
				if reason != "boom" {
					t.Fatalf("exit %d: %s", i, reason)
				}
			default:
				t.Fatalf("exit %d: no PeerDown", i)
			}
			pid = peer()
			if err := r.Send(t.Context(), c.Node("a"), &leaderv1.Watch{}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
	})
}

// A follower's election timer fires the jitter's draw after the election
// timeout: a lone voter leads then, and not sooner.
// Guards I20.
func TestElectionTimerJitter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		start := time.Now()
		var mu sync.Mutex
		var led time.Duration
		_, err := Start(c.Node("a"), Spec[*emptypb.Empty]{
			Cluster: Cluster{Name: "jitter", Voters: []string{"a"}},
			Store:   Memory(),
			Singleton: func(*Lease[*emptypb.Empty], *emptypb.Empty) (actor.ChildSpec, error) {
				return actor.ChildSpec{}, errors.New("none")
			},
			jitter: func(n time.Duration) time.Duration { return n / 3 },
			observe: func(_ string, _ core.Effects, st core.Status) {
				mu.Lock()
				defer mu.Unlock()
				if st.Role == core.Leader && led == 0 {
					led = time.Since(start)
				}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		mu.Lock()
		defer mu.Unlock()
		if want := defaultElectionTimeout + defaultElectionTimeout/3; led != want {
			t.Fatalf("led after %v, want %v", led, want)
		}
	})
}

// idle is a singleton that does nothing.
type idle struct {
	actor.CallsOnly[*emptypb.Empty]
}

func (idle) HandleCall(*proc.Process[*emptypb.Empty], proc.Msg[*emptypb.Empty]) (proto.Message, error) {
	return &emptypb.Empty{}, nil
}

// A follower whose leader's node stops campaigns within half an election
// timeout, at the jitter's draw: with each voter's jitter fixed, one of
// them leads within half an election timeout of the stop. The stop falls
// between heartbeats, as one sent as the elector exits may arrive after
// the news and restart the timer.
// Guards I12.
func TestFailoverWithinHalfAnElectionTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		var mu sync.Mutex
		led := map[uint64]string{} // by term
		var at time.Time           // when the last term's leader was elected
		for node, share := range map[string]time.Duration{"a": 0, "b": 9, "c": 8} {
			_, err := Start(c.Node(node), Spec[*emptypb.Empty]{
				Cluster: Cluster{Name: "failover", Voters: []string{"a", "b", "c"}},
				Store:   Memory(),
				Singleton: func(*Lease[*emptypb.Empty], *emptypb.Empty) (actor.ChildSpec, error) {
					return actor.Child("idle", func() *idle { return &idle{} }), nil
				},
				jitter: func(n time.Duration) time.Duration { return n * share / 10 },
				observe: func(node string, _ core.Effects, st core.Status) {
					mu.Lock()
					defer mu.Unlock()
					if _, ok := led[st.Term]; st.Role == core.Leader && !ok {
						led[st.Term], at = node, time.Now()
					}
				},
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(time.Second)
		mu.Lock()
		first, elected := maps.Clone(led), at
		mu.Unlock()
		if len(first) != 1 || first[1] != "a" {
			t.Fatalf("%v", first)
		}
		hb := defaultHeartbeatInterval // a beats from its election on
		time.Sleep(time.Until(elected.Add((time.Since(elected)/hb+1)*hb + hb/2)))
		stop := time.Now()
		c.Stop("a")
		time.Sleep(time.Second)
		mu.Lock()
		defer mu.Unlock()
		if d := at.Sub(stop); len(led) != 2 || d > defaultElectionTimeout/2 {
			t.Fatalf("%v, the last %v after the stop", led, d)
		}
	})
}

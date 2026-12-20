package leader

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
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

func (idle) HandleCall(context.Context, *emptypb.Empty) (proto.Message, error) {
	return &emptypb.Empty{}, nil
}

// A follower whose leader's node stops campaigns within half an election
// timeout, at the jitter's draw: with each voter's jitter fixed, one of
// them leads within half an election timeout of the stop. The stop falls
// on a heartbeat, which may reach a follower after the news.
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
		time.Sleep(time.Until(elected.Add((time.Since(elected)/hb + 1) * hb)))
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

// A follower whose leader's elector exits wakes at the failover's draw and
// campaigns, though a heartbeat the leader sent before arrives after the
// news, and the exit is seen again; not if it follows another leader by
// then. The failover fires once.
// Guards I12.
func TestFailover(t *testing.T) {
	late := proc.Msg[proto.Message]{From: proc.PID{Node: "a"}, Body: heartbeat(1)}
	for _, c := range []struct {
		name  string
		after []proc.Msg[proto.Message] // from "a" or "c", or the relay's if none
		want  core.Role
	}{
		{"past a late heartbeat", []proc.Msg[proto.Message]{late}, core.PreCandidate},
		{"the exit seen again", []proc.Msg[proto.Message]{late, {Body: &leaderv1.PeerDown{Node: "a", Reason: proc.ReasonNoProc}}}, core.PreCandidate},
		{"not for another leader", []proc.Msg[proto.Message]{{From: proc.PID{Node: "c"}, Body: heartbeat(2)}}, core.Follower},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				type result struct {
					woke time.Duration // after the news
					role core.Role
					left failover
					err  error
				}
				done := make(chan result, 1)
				_, err := proctest.New(t, "b").Node("b").Spawn(func(p *proc.Process[proto.Message]) error {
					var r result
					r.woke, r.role, r.left, r.err = failoverAfter(p, c.after...)
					done <- r
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				r := <-done
				if r.err != nil {
					t.Fatal(r.err)
				}
				if r.woke != defaultElectionTimeout/4 || r.role != c.want || r.left != (failover{}) {
					t.Errorf("woke %v after the news, %v, failover %+v left", r.woke, r.role, r.left)
				}
			})
		})
	}
}

func heartbeat(term uint64) *leaderv1.Peer {
	return wireMessage(core.Message{Kind: core.Heartbeat, Term: term})
}

// failoverAfter runs, on p, the elector of b among a, b and c, drawing
// half of every random wait: it follows a in term 1, hears a's elector
// exit, takes after an eighth of an election timeout later, and fires its
// first timer. It reports how long after the news it woke, its role then,
// and the failover left.
func failoverAfter(p *proc.Process[proto.Message], after ...proc.Msg[proto.Message]) (time.Duration, core.Role, failover, error) {
	spec, err := Spec[*emptypb.Empty]{
		Cluster: Cluster{Name: "failover", Voters: []string{"a", "b", "c"}},
		Store:   Memory(),
		Singleton: func(*Lease[*emptypb.Empty], *emptypb.Empty) (actor.ChildSpec, error) {
			return actor.ChildSpec{}, errors.New("none")
		},
		jitter: func(n time.Duration) time.Duration { return n / 2 },
	}.withDefaults()
	if err != nil {
		return 0, 0, failover{}, err
	}
	e := newElector(spec, p)
	if e.core, err = core.New("b", spec.Cluster.Voters, core.Saved{Term: 1}); err != nil {
		return 0, 0, failover{}, err
	}
	e.relays = map[string]proc.PID{"a": p.PID(), "c": p.PID()} // what goes to them stays in p's mailbox
	if err := e.handle(proc.Msg[proto.Message]{From: proc.PID{Node: "a"}, Body: heartbeat(1)}); err != nil {
		return 0, 0, failover{}, err
	}
	news := time.Now()
	if err := e.handle(proc.Msg[proto.Message]{From: p.PID(), Body: &leaderv1.PeerDown{Node: "a", Reason: proc.ReasonShutdown}}); err != nil {
		return 0, 0, failover{}, err
	}
	time.Sleep(spec.ElectionTimeout / 8)
	for _, m := range after {
		if m.From.IsZero() {
			m.From = p.PID()
		}
		if err := e.handle(m); err != nil {
			return 0, 0, failover{}, err
		}
	}
	wake := e.wake()
	time.Sleep(time.Until(wake))
	if err := e.fire(time.Now()); err != nil {
		return 0, 0, failover{}, err
	}
	return wake.Sub(news), e.core.Status().Role, e.exit, nil
}

// onElector runs check, on a process of node b, with the elector of b
// among a, b and c, built by hand from an empty Store: what it sends to a
// and c stays in the process's mailbox.
func onElector(t *testing.T, check func(e *elector[*emptypb.Empty]) error) {
	synctest.Test(t, func(t *testing.T) {
		done := make(chan error, 1)
		_, err := proctest.New(t, "b").Node("b").Spawn(func(p *proc.Process[proto.Message]) error {
			spec, err := Spec[*emptypb.Empty]{
				Cluster: Cluster{Name: "hand", Voters: []string{"a", "b", "c"}},
				Store:   Memory(),
				Singleton: func(*Lease[*emptypb.Empty], *emptypb.Empty) (actor.ChildSpec, error) {
					return actor.ChildSpec{}, errors.New("none")
				},
			}.withDefaults()
			if err == nil {
				e := newElector(spec, p)
				if e.core, err = core.New("b", spec.Cluster.Voters, core.Saved{}); err == nil {
					e.relays = map[string]proc.PID{"a": p.PID(), "c": p.PID()}
					err = check(e)
				}
			}
			done <- err
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

// lead has a vote for e, which then leads, its singleton not started.
func lead(e *elector[*emptypb.Empty]) error {
	term := e.core.Status().Term
	for _, in := range []core.Input{
		core.Fire{Timer: core.ElectionTimer},
		core.Receive{From: "a", Msg: core.Message{Kind: core.PreVoteReply, Term: term, Granted: true}},
		core.Receive{From: "a", Msg: core.Message{Kind: core.VoteReply, Term: term + 1, Granted: true}},
	} {
		if _, err := e.step(in); err != nil {
			return err
		}
	}
	if st := e.core.Status(); st.Role != core.Leader {
		return fmt.Errorf("does not lead: %+v", st)
	}
	return nil
}

// A leader that resigns tells its successor at once, and gives up four
// election timeouts later; having stepped down, it keeps no timer of a
// leader's, and no call it answered.
// Guards I10.
func TestHandOverIsTimed(t *testing.T) {
	onElector(t, func(e *elector[*emptypb.Empty]) error {
		if err := lead(e); err != nil {
			return err
		}
		time.Sleep(e.spec.HeartbeatInterval / 2)
		now := time.Now()
		if _, err := e.step(core.Resign{}); err != nil {
			return err
		}
		if at := e.timers[core.HeartbeatTimer]; !at.Equal(now) {
			return fmt.Errorf("the next heartbeat %v after Resign", at.Sub(now))
		}
		if at := e.timers[core.HandOverTimer]; !at.Equal(now.Add(4 * e.spec.ElectionTimeout)) {
			return fmt.Errorf("gives up %v after Resign", at.Sub(now))
		}
		m := proc.Msg[proto.Message]{From: e.p.PID()}
		e.quits = append(e.quits, m)
		e.checks = append(e.checks, waiter{version: core.Version{Term: 9}, m: m})
		if _, err := e.step(core.Fire{Timer: core.HandOverTimer}); err != nil {
			return err
		}
		if st := e.core.Status(); st.Role != core.Follower {
			return fmt.Errorf("leads past the hand-over's end: %+v", st)
		}
		if hb, ho := e.timers[core.HeartbeatTimer], e.timers[core.HandOverTimer]; !hb.IsZero() || !ho.IsZero() {
			return fmt.Errorf("a follower's heartbeat at %v, hand-over at %v", hb, ho)
		}
		if len(e.quits)+len(e.checks) != 0 {
			return fmt.Errorf("%d resignations and %d checkpoints kept once answered", len(e.quits), len(e.checks))
		}
		return nil
	})
}

// A leader that resigns while its singleton waits for the last one to be
// gone has none to stop: it hands over at once.
// Guards I10.
func TestResignBeforeTheSingletonStarts(t *testing.T) {
	onElector(t, func(e *elector[*emptypb.Empty]) error {
		e.single = &singleton{pid: e.p.PID(), stop: true} // an earlier term's, not gone yet
		if err := lead(e); err != nil {
			return err
		}
		st := e.core.Status()
		if _, err := e.step(core.Receive{From: "a", Msg: core.Message{Kind: core.Ack, Term: st.Term, Version: st.Version}}); err != nil {
			return err
		}
		if e.pending == nil {
			return errors.New("no start waits")
		}
		if _, err := e.step(core.Resign{}); err != nil {
			return err
		}
		if e.pending != nil || e.timers[core.HandOverTimer].IsZero() {
			return fmt.Errorf("pending %v, hand-over at %v", e.pending, e.timers[core.HandOverTimer])
		}
		return nil
	})
}

// The exit of another voter's elector, or a link to the leader that breaks,
// sets no failover; the exit of the leader's elector does.
// Guards I12.
func TestFailoverSetOnlyForTheLeadersExit(t *testing.T) {
	onElector(t, func(e *elector[*emptypb.Empty]) error {
		if err := e.handle(proc.Msg[proto.Message]{From: proc.PID{Node: "a"}, Body: heartbeat(1)}); err != nil {
			return err
		}
		for _, c := range []struct {
			node, reason string
			want         bool
		}{
			{"c", proc.ReasonShutdown, false},
			{"a", proc.ReasonNoConnection, false},
			{"a", proc.ReasonShutdown, true},
		} {
			if err := e.handle(proc.Msg[proto.Message]{From: e.p.PID(), Body: &leaderv1.PeerDown{Node: c.node, Reason: c.reason}}); err != nil {
				return err
			}
			if got := e.exit != (failover{}); got != c.want {
				return fmt.Errorf("%s down, %s: failover set %t, want %t", c.node, c.reason, got, c.want)
			}
		}
		return nil
	})
}

// An elector has its relay watch a peer again once it hears from it after
// its exit, and only then.
// Guards I12.
func TestWatchesAReturnedPeerOnce(t *testing.T) {
	onElector(t, func(e *elector[*emptypb.Empty]) error {
		for i := range 2 {
			if err := e.handle(proc.Msg[proto.Message]{From: e.p.PID(), Body: &leaderv1.PeerDown{Node: "a", Reason: proc.ReasonShutdown}}); err != nil {
				return err
			}
			for range 2 {
				if err := e.handle(proc.Msg[proto.Message]{From: proc.PID{Node: "a"}, Body: heartbeat(1)}); err != nil {
					return err
				}
			}
			watches := 0
			for { // what went to the relays
				m, err := e.p.ReceiveTimeout(time.Millisecond)
				if errors.Is(err, context.DeadlineExceeded) {
					break
				} else if err != nil {
					return err
				}
				if _, ok := m.Body.(*leaderv1.Watch); ok {
					watches++
				}
			}
			if watches != 1 {
				return fmt.Errorf("exit %d: watched again %d times, want once", i, watches)
			}
		}
		return nil
	})
}

type readOnlyStore struct{ Store }

func (readOnlyStore) Save([]byte) error { return errors.New("unexpected save") }

// An empty Store needs no recovery write. A damaged record must report
// the decode error, not the size of the part that decoded.
func TestLoadEmptyOrDamaged(t *testing.T) {
	onElector(t, func(e *elector[*emptypb.Empty]) error {
		store := e.spec.Store
		e.spec.Store = readOnlyStore{store}
		if _, err := e.load(); err != nil {
			return err
		}
		b, err := proto.Marshal(&leaderv1.Saved{Value: make([]byte, e.spec.stateLimit()+1)})
		if err != nil {
			return err
		}
		if err := store.Save(append(b, 0xff)); err != nil {
			return err
		}
		if _, err := e.load(); !errors.Is(err, proto.Error) {
			return fmt.Errorf("damaged record: got %v, want a protobuf error", err)
		}
		return nil
	})
}

// Without HasState the value is ignored, even when it would be too large.
func TestHeartbeatWithoutState(t *testing.T) {
	onElector(t, func(e *elector[*emptypb.Empty]) error {
		hb := &leaderv1.Peer{Kind: leaderv1.Kind_KIND_HEARTBEAT, Term: 1, Value: make([]byte, e.spec.stateLimit()+1)}
		if err := e.handle(proc.Msg[proto.Message]{From: proc.PID{Node: "a"}, Body: hb}); err != nil {
			return err
		}
		if st := e.core.Status(); st.Term != 1 || st.Leader != "a" || st.Version != (core.Version{}) {
			return fmt.Errorf("heartbeat without state: %+v", st)
		}
		return nil
	})
}

// A heartbeat of an elector older than voter sets carries none: its
// receiver takes the state, and keeps its own set.
// Guards I23.
func TestHeartbeatWithoutVoters(t *testing.T) {
	onElector(t, func(e *elector[*emptypb.Empty]) error {
		hb := &leaderv1.Peer{Kind: leaderv1.Kind_KIND_HEARTBEAT, Term: 1, HasState: true, Version: &leaderv1.Version{Term: 1, Seq: 1}}
		if err := e.handle(proc.Msg[proto.Message]{From: proc.PID{Node: "a"}, Body: hb}); err != nil {
			return err
		}
		if v, vs := e.core.Status().Version, e.core.Voters(); v != (core.Version{Term: 1, Seq: 1}) || !slices.Equal(vs, []string{"a", "b", "c"}) {
			return fmt.Errorf("holds %v, voters %q", v, vs)
		}
		return nil
	})
}

// A vote request from outside the voter set, of a node holding no state,
// is dropped: it was started with other first voters. One holding a state
// is answered, as is one from a voter.
// Guards I23.
func TestVoteFromAnotherFirstSet(t *testing.T) {
	onElector(t, func(e *elector[*emptypb.Empty]) error {
		vote := func(from string, v *leaderv1.Version) error {
			return e.handle(proc.Msg[proto.Message]{From: proc.PID{Node: from}, Body: &leaderv1.Peer{Kind: leaderv1.Kind_KIND_VOTE, Term: 1, Version: v}})
		}
		if err := vote("d", &leaderv1.Version{}); err != nil {
			return err
		}
		if st := e.core.Status(); st.Term != 0 || st.Vote != "" {
			return fmt.Errorf("took d's request: %+v", st)
		}
		if err := vote("a", &leaderv1.Version{}); err != nil {
			return err
		}
		if st := e.core.Status(); st.Term != 1 || st.Vote != "a" {
			return fmt.Errorf("a voter's request: %+v", st)
		}
		if !outsider(&leaderv1.Peer{Kind: leaderv1.Kind_KIND_PRE_VOTE}, "d", e.core.Voters()) ||
			outsider(&leaderv1.Peer{Kind: leaderv1.Kind_KIND_PRE_VOTE, Version: &leaderv1.Version{Term: 1}}, "d", e.core.Voters()) ||
			outsider(&leaderv1.Peer{Kind: leaderv1.Kind_KIND_HEARTBEAT}, "d", e.core.Voters()) {
			return errors.New("outsider")
		}
		return nil
	})
}

// A change is asked again only when the leader moved, was not settled, or
// did not answer: any other answer, from this node or another, is final.
// Guards I22.
func TestRetry(t *testing.T) {
	remote := func(err error) error { return &proc.RemoteError{Msg: err.Error()} }
	for _, c := range []struct {
		err  error
		want bool
	}{
		{ErrNotLeader, true},
		{remote(ErrNotLeader), true},
		{errUnsettled, true},
		{remote(errUnsettled), true},
		{proc.ErrNoProc, true},
		{context.DeadlineExceeded, true},
		{ErrLastVoter, false},
		{remote(ErrLastVoter), false},
		{remote(errors.New("leader: the elector answers no *leaderv1.Change")), false},
	} {
		if got := retry(c.err); got != c.want {
			t.Errorf("retry(%v): %t", c.err, got)
		}
	}
}

// standIn runs, on node of c, an elector of cl that answers every Inquire
// with s, after pause.
func standIn(t *testing.T, c *proctest.Cluster, cl Cluster, node string, pause time.Duration, s *leaderv1.Status) {
	t.Helper()
	if _, err := c.Node(node).Spawn(func(p *proc.Process[proto.Message]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			time.Sleep(pause)
			_ = m.Reply(s, nil)
		}
	}, proc.WithName(ElectorName(cl.Name))); err != nil {
		t.Fatal(err)
	}
}

// poll counts a majority of answers past a voter that answers with an
// error first, and returns the newest state's voter set whichever answer
// brings it.
// Guards I19.
func TestPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c", "d", "x")
		cl := Cluster{Name: "poll"}
		standIn(t, c, cl, "a", time.Millisecond, &leaderv1.Status{Term: 2, Version: &leaderv1.Version{Term: 2, Seq: 1}, Voters: []string{"a", "b", "c", "d"}})
		standIn(t, c, cl, "b", 2*time.Millisecond, &leaderv1.Status{Term: 2, Leader: "b", Version: &leaderv1.Version{Term: 2, Seq: 3}, Voters: []string{"a", "b", "c", "x"}})
		standIn(t, c, cl, "c", 3*time.Millisecond, &leaderv1.Status{Term: 1, Leader: "c", Version: &leaderv1.Version{Term: 1}, Voters: []string{"a", "b", "c"}})
		// d runs no elector: its error comes first.
		l, voters, version, err := cl.poll(t.Context(), c.Node("x"), []string{"a", "b", "c", "d"})
		if err != nil || l != "b" || !slices.Equal(voters, []string{"a", "b", "c", "x"}) || version != (core.Version{Term: 2, Seq: 3}) {
			t.Errorf("%q, %q, %v, %v", l, voters, version, err)
		}
	})
}

// A leader that a majority of the voters asked knows of is the one
// believed, though their state holds a newer set: the newer set is asked
// only when no leader is found.
// Guards I19.
func TestBelieved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c", "d", "x")
		cl := Cluster{Name: "believed", Voters: []string{"a", "b", "c"}}
		for _, n := range []string{"a", "b"} {
			standIn(t, c, cl, n, 0, &leaderv1.Status{Term: 2, Leader: "a", Version: &leaderv1.Version{Term: 2, Seq: 1}, Voters: []string{"a", "b", "c", "d"}})
		}
		// Of the newer set, only a and b answer: no majority.
		if l, err := cl.believed(t.Context(), c.Node("x")); err != nil || l != "a" {
			t.Errorf("%q, %v", l, err)
		}
	})
}

// An elector that knows no leader names the voters to ask, whatever set the
// Cluster was first given.
// Guards I19.
func TestBelievedAsksTheElectorsSet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "x")
		cl := Cluster{Name: "moved", Voters: []string{"b"}} // b runs none any more
		standIn(t, c, cl, "a", 0, &leaderv1.Status{Term: 2, Leader: "a", Voters: []string{"a"}})
		standIn(t, c, cl, "x", 0, &leaderv1.Status{Term: 1, Voters: []string{"a"}})
		if l, err := cl.believed(t.Context(), c.Node("x")); err != nil || l != "a" {
			t.Errorf("%q, %v", l, err)
		}
	})
}

// With no answer there is no newer set to ask, and the error says why.
// Guards I19.
func TestBelievedSaysWhyNoneAnswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "x")
		cl := Cluster{Name: "none", Voters: []string{"a"}}
		if l, err := cl.believed(t.Context(), c.Node("x")); l != "" || !errors.Is(err, proc.ErrNoProc) {
			t.Errorf("%q, %v", l, err)
		}
	})
}

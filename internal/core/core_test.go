package core

import (
	"errors"
	"fmt"
	"slices"
	"testing"
)

// net runs electors in memory: step gives one an input and queues what
// it sends, flush delivers the queue in order until it is empty.
type net struct {
	t     *testing.T
	names []string
	es    map[string]*Elector
	store map[string]Saved
	queue []routed
	// The effects of each elector's last step, flush's included, and of
	// all its steps.
	last map[string]Effects
	all  map[string][]Effects
}

type routed struct {
	from string
	env  Envelope
}

func newNet(t *testing.T, n int) *net { return newNetOf(t, n, n) }

// newNetOf runs n electors, the first of which vote at first.
func newNetOf(t *testing.T, n, first int) *net {
	t.Helper()
	nt := &net{t: t, es: map[string]*Elector{}, store: map[string]Saved{}, last: map[string]Effects{}, all: map[string][]Effects{}}
	for i := range n {
		nt.names = append(nt.names, fmt.Sprintf("n%d", i))
	}
	for _, v := range nt.names {
		e, err := New(v, nt.names[:first], Saved{})
		if err != nil {
			t.Fatal(err)
		}
		nt.es[v] = e
	}
	return nt
}

func (n *net) step(v string, in Input) Effects {
	eff := n.es[v].Step(in)
	if eff.Save != nil {
		n.store[v] = *eff.Save
	}
	for _, env := range eff.Send {
		n.queue = append(n.queue, routed{v, env})
	}
	n.last[v] = eff
	n.all[v] = append(n.all[v], eff)
	return eff
}

func (n *net) flush() { n.flushUntil(func() bool { return false }) }

// flushUntil delivers the queue in order until done holds, or it is empty.
func (n *net) flushUntil(done func() bool) {
	for len(n.queue) > 0 && !done() {
		r := n.queue[0]
		n.queue = n.queue[1:]
		n.step(r.env.To, Receive{From: r.from, Msg: r.env.Msg})
	}
}

// ever reports whether some step of v had effects that match.
func (n *net) ever(v string, match func(Effects) bool) bool {
	return slices.ContainsFunc(n.all[v], match)
}

// lapse ends the followers' leases, as their election timers would.
func (n *net) lapse() {
	for _, e := range n.es {
		e.heard = false
	}
}

// drop loses what is queued.
func (n *net) drop() { n.queue = nil }

// elect has v campaign and win, and its singleton start.
func (n *net) elect(v string) *Elector {
	n.t.Helper()
	n.step(v, Fire{ElectionTimer})
	n.flush()
	e := n.es[v]
	if e.role != Leader || e.singleton != Running {
		n.t.Fatalf("%s: %v, singleton %v", v, e.role, e.singleton)
	}
	return e
}

func TestNewRefusesVoters(t *testing.T) {
	for _, vs := range [][]string{nil, {"x", "x", "b"}, {"x", ""}} {
		if _, err := New("x", vs, Saved{}); !errors.Is(err, ErrVoters) {
			t.Errorf("New(x, %q): %v", vs, err)
		}
	}
	if _, err := New("", []string{"a"}, Saved{}); !errors.Is(err, ErrVoters) {
		t.Errorf("New of no node: %v", err)
	}
	if _, err := New("a", []string{"a"}, Saved{Voters: []string{"b", "b"}}); !errors.Is(err, ErrVoters) {
		t.Errorf("New from a Store's voters twice: %v", err)
	}
	e, err := New("b", []string{"c", "b", "a"}, Saved{Term: 4, Vote: "c", Version: Version{3, 2}, Value: []byte("s")})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(e.voters, []string{"a", "b", "c"}) || e.term != 4 || e.vote != "c" || e.version != (Version{3, 2}) || string(e.value) != "s" || e.role != Follower {
		t.Errorf("New: %+v", e)
	}
}

// A Store's voter set is the elector's, whatever the first voters were;
// a node outside the first voters starts outside the set.
func TestNewVoters(t *testing.T) {
	e, err := New("d", []string{"a", "b", "c"}, Saved{Voters: []string{"d", "a"}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(e.Voters(), []string{"a", "d"}) || !e.voting() {
		t.Errorf("from the Store: %q", e.Voters())
	}
	f, err := New("d", []string{"a", "b", "c"}, Saved{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.Voters(), []string{"a", "b", "c"}) || f.voting() || !slices.Equal(f.saved.Voters, f.voters) {
		t.Errorf("first: %q", f.Voters())
	}
}

func TestNames(t *testing.T) {
	for _, c := range []struct{ got, want string }{
		{Leader.String(), "leader"},
		{PreCandidate.String(), "pre-candidate"},
		{Stopping.String(), "stopping"},
		{NotStarted.String(), "not started"},
		{TimeoutNow.String(), "timeout now"},
		{PreVoteReply.String(), "pre-vote reply"},
		{Kind(0).String(), "core.Kind(0)"},
		{Kind(8).String(), "core.Kind(8)"},
		{Role(4).String(), "core.Role(4)"},
	} {
		if c.got != c.want {
			t.Errorf("%q, want %q", c.got, c.want)
		}
	}
	for _, in := range []Input{Receive{}, Fire{}, Checkpoint{}, Exited{}, Resign{}, Change{}} {
		in.input()
	}
}

func TestElectionStartsSingleton(t *testing.T) {
	n := newNet(t, 3)
	n.step("n0", Fire{ElectionTimer})
	if eff := n.last["n0"]; !eff.ResetElection || len(eff.Send) != 2 || eff.Send[0].To != "n1" || eff.Send[1].To != "n2" {
		t.Fatalf("pre-vote: %+v", eff)
	}
	n.flush()
	e := n.es["n0"]
	if st := e.Status(); st != (Status{Role: Leader, Term: 1, Leader: "n0", Vote: "n0", Version: Version{1, 0}, Commit: Version{1, 0}, Singleton: Running}) {
		t.Fatalf("n0: %+v", st)
	}
	for _, f := range []string{"n1", "n2"} {
		if g := n.es[f]; g.leader != "n0" || !g.heard || g.version != (Version{1, 0}) || n.store[f].Term != 1 {
			t.Errorf("%s: leader %q heard %t %v store %+v", f, g.leader, g.heard, g.version, n.store[f])
		}
		if !n.last[f].ResetElection {
			t.Errorf("%s: a heartbeat must restart the election timer", f)
		}
	}
}

func TestSingleVoter(t *testing.T) {
	n := newNet(t, 1)
	eff := n.step("n0", Fire{ElectionTimer})
	if e := n.es["n0"]; e.role != Leader || e.term != 1 || eff.Start == nil || eff.Commit != (Version{1, 0}) || eff.Save == nil {
		t.Fatalf("%+v, %v", eff, e.role)
	}
	eff = n.step("n0", Checkpoint{Term: 1, Value: []byte("a")})
	if eff.Checkpointed != (Version{1, 1}) || eff.Commit != (Version{1, 1}) || len(eff.Send) != 0 {
		t.Fatalf("checkpoint: %+v", eff)
	}
}

// Guards I09, I23.
func TestIgnored(t *testing.T) {
	n := newNet(t, 3)
	e := n.es["n1"]
	vote := Message{Kind: Vote, Term: 5}
	if eff := n.step("n1", Receive{From: "n1", Msg: vote}); len(eff.Send) != 0 || e.term != 0 {
		t.Errorf("from itself: %+v, term %d", eff, e.term)
	}
	// Answers count only from voters: a node outside the set's are dropped.
	for _, m := range []Message{{Kind: PreVoteReply, Term: 5, Granted: true}, {Kind: VoteReply, Term: 5, Granted: true}, {Kind: Ack, Term: 5}} {
		if eff := n.step("n1", Receive{From: "n9", Msg: m}); len(eff.Send) != 0 || e.term != 0 {
			t.Errorf("%v from n9: %+v, term %d", m.Kind, eff, e.term)
		}
	}
	l := n.elect("n0")
	// A follower that heard its leader, and the leader, ignore a request for
	// a vote or a pre-vote, and its term; a hand-over's a follower takes.
	for _, m := range []Message{vote, {Kind: PreVote, Term: 5}} {
		if eff := n.step("n1", Receive{From: "n2", Msg: m}); len(eff.Send) != 0 || e.term != 1 {
			t.Errorf("leased %v: %+v, term %d", m.Kind, eff, e.term)
		}
		if eff := n.step("n0", Receive{From: "n2", Msg: m}); len(eff.Send) != 0 || l.term != 1 || l.role != Leader {
			t.Errorf("%v to the leader: %+v, term %d", m.Kind, eff, l.term)
		}
	}
	if eff := n.step("n1", Receive{From: "n2", Msg: Message{Kind: Vote, Term: 5, Transfer: true, Version: Version{1, 0}}}); len(eff.Send) != 1 || !eff.Send[0].Msg.Granted || e.term != 5 {
		t.Errorf("transfer: %+v, term %d", eff, e.term)
	}
}

func TestLeaderIgnoresHeartbeatOfItsTerm(t *testing.T) {
	n := newNet(t, 3)
	e := n.elect("n0")
	if eff := n.step("n0", Receive{From: "n1", Msg: Message{Kind: Heartbeat, Term: 1}}); len(eff.Send) != 0 || e.role != Leader {
		t.Errorf("%+v, %v", eff, e.role)
	}
}

func TestStaleHeartbeatIsAnswered(t *testing.T) {
	n := newNet(t, 3)
	n.elect("n0")
	eff := n.step("n1", Receive{From: "n2", Msg: Message{Kind: Heartbeat, Term: 0}})
	if len(eff.Send) != 1 || eff.Send[0].Msg.Kind != Ack || eff.Send[0].Msg.Term != 1 || eff.ResetElection {
		t.Errorf("%+v", eff)
	}
}

func TestRefusals(t *testing.T) {
	n := newNet(t, 3)
	if eff := n.step("n0", Resign{}); !eff.NotLeader {
		t.Errorf("resign of a follower: %+v", eff)
	}
	if eff := n.step("n0", Checkpoint{Term: 0}); !eff.NotLeader || eff.Checkpointed != (Version{}) {
		t.Errorf("checkpoint of a follower: %+v", eff)
	}
	e := n.elect("n0")
	if eff := n.step("n0", Checkpoint{Term: 2}); !eff.NotLeader {
		t.Errorf("checkpoint of another term: %+v", eff)
	}
	if eff := n.step("n0", Exited{Term: 7}); eff.Demoted || e.singleton != Running {
		t.Errorf("exit of another term's singleton: %+v", eff)
	}
	eff := n.step("n0", Checkpoint{Term: 1, Value: []byte("x")})
	if eff.NotLeader || eff.Checkpointed != (Version{1, 1}) || eff.Save == nil || len(eff.Send) != 2 || !eff.Send[0].Msg.HasState {
		t.Errorf("checkpoint: %+v", eff)
	}
	n.flush()
	if !n.ever("n0", func(eff Effects) bool { return eff.Commit == Version{1, 1} }) || e.commit != (Version{1, 1}) {
		t.Errorf("commit: %v", e.commit)
	}
}

// Guards I10.
func TestResign(t *testing.T) {
	n := newNet(t, 3)
	e := n.elect("n0")
	eff := n.step("n0", Resign{})
	if !eff.Stop || eff.HandOver || e.singleton != Stopping || !e.resigning {
		t.Fatalf("resign: %+v", eff)
	}
	if eff := n.step("n0", Resign{}); eff.Stop || eff.NotLeader || eff.HandOver {
		t.Errorf("resign again: %+v", eff)
	}
	// The singleton saves on its way out, and exits.
	if eff := n.step("n0", Checkpoint{Term: 1, Value: []byte("last")}); eff.Checkpointed != (Version{1, 1}) {
		t.Errorf("checkpoint while stopping: %+v", eff)
	}
	n.flush()
	if eff := n.step("n0", Exited{Term: 1}); !eff.HandOver || e.singleton != Stopped {
		t.Fatalf("exit: %+v", eff)
	}
	eff = n.step("n0", Fire{HeartbeatTimer})
	if got := eff.Send[len(eff.Send)-1]; got.To != "n1" || got.Msg.Kind != TimeoutNow {
		t.Fatalf("hand-over: %+v", eff.Send)
	}
	n.flush()
	if f := n.es["n1"]; f.role != Leader || f.term != 2 || string(f.value) != "last" || e.role != Follower || !n.ever("n0", func(eff Effects) bool { return eff.Demoted }) {
		t.Errorf("n1 %v term %d %q; n0 %v", f.role, f.term, f.value, e.role)
	}
}

// Guards I10.
func TestTimeoutNowToPreCandidate(t *testing.T) {
	n := newNet(t, 3)
	n.elect("n0")
	f := n.es["n1"]
	n.step("n1", Fire{ElectionTimer})
	n.drop()
	if f.role != PreCandidate {
		t.Fatalf("n1: %v", f.role)
	}
	n.step("n1", Receive{From: "n0", Msg: Message{Kind: TimeoutNow, Term: 1}})
	if f.role != Candidate || f.term != 2 {
		t.Errorf("n1: %v, term %d", f.role, f.term)
	}
}

// Guards I04.
func TestResignBeforeCommit(t *testing.T) {
	n := newNet(t, 3)
	n.step("n0", Fire{ElectionTimer})
	n.flush()
	n.step("n0", Fire{ElectionTimer}) // a quorum check: n1 and n2 acked
	n.step("n0", Fire{ElectionTimer}) // nobody since: n0 steps down
	n.lapse()
	e := n.es["n1"]
	n.step("n1", Fire{ElectionTimer})
	// n1 leads term 2; its heartbeats are lost, so nothing commits.
	n.flushUntil(func() bool { return e.role == Leader })
	n.drop()
	if e.role != Leader || e.singleton != NotStarted {
		t.Fatalf("n1: %v %v", e.role, e.singleton)
	}
	if eff := n.step("n1", Resign{}); !eff.HandOver || eff.Stop || e.singleton != Stopped {
		t.Errorf("resign: %+v", eff)
	}
	// Committed now, the singleton does not start.
	n.step("n1", Fire{HeartbeatTimer})
	n.flush()
	if n.last["n1"].Start != nil || e.singleton != Stopped {
		t.Errorf("started after Resign: %+v", n.last["n1"])
	}
	// No hand-over in time: n1 steps down, and backs off.
	if eff := n.step("n1", Fire{HandOverTimer}); !eff.Demoted || eff.Backoff != 1 || !e.backoff {
		t.Errorf("hand-over timer: %+v", eff)
	}
}

// Guards I07, I11.
func TestBackoff(t *testing.T) {
	n := newNet(t, 3)
	n.elect("n0")
	for i := 1; i <= 3; i++ {
		eff := n.step("n0", Exited{Term: n.es["n0"].term})
		if !eff.Demoted || eff.Stop || eff.Backoff != i {
			t.Fatalf("failure %d: %+v", i, eff)
		}
		// Backing off, its timer does not campaign; then it does.
		n.es["n0"].heard = true
		if eff := n.step("n0", Fire{ElectionTimer}); len(eff.Send) != 0 || n.es["n0"].heard {
			t.Fatalf("backing off: %+v", eff)
		}
		n.step("n0", Fire{BackoffTimer})
		n.lapse()
		n.elect("n0")
	}
	// Deposed with its singleton running, it starts counting again.
	n.step("n0", Fire{ElectionTimer})
	if eff := n.step("n0", Fire{ElectionTimer}); !eff.Demoted || eff.Backoff != 0 {
		t.Fatalf("quorum lost: %+v", eff)
	}
	n.lapse()
	n.elect("n0")
	if eff := n.step("n0", Exited{Term: n.es["n0"].term}); eff.Backoff != 1 {
		t.Errorf("after a deposition: %+v", eff)
	}
	// A singleton stopped for a hand-over ended well too.
	n.step("n0", Fire{BackoffTimer})
	n.lapse()
	n.elect("n0")
	n.step("n0", Resign{})
	n.step("n0", Exited{Term: n.es["n0"].term})
	n.step("n0", Fire{HandOverTimer})
	n.step("n0", Fire{BackoffTimer})
	n.lapse()
	n.elect("n0")
	if eff := n.step("n0", Exited{Term: n.es["n0"].term}); eff.Backoff != 1 {
		t.Errorf("after a hand-over: %+v", eff)
	}
}

// The elector keeps copies of the values it is given.
func TestValuesAreCopied(t *testing.T) {
	buf := []byte("s0")
	e, err := New("n0", []string{"n0"}, Saved{Term: 1, Version: Version{1, 0}, Value: buf})
	if err != nil {
		t.Fatal(err)
	}
	buf[1] = 'X'
	if string(e.value) != "s0" || string(e.saved.Value) != "s0" {
		t.Errorf("loaded: %q, saved %q", e.value, e.saved.Value)
	}
	e.Step(Fire{ElectionTimer})
	buf = []byte("s1")
	e.Step(Checkpoint{Term: 2, Value: buf})
	buf[1] = 'X'
	if string(e.value) != "s1" || string(e.saved.Value) != "s1" {
		t.Errorf("leader: %q, saved %q", e.value, e.saved.Value)
	}

	f, err := New("n1", []string{"n0", "n1", "n2"}, Saved{})
	if err != nil {
		t.Fatal(err)
	}
	buf = []byte("s2")
	f.Step(Receive{From: "n0", Msg: Message{Kind: Heartbeat, Term: 1, HasState: true, Version: Version{1, 0}, Value: buf}})
	buf[1] = 'X'
	if string(f.value) != "s2" {
		t.Errorf("follower: %q", f.value)
	}
}

// Guards I01, I08.
func TestStalePreVoteReply(t *testing.T) {
	e, err := New("n0", []string{"n0", "n1", "n2"}, Saved{Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	e.Step(Fire{ElectionTimer})
	e.Step(Receive{From: "n1", Msg: Message{Kind: PreVoteReply, Term: 0, Granted: true}})
	if e.role != PreCandidate || len(e.preVotes) != 1 {
		t.Fatalf("an earlier term's grant counted: %v, %v", e.role, keys(e.preVotes))
	}
	e.Step(Receive{From: "n1", Msg: Message{Kind: PreVoteReply, Term: 1, Granted: true}})
	if e.role != Candidate || e.term != 2 {
		t.Errorf("%v, term %d", e.role, e.term)
	}
}

// Guards I01.
func TestStaleVoteReply(t *testing.T) {
	e, err := New("n0", []string{"n0", "n1", "n2"}, Saved{Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	e.Step(Fire{ElectionTimer})
	e.Step(Receive{From: "n1", Msg: Message{Kind: PreVoteReply, Term: 1, Granted: true}})
	if e.role != Candidate || e.term != 2 {
		t.Fatalf("%v, term %d", e.role, e.term)
	}
	// n1's vote in term 1, delivered late, is not one in term 2.
	e.Step(Receive{From: "n1", Msg: Message{Kind: VoteReply, Term: 1, Granted: true}})
	if e.role != Candidate || len(e.votes) != 1 {
		t.Fatalf("an earlier term's vote counted: %v, %v", e.role, keys(e.votes))
	}
	e.Step(Receive{From: "n1", Msg: Message{Kind: VoteReply, Term: 2, Granted: true}})
	if e.role != Leader {
		t.Errorf("%v", e.role)
	}
	// Votes after the election count for nothing: a leader is not elected
	// again.
	for _, from := range []string{"n2", "n1"} {
		if eff := e.Step(Receive{From: from, Msg: Message{Kind: VoteReply, Term: 2, Granted: true}}); len(eff.Send) != 0 || len(e.votes) != 0 {
			t.Errorf("%s's vote after the election: %+v, votes %v", from, eff, keys(e.votes))
		}
	}
}

// A leader that heard from no majority since its last quorum check steps
// down, and its singleton is told to stop.
// Guards I07.
func TestDeposedLeaderStopsSingleton(t *testing.T) {
	n := newNet(t, 3)
	n.elect("n0")
	if eff := n.step("n0", Fire{ElectionTimer}); eff.Demoted {
		t.Fatalf("the acks of the election not counted: %+v", eff)
	}
	if eff := n.step("n0", Fire{ElectionTimer}); !eff.Demoted || !eff.Stop || n.es["n0"].role != Follower {
		t.Errorf("no acks since: %+v, %v", eff, n.es["n0"].role)
	}
}

// Guards I03.
func TestVersionOrder(t *testing.T) {
	for _, c := range []struct {
		v, o         Version
		newer, least bool
	}{
		{Version{2, 0}, Version{1, 5}, true, true},
		{Version{1, 5}, Version{2, 0}, false, false},
		{Version{1, 2}, Version{1, 1}, true, true},
		{Version{1, 1}, Version{1, 1}, false, true},
		{Version{1, 1}, Version{1, 2}, false, false},
	} {
		if c.v.Newer(c.o) != c.newer || c.v.AtLeast(c.o) != c.least {
			t.Errorf("%v against %v: newer %v, at least %v", c.v, c.o, c.v.Newer(c.o), c.v.AtLeast(c.o))
		}
	}
}

// candidate is n0 of three voters, campaigning in term 2.
func candidate(t *testing.T) *Elector {
	t.Helper()
	e, err := New("n0", []string{"n0", "n1", "n2"}, Saved{Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	e.Step(Fire{ElectionTimer})
	e.Step(Receive{From: "n1", Msg: Message{Kind: PreVoteReply, Term: 1, Granted: true}})
	if e.role != Candidate || e.term != 2 {
		t.Fatalf("%v, term %d", e.role, e.term)
	}
	return e
}

// A vote denied in the candidate's own term is not counted.
// Guards I01.
func TestDeniedVote(t *testing.T) {
	e := candidate(t)
	e.Step(Receive{From: "n1", Msg: Message{Kind: VoteReply, Term: 2}})
	if e.role != Candidate || len(e.votes) != 1 {
		t.Errorf("a denied vote counted: %v, %v", e.role, keys(e.votes))
	}
}

// An ack of an earlier term does not count toward the quorum check.
// Guards I07.
func TestStaleAck(t *testing.T) {
	n := newNet(t, 3)
	e := n.elect("n0")
	n.step("n0", Fire{ElectionTimer}) // a quorum check: the election's acks
	n.step("n0", Receive{From: "n1", Msg: Message{Kind: Ack, Term: 0}})
	n.step("n0", Fire{ElectionTimer})
	if e.role == Leader {
		t.Error("kept by a stale ack")
	}
}

// A TimeoutNow of an earlier term is ignored, and so is one to a
// candidate.
// Guards I10.
func TestTimeoutNowIgnored(t *testing.T) {
	n := newNet(t, 3)
	n.elect("n0")
	f := n.es["n1"]
	n.step("n1", Receive{From: "n0", Msg: Message{Kind: TimeoutNow, Term: 0}})
	if f.role != Follower || f.term != 1 {
		t.Errorf("a stale TimeoutNow: %v, term %d", f.role, f.term)
	}
	c := candidate(t)
	c.Step(Receive{From: "n1", Msg: Message{Kind: TimeoutNow, Term: 2}})
	if c.role != Candidate || c.term != 2 {
		t.Errorf("a candidate's TimeoutNow: %v, term %d", c.role, c.term)
	}
}

// The election timer restarts when a vote is granted, a pre-vote round or
// a campaign begins, and an election is won.
// Guards I20.
func TestElectionTimerRestarts(t *testing.T) {
	e, err := New("n0", []string{"n0", "n1", "n2"}, Saved{Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	if eff := e.Step(Receive{From: "n1", Msg: Message{Kind: Vote, Term: 1}}); !eff.ResetElection || e.vote != "n1" {
		t.Errorf("a vote granted: %+v", eff)
	}
	f, err := New("n0", []string{"n0", "n1", "n2"}, Saved{Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	if eff := f.Step(Fire{ElectionTimer}); !eff.ResetElection || f.role != PreCandidate {
		t.Errorf("a pre-vote round: %+v", eff)
	}
	if eff := f.Step(Receive{From: "n1", Msg: Message{Kind: PreVoteReply, Term: 1, Granted: true}}); !eff.ResetElection || f.role != Candidate {
		t.Errorf("a campaign: %+v", eff)
	}
	c := candidate(t)
	if eff := c.Step(Receive{From: "n1", Msg: Message{Kind: VoteReply, Term: 2, Granted: true}}); !eff.ResetElection || c.role != Leader {
		t.Errorf("an election won: %+v", eff)
	}
}

// A voter backing off after its singleton failed, told to campaign by the
// next leader, campaigns again when its election timer fires.
// Guards I11.
func TestCandidateBackingOff(t *testing.T) {
	n := newNet(t, 3)
	n.elect("n1")
	n.step("n1", Exited{Term: 1})
	n.lapse()
	n.elect("n0")
	f := n.es["n1"]
	n.step("n1", Receive{From: "n0", Msg: Message{Kind: TimeoutNow, Term: 2}})
	n.drop()
	if f.role != Candidate || !f.backoff {
		t.Fatalf("n1: %v, backing off %v", f.role, f.backoff)
	}
	n.step("n1", Fire{ElectionTimer})
	if f.role != PreCandidate {
		t.Errorf("n1: %v", f.role)
	}
}

// A resigning leader steps down only once its singleton stopped, and its
// singleton then checkpoints no more.
// Guards I10.
func TestHandOverWaitsForTheSingleton(t *testing.T) {
	n := newNet(t, 3)
	e := n.elect("n0")
	n.step("n0", Resign{})
	if n.step("n0", Fire{HandOverTimer}); e.role != Leader {
		t.Fatalf("stepped down while its singleton stops: %v", e.role)
	}
	n.step("n0", Exited{Term: 1})
	if eff := n.step("n0", Checkpoint{Term: 1, Value: []byte("late")}); !eff.NotLeader {
		t.Errorf("a checkpoint once stopped: %+v", eff)
	}
	if n.step("n0", Fire{HandOverTimer}); e.role == Leader {
		t.Errorf("leads on")
	}
}

// TestChangeAddsVoter: the leader adds a node, which takes the new set from
// its heartbeat, votes from then on, and counts toward the majority.
// Guards I22, I23.
func TestChangeAddsVoter(t *testing.T) {
	n := newNetOf(t, 4, 3)
	d := n.es["n3"]
	if n.step("n3", Fire{ElectionTimer}); d.role != Follower || len(n.queue) != 0 {
		t.Fatalf("a node outside the set campaigned: %v, %+v", d.role, n.queue)
	}
	e := n.elect("n0")
	eff := n.step("n0", Change{Voters: []string{"n3", "n0", "n1", "n2"}})
	if eff.Changed != (Version{1, 1}) || eff.Save == nil || !slices.Equal(eff.Save.Voters, []string{"n0", "n1", "n2", "n3"}) || len(eff.Send) != 3 {
		t.Fatalf("change: %+v", eff)
	}
	if hb := eff.Send[2]; hb.To != "n3" || !hb.Msg.HasState || !slices.Equal(hb.Msg.Voters, e.voters) {
		t.Errorf("heartbeat to n3: %+v", hb)
	}
	// Until a majority of the four holds it, the next change waits.
	if eff := n.step("n0", Change{Voters: []string{"n0", "n1", "n2"}}); !eff.Unsettled {
		t.Errorf("a change while one is under way: %+v", eff)
	}
	n.flush()
	if e.commit != (Version{1, 1}) || !slices.Equal(d.Voters(), e.voters) || !d.voting() || n.store["n3"].Voters == nil {
		t.Fatalf("commit %v; n3 holds %q", e.commit, d.Voters())
	}
	// n3 votes: elected with the votes of three of the four.
	n.drop()
	n.lapse()
	delete(n.es, "n0")
	n.step("n3", Fire{ElectionTimer})
	n.queue = slices.DeleteFunc(n.queue, func(r routed) bool { return r.env.To == "n0" })
	for len(n.queue) > 0 {
		r := n.queue[0]
		n.queue = n.queue[1:]
		if r.env.To != "n0" {
			n.step(r.env.To, Receive{From: r.from, Msg: r.env.Msg})
		}
	}
	if d.role != Leader || d.term != 2 || d.singleton != Running {
		t.Errorf("n3: %v term %d, singleton %v", d.role, d.term, d.singleton)
	}
}

// TestChangeRemovesVoter: the leader removes a voter; a majority of the
// rest commits it, and the removed voter's acks count no more.
// Guards I23.
func TestChangeRemovesVoter(t *testing.T) {
	n := newNet(t, 3)
	e := n.elect("n0")
	if eff := n.step("n0", Change{Voters: []string{"n0", "n1"}}); eff.Changed != (Version{1, 1}) || len(eff.Send) != 1 || eff.Send[0].To != "n1" {
		t.Fatalf("change: %+v", eff)
	}
	if !slices.Equal(keys(e.acked), []string{"n1"}) {
		t.Errorf("acked from outside the set kept: %q", keys(e.acked))
	}
	n.flush()
	if e.commit != (Version{1, 1}) || !slices.Equal(e.voters, []string{"n0", "n1"}) {
		t.Fatalf("commit %v, voters %q", e.commit, e.voters)
	}
	// An ack from n2, outside the set now, keeps no quorum.
	n.step("n0", Fire{ElectionTimer}) // a quorum check: n1 acked
	n.step("n0", Receive{From: "n2", Msg: Message{Kind: Ack, Term: 1, Version: Version{1, 0}}})
	if n.step("n0", Fire{ElectionTimer}); e.role == Leader {
		t.Error("kept by an ack from outside the set")
	}
}

// TestChangeRefusals: a change is taken from a leader settled in its term,
// one voter apart, and keeping the leader.
// Guards I21, I22.
func TestChangeRefusals(t *testing.T) {
	n := newNetOf(t, 4, 3)
	if eff := n.step("n0", Change{Voters: []string{"n0", "n1", "n2", "n3"}}); !eff.NotLeader || eff.Changed != (Version{}) {
		t.Errorf("a follower's: %+v", eff)
	}
	e := n.es["n0"]
	n.step("n0", Fire{ElectionTimer})
	n.flushUntil(func() bool { return e.role == Leader })
	n.drop()
	if eff := n.step("n0", Change{Voters: []string{"n0", "n1", "n2", "n3"}}); !eff.Unsettled {
		t.Errorf("before a majority holds the state of its term: %+v", eff)
	}
	n.step("n0", Fire{HeartbeatTimer})
	n.flush()
	for _, vs := range [][]string{
		{"n0", "n1", "n2"},       // the set it is
		{"n0", "n1", "n3"},       // two apart
		{"n1", "n2"},             // without the leader
		{"n0", "n1", "n2", "n2"}, // a voter twice
		{"n0", "n1", "n2", ""},   // an empty one
	} {
		if eff := n.step("n0", Change{Voters: vs}); !eff.Invalid || eff.Changed != (Version{}) || eff.Save != nil || len(eff.Send) != 0 {
			t.Errorf("Change(%q): %+v", vs, eff)
		}
	}
	n.step("n0", Resign{})
	if eff := n.step("n0", Change{Voters: []string{"n0", "n1", "n2", "n3"}}); !eff.NotLeader {
		t.Errorf("while handing over: %+v", eff)
	}
}

// A heartbeat's set, newer state and all, is taken; an older one is not.
// Guards I23.
func TestHeartbeatCarriesVoters(t *testing.T) {
	e, err := New("n1", []string{"n0", "n1", "n2"}, Saved{Term: 2, Version: Version{2, 3}})
	if err != nil {
		t.Fatal(err)
	}
	e.Step(Receive{From: "n0", Msg: Message{Kind: Heartbeat, Term: 2, HasState: true, Version: Version{2, 2}, Voters: []string{"n0"}}})
	if !slices.Equal(e.Voters(), []string{"n0", "n1", "n2"}) {
		t.Errorf("an older state's set: %q", e.Voters())
	}
	vs := []string{"n0", "n9"}
	eff := e.Step(Receive{From: "n0", Msg: Message{Kind: Heartbeat, Term: 2, HasState: true, Version: Version{2, 4}, Voters: vs}})
	vs[1] = "changed"
	if !slices.Equal(e.Voters(), []string{"n0", "n9"}) || eff.Save == nil || !slices.Equal(eff.Save.Voters, []string{"n0", "n9"}) || e.voting() {
		t.Errorf("a newer state's set: %q, %+v", e.Voters(), eff.Save)
	}
	// Out of the set, it neither campaigns nor takes a TimeoutNow.
	if eff := e.Step(Fire{ElectionTimer}); len(eff.Send) != 0 || e.role != Follower {
		t.Errorf("campaigned: %+v", eff)
	}
	if eff := e.Step(Receive{From: "n0", Msg: Message{Kind: TimeoutNow, Term: 2}}); len(eff.Send) != 0 || e.role != Follower {
		t.Errorf("took a TimeoutNow: %+v", eff)
	}
}

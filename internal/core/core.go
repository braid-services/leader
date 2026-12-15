// Package core is the election of braid.services/leader as a pure state
// machine: one voter's elector, which Step takes from one state to the
// next on an input, saying what to do as Effects. It reads no clock, does
// no I/O, starts no goroutine and iterates no map where order shows, so a
// step depends on the state and the input alone.
//
// spec/election.qnt is its model, transition for transition and field for
// field but fails, which only times the backoff; the conformance test
// replays the model's traces against it, comparing every voter's state
// after each step.
package core

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
)

// Version orders states: the term of the leader that wrote one, and its
// checkpoint in that term, 0 being the state the leader was elected with.
type Version struct {
	Term uint64
	Seq  uint64
}

// Newer reports whether v is a later version than o.
func (v Version) Newer(o Version) bool {
	return v.Term > o.Term || v.Term == o.Term && v.Seq > o.Seq
}

// AtLeast reports whether v is o or later.
func (v Version) AtLeast(o Version) bool { return !o.Newer(v) }

func later(a, b Version) Version {
	if a.Newer(b) {
		return a
	}
	return b
}

// Role is where a voter stands in the election.
type Role uint8

// The roles.
const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string { return enumName(r, "follower", "pre-candidate", "candidate", "leader") }

// enumName is the name of x in names, or x's number for one it does not know.
func enumName[T ~uint8](x T, names ...string) string {
	if int(x) < len(names) && names[x] != "" {
		return names[x]
	}
	return fmt.Sprintf("%T(%d)", x, x)
}

// Singleton is the state of a leader's singleton.
type Singleton uint8

// The singleton's states.
const (
	// NotStarted: no majority holds the leader's state yet, or this voter
	// does not lead.
	NotStarted Singleton = iota
	Running
	// Stopping: told to stop for a hand-over, and not yet exited.
	Stopping
	Stopped
)

func (s Singleton) String() string {
	return enumName(s, "not started", "running", "stopping", "stopped")
}

// Kind is a message's kind.
type Kind uint8

// The messages between electors.
const (
	PreVote Kind = iota + 1
	PreVoteReply
	Vote
	VoteReply
	Heartbeat
	Ack
	TimeoutNow
)

func (k Kind) String() string {
	return enumName(k, "", "pre-vote", "pre-vote reply", "vote", "vote reply", "heartbeat", "ack", "timeout now")
}

// Message is what one elector sends another. Term is always its sender's
// term; a pre-vote is asked for the term after it.
type Message struct {
	Kind     Kind
	Term     uint64
	Granted  bool     // a reply's
	Transfer bool     // a vote request after a TimeoutNow, which no lease holds back
	HasState bool     // a heartbeat carrying the state
	Version  Version  // a request's and a heartbeat's state, an ack's holding
	Value    []byte   // a heartbeat's state
	Voters   []string // a heartbeat's state's voter set, sorted
}

// Saved is what a voter's Store holds. Voters is the voter set of the
// state, sorted; nil in a Store that never held one, which New takes as
// its first voters.
type Saved struct {
	Term    uint64
	Vote    string
	Version Version
	Value   []byte
	Voters  []string
}

// Envelope is a message and the voter it goes to.
type Envelope struct {
	To  string
	Msg Message
}

// Timer names a timer the shell runs, which fires as an input.
type Timer uint8

// The timers.
const (
	// ElectionTimer runs all the time: it fires a random time between the
	// election timeout and twice it after it last fired, or after the shell
	// restarted it (Effects.ResetElection). A leader's fires at the election
	// timeout itself, so that its quorum check deposes it within two.
	ElectionTimer Timer = iota + 1
	// HeartbeatTimer fires every heartbeat interval.
	HeartbeatTimer
	// HandOverTimer fires once, a while after Effects.HandOver.
	HandOverTimer
	// BackoffTimer fires once, a while after Effects.Backoff.
	BackoffTimer
)

// Input is what a step takes: Receive, Fire, Checkpoint, Exited, Resign or
// Change.
type Input interface{ input() }

// Receive is a message from another voter.
type Receive struct {
	From string
	Msg  Message
}

// Fire is a timer that fired.
type Fire struct{ Timer Timer }

// Checkpoint is the singleton of Term saving its state. Step copies Value.
type Checkpoint struct {
	Term  uint64
	Value []byte
}

// Exited is the singleton started for Term ending, whatever the cause.
type Exited struct{ Term uint64 }

// Resign asks the leader to hand over.
type Resign struct{}

// Change asks the leader to make Voters the voter set: the set with one
// voter added, or with one other than the leader removed. Step copies
// Voters.
type Change struct{ Voters []string }

func (Receive) input()    {}
func (Fire) input()       {}
func (Checkpoint) input() {}
func (Exited) input()     {}
func (Resign) input()     {}
func (Change) input()     {}

// Start says to start the singleton of Term from Value.
type Start struct {
	Term  uint64
	Value []byte
}

// Effects is what a step says to do, in this order: Save before anything
// that tells of it goes out. Its byte slices are the elector's: read them,
// and change none.
type Effects struct {
	// Save, if set, is what the Store must hold before the rest is done.
	Save *Saved
	// Send is the messages to send, in order.
	Send []Envelope
	// Start, if set, starts the singleton.
	Start *Start
	// Stop says the singleton must stop.
	Stop bool
	// Demoted says this voter stopped leading: the checkpoints not yet
	// committed fail, and a Resign under way is done.
	Demoted bool
	// Commit, if not zero, is the newest version a majority holds: the
	// checkpoints up to it are committed.
	Commit Version
	// Checkpointed is the version a Checkpoint input was given.
	Checkpointed Version
	// NotLeader says a Checkpoint, Resign or Change input was refused:
	// this voter does not lead, or not in the checkpoint's term, or, for a
	// Checkpoint, its singleton neither runs nor is stopping, or, for a
	// Change, it is handing over.
	NotLeader bool
	// Changed is the version a Change input gave the voter set: committed
	// once Commit reaches it.
	Changed Version
	// Unsettled says a Change input was refused for now: no majority holds
	// a state of the leader's term yet, or its last change.
	Unsettled bool
	// Invalid says a Change input was refused: its set is not one voter
	// apart from the voter set, leaves the leader out, or names a voter
	// twice or an empty one.
	Invalid bool
	// ResetElection restarts the election timer.
	ResetElection bool
	// HandOver starts the hand-over timer.
	HandOver bool
	// Backoff, if not zero, starts the backoff timer: the number of
	// singletons that failed in a row, to lengthen it with, up to a cap of
	// the shell's.
	Backoff int
}

type set map[string]struct{}

func (s set) add(v string) { s[v] = struct{}{} }

// Elector is one node's elector, a voter or not. Its zero value is not
// usable: see New.
type Elector struct {
	self   string
	voters []string // the voter set of the state it holds, sorted

	term      uint64
	vote      string // "" for none
	role      Role
	leader    string // the leader of term it follows, or ""
	heard     bool   // a follower heard its leader since its election timer last fired
	backoff   bool   // it campaigns only once the backoff has elapsed
	version   Version
	value     []byte
	preVotes  set
	votes     set
	holds     map[string]Version // a leader's: the newest version each voter's acks say it holds
	acked     set                // a leader's: the voters heard from since its last quorum check
	commit    Version            // a leader's: the newest version of its term a majority holds
	singleton Singleton
	resigning bool
	changed   Version // a leader's: the version of its last change to the voter set in its term
	saved     Saved
	fails     int // singletons that failed in a row: none ended otherwise since

	out Effects
}

// Status is what an elector believes, for the shell to act on and report.
type Status struct {
	Role      Role
	Term      uint64
	Leader    string // the leader of Term it follows or is, or ""
	Vote      string // whom it voted for in Term, or ""
	Version   Version
	Commit    Version // a leader's: the newest version of its term a majority holds
	Singleton Singleton
}

// Status reports what e believes.
func (e *Elector) Status() Status {
	return Status{Role: e.role, Term: e.term, Leader: e.leader, Vote: e.vote, Version: e.version, Commit: e.commit, Singleton: e.singleton}
}

// Voters is the voter set of the state e holds, sorted.
func (e *Elector) Voters() []string { return slices.Clone(e.voters) }

// ErrVoters is New's error for a set of voters it cannot use.
var ErrVoters = errors.New("leader: voters must name each voter once, and nothing empty")

// SortedVoters returns the sorted set of names and reports whether it is
// nonempty and the input has no duplicates or empty names.
func SortedVoters(names []string) ([]string, bool) {
	vs := slices.Compact(slices.Sorted(slices.Values(names)))
	return vs, len(vs) > 0 && vs[0] != "" && len(vs) == len(names)
}

// New returns the elector of node self, from what its Store holds: a
// follower. Its voter set is the Store's, or first if the Store holds none;
// a node outside its voter set neither campaigns nor counts in a majority,
// until it holds a state whose voter set has it.
func New(self string, first []string, saved Saved) (*Elector, error) {
	vs, ok := SortedVoters(first)
	if !ok || self == "" {
		return nil, fmt.Errorf("%w: %q", ErrVoters, first)
	}
	if saved.Voters != nil {
		if vs, ok = SortedVoters(saved.Voters); !ok {
			return nil, fmt.Errorf("%w: the Store's %q", ErrVoters, saved.Voters)
		}
	}
	saved.Value, saved.Voters = bytes.Clone(saved.Value), vs
	e := &Elector{self: self, voters: vs, saved: saved}
	e.term, e.vote, e.version, e.value = saved.Term, saved.Vote, saved.Version, saved.Value
	e.reset()
	return e, nil
}

// reset clears what a leader or a campaign held.
func (e *Elector) reset() {
	e.role, e.leader, e.heard = Follower, "", false
	e.preVotes, e.votes, e.acked = set{}, set{}, set{}
	e.holds = make(map[string]Version, len(e.voters))
	e.commit, e.singleton, e.resigning, e.changed = Version{}, NotStarted, false, Version{}
}

// Step takes e to its next state on in, and says what to do.
func (e *Elector) Step(in Input) Effects {
	e.out = Effects{}
	switch in := in.(type) {
	case Receive:
		e.deliver(in.From, in.Msg)
	case Fire:
		e.fire(in.Timer)
	case Checkpoint:
		e.checkpoint(in)
	case Exited:
		e.exited(in.Term)
	case Resign:
		e.resign()
	case Change:
		e.change(in.Voters)
	}
	e.persist()
	out := e.out
	e.out = Effects{}
	return out
}

// persist saves the term, the vote and the state when they changed; a
// version stamps one value and one voter set.
func (e *Elector) persist() {
	now := Saved{Term: e.term, Vote: e.vote, Version: e.version, Value: e.value, Voters: e.voters}
	if now.Term != e.saved.Term || now.Vote != e.saved.Vote || now.Version != e.saved.Version {
		e.saved = now
		e.out.Save = &now
	}
}

func (e *Elector) majority() int { return len(e.voters)/2 + 1 }

// voting reports whether e is among the voters of the state it holds.
func (e *Elector) voting() bool { return slices.Contains(e.voters, e.self) }

func (e *Elector) send(to string, m Message) {
	e.out.Send = append(e.out.Send, Envelope{To: to, Msg: m})
}

// others are the voters but this one, in order.
func (e *Elector) others(yield func(string) bool) {
	for _, v := range e.voters {
		if v != e.self && !yield(v) {
			return
		}
	}
}

// stepDown leaves leading and campaigning, and what they held.
func (e *Elector) stepDown() {
	if e.role == Leader {
		e.out.Demoted, e.out.ResetElection = true, true
		if e.singleton == Running || e.singleton == Stopping {
			e.out.Stop = true
		}
		if e.singleton != NotStarted {
			e.fails = 0 // it ran, and ended otherwise than failing
		}
	}
	e.reset()
}

// adopt follows a newer term, with no vote in it.
func (e *Elector) adopt(t uint64) {
	e.stepDown()
	e.term, e.vote = t, ""
}

// leased reports whether e ignores m, and its term with it: m asks for a
// vote, not for a hand-over, and e leads or heard its leader since its
// election timer last fired.
func (e *Elector) leased(m Message) bool {
	return (m.Kind == PreVote || m.Kind == Vote) && !m.Transfer && (e.role == Leader || e.role == Follower && e.heard)
}

// answer reports whether m answers a request or a heartbeat: what counts
// toward a majority, and so only from a voter.
func answer(m Message) bool {
	return m.Kind == PreVoteReply || m.Kind == VoteReply || m.Kind == Ack
}

// deliver takes a message. Replies and acks count only from the voters of
// the state e holds; requests, heartbeats and TimeoutNow come from anyone,
// so that a voter the set gained hears its leader, and asks for votes,
// before every voter holds the set that has it.
func (e *Elector) deliver(from string, m Message) {
	if from == e.self || e.leased(m) || answer(m) && !slices.Contains(e.voters, from) {
		return
	}
	if m.Term > e.term {
		e.adopt(m.Term)
	}
	switch m.Kind {
	case PreVote:
		e.send(from, Message{Kind: PreVoteReply, Term: e.term, Granted: m.Term >= e.term && m.Version.AtLeast(e.version)})
	case Vote:
		e.onVote(from, m)
	case PreVoteReply:
		if e.role == PreCandidate && m.Granted && m.Term == e.term {
			e.preVotes.add(from)
			if len(e.preVotes) >= e.majority() {
				e.campaign(false)
			}
		}
	case VoteReply:
		if e.role == Candidate && m.Granted && m.Term == e.term {
			e.votes.add(from)
			if len(e.votes) >= e.majority() {
				e.lead()
			}
		}
	case Heartbeat:
		e.onHeartbeat(from, m)
	case Ack:
		if e.role == Leader && m.Term == e.term {
			e.holds[from] = later(m.Version, e.holds[from])
			e.acked.add(from)
			e.advance()
		}
	case TimeoutNow:
		if m.Term == e.term && (e.role == Follower || e.role == PreCandidate) && e.voting() {
			e.campaign(true)
		}
	}
}

// onVote grants a vote once per term, to a candidate holding this voter's
// state or newer.
func (e *Elector) onVote(from string, m Message) {
	grant := m.Term == e.term && (e.vote == "" || e.vote == from) && m.Version.AtLeast(e.version)
	if grant {
		e.vote = from
		e.out.ResetElection = true
	}
	e.send(from, Message{Kind: VoteReply, Term: e.term, Granted: grant})
}

// onHeartbeat follows the term's leader, takes the state it carries if it
// is newer, and acks; an older term's leader learns of this one from the ack.
func (e *Elector) onHeartbeat(from string, m Message) {
	switch {
	case m.Term < e.term:
	case e.role == Leader:
		return
	default:
		e.role, e.leader, e.heard = Follower, from, true
		e.preVotes, e.votes = set{}, set{}
		if m.HasState && m.Version.Newer(e.version) {
			e.version, e.value, e.voters = m.Version, bytes.Clone(m.Value), slices.Clone(m.Voters)
		}
		e.out.ResetElection = true
	}
	e.send(from, Message{Kind: Ack, Term: e.term, Version: e.version})
}

// campaigns reports whether the election timer has e ask for pre-votes: it
// votes, and is not the leader, nor a follower backing off.
func (e *Elector) campaigns() bool {
	return e.voting() && e.role != Leader && (e.role != Follower || !e.backoff)
}

func (e *Elector) fire(t Timer) {
	switch t {
	case ElectionTimer:
		switch {
		case e.role == Leader && len(e.acked)+1 >= e.majority():
			e.acked = set{}
		case e.role == Leader:
			e.stepDown()
		case e.campaigns():
			e.preCampaign()
		default:
			e.heard = false
		}
	case HeartbeatTimer:
		if e.role == Leader {
			e.broadcast()
		}
	case HandOverTimer:
		if e.role == Leader && e.resigning && e.singleton == Stopped {
			e.stepDown()
			e.backOff()
		}
	case BackoffTimer:
		e.backoff = false
	}
}

func (e *Elector) backOff() {
	e.backoff = true
	e.out.Backoff = max(e.fails, 1)
}

// preCampaign asks whether the others would vote for e, were it to
// campaign: nothing changes for them.
func (e *Elector) preCampaign() {
	e.role, e.leader, e.heard = PreCandidate, "", false
	e.preVotes, e.votes = set{e.self: {}}, set{}
	e.out.ResetElection = true
	for f := range e.others {
		e.send(f, Message{Kind: PreVote, Term: e.term, Version: e.version})
	}
	if len(e.preVotes) >= e.majority() {
		e.campaign(false)
	}
}

// campaign begins a term, votes for e, and asks the others.
func (e *Elector) campaign(transfer bool) {
	e.term++
	e.vote, e.role, e.leader, e.heard = e.self, Candidate, "", false
	e.preVotes, e.votes = set{}, set{e.self: {}}
	e.out.ResetElection = true
	for f := range e.others {
		e.send(f, Message{Kind: Vote, Term: e.term, Transfer: transfer, Version: e.version})
	}
	if len(e.votes) >= e.majority() {
		e.lead()
	}
}

// lead makes e its term's leader: the state it holds becomes version
// (term, 0), and goes out.
func (e *Elector) lead() {
	e.role, e.leader, e.heard = Leader, e.self, false
	e.preVotes, e.votes, e.acked = set{}, set{}, set{}
	e.version = Version{Term: e.term}
	clear(e.holds)
	e.commit, e.singleton, e.resigning, e.changed = Version{}, NotStarted, false, Version{}
	e.out.ResetElection = true
	e.broadcast()
	e.advance()
}

// broadcast sends the heartbeats, each carrying the state unless its voter
// holds it, and, resigning once the singleton stopped, a TimeoutNow to the
// first voter that holds the state.
func (e *Elector) broadcast() {
	for f := range e.others {
		m := Message{Kind: Heartbeat, Term: e.term}
		if e.version.Newer(e.holds[f]) {
			m.HasState, m.Version, m.Value, m.Voters = true, e.version, e.value, e.voters
		}
		e.send(f, m)
	}
	if e.resigning && e.singleton == Stopped {
		for f := range e.others {
			if e.holds[f] == e.version {
				e.send(f, Message{Kind: TimeoutNow, Term: e.term})
				break
			}
		}
	}
}

// holders counts the voters holding x or newer, e among them.
func (e *Elector) holders(x Version) int {
	n := 1
	for f := range e.others {
		if e.holds[f].AtLeast(x) {
			n++
		}
	}
	return n
}

// committed is the newest version of e's term a majority holds.
func (e *Elector) committed() Version {
	c := e.commit
	consider := func(x Version) {
		if x.Term == e.term && e.holders(x) >= e.majority() {
			c = later(c, x)
		}
	}
	consider(e.version)
	for f := range e.others {
		consider(e.holds[f])
	}
	return c
}

// advance commits what a majority now holds; the first time, it starts the
// singleton from the state e was elected with. Only a leader calls it.
func (e *Elector) advance() {
	c := e.committed()
	if c == e.commit {
		return
	}
	e.commit = c
	e.out.Commit = c
	if e.singleton == NotStarted {
		e.singleton = Running
		e.out.Start = &Start{Term: e.term, Value: e.value}
	}
}

func (e *Elector) checkpoint(c Checkpoint) {
	if e.role != Leader || c.Term != e.term || e.singleton != Running && e.singleton != Stopping {
		e.out.NotLeader = true
		return
	}
	e.version = Version{Term: e.term, Seq: e.version.Seq + 1}
	e.value = bytes.Clone(c.Value)
	e.out.Checkpointed = e.version
	e.broadcast()
	e.advance()
}

// exited takes the singleton's end: by itself, which ends the leadership
// and backs off; or told to, for a hand-over.
func (e *Elector) exited(term uint64) {
	if e.role != Leader || term != e.term {
		return
	}
	switch e.singleton {
	case Running:
		fails := e.fails + 1
		e.singleton = NotStarted // it is gone: nothing to stop
		e.stepDown()
		e.fails = fails
		e.backOff()
	case Stopping:
		e.singleton = Stopped
		e.out.HandOver = true
	}
}

// resign stops the singleton; once it has, the heartbeats tell the first
// voter that holds the state to campaign.
func (e *Elector) resign() {
	switch {
	case e.role != Leader:
		e.out.NotLeader = true
	case e.resigning:
	case e.singleton == Running:
		e.resigning, e.singleton = true, Stopping
		e.out.Stop = true
	default:
		e.resigning, e.singleton = true, Stopped
		e.out.HandOver = true
	}
}

// settled reports whether the leader may change the voter set: a majority
// holds a state of its term, and its last change, if any. Then any majority
// of the next set shares a voter with any of every set still in use.
func (e *Elector) settled() bool {
	return e.commit.Term == e.term && e.commit.AtLeast(e.changed)
}

// change makes voters the voter set, if they are one voter apart from it
// and keep the leader: the state's next version, with the new set, goes
// out at once, and the new set's majority counts from then on.
func (e *Elector) change(voters []string) {
	vs, ok := SortedVoters(voters)
	switch {
	case e.role != Leader || e.resigning:
		e.out.NotLeader = true
	case !e.settled():
		e.out.Unsettled = true
	case !ok || !slices.Contains(vs, e.self) || apart(e.voters, vs) != 1:
		e.out.Invalid = true
	default:
		e.version = Version{Term: e.term, Seq: e.version.Seq + 1}
		e.voters, e.changed = vs, e.version
		maps.DeleteFunc(e.acked, func(v string, _ struct{}) bool { return !slices.Contains(vs, v) })
		e.out.Changed = e.version
		e.broadcast()
		e.advance()
	}
}

// apart is how many voters are in one of a and b and not the other.
func apart(a, b []string) int {
	n := 0
	for _, v := range a {
		if !slices.Contains(b, v) {
			n++
		}
	}
	for _, v := range b {
		if !slices.Contains(a, v) {
			n++
		}
	}
	return n
}

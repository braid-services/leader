package leader

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"braid.services/actor"
	"braid.services/proc"
	"google.golang.org/protobuf/proto"

	"braid.services/leader/internal/core"
	leaderv1 "braid.services/leader/proto/braid/leader/v1"
)

// elector is the shell around a node's core.Elector: it turns peers'
// messages, timers, the singleton's checkpoints and exit, Resign and Change
// into inputs, and carries out the effects. It decides only when timers
// fire.
type elector[S proto.Message] struct {
	spec    Spec[S]
	p       *proc.Process[proto.Message]
	self    string
	core    *core.Elector
	relays  map[string]proc.PID // one per peer sent to, spawned on the first send
	down    map[string]bool     // peers whose elector a relay saw go, until heard from again
	timers  [core.BackoffTimer + 1]time.Time
	exit    failover                  // set by the leader's exit, until it fires
	single  *singleton                // the singleton started last, until it is gone
	pending *core.Start               // a Start that waits for single to be gone
	queue   []core.Input              // inputs the effects gave rise to
	checks  []waiter                  // calls of Checkpoint and Change, until committed
	quits   []proc.Msg[proto.Message] // calls of Resign, until handed over
}

// failover fires the election timer at at if the elector still follows of.
type failover struct {
	of following
	at time.Time
}

// following is the leader a voter follows, or is, and the term.
type following struct {
	leader string
	term   uint64
}

func followingOf(st core.Status) following { return following{st.Leader, st.Term} }

// singleton is the singleton the elector started, or is starting: one at a
// time, so that one term's never runs beside the last's on this node.
type singleton struct {
	term uint64
	pid  proc.PID
	stop bool // told to exit
}

// waiter is a call answered with resp once version is committed.
type waiter struct {
	version core.Version
	m       proc.Msg[proto.Message]
	resp    proto.Message
}

func newElector[S proto.Message](spec Spec[S], p *proc.Process[proto.Message]) *elector[S] {
	return &elector[S]{
		spec:   spec,
		p:      p,
		self:   p.Node().ID().Name,
		relays: map[string]proc.PID{},
		down:   map[string]bool{},
	}
}

func (e *elector[S]) run() error {
	saved, err := e.load()
	if err != nil {
		return err
	}
	if e.core, err = core.New(e.self, e.spec.Cluster.Voters, saved); err != nil {
		return err
	}
	for _, v := range e.core.Voters() {
		if v != e.self { //nomutant:conditionals-negation a relay to every other voter comes on the first send to it: only its monitor starts later
			e.relay(v) // to watch the voters from the start
		}
	}
	if vs := e.core.Voters(); !slices.Contains(vs, e.self) {
		e.p.Log().Warn("leader: this node is not among the voters, and will not campaign until AddVoter adds it",
			"cluster", e.spec.Cluster.Name, "voters", vs)
	}
	e.arm(core.ElectionTimer, time.Now())
	for {
		m, err := e.p.ReceiveTimeout(time.Until(e.wake()))
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			err = nil
		case err == nil:
			err = e.handle(m)
		}
		if err == nil {
			err = e.fire(time.Now())
		}
		if err != nil {
			return err
		}
	}
}

// A failed save may be visible but not durable. Save it before voting or acknowledging.
func (e *elector[S]) load() (core.Saved, error) {
	b, err := e.spec.Store.Load()
	var s leaderv1.Saved
	if err == nil {
		err = proto.Unmarshal(b, &s)
	}
	if err == nil && !e.spec.fits(s.GetValue(), s.GetVoters()) {
		err = ErrTooLarge
	}
	if err == nil && len(b) != 0 {
		err = e.spec.Store.Save(b)
	}
	if err != nil {
		return core.Saved{}, fmt.Errorf("leader: loading from the Store: %w", err)
	}
	return core.Saved{Term: s.GetTerm(), Vote: s.GetVote(), Version: versionOf(s.GetVersion()), Value: s.GetValue(), Voters: s.GetVoters()}, nil
}

// relay is the relay to node's elector, spawned on the first call. Spawn
// fails only once the node stops, which ends the elector at its next
// Receive.
func (e *elector[S]) relay(node string) proc.PID {
	if pid, ok := e.relays[node]; ok {
		return pid
	}
	a, _ := e.p.Spawn(relay(node, ElectorName(e.spec.Cluster.Name), e.spec.delay), proc.LinkParent(), proc.LinkChild(), proc.WithLabel("leader relay"))
	e.relays[node] = a.PID()
	return a.PID()
}

// step takes the core a step on in, and carries out its effects, then
// steps the inputs they queued the same way. An error is a save that
// failed: nothing else of its step was done, and the elector ends with it,
// for its supervisor to start it again from what the Store holds.
func (e *elector[S]) step(in core.Input) (core.Effects, error) {
	eff := e.core.Step(in)
	if eff.Save != nil {
		b, err := proto.MarshalOptions{Deterministic: true}.Marshal(&leaderv1.Saved{
			Term: eff.Save.Term, Vote: eff.Save.Vote, Version: wireVersion(eff.Save.Version), Value: eff.Save.Value,
			Voters: eff.Save.Voters,
		})
		if err == nil {
			err = e.spec.Store.Save(b)
		}
		if err != nil {
			return eff, fmt.Errorf("leader: saving to the Store: %w", err)
		}
	}
	if e.spec.observe != nil {
		e.spec.observe(e.self, eff, e.core.Status())
	}
	for _, env := range eff.Send {
		_ = e.p.SendTo(e.relay(env.To), wireMessage(env.Msg))
		if env.Msg.Kind == core.TimeoutNow {
			e.answerQuits(nil)
		}
	}
	if eff.Start != nil {
		e.start(*eff.Start)
	}
	if eff.Stop {
		e.stop()
	}
	if eff.Commit != (core.Version{}) {
		e.checks = slices.DeleteFunc(e.checks, func(w waiter) bool {
			done := eff.Commit.AtLeast(w.version)
			if done {
				e.reply(w.m, w.resp, nil)
			}
			return done
		})
	}
	if eff.Demoted {
		for _, w := range e.checks {
			e.reply(w.m, nil, ErrNotLeader)
		}
		e.checks = nil
		e.answerQuits(ErrNoSuccessor)
	}
	now := time.Now()
	if eff.ResetElection {
		e.arm(core.ElectionTimer, now)
	}
	if eff.HandOver {
		e.timers[core.HandOverTimer] = now.Add(4 * e.spec.ElectionTimeout)
		e.timers[core.HeartbeatTimer] = now // the TimeoutNow goes out at once
	}
	if eff.Backoff > 0 {
		e.timers[core.BackoffTimer] = now.Add(e.spec.ElectionTimeout << min(eff.Backoff, 6))
	}
	if e.core.Status().Role != core.Leader {
		e.timers[core.HeartbeatTimer] = time.Time{}
		e.timers[core.HandOverTimer] = time.Time{}
	} else if e.timers[core.HeartbeatTimer].IsZero() {
		e.timers[core.HeartbeatTimer] = now.Add(e.spec.HeartbeatInterval)
	}
	// Then what the effects queued, each a step of its own.
	if len(e.queue) > 0 {
		in := e.queue[0]
		e.queue = e.queue[1:]
		_, err := e.step(in)
		return eff, err
	}
	return eff, nil
}

func (e *elector[S]) answerQuits(err error) {
	for _, m := range e.quits {
		e.reply(m, &leaderv1.Resigned{}, err)
	}
	e.quits = nil
}

// arm sets t to fire after its period from now: the election timer at a
// random time between the election timeout and twice it, or at the timeout
// itself on a leader, for its quorum check.
func (e *elector[S]) arm(t core.Timer, now time.Time) {
	switch t {
	case core.ElectionTimer:
		d := e.spec.ElectionTimeout
		if e.core.Status().Role != core.Leader {
			d += e.spec.jitter(e.spec.ElectionTimeout)
		}
		e.timers[t] = now.Add(d)
	case core.HeartbeatTimer:
		e.timers[t] = now.Add(e.spec.HeartbeatInterval)
	default:
		e.timers[t] = time.Time{} // fires once
	}
}

// next is when the first of timers that is set fires; zero is unset.
func next(timers []time.Time) time.Time {
	var at time.Time
	for _, t := range timers {
		if !t.IsZero() && (at.IsZero() || t.Before(at)) {
			at = t
		}
	}
	return at
}

// wake is when the first of the timers and the failover fires.
func (e *elector[S]) wake() time.Time { return next([]time.Time{next(e.timers[:]), e.exit.at}) }

// due reports whether a timer set to fire at at fires by now.
func due(at, now time.Time) bool { return !at.IsZero() && !at.After(now) }

// fire steps the core on every timer due by now, the failover first.
func (e *elector[S]) fire(now time.Time) error {
	if f := e.exit; due(f.at, now) {
		e.exit = failover{}
		if followingOf(e.core.Status()) == f.of {
			e.timers[core.ElectionTimer] = now
		}
	}
	for t := core.ElectionTimer; t <= core.BackoffTimer; t++ {
		if !due(e.timers[t], now) {
			continue
		}
		e.arm(t, now)
		if _, err := e.step(core.Fire{Timer: t}); err != nil {
			return err
		}
	}
	return nil
}

func (e *elector[S]) handle(m proc.Msg[proto.Message]) error {
	if m.Down != nil { // the singleton's: the elector monitors nothing else
		return e.gone()
	}
	switch m.Body.(type) {
	case *leaderv1.Checkpoint, *leaderv1.Resign, *leaderv1.Change, *leaderv1.Inquire:
	default:
		if m.IsCall() {
			e.reply(m, nil, fmt.Errorf("leader: the elector answers no %T", m.Body))
			return nil
		}
	}
	switch b := m.Body.(type) {
	case *leaderv1.Peer:
		if k := b.GetKind(); k < leaderv1.Kind_KIND_PRE_VOTE || k > leaderv1.Kind_KIND_TIMEOUT_NOW {
			return nil // of a newer protocol, or none
		}
		node := m.From.Node
		if b.GetHasState() && !e.spec.fits(b.GetValue(), b.GetVoters()) {
			return nil
		}
		if outsider(b, node, e.core.Voters()) {
			return nil
		}
		if e.down[node] {
			delete(e.down, node)
			_ = e.p.SendTo(e.relays[node], &leaderv1.Watch{})
		}
		msg := coreMessage(b)
		if msg.HasState && msg.Voters == nil { // an elector older than voter sets
			msg.Voters = e.core.Voters()
		}
		_, err := e.step(core.Receive{From: node, Msg: msg})
		return err
	case *leaderv1.Checkpoint:
		if m.From.Node != e.self { // a lease is this node's
			e.reply(m, nil, ErrNotLeader)
			return nil
		}
		if len(b.GetValue()) > e.spec.stateLimit() {
			e.reply(m, nil, ErrTooLarge)
			return nil
		}
		eff, err := e.step(core.Checkpoint{Term: b.GetTerm(), Value: b.GetValue()})
		switch {
		case err != nil || !m.IsCall():
		case eff.NotLeader:
			e.reply(m, nil, ErrNotLeader)
		default:
			e.await(m, eff.Checkpointed, &leaderv1.Checkpointed{Version: wireVersion(eff.Checkpointed)})
		}
		return err
	case *leaderv1.Resign:
		if m.From.Node != e.self { // Cluster.Resign asks its own node's
			e.reply(m, nil, ErrNotLeader)
			return nil
		}
		eff, err := e.step(core.Resign{}) // which saves nothing
		if eff.NotLeader {
			e.reply(m, nil, ErrNotLeader)
		} else {
			e.quits = append(e.quits, m)
		}
		return err
	case *leaderv1.Change:
		return e.change(m, b)
	case *leaderv1.Inquire:
		s := e.status()
		if n := b.GetName(); n != "" {
			_, s.Registered = e.p.Node().Whereis(n)
		}
		e.reply(m, s, nil)
	case *leaderv1.PeerDown:
		if m.From != e.relays[b.GetNode()] {
			return nil
		}
		e.down[b.GetNode()] = true
		// A leader whose elector exited is gone for good: campaign within
		// half an election timeout, at a random time. A follower grants a
		// pre-vote only once its own timer has fired, so the followers that
		// saw the leader go elect one of themselves once a majority's timers
		// have fired.
		st := e.core.Status()
		if b.GetReason() == proc.ReasonNoConnection || st.Leader != b.GetNode() { // a leader's leader is itself
			return nil
		}
		if f := followingOf(st); e.exit.of != f { // one pending is kept: seen again, the exit is no news
			e.exit = failover{f, time.Now().Add(e.spec.jitter(e.spec.ElectionTimeout / 2))}
		}
	}
	return nil
}

// outsider reports whether p asks for a vote, or a pre-vote, from a node
// outside voters that holds no state: one started with other first voters.
// A node a change added holds the state that added it, and with the same
// first voters, a voter whose set lacks the node holds a newer state than
// it, and would refuse it anyway.
func outsider(p *leaderv1.Peer, node string, voters []string) bool {
	k := p.GetKind()
	return (k == leaderv1.Kind_KIND_PRE_VOTE || k == leaderv1.Kind_KIND_VOTE) &&
		versionOf(p.GetVersion()) == (core.Version{}) && !slices.Contains(voters, node)
}

// await answers m with resp once version is committed: now, if it is.
func (e *elector[S]) await(m proc.Msg[proto.Message], version core.Version, resp proto.Message) {
	if e.core.Status().Commit.AtLeast(version) {
		e.reply(m, resp, nil)
	} else {
		e.checks = append(e.checks, waiter{version, m, resp})
	}
}

// change takes a call of Change. The leader adds the node or removes it,
// and answers once a majority of the new set holds the change; a change
// already made, once a majority holds the leader's state, which has it. A
// leader asked to remove itself hands over first: the next leader removes
// it.
func (e *elector[S]) change(m proc.Msg[proto.Message], b *leaderv1.Change) error {
	st, vs, node := e.core.Status(), e.core.Voters(), b.GetNode()
	switch {
	case node == "":
		e.reply(m, nil, errors.New("leader: Change names no node"))
		return nil
	case st.Role != core.Leader:
		e.reply(m, nil, ErrNotLeader)
		return nil
	case slices.Contains(vs, node) != b.GetRemove():
		e.await(m, st.Version, &leaderv1.Changed{Version: wireVersion(st.Version), Voters: vs})
		return nil
	case node == e.self && len(vs) == 1:
		e.reply(m, nil, ErrLastVoter)
		return nil
	case node == e.self:
		_, err := e.step(core.Resign{}) // which saves nothing
		e.reply(m, nil, ErrNotLeader)
		return err
	}
	if b.GetRemove() {
		vs = slices.DeleteFunc(vs, func(v string) bool { return v == node })
	} else {
		vs = append(vs, node)
		if !e.spec.fits(nil, vs) {
			e.reply(m, nil, ErrTooLarge)
			return nil
		}
	}
	// The leader's own set with one other node put in or taken out: the core
	// refuses it only while unsettled, or handing over.
	eff, err := e.step(core.Change{Voters: vs})
	switch {
	case err != nil:
	case eff.Unsettled:
		e.reply(m, nil, errUnsettled)
	case eff.Changed == (core.Version{}):
		e.reply(m, nil, ErrNotLeader)
	default:
		e.await(m, eff.Changed, &leaderv1.Changed{Version: wireVersion(eff.Changed), Voters: e.core.Voters()})
	}
	return err
}

// start builds the singleton and adds it to the supervisor, which answers
// once it is spawned: its Init runs after. A supervisor that stops the
// elector answers no call, and ends the call by ending the elector's
// context. While the last singleton is not gone, the start waits.
func (e *elector[S]) start(s core.Start) {
	if e.single != nil {
		e.pending = &s
		return
	}
	state := newMessage[S]()
	err := proto.Unmarshal(s.Value, state)
	var spec actor.ChildSpec
	if err != nil {
		err = fmt.Errorf("leader: the state does not unmarshal: %w", err)
	} else {
		lease := &Lease[S]{node: e.p.Node(), elector: proc.AddrOf[proto.Message](e.p.PID()), term: s.Term, limit: e.spec.stateLimit()}
		spec, err = e.spec.Singleton(lease, state)
	}
	var pid proc.PID
	if err == nil {
		pid, err = actor.StartChild(e.p.Context(), e.p, e.p.Parent(), spec.WithRestart(actor.Temporary).WithShutdown(actor.Infinity))
	}
	if err != nil {
		e.p.Log().Error("leader: the singleton did not start", "cluster", e.spec.Cluster.Name, "term", s.Term, "error", err)
		e.queue = append(e.queue, core.Exited{Term: s.Term})
		return
	}
	e.p.Monitor(pid)
	e.single = &singleton{term: s.Term, pid: pid}
}

// stop tells the singleton of the current term to exit; one waiting to
// start never does.
func (e *elector[S]) stop() {
	switch {
	case e.pending != nil:
		e.queue = append(e.queue, core.Exited{Term: e.pending.Term})
		e.pending = nil
	case e.single != nil:
		e.single.stop = true
		_ = e.p.Exit(e.single.pid, ReasonDemoted)
	}
}

// reply answers m. A reply to another node may wait for a dial to it,
// which must not hold up the elector: it goes from a goroutine.
func (e *elector[S]) reply(m proc.Msg[proto.Message], resp proto.Message, err error) {
	if m.From.Node == e.self {
		_ = m.Reply(resp, err)
		return
	}
	go func() { _ = m.Reply(resp, err) }()
}

// gone takes the singleton's end, and starts the one waiting, if any:
// that one's term is later, so the core takes no news of the last.
func (e *elector[S]) gone() error {
	term := e.single.term
	e.single = nil
	if s := e.pending; s != nil {
		e.pending = nil
		e.start(*s)
	}
	_, err := e.step(core.Exited{Term: term})
	return err
}

func (e *elector[S]) status() *leaderv1.Status {
	st := e.core.Status()
	s := &leaderv1.Status{
		Role:    wireRole(st.Role),
		Term:    st.Term,
		Leader:  st.Leader,
		Voters:  e.core.Voters(),
		Version: wireVersion(st.Version),
	}
	if e.single != nil && !e.single.stop { // only a leader's: a step down stops it
		s.Singleton = e.single.pid.Proto()
	}
	return s
}

// inspect is what proc's Inspect shows of the elector.
func (e *elector[S]) inspect() map[string]string {
	st := e.core.Status()
	out := map[string]string{
		"role":      st.Role.String(),
		"term":      strconv.FormatUint(st.Term, 10),
		"leader":    st.Leader,
		"state":     fmt.Sprintf("%d.%d", st.Version.Term, st.Version.Seq),
		"singleton": st.Singleton.String(),
		"voters":    strings.Join(e.core.Voters(), ","),
	}
	if at := e.timers[core.BackoffTimer]; !at.IsZero() {
		out["backoff"] = time.Until(at).Round(time.Millisecond).String()
	}
	return out
}

// relay carries its elector's messages to the elector of node, and
// monitors it: a send or a monitor that waits for a dial to a node that
// does not answer holds the relay, not the elector.
func relay(node, name string, delay func(peer string) time.Duration) func(*proc.Process[proto.Message]) error {
	to := proc.Name{Node: node, Name: name}
	return func(p *proc.Process[proto.Message]) error {
		ref := p.Monitor(to)
		for {
			m, err := p.Receive()
			switch {
			case err != nil:
				return err
			case m.Down != nil:
				if m.Down.Ref == ref {
					_ = p.SendTo(p.Parent(), &leaderv1.PeerDown{Node: node, Reason: m.Down.Reason})
				}
			default:
				if _, ok := m.Body.(*leaderv1.Watch); ok {
					ref = p.Monitor(to)
				} else if d := delay(node); d > 0 { //nomutant:conditionals-boundary,conditionals-negation a message sent this way with no delay is the same, out of order, which the election allows
					// A slow link, which reorders (Spec.delay).
					time.AfterFunc(d, func() {
						_ = proc.Named[proto.Message](node, name).Send(context.Background(), p.Node(), m.Body)
					})
				} else {
					_ = p.SendTo(to, m.Body)
				}
			}
		}
	}
}

// wireRole is how Status reports r: a pre-candidate as a follower, since
// nothing changed for the others yet.
func wireRole(r core.Role) leaderv1.Role {
	switch r {
	case core.Candidate:
		return leaderv1.Role_ROLE_CANDIDATE
	case core.Leader:
		return leaderv1.Role_ROLE_LEADER
	}
	return leaderv1.Role_ROLE_FOLLOWER
}

func newMessage[S proto.Message]() S {
	var zero S
	return zero.ProtoReflect().New().Interface().(S)
}

func versionOf(v *leaderv1.Version) core.Version {
	return core.Version{Term: v.GetTerm(), Seq: v.GetSeq()}
}

func wireVersion(v core.Version) *leaderv1.Version {
	return &leaderv1.Version{Term: v.Term, Seq: v.Seq}
}

func wireMessage(m core.Message) *leaderv1.Peer {
	return &leaderv1.Peer{
		Kind: leaderv1.Kind(m.Kind), Term: m.Term, Granted: m.Granted, Transfer: m.Transfer,
		HasState: m.HasState, Version: wireVersion(m.Version), Value: m.Value, Voters: m.Voters,
	}
}

func coreMessage(p *leaderv1.Peer) core.Message {
	return core.Message{
		Kind: core.Kind(p.GetKind()), Term: p.GetTerm(), Granted: p.GetGranted(), Transfer: p.GetTransfer(),
		HasState: p.GetHasState(), Version: versionOf(p.GetVersion()), Value: p.GetValue(), Voters: p.GetVoters(),
	}
}

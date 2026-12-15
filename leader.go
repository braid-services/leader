package leader

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"braid.services/actor"
	"braid.services/proc"
	"google.golang.org/protobuf/proto"

	"braid.services/leader/internal/core"
	leaderv1 "braid.services/leader/proto/braid/leader/v1"
)

// ReasonDemoted is the reason a singleton is told to exit with when its
// node stops leading, or hands over.
const ReasonDemoted = "demoted"

// An elector's answers cross nodes as text: they come back as a
// *proc.RemoteError, which is the sentinel to errors.Is.
var (
	// ErrNotLeader is the answer to Lease.Checkpoint once the lease's term
	// is over, and to Cluster.Resign on a node whose elector does not lead.
	ErrNotLeader = errors.New("leader: not the leader")
	// ErrNoSuccessor is Cluster.Resign's answer when the node stepped down
	// before it handed over: no follower held the singleton's last state
	// within four election timeouts of the singleton's exit, or of the
	// Resign if none ran, after which the node backs off before it
	// campaigns again; or the node lost its quorum or saw a newer term
	// first.
	ErrNoSuccessor = errors.New("leader: stepped down before handing over")
	// ErrNoLeader is the error of Cluster.Call, AddVoter and RemoveVoter
	// when no leader was found before their ctx ended.
	ErrNoLeader = errors.New("leader: no leader is known")
	// ErrLastVoter is Cluster.RemoveVoter's answer for the only voter.
	ErrLastVoter = errors.New("leader: the only voter cannot be removed")
	// ErrTooLarge says the state or voter set exceeds its share of Spec.MaxMessageSize.
	ErrTooLarge = errors.New("leader: state or voter set too large to replicate")
)

// errUnsettled is the leader's answer to a change of the voters while no
// majority holds a state of its term yet, or its last change: AddVoter and
// RemoveVoter ask again.
var errUnsettled = errors.New("leader: the last change of the voters, or the election, is not yet held by a majority")

// Cluster is an election: its name, and the nodes that vote in it first.
// The voter set is part of the state the leader replicates: AddVoter and
// RemoveVoter change it, one node at a time, and each node's Store keeps
// the set of the state it holds. To Start and Child, Voters is the set a
// node starts from while its Store holds none: the first voters, the same on
// every node that runs an elector, for as long as the cluster runs. A vote
// request of a node that holds no state, from outside the receiver's set, is
// dropped, as only a node started with other first voters sends one. To
// Call, Status, AddVoter and RemoveVoter from a node that runs no elector,
// Voters is where the search for the leader begins: it follows the newer
// sets the answers hold, so one node of Voters must run an elector.
//
// Every voter runs an elector for it (Start), and so does a node about to be
// added; any node may call its singleton, ask an elector what it believes,
// or have its own elector resign.
type Cluster struct {
	Name   string
	Voters []string
}

// ElectorName is the name a cluster's elector is registered under on every
// node that runs one.
func ElectorName(cluster string) string { return "leader/" + cluster }

// Spec is a voter's part in an election, and what runs on the leader. S is
// the singleton's state, which each checkpoint replicates: a message type,
// such as *emptypb.Empty for none, or *anypb.Any for any.
type Spec[S proto.Message] struct {
	// Cluster names the election and its first voters. Required.
	Cluster Cluster
	// Store keeps this voter's term, vote and state across restarts.
	// Required: File for production, Memory for tests.
	Store Store
	// Singleton builds what runs on the leader, given the state the last
	// leader checkpointed, empty before any has. Required. Its Shutdown is
	// actor.Infinity: the supervisor waits for it to exit before restarting
	// the elector. Its Restart is actor.Temporary: an exit of its own ends
	// its node's leadership, which backs off before it campaigns again,
	// longer after each failure in a row. For restarts in place, make it
	// an actor.ChildSupervisor.
	Singleton func(l *Lease[S], state S) (actor.ChildSpec, error)
	// ElectionTimeout is how long a follower goes without hearing from its
	// leader before it campaigns: a random time between it and twice it.
	// A leader that heard from no majority within it steps down. Default
	// 150ms.
	ElectionTimeout time.Duration
	// HeartbeatInterval is how often the leader sends its heartbeats,
	// shorter than ElectionTimeout. Default 50ms.
	HeartbeatInterval time.Duration
	// MaxMessageSize is the replication budget in bytes. Use the same on
	// every voter, at most the smallest proc.Config.MaxMessageSize. The
	// marshalled state may take half, the encoded voter set an eighth;
	// the rest is for addressing, framing and metadata. Default and
	// minimum 64 KiB.
	MaxMessageSize int

	// observe, if set, sees each step of the core once its save is done,
	// before its messages go: FuzzCluster's checker.
	observe func(node string, eff core.Effects, st core.Status)
	// jitter draws the random part of a timer, in [0, n): rand.N unless
	// FuzzCluster's input sets it.
	jitter func(n time.Duration) time.Duration
	// delay holds each message to a peer for as long as it says, so that
	// messages may overtake each other: none unless FuzzCluster's slow
	// links set it.
	delay func(peer string) time.Duration
}

// Spec's defaults.
const (
	defaultElectionTimeout   = 150 * time.Millisecond
	defaultHeartbeatInterval = 50 * time.Millisecond
	minMessageSize           = 64 << 10
)

func (s Spec[S]) stateLimit() int { return s.MaxMessageSize / 2 }

// Separate limits let Save check the state without waiting for the voter set.
func (s Spec[S]) fits(value []byte, voters []string) bool {
	return len(value) <= s.stateLimit() && proto.Size(&leaderv1.Peer{Voters: voters}) <= s.MaxMessageSize/8
}

// withDefaults is s checked, with its defaults.
func (s Spec[S]) withDefaults() (Spec[S], error) {
	if s.ElectionTimeout < 0 || s.HeartbeatInterval < 0 {
		return s, fmt.Errorf("leader: Spec.ElectionTimeout (%v) and HeartbeatInterval (%v) must not be negative", s.ElectionTimeout, s.HeartbeatInterval)
	}
	s.MaxMessageSize = cmp.Or(s.MaxMessageSize, minMessageSize)
	s.ElectionTimeout = cmp.Or(s.ElectionTimeout, defaultElectionTimeout)
	s.HeartbeatInterval = cmp.Or(s.HeartbeatInterval, defaultHeartbeatInterval)
	if s.jitter == nil {
		s.jitter = rand.N[time.Duration]
	}
	if s.delay == nil {
		s.delay = func(string) time.Duration { return 0 }
	}
	vs := slices.Sorted(slices.Values(s.Cluster.Voters))
	var zero S
	switch {
	case any(zero) == nil:
		return s, errors.New("leader: the state must be a message type, not an interface: *anypb.Any holds any")
	case s.Cluster.Name == "":
		return s, errors.New("leader: Spec.Cluster.Name is required")
	case len(vs) == 0 || slices.Contains(vs, "") || len(slices.Compact(vs)) != len(s.Cluster.Voters):
		return s, fmt.Errorf("leader: Spec.Cluster.Voters must name each voter once: %q", s.Cluster.Voters)
	case s.MaxMessageSize < minMessageSize:
		return s, fmt.Errorf("leader: Spec.MaxMessageSize (%d) must be at least %d", s.MaxMessageSize, minMessageSize)
	case !s.fits(nil, s.Cluster.Voters):
		return s, ErrTooLarge
	case s.Store == nil:
		return s, errors.New("leader: Spec.Store is required")
	case s.Singleton == nil:
		return s, errors.New("leader: Spec.Singleton is required")
	case s.HeartbeatInterval >= s.ElectionTimeout:
		return s, fmt.Errorf("leader: Spec.HeartbeatInterval (%v) must be shorter than ElectionTimeout (%v)", s.HeartbeatInterval, s.ElectionTimeout)
	}
	return s, nil
}

// Start runs n's part in spec's election: a supervisor, whose opts these
// are, of the elector and, while n leads, the singleton. It returns the
// supervisor. A node outside the voter set its elector holds neither
// campaigns nor counts toward a majority: it takes the state, and the set,
// from the leader's heartbeats once AddVoter adds it.
func Start[S proto.Message](n *proc.Node, spec Spec[S], opts ...proc.SpawnOption) (proc.PID, error) {
	sup, err := spec.supervisor()
	if err != nil {
		return proc.PID{}, err
	}
	return actor.Supervise(n, sup, opts...)
}

// Child is Start for a supervisor of yours: a child, registered as name
// unless name is empty, that runs its node's part in spec's election.
func Child[S proto.Message](name string, spec Spec[S], opts ...proc.SpawnOption) (actor.ChildSpec, error) {
	sup, err := spec.supervisor()
	if err != nil {
		return actor.ChildSpec{}, err
	}
	return actor.ChildSupervisor(name, sup, opts...), nil
}

// supervisor is the elector under a supervisor that stops the singleton
// with it: one for all, and the singleton is temporary.
func (s Spec[S]) supervisor() (actor.Spec, error) {
	s, err := s.withDefaults()
	if err != nil {
		return actor.Spec{}, err
	}
	// The running elector, which proc's Inspect reads on its own goroutine.
	var cur *elector[S]
	run := func(p *proc.Process[proto.Message]) error {
		cur = newElector(s, p)
		return cur.run()
	}
	inspect := proc.WithInspect(func() map[string]string { return cur.inspect() })
	return actor.Spec{
		Strategy: actor.OneForAll,
		Children: []actor.ChildSpec{actor.ChildFunc(ElectorName(s.Cluster.Name), run, inspect)},
	}, nil
}

// Role is where a voter stands in the election.
type Role uint8

// The roles a voter reports.
const (
	// Follower: following a leader, or waiting to campaign.
	Follower Role = iota
	// Candidate: campaigning.
	Candidate
	// Leader: elected.
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return fmt.Sprintf("leader.Role(%d)", r)
}

// Info is what one node's elector believes.
type Info struct {
	Node string
	Role Role
	Term uint64
	// Leader is the leader of Term, or empty while none is known.
	Leader string
	// Singleton is the singleton, on the leader, once it runs.
	Singleton proc.PID
	// Voters is the voter set of the state the node holds, sorted: the
	// leader's is the newest.
	Voters []string
}

func infoOf(node string, s *leaderv1.Status) Info {
	i := Info{Node: node, Role: roleOf(s.GetRole()), Term: s.GetTerm(), Leader: s.GetLeader(), Voters: s.GetVoters()}
	if s.GetSingleton() != nil {
		i.Singleton = proc.PIDFromProto(s.GetSingleton())
	}
	return i
}

func roleOf(r leaderv1.Role) Role {
	switch r {
	case leaderv1.Role_ROLE_CANDIDATE:
		return Candidate
	case leaderv1.Role_ROLE_LEADER:
		return Leader
	}
	return Follower
}

// Status asks node's elector for c what it believes. from is who asks, a
// *proc.Node or a *proc.Process from inside its handler; it need not run an
// elector.
func (c Cluster) Status(ctx context.Context, from proc.Caller, node string) (Info, error) {
	s, err := c.elector(node).Call[*leaderv1.Status](ctx, from, &leaderv1.Inquire{})
	if err != nil {
		return Info{}, err
	}
	return infoOf(node, s), nil
}

func (c Cluster) elector(node string) proc.Addr[proto.Message] {
	return proc.Named[proto.Message](node, ElectorName(c.Name))
}

// Resign has n's elector for c hand over, if n leads: it stops the
// singleton, whose Terminate may still checkpoint, waits for a follower to
// hold the state, and tells it to campaign at once. It returns once that
// follower was told, ErrNotLeader if n's elector does not lead,
// proc.ErrNoProc if n runs none for c (it does not vote, or its elector is
// restarting), or ErrNoSuccessor if n stepped down first. A word lost on
// the way leaves the others to elect after an election timeout, as after a
// crash.
// Call it before stopping a leader's node, for the next leader to start
// from the singleton's last word.
func (c Cluster) Resign(ctx context.Context, n *proc.Node) error {
	_, err := c.elector(n.ID().Name).Call[*leaderv1.Resigned](ctx, n, &leaderv1.Resign{})
	return err
}

// Call calls the process registered as name on whichever node leads c,
// the singleton or a process of its own, with req, and returns its answer,
// typed as R. from is who calls, a *proc.Node or a *proc.Process from
// inside its handler; it need not run an elector.
//
// Leadership moves, and Call follows it: it calls a node only once that
// node's elector says it leads, its singleton runs, and a process is
// registered there as name. It asks again, for as long as ctx allows, while
// it finds none, and when the call never reached the process: a
// *proc.LinkError whose Unsent is set, or proc.ErrMailboxFull. A call that
// may have reached it is not repeated, as delivery is at most once:
// proc.ErrNoProc, which proc gives both for no process of that name and for
// one that exited before it answered, a link that broke, or ctx ending,
// while the call waited. The caller decides whether the request is safe to
// repeat. An answer that is an error is returned as it is.
//
// When ctx ends first, the error is ErrNoLeader if no leader was found,
// joined with the last error met looking for one; and proc.ErrNoProc if
// the leader runs no process of that name; each joined with ctx's cause.
func (c Cluster) Call[R proto.Message](ctx context.Context, from proc.Caller, name string, req proto.Message) (R, error) {
	wait := 10 * time.Millisecond
	for {
		var zero R
		node, registered, err := c.leader(ctx, from, name)
		if registered {
			var resp R
			resp, err = proc.Named[proto.Message](node, name).Call[R](ctx, from, req)
			if !unsent(err) {
				return resp, err
			}
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			switch {
			case node == "":
				err = errors.Join(ErrNoLeader, err)
			case !registered:
				err = fmt.Errorf("leader: no process %s runs on the leader, %s: %w", name, node, proc.ErrNoProc)
			}
			return zero, errors.Join(err, context.Cause(ctx))
		case <-t.C:
		}
		wait = min(2*wait, 500*time.Millisecond)
	}
}

// leader is c's leader, once its elector says it leads and its singleton
// runs, and whether a process is registered there as name; "" while none
// is known.
func (c Cluster) leader(ctx context.Context, from proc.Caller, name string) (string, bool, error) {
	l, err := c.believed(ctx, from)
	if l == "" {
		return "", false, err
	}
	s, err := c.elector(l).Call[*leaderv1.Status](ctx, from, &leaderv1.Inquire{Name: name})
	if s.GetSingleton() == nil { // none on an error; only a leader shows one
		return "", false, err
	}
	return l, s.GetRegistered(), nil
}

// believed is the leader the voters know of: the one from's own elector
// follows, when from's node runs one and heard from it; otherwise the
// leader known to the voter with the newest term, once a majority of a
// voter set has answered. The set asked is from's elector's, or c.Voters;
// then, while an answer holds a newer state of another set, that set.
func (c Cluster) believed(ctx context.Context, from proc.Caller) (string, error) {
	asked := c.Voters
	if i, err := c.Status(ctx, from, nodeOf(from).ID().Name); err == nil {
		if i.Leader != "" {
			return i.Leader, nil
		}
		asked = i.Voters
	}
	var seen core.Version
	for {
		l, voters, version, err := c.poll(ctx, from, asked)
		if l != "" || !version.Newer(seen) || slices.Equal(voters, asked) {
			return l, err
		}
		seen, asked = version, voters
	}
}

// poll asks the electors of voters what they believe until a majority has
// answered. It returns the leader known to the one with the newest term,
// "" if fewer answered, and the newest state's voter set and version among
// the answers.
func (c Cluster) poll(ctx context.Context, from proc.Caller, voters []string) (string, []string, core.Version, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type answer struct {
		s   *leaderv1.Status
		err error
	}
	answers := make(chan answer, len(voters))
	var wg sync.WaitGroup
	for _, v := range voters {
		wg.Go(func() {
			s, err := c.elector(v).Call[*leaderv1.Status](ctx, from, &leaderv1.Inquire{})
			answers <- answer{s, err}
		})
	}
	go func() { wg.Wait(); close(answers) }()
	var best Info
	var newest []string
	var version core.Version
	var errs []error
	n, majority := 0, len(voters)/2+1
	for a := range answers {
		if a.err != nil {
			errs = append(errs, a.err)
			continue
		}
		n++
		if i := infoOf("", a.s); newer(i, best) {
			best = i
		}
		if v := versionOf(a.s.GetVersion()); v.Newer(version) {
			newest, version = a.s.GetVoters(), v
		}
		if n >= majority {
			break
		}
	}
	if n < majority {
		return "", newest, version, errors.Join(errs...)
	}
	return best.Leader, newest, version, nil
}

// AddVoter has c's leader add node to the voter set, and returns once a
// majority of the new set holds the change: from then on node counts toward
// every majority, and it campaigns once it holds the change. node must run its elector for c first
// (Start), which takes the state with the change; AddVoter returns the
// error of asking it (Status) if it runs none. A node already a voter is
// not added again: AddVoter returns once a majority holds the leader's
// state. A voter set too large to replicate is refused with ErrTooLarge.
//
// The set changes one node at a time: while the last change, or the
// leader's election, is not yet held by a majority, the leader refuses the
// next, and AddVoter asks again. It follows leadership as Call does, until
// ctx ends; the error is then ErrNoLeader if no leader was found, joined
// with the last error met, and with ctx's cause.
func (c Cluster) AddVoter(ctx context.Context, from proc.Caller, node string) error {
	if _, err := c.Status(ctx, from, node); err != nil {
		return err
	}
	return c.change(ctx, from, &leaderv1.Change{Node: node})
}

// RemoveVoter has c's leader remove node from the voter set, and returns
// once a majority of the new set holds the change: from then on node counts
// toward no majority. A leader asked to remove itself resigns: the next
// leader removes it. ErrLastVoter is the answer for the only voter. A node
// not a voter is not removed again. Otherwise it is AddVoter's opposite.
//
// The leader sends a removed node nothing more: stop its elector. Until
// then it campaigns, unheard while the voters hear their leader, and never
// elected, since a majority of the new set holds a newer state.
func (c Cluster) RemoveVoter(ctx context.Context, from proc.Caller, node string) error {
	return c.change(ctx, from, &leaderv1.Change{Node: node, Remove: true})
}

// change asks c's leader for ch until it is made: a change already made is
// not made again, so asking again is safe.
func (c Cluster) change(ctx context.Context, from proc.Caller, ch *leaderv1.Change) error {
	if ch.GetNode() == "" {
		return errors.New("leader: no node to add or remove")
	}
	wait := 10 * time.Millisecond
	for {
		l, err := c.believed(ctx, from)
		if l != "" {
			if _, err = c.elector(l).Call[*leaderv1.Changed](ctx, from, ch); err == nil || !retry(err) {
				return err
			}
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			if l == "" {
				err = errors.Join(ErrNoLeader, err)
			}
			return errors.Join(err, context.Cause(ctx))
		case <-t.C:
		}
		wait = min(2*wait, 500*time.Millisecond)
	}
}

// retry reports whether a change that failed with err may be asked again:
// the leader moved, was not settled, or did not answer. Any other answer is
// final.
func retry(err error) bool {
	if errors.Is(err, ErrNotLeader) || errors.Is(err, errUnsettled) {
		return true
	}
	_, answered := errors.AsType[*proc.RemoteError](err)
	return !answered && !errors.Is(err, ErrLastVoter)
}

// newer reports whether a voter's answer a tells of a later leader than b:
// of a newer term, or of the same with b's leader unknown.
func newer(a, b Info) bool {
	return a.Term > b.Term || a.Term == b.Term && a.Leader != "" && b.Leader == ""
}

// nodeOf is the node of a Caller: the node itself, or a process's.
func nodeOf(from proc.Caller) *proc.Node {
	if p, ok := from.(interface{ Node() *proc.Node }); ok {
		return p.Node()
	}
	return from.(*proc.Node)
}

// unsent reports whether err says a call never reached the process it was
// for, so that calling again cannot handle it twice. An answer is looked at
// first: errors.Is matches a RemoteError by its text.
func unsent(err error) bool {
	if _, ok := errors.AsType[*proc.RemoteError](err); ok {
		return false
	}
	if le, ok := errors.AsType[*proc.LinkError](err); ok {
		return le.Unsent
	}
	return errors.Is(err, proc.ErrMailboxFull)
}

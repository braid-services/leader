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
	// ErrNoLeader is Cluster.Call's error when no leader was found before
	// its ctx ended.
	ErrNoLeader = errors.New("leader: no leader is known")
)

// Cluster is an election: its name, and the nodes that vote in it. Every
// voter runs an elector for it (Start); any node may call its singleton,
// ask a voter what it believes, or have its own elector resign.
type Cluster struct {
	Name   string
	Voters []string
}

// ElectorName is the name a cluster's elector is registered under on every
// voter.
func ElectorName(cluster string) string { return "leader/" + cluster }

// Spec is a voter's part in an election, and what runs on the leader. S is
// the singleton's state, which each checkpoint replicates: a message type,
// such as *emptypb.Empty for none, or *anypb.Any for any.
type Spec[S proto.Message] struct {
	// Cluster names the election and its voters, this node among them.
	// Required.
	Cluster Cluster
	// Store keeps this voter's term, vote and state across restarts.
	// Required: File for production, Memory for tests.
	Store Store
	// Singleton builds what runs on the leader, given the state the last
	// leader checkpointed, empty before any has. Required. Its Restart is
	// Temporary, whatever it says: a singleton that exits by itself ends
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

// The defaults of Spec's durations.
const (
	defaultElectionTimeout   = 150 * time.Millisecond
	defaultHeartbeatInterval = 50 * time.Millisecond
)

// withDefaults is s checked, with its defaults.
func (s Spec[S]) withDefaults() (Spec[S], error) {
	if s.ElectionTimeout < 0 || s.HeartbeatInterval < 0 {
		return s, fmt.Errorf("leader: Spec.ElectionTimeout (%v) and HeartbeatInterval (%v) must not be negative", s.ElectionTimeout, s.HeartbeatInterval)
	}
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
// supervisor.
func Start[S proto.Message](n *proc.Node, spec Spec[S], opts ...proc.SpawnOption) (proc.PID, error) {
	sup, err := spec.supervisor()
	if err != nil {
		return proc.PID{}, err
	}
	if self := n.ID().Name; !slices.Contains(spec.Cluster.Voters, self) {
		return proc.PID{}, fmt.Errorf("leader: %s is not among the voters of %s", self, spec.Cluster.Name)
	}
	return actor.Supervise(n, sup, opts...)
}

// Child is Start for a supervisor of yours: a child, registered as name
// unless name is empty, that runs its node's part in spec's election. The
// supervisor's node must be among the voters: on another, the elector
// fails to start, at each restart, until the supervisor gives up.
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

// Info is what one voter's elector believes.
type Info struct {
	Node string // the voter
	Role Role
	Term uint64
	// Leader is the leader of Term, or empty while none is known.
	Leader string
	// Singleton is the singleton, on the leader, once it runs.
	Singleton proc.PID
}

func infoOf(node string, s *leaderv1.Status) Info {
	i := Info{Node: node, Role: roleOf(s.GetRole()), Term: s.GetTerm(), Leader: s.GetLeader()}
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
// *proc.Node or a *proc.Process from inside its handler; it need not vote.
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
// inside its handler; it need not vote.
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
// follows, when from's node votes and heard from it; otherwise the leader
// known to the voter with the newest term, once a majority has answered.
// Of two majorities one voter is in both, so a leader of a newer term than
// every answer is none that a majority elected before the question.
func (c Cluster) believed(ctx context.Context, from proc.Caller) (string, error) {
	if self := nodeOf(from).ID().Name; slices.Contains(c.Voters, self) {
		if i, err := c.Status(ctx, from, self); err == nil && i.Leader != "" {
			return i.Leader, nil
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type answer struct {
		info Info
		err  error
	}
	answers := make(chan answer, len(c.Voters))
	var wg sync.WaitGroup
	for _, v := range c.Voters {
		wg.Go(func() {
			i, err := c.Status(ctx, from, v)
			answers <- answer{i, err}
		})
	}
	go func() { wg.Wait(); close(answers) }()
	var best Info
	var errs []error
	n := 0
	for a := range answers {
		if a.err != nil {
			errs = append(errs, a.err)
		} else if n++; newer(a.info, best) {
			best = a.info
		}
		if n >= len(c.Voters)/2+1 {
			break
		}
	}
	if n < len(c.Voters)/2+1 {
		return "", errors.Join(errs...)
	}
	return best.Leader, nil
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

package leader_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"braid.services/actor"
	"braid.services/proc"
	"braid.services/proc/proctest"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/leader"
)

type state = *wrapperspb.Int64Value

// hold is a call the counter never answers.
const hold = 1000

var errFailed = errors.New("counter: failed")

// counter is the singleton: a call adds to its state, checkpoints it, and
// answers the sum; 0 answers the sum as it is, a negative number the error
// errFailed, and hold nothing. A message adds without waiting (Save); a
// negative one crashes it.
type counter struct {
	w     *world
	node  string
	lease *leader.Lease[state]
	n     int64
}

func (c *counter) Init(*proc.Process[state]) error {
	time.Sleep(c.w.initDelay)
	c.w.record("%s start %d", c.node, c.lease.Term())
	return nil
}

func (c *counter) HandleCall(p *proc.Process[state], m proc.Msg[state]) (proto.Message, error) {
	switch d := m.Body.GetValue(); {
	case d == hold:
		return nil, actor.ErrNoReply
	case d < 0:
		return nil, errFailed
	case d > 0:
		c.n += d
		if err := c.lease.Checkpoint(p.Context(), wrapperspb.Int64(c.n)); err != nil {
			return nil, err
		}
	}
	return wrapperspb.Int64(c.n), nil
}

func (c *counter) HandleMessage(_ *proc.Process[state], m proc.Msg[state]) error {
	d := m.Body.GetValue()
	if d < 0 {
		return errFailed
	}
	c.n += d
	return c.lease.Save(wrapperspb.Int64(c.n))
}

// Terminate checkpoints the world's last word, if it has one; demoted, it
// takes the world's termDelay first.
func (c *counter) Terminate(_ *proc.Process[state], err error) {
	reason := "normal"
	if ee, ok := errors.AsType[*proc.ExitError](err); ok {
		reason = ee.Reason
	} else if err != nil {
		reason = err.Error()
	}
	if reason == leader.ReasonDemoted {
		time.Sleep(c.w.termDelay)
	}
	switch {
	case c.w.last != 0 && c.w.saveLast:
		_ = c.lease.Save(wrapperspb.Int64(c.w.last))
	case c.w.last != 0:
		_ = c.lease.Checkpoint(context.Background(), wrapperspb.Int64(c.w.last))
	}
	c.w.record("%s exit %d %s", c.node, c.lease.Term(), reason)
}

// world is a cluster of voters, each with its Store, electing the leader
// of a counter, and x, a node that does not vote.
type world struct {
	t      *testing.T
	c      *proctest.Cluster
	cl     leader.Cluster
	stores map[string]leader.Store
	// last is what the counter checkpoints as it ends, with Save, not
	// waiting, when saveLast; initDelay and termDelay are how long its Init
	// and Terminate take.
	last      int64
	saveLast  bool
	initDelay time.Duration
	termDelay time.Duration
	// tune changes a voter's spec before it starts.
	tune func(node string, s *leader.Spec[state])

	mu     sync.Mutex
	events []string
	leases map[string]*leader.Lease[state] // the last each voter's singleton was given
}

func newWorld(t *testing.T, voters ...string) *world {
	return newWorldWith(t, nil, voters...)
}

// newWorldWith is newWorld with options for its proctest cluster.
func newWorldWith(t *testing.T, opts []proctest.Option, voters ...string) *world {
	w := &world{
		t:      t,
		c:      proctest.NewWith(t, opts, append(slices.Clone(voters), "x")...),
		cl:     leader.Cluster{Name: "count", Voters: voters},
		stores: map[string]leader.Store{},
		leases: map[string]*leader.Lease[state]{},
	}
	for _, n := range voters {
		w.stores[n] = leader.Memory()
	}
	return w
}

// started is w with every voter started.
func (w *world) started() *world {
	for _, n := range w.cl.Voters {
		w.start(n)
	}
	return w
}

func (w *world) spec(node string) leader.Spec[state] {
	s := leader.Spec[state]{
		Cluster: w.cl,
		Store:   w.stores[node],
		Singleton: func(l *leader.Lease[state], s state) (actor.ChildSpec, error) {
			w.mu.Lock()
			w.leases[node] = l
			w.mu.Unlock()
			return actor.Child("counter", func() *counter { return &counter{w: w, node: node, lease: l, n: s.GetValue()} }), nil
		},
	}
	if w.tune != nil {
		w.tune(node, &s)
	}
	return s
}

func (w *world) start(node string) proc.PID {
	w.t.Helper()
	pid, err := leader.Start(w.c.Node(node), w.spec(node))
	if err != nil {
		w.t.Fatal(err)
	}
	return pid
}

// restart starts node, stopped or killed, again, with what its Store holds.
func (w *world) restart(node string) {
	w.t.Helper()
	w.c.Restart(node)
	w.start(node)
}

func (w *world) record(format string, args ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.events = append(w.events, fmt.Sprintf(format, args...))
}

// recorded reports whether an event is e, or begins with e's words.
func (w *world) recorded(e string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.ContainsFunc(w.events, is(e))
}

// is matches an event that is e, or begins with e's words.
func is(e string) func(string) bool {
	return func(r string) bool { return r == e || strings.HasPrefix(r, e+" ") }
}

func (w *world) lease(node string) *leader.Lease[state] {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.leases[node]
}

func (w *world) ctx() context.Context {
	ctx, cancel := context.WithTimeout(w.t.Context(), 10*time.Second)
	w.t.Cleanup(cancel)
	return ctx
}

func (w *world) add(from string, n int64) (int64, error) {
	r, err := w.cl.Call[state](w.ctx(), w.c.Node(from), "counter", wrapperspb.Int64(n))
	return r.GetValue(), err
}

func (w *world) mustAdd(from string, n, want int64) {
	w.t.Helper()
	if got, err := w.add(from, n); err != nil || got != want {
		w.t.Fatalf("add %d from %s: %d, %v; want %d", n, from, got, err, want)
	}
}

func (w *world) status(node string) leader.Info {
	w.t.Helper()
	i, err := w.cl.Status(w.t.Context(), w.c.Node(node), node)
	if err != nil {
		w.t.Fatalf("status of %s: %v", node, err)
	}
	return i
}

// inspect is what node's elector shows proc's Inspect.
func (w *world) inspect(node string) map[string]string {
	w.t.Helper()
	n := w.c.Node(node)
	pid, _ := n.Whereis(leader.ElectorName(w.cl.Name))
	m, err := n.Inspect(w.t.Context(), pid)
	if err != nil {
		w.t.Fatalf("inspect %s: %v", node, err)
	}
	return m
}

// leaderOf waits until nodes' electors, every voter's by default, name one
// of them their leader, and returns it.
func (w *world) leaderOf(nodes ...string) string {
	w.t.Helper()
	if len(nodes) == 0 {
		nodes = w.cl.Voters
	}
	for range 200 {
		var names []string
		for _, n := range nodes {
			names = append(names, w.status(n).Leader)
		}
		if l := names[0]; slices.Contains(nodes, l) && !slices.ContainsFunc(names, func(n string) bool { return n != l }) {
			return l
		}
		time.Sleep(50 * time.Millisecond)
	}
	w.t.Fatalf("%v agreed on no leader", nodes)
	return ""
}

// blockStart keeps node's singleton from starting: it is named as a
// process there is already. Callers do not call that name, so it stays
// taken.
func (w *world) blockStart(node string) {
	w.t.Helper()
	if _, err := w.c.Node(node).Spawn(func(p *proc.Process[state]) error {
		_, err := p.Receive()
		return err
	}, proc.WithName("taken")); err != nil {
		w.t.Fatal(err)
	}
	tune := w.tune
	w.tune = func(n string, s *leader.Spec[state]) {
		if tune != nil {
			tune(n, s)
		}
		if n == node {
			s.Singleton = func(*leader.Lease[state], state) (actor.ChildSpec, error) {
				return actor.ChildFunc("taken", func(*proc.Process[state]) error { return nil }), nil
			}
		}
	}
}

// waitLeads waits until node leads in a term after term, and returns it.
func (w *world) waitLeads(node string, term uint64) uint64 {
	w.t.Helper()
	for range 200 {
		if i := w.status(node); i.Role == leader.Leader && i.Term > term {
			return i.Term
		}
		time.Sleep(50 * time.Millisecond)
	}
	w.t.Fatalf("%s did not lead after term %d", node, term)
	return 0
}

// order is nil if events holds want in its order, matched as recorded
// matches them, or the events missing or out of it.
func (w *world) order(want ...string) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var bad []string
	at := 0
	for _, e := range want {
		i := slices.IndexFunc(w.events[at:], is(e))
		if i < 0 {
			bad = append(bad, e)
			continue
		}
		at += i + 1
	}
	return bad
}

// others is the voters but those named.
func (w *world) others(not ...string) []string {
	return slices.DeleteFunc(slices.Clone(w.cl.Voters), func(n string) bool { return slices.Contains(not, n) })
}

// cut partitions node from every other node; heal undoes it.
func (w *world) cut(node string) {
	for _, o := range append(w.others(node), "x") {
		w.c.Partition(node, o)
	}
}

func (w *world) heal(node string) {
	for _, o := range append(w.others(node), "x") {
		w.c.Heal(node, o)
	}
}

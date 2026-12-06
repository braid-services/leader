package leader

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"braid.services/actor"
	"braid.services/proc"
	"braid.services/proc/proctest"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/leader/internal/core"
)

// FuzzCluster runs three voters, and x, a node that does not vote, through
// the operations its input spells, two bytes each: crashes, restarts,
// partitions, calls of the singleton, resignations, the singleton's crashes
// and saves, waits, timers in lockstep, and slow links. A crash loses the
// save under way, as a write not yet synced would be lost. Then it makes the
// cluster whole and quiet, and checks what the voters did against the
// model's properties (docs/INVARIANTS.md, I01 to I04): at most one leader
// per term, one vote per voter and term, every singleton started from every
// checkpoint that returned before it, and only once its term committed; and
// that a leader is elected within a bound.
// Guards I01, I02, I03, I04, I05.
func FuzzCluster(f *testing.F) {
	for _, seed := range [][]byte{
		{},
		{9, 20, 5, 0, 9, 10},                              // a call
		{9, 20, 0, 0, 9, 40, 1, 0},                        // a crash, and a restart
		{9, 20, 6, 0, 6, 1, 6, 2},                         // resignations
		{9, 20, 3, 3, 3, 6, 9, 50},                        // a partition
		{9, 20, 7, 0, 7, 1, 7, 2},                         // the singleton crashes
		{9, 20, 8, 0, 5, 1, 2, 0},                         // a save, a call, a stop
		{9, 20, 5, 9, 0, 0, 0, 1},                         // a call from x, two crashes
		{3, 1, 3, 2, 9, 60, 4, 1, 4, 2},                   // one cut off, then back
		{10, 0, 9, 20, 2, 0, 9, 60, 10, 1, 9, 60},         // timers in lockstep, a stop
		{9, 20, 11, 13, 11, 26, 5, 0, 9, 40, 6, 0, 9, 40}, // slow links, a call, a resignation
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, ops []byte) {
		synctest.Test(t, func(t *testing.T) { newFuzzWorld(t, ops).run(ops) })
	})
}

var voters = []string{"a", "b", "c"}

// slowest is the longest a slow link holds a message: past two election
// timeouts, so that a vote may arrive in a later term's campaign.
const slowest = 8 * defaultHeartbeatInterval

// fuzzWorld is the cluster FuzzCluster drives, and what it saw.
type fuzzWorld struct {
	t     *testing.T
	c     *proctest.Cluster
	cl    Cluster
	disks map[string]*disk
	up    map[string]bool
	calls sync.WaitGroup

	mu       sync.Mutex
	seed     uint64                  // the input's hash
	rngs     map[string]*rand.Rand   // a stream per timer's jitter and per link's delay
	lockstep bool                    // no jitter: voters time out together
	slow     map[link]time.Duration  // how long a link holds each message
	leaders  map[uint64]string       // by term
	votes    map[vote]string         // each voter's vote, by term
	returned map[uint64]int64        // the highest checkpoint that returned, by term
	versions map[string]core.Version // each voter's last saved
	broken   []string                // the properties broken, and how
}

type vote struct {
	voter string
	term  uint64
}

// link is the way from one voter's elector to another's.
type link struct{ from, to string }

func newFuzzWorld(t *testing.T, ops []byte) *fuzzWorld {
	h := fnv.New64a()
	h.Write(ops)
	w := &fuzzWorld{
		seed:    h.Sum64(),
		rngs:    map[string]*rand.Rand{},
		t:       t,
		c:       proctest.New(t, append(slices.Clone(voters), "x")...),
		cl:      Cluster{Name: "fuzz", Voters: voters},
		disks:   map[string]*disk{},
		up:      map[string]bool{},
		leaders: map[uint64]string{},
		votes:   map[vote]string{},
		slow:    map[link]time.Duration{},

		returned: map[uint64]int64{},
		versions: map[string]core.Version{},
	}
	for _, n := range voters {
		w.disks[n] = &disk{mem: Memory(), delay: 5 * time.Millisecond}
		w.start(n)
	}
	return w
}

func (w *fuzzWorld) start(node string) {
	w.t.Helper()
	spec := Spec[*wrapperspb.Int64Value]{
		Cluster: w.cl,
		Store:   w.disks[node].store(),
		Singleton: func(l *Lease[*wrapperspb.Int64Value], s *wrapperspb.Int64Value) (actor.ChildSpec, error) {
			return actor.Child("counter", func() *fuzzCounter { return &fuzzCounter{w: w, lease: l, n: s.GetValue() & (1<<32 - 1)} }), nil
		},
		observe: w.observe,
		jitter:  func(d time.Duration) time.Duration { return w.jitter(node, d) },
		delay:   func(peer string) time.Duration { return w.delay(node, peer) },
	}
	if _, err := Start(w.c.Node(node), spec); err != nil {
		w.t.Fatal(err)
	}
	w.up[node] = true
}

// run carries out ops, makes the cluster whole and quiet, and checks it.
func (w *fuzzWorld) run(ops []byte) {
	ops = ops[:min(len(ops), 128)]
	for ; len(ops) >= 2; ops = ops[2:] {
		w.do(ops[0], ops[1])
	}
	w.calls.Wait()
	w.mu.Lock()
	w.lockstep = false
	clear(w.slow)
	w.mu.Unlock()
	for _, n := range voters {
		for _, o := range append(slices.Clone(voters), "x") {
			if n != o {
				w.c.Heal(n, o)
			}
		}
		if !w.up[n] {
			w.c.Restart(n)
			w.start(n)
		}
	}
	// The longest backoff, and an election.
	w.agree(70 * defaultElectionTimeout)
	// What the slow links held before they were cleared arrives, so that
	// no goroutine sleeps once the bubble ends.
	time.Sleep(slowest)
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.broken) > 0 {
		w.t.Fatalf("%q", w.broken)
	}
	if len(w.leaders) == 0 {
		w.t.Fatal("the checks saw no leader: Spec.observe is not called")
	}
}

// do carries out the operation op, on the voters and the node arg names.
func (w *fuzzWorld) do(op, arg byte) {
	n, o := voters[arg%3], append(slices.Clone(voters), "x")[arg/3%4]
	switch op % 12 {
	case 0, 2: // a crash, or a stop
		if w.up[n] {
			w.disks[n].crash()
			if op%12 == 0 {
				w.c.Kill(n)
			} else {
				w.c.Stop(n)
			}
			w.up[n] = false
		}
	case 1:
		if !w.up[n] {
			w.c.Restart(n)
			w.start(n)
		}
	case 3:
		if n != o {
			w.c.Partition(n, o)
		}
	case 4:
		if n != o {
			w.c.Heal(n, o)
		}
	case 5: // a call of the singleton, from o
		if o == "x" || w.up[o] {
			from := w.c.Node(o)
			w.calls.Go(func() {
				ctx, cancel := context.WithTimeout(w.t.Context(), time.Second)
				defer cancel()
				_, _ = w.cl.Call[*wrapperspb.Int64Value](ctx, from, "counter", wrapperspb.Int64(1))
			})
		}
	case 6:
		if w.up[n] {
			node := w.c.Node(n)
			w.calls.Go(func() {
				ctx, cancel := context.WithTimeout(w.t.Context(), time.Second)
				defer cancel()
				_ = w.cl.Resign(ctx, node)
			})
		}
	case 7, 8: // the singleton crashes, or saves
		if w.up[n] {
			d := int64(1)
			if op%12 == 7 {
				d = -1
			}
			_ = proc.Named[*wrapperspb.Int64Value](n, "counter").Send(w.t.Context(), w.c.Node(n), wrapperspb.Int64(d))
		}
	case 9:
		time.Sleep(time.Duration(arg%64+1) * 10 * time.Millisecond)
	case 10: // timers in lockstep, or jittered again
		w.mu.Lock()
		w.lockstep = arg%2 == 0
		w.mu.Unlock()
	case 11: // messages from n to o held up to slowest, or not
		if n != o && o != "x" {
			w.mu.Lock()
			w.slow[link{n, o}] = time.Duration(arg/12%9) * slowest / 8
			w.mu.Unlock()
		}
	}
}

// delay is how long a message from one voter to another is held: a random
// time up to the link's slowness, so that messages overtake each other.
func (w *fuzzWorld) delay(from, to string) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	if d := w.slow[link{from, to}]; d > 0 {
		return w.draw("delay "+from+" "+to, d)
	}
	return 0
}

// jitter is the random part of node's timers: none in lockstep.
func (w *fuzzWorld) jitter(node string, n time.Duration) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.lockstep {
		return 0
	}
	return w.draw("jitter "+node, n)
}

// draw is a random duration below n from the stream key names, seeded from
// the input: each is drawn by one goroutine, so that its draws do not
// depend on how the others' interleave.
func (w *fuzzWorld) draw(key string, n time.Duration) time.Duration {
	r, ok := w.rngs[key]
	if !ok {
		h := fnv.New64a()
		h.Write([]byte(key))
		r = rand.New(rand.NewPCG(w.seed, h.Sum64()))
		w.rngs[key] = r
	}
	return time.Duration(r.Int64N(int64(n)))
}

// agree waits up to d for the voters to agree on a leader, whose singleton
// runs. A link that a cut broke may fail a call made once it is healed:
// the next one dials again.
func (w *fuzzWorld) agree(d time.Duration) {
	w.t.Helper()
	var last []Info
	var err error
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		last, err = last[:0], nil
		for _, n := range voters {
			var i Info
			if i, err = w.cl.Status(w.t.Context(), w.c.Node("x"), n); err != nil {
				break
			}
			last = append(last, i)
		}
		if err == nil && agreed(last) {
			return
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.broken = append(w.broken, fmt.Sprintf("no leader within %v: %+v, %v", d, last, err))
}

// agreed reports whether every voter follows one leader, whose singleton
// runs.
func agreed(st []Info) bool {
	l := st[0].Leader
	return l != "" && !slices.ContainsFunc(st, func(i Info) bool { return i.Leader != l }) &&
		!slices.ContainsFunc(st, func(i Info) bool { return i.Node == l && i.Singleton.IsZero() })
}

// observe checks each step of each voter's core against the model's
// properties.
func (w *fuzzWorld) observe(node string, eff core.Effects, st core.Status) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if st.Role == core.Leader {
		if l, ok := w.leaders[st.Term]; ok && l != node {
			w.broken = append(w.broken, fmt.Sprintf("ElectionSafety: %s and %s lead term %d", l, node, st.Term))
		}
		w.leaders[st.Term] = node
	}
	if st.Vote != "" {
		k := vote{node, st.Term}
		if c, ok := w.votes[k]; ok && c != st.Vote {
			w.broken = append(w.broken, fmt.Sprintf("VoteOnce: %s voted for %s and %s in term %d", node, c, st.Vote, st.Term))
		}
		w.votes[k] = st.Vote
	}
	w.versions[node] = st.Version
	if s := eff.Start; s != nil {
		// A majority saved a state of the singleton's term, which its
		// leader stamps on its election, or a later one's.
		held := 0
		for _, v := range w.versions {
			if v.Term >= s.Term {
				held++
			}
		}
		if eff.Commit.Term != s.Term || held < len(voters)/2+1 {
			w.broken = append(w.broken, fmt.Sprintf("SingletonCommitted: %s started term %d's singleton at commit %v, %d voters holding it", node, s.Term, eff.Commit, held))
		}
		// A checkpoint that returned is committed: every later term's
		// leader holds it, or a later state. A leader of its own term or an
		// earlier one may still start: its singleton runs beside the newer
		// one (docs/DESIGN.md, Time).
		var v wrapperspb.Int64Value
		_ = proto.Unmarshal(s.Value, &v)
		for term, n := range w.returned {
			if term < s.Term && v.GetValue() < n {
				w.broken = append(w.broken, fmt.Sprintf("CommittedSurvives: %s started term %d's singleton from %s; %s of term %d returned", node, s.Term, unstamp(v.GetValue()), unstamp(n), term))
			}
		}
	}
}

// stamp is the singleton's state: the term of the singleton that wrote it
// above its count, so that states order as their versions do.
func stamp(term uint64, n int64) int64 { return int64(term)<<32 | n }

// unstamp shows a state as term.count.
func unstamp(s int64) string { return fmt.Sprintf("%d.%d", s>>32, s&(1<<32-1)) }

// fuzzCounter is the singleton: a call adds to its count and checkpoints
// it; a message adds 1 and saves, or crashes it. Its state is the count,
// stamped.
type fuzzCounter struct {
	w     *fuzzWorld
	lease *Lease[*wrapperspb.Int64Value]
	n     int64 // the count
}

func (c *fuzzCounter) HandleCall(p *proc.Process[*wrapperspb.Int64Value], m proc.Msg[*wrapperspb.Int64Value]) (proto.Message, error) {
	c.n += m.Body.GetValue()
	s := stamp(c.lease.Term(), c.n)
	if err := c.lease.Checkpoint(p.Context(), wrapperspb.Int64(s)); err != nil {
		return nil, err
	}
	c.w.mu.Lock()
	c.w.returned[c.lease.Term()] = max(c.w.returned[c.lease.Term()], s)
	c.w.mu.Unlock()
	return wrapperspb.Int64(c.n), nil
}

func (c *fuzzCounter) HandleMessage(_ *proc.Process[*wrapperspb.Int64Value], m proc.Msg[*wrapperspb.Int64Value]) error {
	if m.Body.GetValue() < 0 {
		return errors.New("counter: crashed")
	}
	c.n++
	return c.lease.Save(wrapperspb.Int64(stamp(c.lease.Term(), c.n)))
}

// disk is a voter's Store across its node's restarts: a save still under
// way when the node crashes is lost, as a write not yet synced would be.
type disk struct {
	mem   Store
	delay time.Duration // how long a save takes

	mu    sync.Mutex
	epoch int // the node's crashes
}

func (d *disk) store() Store {
	d.mu.Lock()
	defer d.mu.Unlock()
	return &crashable{d: d, epoch: d.epoch}
}

func (d *disk) crash() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.epoch++
}

// crashable is a disk as one incarnation of its node sees it.
type crashable struct {
	d     *disk
	epoch int
}

func (c *crashable) Load() ([]byte, error) { return c.d.mem.Load() }

func (c *crashable) Save(b []byte) error {
	time.Sleep(c.d.delay)
	c.d.mu.Lock()
	defer c.d.mu.Unlock()
	if c.d.epoch != c.epoch {
		return errors.New("lost in a crash")
	}
	return c.d.mem.Save(b)
}

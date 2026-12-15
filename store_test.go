package leader_test

import (
	"bytes"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/actor"
	"braid.services/leader"
	leaderv1 "braid.services/leader/proto/braid/leader/v1"
	"braid.services/proc"
	"braid.services/proc/proctest"
)

// File keeps what was saved last, and leaves no temporary behind.
// Guards I18.
func TestFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "count.election")
	s := leader.File(path)
	if b, err := s.Load(); b != nil || err != nil {
		t.Fatalf("a missing file: %q, %v", b, err)
	}
	for _, want := range [][]byte{[]byte("one"), []byte("two")} {
		if err := s.Save(want); err != nil {
			t.Fatal(err)
		}
		if b, err := s.Load(); !bytes.Equal(b, want) || err != nil {
			t.Fatalf("%q, %v; want %q", b, err, want)
		}
	}
	if _, err := os.Stat(path + ".tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the temporary file stays: %v", err)
	}
}

// A save that fails before the rename leaves the previous file.
// Guards I18.
func TestFileFails(t *testing.T) {
	dir := t.TempDir()
	if err := leader.File(filepath.Join(dir, "missing", "f")).Save([]byte("x")); err == nil {
		t.Error("saved into a missing directory")
	}
	// A directory where the file, or its temporary, would be.
	kept := leader.File(filepath.Join(dir, "tmp"))
	if err := kept.Save([]byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "tmp.tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := kept.Save([]byte("new")); err == nil {
		t.Error("saved over a directory's temporary")
	}
	if b, err := kept.Load(); string(b) != "old" || err != nil {
		t.Errorf("after a failed save: %q, %v", b, err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "d", "in"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := leader.File(filepath.Join(dir, "d")).Save([]byte("x")); err == nil {
		t.Error("renamed over a directory")
	}
	if _, err := leader.File(dir).Load(); err == nil {
		t.Error("loaded a directory")
	}
}

// Memory keeps a copy of what was saved last, and hands out copies.
func TestMemory(t *testing.T) {
	s := leader.Memory()
	if b, err := s.Load(); b != nil || err != nil {
		t.Fatalf("%q, %v", b, err)
	}
	in := []byte("one")
	if err := s.Save(in); err != nil {
		t.Fatal(err)
	}
	in[0] = 'X'
	out, _ := s.Load()
	out[1] = 'X'
	if b, _ := s.Load(); string(b) != "one" {
		t.Fatalf("%q: not a copy", b)
	}
}

// failing is a Store whose first saves fail.
type failing struct {
	leader.Store
	fails atomic.Int32
}

func (f *failing) Save(b []byte) error {
	if f.fails.Add(-1) >= 0 {
		return errors.New("disk full")
	}
	return f.Store.Save(b)
}

// A save that fails ends the elector, which its supervisor starts again
// from what the Store holds.
// Guards I05.
func TestSaveFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a")
		f := &failing{Store: w.stores["a"]}
		f.fails.Store(1)
		w.stores["a"] = f
		w.started()
		first, _ := w.c.Node("a").Whereis(leader.ElectorName("count"))
		w.mustAdd("a", 3, 3)
		if f.fails.Load() >= 0 {
			t.Fatal("no save failed")
		}
		if now, _ := w.c.Node("a").Whereis(leader.ElectorName("count")); now == first {
			t.Fatalf("the elector %v did not end", now)
		}
	})
}

// A checkpoint whose save fails is not answered as held, though the only
// voter holds it.
// Guards I05.
func TestCheckpointSaveFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a")
		f := &failing{Store: w.stores["a"]}
		w.stores["a"] = f
		w.started()
		w.mustAdd("a", 1, 1)
		f.fails.Store(1)
		if err := w.lease("a").Checkpoint(t.Context(), wrapperspb.Int64(9)); !errors.Is(err, leader.ErrNotLeader) {
			t.Fatalf("a checkpoint not saved: %v", err)
		}
	})
}

// renamed makes a save visible before its directory sync succeeds.
type renamed struct {
	leader.Store
	durable leader.Store
	fail    atomic.Int32
}

func (s *renamed) Save(b []byte) error {
	if err := s.Store.Save(b); err != nil {
		return err
	}
	if s.fail.Add(-1) >= 0 {
		return errors.New("directory sync failed")
	}
	return s.durable.Save(b)
}

// A follower must make a visible save durable before acknowledging it.
// Guards I03, I05.
func TestRecoveryBeforeAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c")
		for n := range w.stores {
			w.stores[n] = &renamed{Store: leader.Memory(), durable: leader.Memory()}
		}
		w.started()
		w.mustAdd("a", 1, 1)
		l := w.leaderOf()
		rest := w.others(l)
		f, other := rest[0], rest[1]
		w.c.Kill(other) // the checkpoint needs f's ack
		s := w.stores[f].(*renamed)
		s.fail.Store(2) // the checkpoint and the first recovery
		if err := w.lease(l).Checkpoint(w.ctx(), wrapperspb.Int64(42)); err != nil {
			t.Fatal(err)
		}
		w.c.Kill(f)
		w.c.Kill(l)
		w.stores[f] = s.durable
		w.restart(f)
		w.restart(other)
		w.mustAdd(f, 0, 42)
	})
}

// A Store in a directory that cannot be opened, to sync it, is not
// written to.
// Guards I18.
func TestFileInADirectoryNotOpened(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root opens any directory")
	}
	dir := filepath.Join(t.TempDir(), "d")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	f := leader.File(filepath.Join(dir, "s"))
	if err := f.Save([]byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	if err := f.Save([]byte("new")); err == nil {
		t.Error("saved without the directory")
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if b, err := f.Load(); string(b) != "old" || err != nil {
		t.Errorf("%q, %v", b, err)
	}
}

// noVoteFor is a Store that cannot save a vote for candidate.
type noVoteFor struct {
	leader.Store
	candidate string
}

func (s noVoteFor) Save(b []byte) error {
	var saved leaderv1.Saved
	if err := proto.Unmarshal(b, &saved); err != nil || saved.GetVote() == s.candidate {
		return errors.New("disk full")
	}
	return s.Store.Save(b)
}

// A vote goes out only once it is saved: here b and c cannot save a vote
// for a, the only voter that campaigns, which is never elected.
// Guards I05.
func TestVoteSavedFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c")
		for _, n := range []string{"b", "c"} {
			w.stores[n] = noVoteFor{w.stores[n], "a"}
		}
		w.tune = func(node string, s *leader.Spec[state]) {
			if node != "a" {
				s.ElectionTimeout = time.Hour
			}
		}
		w.started()
		time.Sleep(5 * time.Second)
		if i := w.status("a"); i.Role == leader.Leader || i.Leader != "" {
			t.Fatalf("elected without a vote saved: %+v", i)
		}
	})
}

// exitReasons records each process's exit reason.
type exitReasons struct {
	mu      *sync.Mutex
	reasons map[proc.PID]string
}

func (h exitReasons) OnExit(i proc.Info, reason string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.reasons[i.PID] = reason
}

// A Store that cannot be loaded, or holds a voter set that names a voter
// twice, keeps the elector from starting, which exits with why: its
// supervisor gives up.
func TestLoadFails(t *testing.T) {
	twice, err := proto.Marshal(&leaderv1.Saved{Term: 1, Voters: []string{"a", "a"}})
	if err != nil {
		t.Fatal(err)
	}
	large, err := proto.Marshal(&leaderv1.Saved{Value: make([]byte, 32<<10+1)})
	if err != nil {
		t.Fatal(err)
	}
	for saved, why := range map[string]string{
		"\xff":        "loading from the Store",
		string(twice): "each voter once",
		string(large): leader.ErrTooLarge.Error(),
	} {
		synctest.Test(t, func(t *testing.T) {
			exits := exitReasons{mu: &sync.Mutex{}, reasons: map[proc.PID]string{}}
			w := newWorldWith(t, []proctest.Option{proctest.WithConfig(func(_ string, cfg *proc.Config) { cfg.Hooks = []proc.Hooks{{OnExit: exits.OnExit}} })}, "a")
			if err := w.stores["a"].Save([]byte(saved)); err != nil {
				t.Fatal(err)
			}
			sup := w.start("a")
			time.Sleep(time.Minute)
			synctest.Wait()
			exits.mu.Lock()
			reason, ok := exits.reasons[sup]
			reasons := slices.Collect(maps.Values(exits.reasons))
			exits.mu.Unlock()
			if !ok || reason != actor.ReasonMaxRestarts {
				t.Fatalf("%x: the supervisor's exit: %q, %v; want %q", saved, reason, ok, actor.ReasonMaxRestarts)
			}
			if !slices.ContainsFunc(reasons, func(r string) bool { return strings.Contains(r, why) }) {
				t.Fatalf("%x: no exit says %q: %q", saved, why, reasons)
			}
			if _, ok := w.c.Node("a").Whereis(leader.ElectorName("count")); ok {
				t.Fatalf("%x: an elector runs", saved)
			}
		})
	}
}

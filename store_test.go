package leader_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"braid.services/leader"
)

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

func TestFileFails(t *testing.T) {
	dir := t.TempDir()
	if err := leader.File(filepath.Join(dir, "missing", "f")).Save([]byte("x")); err == nil {
		t.Error("saved into a missing directory")
	}
	// A directory where the file, or its temporary, would be.
	if err := os.MkdirAll(filepath.Join(dir, "tmp.tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := leader.File(filepath.Join(dir, "tmp")).Save([]byte("x")); err == nil {
		t.Error("saved over a directory's temporary")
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
func TestSaveFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a")
		f := &failing{Store: w.stores["a"]}
		f.fails.Store(1)
		w.stores["a"] = f
		w.started()
		w.mustAdd("a", 3, 3)
		if f.fails.Load() >= 0 {
			t.Fatal("no save failed")
		}
	})
}

// A Store that cannot be loaded keeps the elector from starting: its
// supervisor gives up.
func TestLoadFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a")
		if err := w.stores["a"].Save([]byte{0xff}); err != nil {
			t.Fatal(err)
		}
		sup := w.start("a")
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if _, err := w.c.Node("a").Wait(ctx, sup); err != nil {
			t.Fatal(err)
		}
		if _, ok := w.c.Node("a").Whereis(leader.ElectorName("count")); ok {
			t.Fatal("an elector runs")
		}
	})
}

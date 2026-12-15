package leader

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
)

// A Store keeps a voter's term, its vote and the state it holds across
// restarts of its elector and of its node. The elector saves to it before
// anything that tells of them goes out, as Raft does: without one, a
// restarted voter could vote twice in a term. Each voter needs a Store of
// its own.
type Store interface {
	// Load returns what Save saved last, or nothing if it never did.
	// A failed Save may leave the old value or the new one. The elector
	// saves a nonempty value again before using it.
	Load() ([]byte, error)
	// Save replaces what is saved with b. Success means b would outlast
	// a crash of the machine, even if it was already visible to Load.
	Save(b []byte) error
}

// File is a Store in the file at path. Save writes path.tmp, syncs it,
// renames it over path and syncs the directory, so a crash leaves the old
// contents or the new. A file lost, or restored from a backup, has forgotten
// the votes cast since: the voter could vote twice in a term, and two
// leaders be elected in it.
func File(path string) Store { return file(path) }

type file string

func (f file) Load() ([]byte, error) {
	b, err := os.ReadFile(string(f))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return b, err
}

func (f file) Save(b []byte) error {
	path := string(f)
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	w, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err == nil {
		_, err = w.Write(b)
		err = errors.Join(err, w.Sync(), w.Close())
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err == nil {
		err = dir.Sync()
	}
	return errors.Join(err, dir.Close())
}

// Memory is a Store in memory: for tests, and for voters that run in one
// process, where it outlives an elector, or a node, restarted in it.
func Memory() Store { return new(memory) }

type memory struct {
	mu sync.Mutex
	b  []byte
}

func (m *memory) Load() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return bytes.Clone(m.b), nil
}

func (m *memory) Save(b []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.b = bytes.Clone(b)
	return nil
}

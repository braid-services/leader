package leader

import (
	"fmt"
	"testing"

	"braid.services/proc"

	"braid.services/leader/internal/core"
)

// Status reports a pre-candidate as a follower: nothing changed for the
// others yet.
func TestRoles(t *testing.T) {
	for r, want := range map[core.Role]Role{
		core.Follower:     Follower,
		core.PreCandidate: Follower,
		core.Candidate:    Candidate,
		core.Leader:       Leader,
	} {
		if got := roleOf(wireRole(r)); got != want {
			t.Errorf("%v: %v", r, got)
		}
	}
}

// A call is asked again only when it never reached the process: a link
// error that says so, or a full mailbox; an answer never is, whatever its
// text.
func TestUnsent(t *testing.T) {
	for err, want := range map[error]bool{
		nil:                                      false,
		proc.ErrMailboxFull:                      true,
		proc.ErrNoProc:                           false,
		proc.ErrNoConnection:                     false,
		&proc.LinkError{Peer: "a", Unsent: true}: true,
		&proc.LinkError{Peer: "a"}:               false,
		fmt.Errorf("call: %w", proc.ErrMailboxFull):         true,
		&proc.RemoteError{Msg: proc.ErrMailboxFull.Error()}: false,
	} {
		if got := unsent(err); got != want {
			t.Errorf("%v: %v", err, got)
		}
	}
}

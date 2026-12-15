package leader_test

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/actor"
	"braid.services/leader"
)

// A spec missing what it needs, or with timings that cannot work, is
// refused, by Start and by Child.
func TestSpecRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c")
		for _, c := range []struct {
			name string
			edit func(*leader.Spec[state])
			want string
		}{
			{"no name", func(s *leader.Spec[state]) { s.Cluster.Name = "" }, "Name is required"},
			{"no voters", func(s *leader.Spec[state]) { s.Cluster.Voters = nil }, "each voter once"},
			{"a voter twice", func(s *leader.Spec[state]) { s.Cluster.Voters = []string{"a", "b", "a"} }, "each voter once"},
			{"an empty voter", func(s *leader.Spec[state]) { s.Cluster.Voters = []string{"a", ""} }, "each voter once"},
			{"oversized voters", func(s *leader.Spec[state]) { s.Cluster.Voters = []string{strings.Repeat("v", 8<<10)} }, "too large"},
			{"small budget", func(s *leader.Spec[state]) { s.MaxMessageSize = 64<<10 - 1 }, "at least"},
			{"no store", func(s *leader.Spec[state]) { s.Store = nil }, "Store is required"},
			{"no singleton", func(s *leader.Spec[state]) { s.Singleton = nil }, "Singleton is required"},
			{"slow heartbeats", func(s *leader.Spec[state]) { s.HeartbeatInterval = time.Second }, "shorter than"},
			{"heartbeats as slow", func(s *leader.Spec[state]) { s.ElectionTimeout, s.HeartbeatInterval = time.Second, time.Second }, "shorter than"},
			{"a negative timeout", func(s *leader.Spec[state]) { s.ElectionTimeout = -time.Second }, "negative"},
			{"a negative interval", func(s *leader.Spec[state]) { s.HeartbeatInterval = -time.Second }, "negative"},
		} {
			s := w.spec("a")
			c.edit(&s)
			if _, err := leader.Start(w.c.Node("a"), s); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%s: Start: %v", c.name, err)
			}
			if _, err := leader.Child("election", s); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%s: Child: %v", c.name, err)
			}
		}
		anyState := leader.Spec[proto.Message]{Cluster: w.cl, Store: leader.Memory(), Singleton: func(*leader.Lease[proto.Message], proto.Message) (actor.ChildSpec, error) {
			return actor.ChildSpec{}, nil
		}}
		if _, err := leader.Start(w.c.Node("a"), anyState); err == nil || !strings.Contains(err.Error(), "message type") {
			t.Errorf("an interface for the state: %v", err)
		}
	})
}

// Child puts the election in a supervisor of the caller's.
func TestChild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c")
		for _, n := range w.cl.Voters {
			s := w.spec(n)
			s.ElectionTimeout, s.HeartbeatInterval = time.Second, 100*time.Millisecond
			child, err := leader.Child("election", s)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := actor.Supervise(w.c.Node(n), actor.Spec{Children: []actor.ChildSpec{child}}); err != nil {
				t.Fatal(err)
			}
			if _, ok := w.c.Node(n).Whereis("election"); !ok {
				t.Fatalf("no election on %s", n)
			}
		}
		w.mustAdd("x", 2, 2)
	})
}

// The elector shows what it believes through proc's Inspect, and its
// relays are labelled.
func TestInspect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a", "b", "c").started()
		w.mustAdd("a", 1, 1)
		l := w.leaderOf()
		m := w.inspect(l)
		if m["role"] != "leader" || m["leader"] != l || m["term"] == "" || m["state"] != m["term"]+".1" || m["singleton"] != "running" || m["voters"] != "a,b,c" {
			t.Fatalf("%v", m)
		}
		if _, ok := m["backoff"]; ok {
			t.Fatalf("%v", m)
		}
		relays := 0
		for _, p := range w.c.Node(l).Processes() {
			if p.Label == "leader relay" {
				relays++
			}
		}
		if relays != 2 {
			t.Fatalf("%d relays", relays)
		}
	})
}

func TestRoleString(t *testing.T) {
	for r, want := range map[leader.Role]string{
		leader.Follower:  "follower",
		leader.Candidate: "candidate",
		leader.Leader:    "leader",
		7:                "leader.Role(7)",
	} {
		if got := r.String(); got != want {
			t.Errorf("%d: %q", r, got)
		}
	}
}

// ElectorName is where Status and Resign find the elector.
func TestElectorName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a").started()
		if _, ok := w.c.Node("a").Whereis(leader.ElectorName("count")); !ok {
			t.Fatal("no elector")
		}
	})
}

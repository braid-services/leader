package leader_test

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"braid.services/actor"

	"braid.services/leader"
)

// A spec missing what it needs, or with timings that cannot work, is
// refused, by Start and by Child, as is a Start on a node that does not
// vote.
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
			{"no store", func(s *leader.Spec[state]) { s.Store = nil }, "Store is required"},
			{"no singleton", func(s *leader.Spec[state]) { s.Singleton = nil }, "Singleton is required"},
			{"slow heartbeats", func(s *leader.Spec[state]) { s.HeartbeatInterval = time.Second }, "shorter than"},
			{"a negative timeout", func(s *leader.Spec[state]) { s.ElectionTimeout = -time.Second }, "shorter than"},
			{"a negative interval", func(s *leader.Spec[state]) { s.HeartbeatInterval = -time.Second }, "shorter than"},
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
		if _, err := leader.Start(w.c.Node("x"), w.spec("a")); err == nil || !strings.Contains(err.Error(), "not among the voters") {
			t.Errorf("x started: %v", err)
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

// Child on a node that does not vote starts no elector: its supervisor
// gives up.
func TestChildOnANonVoter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, "a")
		child, err := leader.Child("election", w.spec("a"))
		if err != nil {
			t.Fatal(err)
		}
		sup, err := actor.Supervise(w.c.Node("x"), actor.Spec{Children: []actor.ChildSpec{child}})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if _, err := w.c.Node("x").Wait(ctx, sup); err != nil {
			t.Fatal(err)
		}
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
		if m["role"] != "leader" || m["leader"] != l || m["term"] == "" || m["state"] != m["term"]+".1" || m["singleton"] != "running" {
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

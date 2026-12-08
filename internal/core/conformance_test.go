package core

import (
	"bytes"
	"compress/gzip"
	"encoding/json/v2"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// The conformance test replays traces of spec/election.qnt, made by
// quint run --mbt (spec/run.sh traces), against the core: the input each
// step of the model took goes to the elector of the voter it took, and
// then every voter's state must be the model's, what the step sent the
// messages the model sent, and what it saved what the model saved.
//
// The traces under testdata/traces always run; LEADER_TRACES names a
// directory of more, which CI fills with fresh seeds.

// Guards I01, I02, I03, I04, I07, I08, I10, I11, I23.
func TestConformance(t *testing.T) {
	files, err := filepath.Glob("testdata/traces/*.itf.json.gz")
	if err != nil {
		t.Fatal(err)
	}
	if dir := os.Getenv("LEADER_TRACES"); dir != "" {
		more, err := filepath.Glob(filepath.Join(dir, "*.itf.json"))
		if err != nil {
			t.Fatal(err)
		}
		if len(more) == 0 {
			t.Fatalf("no traces in LEADER_TRACES=%s", dir)
		}
		files = append(files, more...)
	}
	if len(files) == 0 {
		t.Fatal("no traces")
	}
	for _, f := range files {
		t.Run(filepath.Base(f), func(t *testing.T) { replay(t, readTrace(t, f)) })
	}
}

func readTrace(t *testing.T, path string) map[string]any {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var r io.Reader = f
	if strings.HasSuffix(path, ".gz") {
		z, err := gzip.NewReader(f)
		if err != nil {
			t.Fatal(err)
		}
		r = z
	}
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	var tr map[string]any
	if err := json.Unmarshal(b, &tr); err != nil {
		t.Fatal(err)
	}
	return tr
}

// The model's values, as the ITF trace encodes them.

func rec(v any) map[string]any { return v.(map[string]any) }

func num(v any) int64 {
	n, err := strconv.ParseInt(rec(v)["#bigint"].(string), 10, 64)
	if err != nil {
		panic(err)
	}
	return n
}

func elems(v any) []any { return rec(v)["#set"].([]any) }

func pairs(v any) [][]any {
	var ps [][]any
	for _, p := range rec(v)["#map"].([]any) {
		ps = append(ps, p.([]any))
	}
	return ps
}

func name(i int64) string {
	if i < 0 {
		return ""
	}
	return fmt.Sprintf("n%02d", i) // sorted as the model's numbers
}

func version(v any) Version {
	r := rec(v)
	return Version{Term: uint64(num(r["term"])), Seq: uint64(num(r["seq"]))}
}

// lineage encodes a model's state, the checkpoints it went through, as
// the bytes the core carries: a change to the voter set keeps them.
func lineage(v any) []byte {
	var b []byte
	for _, c := range v.([]any) {
		if rec(c)["change"].(bool) {
			continue
		}
		if len(b) > 0 {
			b = append(b, ';')
		}
		x := version(rec(c)["version"])
		b = fmt.Appendf(b, "%d.%d", x.Term, x.Seq)
	}
	return b
}

func names(v any) []string {
	var ns []string
	for _, x := range elems(v) {
		ns = append(ns, name(num(x)))
	}
	slices.Sort(ns)
	return ns
}

var kinds = map[string]Kind{
	"prevote": PreVote, "prevoteReply": PreVoteReply, "vote": Vote, "voteReply": VoteReply,
	"heartbeat": Heartbeat, "ack": Ack, "timeoutNow": TimeoutNow,
}

var roles = map[string]Role{"follower": Follower, "precandidate": PreCandidate, "candidate": Candidate, "leader": Leader}

var singletons = map[string]Singleton{"none": NotStarted, "running": Running, "stopping": Stopping, "stopped": Stopped}

func message(v any) (src, dst string, m Message) {
	r := rec(v)
	return name(num(r["src"])), name(num(r["dst"])), Message{
		Kind:     kinds[r["kind"].(string)],
		Term:     uint64(num(r["term"])),
		Granted:  r["granted"].(bool),
		Transfer: r["transfer"].(bool),
		HasState: r["hasState"].(bool),
		Version:  version(r["version"]),
		Value:    lineage(r["value"]),
		Voters:   names(r["voters"]),
	}
}

// key is a message as a set of them tells it apart.
func key(src, dst string, m Message) string {
	return fmt.Sprintf("%s>%s %v t%d g%t x%t s%t %v %q %q", src, dst, m.Kind, m.Term, m.Granted, m.Transfer, m.HasState, m.Version, m.Value, m.Voters)
}

func messages(v any) map[string]bool {
	ms := map[string]bool{}
	for _, x := range elems(v) {
		ms[key(message(x))] = true
	}
	return ms
}

func saved(v any) Saved {
	r := rec(v)
	return Saved{
		Term: uint64(num(r["term"])), Vote: name(num(r["vote"])), Version: version(r["version"]),
		Value: lineage(r["value"]), Voters: names(r["voters"]),
	}
}

func sameSaved(a, b Saved) bool {
	return a.Term == b.Term && a.Vote == b.Vote && a.Version == b.Version && bytes.Equal(a.Value, b.Value) &&
		slices.Equal(a.Voters, b.Voters)
}

func keys(s set) []string { return slices.Sorted(maps.Keys(s)) }

// differs lists the fields where e is not the model's voter mv.
func differs(e *Elector, mv map[string]any) []string {
	var d []string
	check := func(field string, ok bool, got, want any) {
		if !ok {
			d = append(d, fmt.Sprintf("%s: core %v, model %v", field, got, want))
		}
	}
	term := uint64(num(mv["term"]))
	check("term", e.term == term, e.term, term)
	vote := name(num(mv["vote"]))
	check("vote", e.vote == vote, e.vote, vote)
	role := roles[mv["role"].(string)]
	check("role", e.role == role, e.role, role)
	leader := name(num(mv["leader"]))
	check("leader", e.leader == leader, e.leader, leader)
	check("heard", e.heard == mv["heard"].(bool), e.heard, mv["heard"])
	check("backoff", e.backoff == mv["backoff"].(bool), e.backoff, mv["backoff"])
	ver := version(mv["version"])
	check("version", e.version == ver, e.version, ver)
	val := lineage(mv["value"])
	check("value", bytes.Equal(e.value, val), string(e.value), string(val))
	pv := names(mv["preVotes"])
	check("preVotes", slices.Equal(keys(e.preVotes), pv), keys(e.preVotes), pv)
	vs := names(mv["votes"])
	check("votes", slices.Equal(keys(e.votes), vs), keys(e.votes), vs)
	for _, p := range pairs(mv["holds"]) {
		if f := name(num(p[0])); f != e.self {
			h := version(p[1])
			check("holds["+f+"]", e.holds[f] == h, e.holds[f], h)
		}
	}
	ac := names(mv["acked"])
	check("acked", slices.Equal(keys(e.acked), ac), keys(e.acked), ac)
	c := version(mv["commit"])
	check("commit", e.commit == c, e.commit, c)
	sg := singletons[mv["singleton"].(string)]
	check("singleton", e.singleton == sg, e.singleton, sg)
	check("resigning", e.resigning == mv["resigning"].(bool), e.resigning, mv["resigning"])
	ch := version(mv["changed"])
	check("changed", e.changed == ch, e.changed, ch)
	vt := names(mv["voters"])
	check("voters", slices.Equal(e.voters, vt), e.voters, vt)
	sv := saved(mv["saved"])
	check("saved", sameSaved(e.saved, sv), e.saved, sv)
	return d
}

func stateOf(st map[string]any) map[string]any {
	for k, v := range st {
		if strings.HasSuffix(k, "::s") {
			return rec(v)
		}
	}
	panic("no state variable")
}

func voters(s map[string]any) map[int64]map[string]any {
	vs := map[int64]map[string]any{}
	for _, p := range pairs(s["v"]) {
		vs[num(p[0])] = rec(p[1])
	}
	return vs
}

func pick(st map[string]any, n string) any {
	o := rec(rec(st["mbt::nondetPicks"])[n])
	if o["tag"] != "Some" {
		return nil
	}
	return o["value"]
}

func replay(t *testing.T, tr map[string]any) {
	states := tr["states"].([]any)
	start := voters(stateOf(rec(states[0])))
	var all []string
	for i := range int64(len(start)) {
		all = append(all, name(i))
	}
	first := names(start[0]["voters"]) // every node starts from the first voters
	es := make([]*Elector, len(all))
	store := make([]Saved, len(all))
	for i, n := range all {
		e, err := New(n, first, Saved{})
		if err != nil {
			t.Fatal(err)
		}
		es[i] = e
	}
	for i := 1; i < len(states); i++ {
		st := rec(states[i])
		prev, cur := stateOf(rec(states[i-1])), stateOf(st)
		pv, cv := voters(prev), voters(cur)
		act := st["mbt::actionTaken"].(string)
		v := int64(-1)
		if p := pick(st, "v"); p != nil {
			v = num(p)
		}
		var eff Effects
		step := func(in Input) { eff = es[v].Step(in) }
		switch act {
		case "Timeout":
			step(Fire{ElectionTimer})
		case "Heartbeat":
			step(Fire{HeartbeatTimer})
		case "HandOverTimeout":
			step(Fire{HandOverTimer})
		case "BackoffDone":
			step(Fire{BackoffTimer})
		case "Checkpoint":
			step(Checkpoint{Term: es[v].term, Value: lineage(cv[v]["value"])})
		case "SingletonExit":
			step(Exited{Term: es[v].term})
		case "Resign":
			step(Resign{})
		case "ChangeVoters":
			// mbtStep's set: the voter set with x put in or taken out.
			x := name(num(pick(st, "x")))
			vs := es[v].Voters()
			if i := slices.Index(vs, x); i >= 0 {
				vs = slices.Delete(vs, i, i+1)
			} else {
				vs = append(vs, x)
			}
			step(Change{Voters: vs})
		case "Restart":
			e, err := New(all[v], first, store[v])
			if err != nil {
				t.Fatal(err)
			}
			es[v] = e
		case "Deliver":
			src, dst, m := message(pick(st, "m"))
			v = int64(slices.Index(all, dst))
			step(Receive{From: src, Msg: m})
		default:
			t.Fatalf("step %d: unknown action %s", i, act)
		}
		where := fmt.Sprintf("step %d, %s of %s", i, act, name(v))
		if eff.Save != nil {
			store[v] = *eff.Save
		}
		for j, e := range es {
			if d := differs(e, cv[int64(j)]); d != nil {
				t.Fatalf("%s: %s differs from the model:\n%s", where, e.self, strings.Join(d, "\n"))
			}
		}
		// What the step sent is what the model sent.
		before, after := messages(prev["msgs"]), messages(cur["msgs"])
		sent := map[string]bool{}
		for _, env := range eff.Send {
			k := key(all[v], env.To, env.Msg)
			sent[k] = true
			if !after[k] {
				t.Fatalf("%s: the core sent what the model did not: %s", where, k)
			}
		}
		for k := range after {
			if !before[k] && !sent[k] {
				t.Fatalf("%s: the model sent what the core did not: %s", where, k)
			}
		}
		if act == "Restart" {
			continue
		}
		p, c := pv[v], cv[v]
		// Saved, as the model saved it.
		if changed := !sameSaved(saved(p["saved"]), saved(c["saved"])); changed != (eff.Save != nil) {
			t.Fatalf("%s: model saved %t, core saved %v", where, changed, eff.Save)
		}
		ps, cs := singletons[p["singleton"].(string)], singletons[c["singleton"].(string)]
		if start := ps == NotStarted && cs == Running; start != (eff.Start != nil) {
			t.Fatalf("%s: model started %t, core %v", where, start, eff.Start)
		} else if start && (eff.Start.Term != es[v].term || !bytes.Equal(eff.Start.Value, lineage(c["value"]))) {
			t.Fatalf("%s: started %v, model %s", where, eff.Start, lineage(c["value"]))
		}
		// A singleton that exited by itself is not told to stop.
		stopped := ps == Running && cs != Running || ps == Stopping && cs == NotStarted
		if stop := stopped && act != "SingletonExit"; stop != eff.Stop {
			t.Fatalf("%s: model stopped the singleton %t, core %t", where, stop, eff.Stop)
		}
		if demoted := p["role"] == "leader" && c["role"] != "leader"; demoted != eff.Demoted {
			t.Fatalf("%s: model demoted %t, core %t", where, demoted, eff.Demoted)
		}
		pc, cc := version(p["commit"]), version(c["commit"])
		if moved := c["role"] == "leader" && cc != pc; moved != (eff.Commit != Version{}) || moved && eff.Commit != cc {
			t.Fatalf("%s: model committed %v (from %v), core %v", where, cc, pc, eff.Commit)
		}
	}
}

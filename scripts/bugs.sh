#!/usr/bin/env bash
# Puts each bug of the model's variants (spec/README.md, Variants) into the
# core, one at a time, with go test -overlay, and checks that the core's
# tests catch it. The tree is not touched. It exits 0 only when every bug
# is caught.
set -uo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
core=$root/internal/core/core.go
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
failures=0

fail() {
  echo "FAIL $*"
  failures=$((failures + 1))
}

# bug <variant> <perl substitution>: the core with the substitution made
# must build, and fail its tests.
bug() {
  local name=$1 expr=$2
  perl -0pe "$expr" "$core" >"$tmp/core.go"
  if cmp -s "$core" "$tmp/core.go"; then
    fail "$name: the substitution matched nothing"
    return
  fi
  printf '{"Replace": {"%s": "%s"}}' "$core" "$tmp/core.go" >"$tmp/overlay.json"
  (cd "$root" && go test -race -count=1 -overlay "$tmp/overlay.json" ./internal/core) >"$tmp/$name.txt" 2>&1
  if grep -q -- '--- FAIL' "$tmp/$name.txt"; then
    echo "ok   $name"
  elif grep -q 'build failed\|setup failed' "$tmp/$name.txt"; then
    fail "$name: does not build"
    cat "$tmp/$name.txt"
  else
    fail "$name: the core's tests pass with it"
  fi
}

bug noStore 's/if now\.Term != e\.saved\.Term/if false && now.Term != e.saved.Term/'
bug unsavedVote 's/Saved\{Term: e\.term, Vote: e\.vote,/Saved{Term: e.term, Vote: "",/'
bug sameTermClearsVote 's/(func \(e \*Elector\) onVote\(from string, m Message\) \{\n)/$1\tif m.Term == e.term {\n\t\te.vote = ""\n\t}\n/'
bug staleVoteCounted 's/e\.role == Candidate && m\.Granted && m\.Term == e\.term/e.role == Candidate && m.Granted && m.Term <= e.term/'
bug preVoteLeader 's/e\.campaign\(false\)\n/e.campaign(false)\n\t\t\tif e.role != Leader {\n\t\t\t\te.lead()\n\t\t\t}\n/g'
bug transferSkipsVote 's/e\.campaign\(true\)\n/e.campaign(true)\n\t\t\tif e.role != Leader {\n\t\t\t\te.lead()\n\t\t\t}\n/'
bug olderState 's/m\.HasState && m\.Version\.Newer\(e\.version\)/m.HasState && m.Version != e.version/'
bug olderStateVote 's/ && m\.Version\.AtLeast\(e\.version\)//g'
bug startUncommitted 's/e\.commit, e\.singleton, e\.resigning = Version\{\}, NotStarted, false\n\te\.out\.ResetElection = true/e.commit, e.singleton, e.resigning = Version{}, Running, false\n\te.out.Start = &Start{Term: e.term, Value: e.value}\n\te.out.ResetElection = true/'

[ "$failures" -eq 0 ] && echo "ok: every bug caught" || echo "$failures failed"
[ "$failures" -eq 0 ]

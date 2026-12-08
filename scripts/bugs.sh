#!/usr/bin/env bash
# Puts each bug of the model's variants (spec/README.md, Variants) back,
# one at a time, with go test -overlay, and checks that it is caught. The
# tree is not touched. It exits 0 only when every bug is caught.
#
#   scripts/bugs.sh             each bug into the core: the core's tests fail
#   scripts/bugs.sh fuzz [time] each bug into the core, and a shell that sends
#                               before its save is done: FuzzCluster breaks
#                               the property the bug must break in one of 20
#                               replays of the tracked corpus, or else, when
#                               they all pass, by fuzzing within time
#                               (default 10m), in a copy of the tree whose
#                               corpus passes 20 replays, each bug from the
#                               tracked corpus alone
#   scripts/bugs.sh list        the names of the bugs fuzz puts back
#
# BUGS, a comma-separated list of names, puts only those back.
set -uo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
mode=${1:-tests}
fuzztime=${2:-10m}
case $mode in
tests | fuzz | list) ;;
*)
  echo "usage: scripts/bugs.sh [tests | fuzz [time] | list]" >&2
  exit 2
  ;;
esac
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
failures=0

fail() {
  echo "FAIL $*"
  failures=$((failures + 1))
}

# corpus resets the copy's fuzz corpus to the files git tracks.
corpus() {
  rm -rf "$tree/testdata/fuzz" "$GOCACHE/fuzz"
  git -C "$root" ls-files -z testdata/fuzz | (cd "$root" && xargs -0 -I{} rsync -R {} "$tree/")
}

tree=$root
if [ "$mode" = fuzz ]; then
  tree=$tmp/tree
  rsync -a --exclude .git --exclude .claude --exclude 'go.work*' --exclude testdata/fuzz "$root/" "$tree/"
  export GOWORK=off GOCACHE=$tmp/gocache
  corpus
  if ! (cd "$tree" && go test -count=20 -run '^FuzzCluster$' .) >"$tmp/clean.txt" 2>&1; then
    echo "FAIL the corpus fails with no bug put back"
    tail -20 "$tmp/clean.txt"
    exit 1
  fi
fi

ran=,
# bug <variant> <property> <file> <perl substitution>: the file with the
# substitution made must build, and be caught: by a test that fails, or
# with fuzz, by FuzzCluster breaking property.
bug() {
  local name=$1 property=$2 file=$tree/$3 expr=$4
  if [ "$mode" = list ]; then
    echo "$name"
    return 0
  fi
  [[ -z ${BUGS:-} || ,$BUGS, == *,$name,* ]] || return 0
  ran=$ran$name,
  perl -0pe "$expr" "$file" >"$tmp/$name.go"
  if cmp -s "$file" "$tmp/$name.go"; then
    fail "$name: the substitution matched nothing"
    return
  fi
  printf '{"Replace": {"%s": "%s"}}' "$file" "$tmp/$name.go" >"$tmp/overlay.json"
  # FuzzCluster fails with the properties it saw broken, as a quoted list
  # of "Name: how"; any other failure is not a catch.
  local caught='--- FAIL'
  [ "$mode" != fuzz ] || caught="\"($property): "
  local start=$SECONDS
  if [ "$mode" = fuzz ]; then
    corpus # nothing the last bug's fuzzing found
    # The corpus 20 times, every replay run, so that any one may break the
    # bug's property; then the fuzzer if they all passed, as it stops at the
    # first input that fails.
    (cd "$tree" && go test -count=20 -run '^FuzzCluster$' -overlay "$tmp/overlay.json" .) >"$tmp/$name.txt" 2>&1
    if ! grep -q -- '--- FAIL\|build failed\|setup failed' "$tmp/$name.txt"; then
      (cd "$tree" && go test -run '^$' -fuzz '^FuzzCluster$' -fuzztime "$fuzztime" -overlay "$tmp/overlay.json" .) >>"$tmp/$name.txt" 2>&1
    fi
  else
    (cd "$tree" && go test -race -count=1 -overlay "$tmp/overlay.json" ./internal/core) >"$tmp/$name.txt" 2>&1
  fi
  if grep -qE -- "$caught" "$tmp/$name.txt"; then
    echo "ok   $name ($((SECONDS - start)) s)"
    [ "$mode" != fuzz ] || grep -m1 -oE "\"($property): ([^\"\\\\]|\\\\.)*\"" "$tmp/$name.txt" | sort -u | sed -E 's/^"/       /; s/"$//'
  elif grep -q 'build failed\|setup failed' "$tmp/$name.txt"; then
    fail "$name: does not build"
    cat "$tmp/$name.txt"
  elif grep -q -- '--- FAIL' "$tmp/$name.txt"; then
    fail "$name: failed otherwise"
    grep -m5 -- 'panic\|--- FAIL\|_test.go\|\["' "$tmp/$name.txt"
  else
    fail "$name: not caught"
    tail -3 "$tmp/$name.txt"
  fi
}

core=internal/core/core.go
bug noStore VoteOnce $core 's/if now\.Term != e\.saved\.Term/if false && now.Term != e.saved.Term/'
bug unsavedVote VoteOnce $core 's/Saved\{Term: e\.term, Vote: e\.vote,/Saved{Term: e.term, Vote: "",/'
bug sameTermClearsVote VoteOnce $core 's/(func \(e \*Elector\) onVote\(from string, m Message\) \{\n)/$1\tif m.Term == e.term {\n\t\te.vote = ""\n\t}\n/'
bug staleVoteCounted ElectionSafety $core 's/e\.role == Candidate && m\.Granted && m\.Term == e\.term/e.role == Candidate && m.Granted && m.Term <= e.term/'
bug preVoteLeader ElectionSafety $core 's/e\.campaign\(false\)\n/e.campaign(false)\n\t\t\tif e.role != Leader {\n\t\t\t\te.lead()\n\t\t\t}\n/g'
bug transferSkipsVote ElectionSafety $core 's/e\.campaign\(true\)\n/e.campaign(true)\n\t\t\tif e.role != Leader {\n\t\t\t\te.lead()\n\t\t\t}\n/'
bug olderState CommittedSurvives $core 's/m\.HasState && m\.Version\.Newer\(e\.version\)/m.HasState && m.Version != e.version/'
bug olderStateVote CommittedSurvives $core 's/ && m\.Version\.AtLeast\(e\.version\)//g'
bug startUncommitted SingletonCommitted $core 's/e\.commit, e\.singleton, e\.resigning, e\.changed = Version\{\}, NotStarted, false, Version\{\}\n\te\.out\.ResetElection = true/e.commit, e.singleton, e.resigning, e.changed = Version{}, Running, false, Version{}\n\te.out.Start = &Start{Term: e.term, Value: e.value}\n\te.out.ResetElection = true/'
if [ "$mode" = tests ]; then
  # FuzzCluster changes no voter set: these only the core's tests catch.
  bug twoAtOnce CommittedSurvives $core 's/apart\(e\.voters, vs\) != 1/apart(e.voters, vs) > 2 || apart(e.voters, vs) == 0/'
  bug changePending CommittedSurvives $core 's/ && e\.commit\.AtLeast\(e\.changed\)//'
  bug changeBeforeTermCommit CommittedSurvives $core 's/e\.commit\.Term == e\.term && //'
fi
if [ "$mode" != tests ]; then
  # The shell sends what a step says before the step's save is done: what
  # was lost with the save is seen as never done (docs/INVARIANTS.md, I05).
  bug sendBeforeSave 'ElectionSafety|CommittedSurvives|SingletonCommitted' elector.go 's/(eff := e\.core\.Step\(in\)\n)/$1\tfor _, env := range eff.Send {\n\t\t_ = e.p.SendTo(e.relay(env.To), wireMessage(env.Msg))\n\t}\n/; s/\t\t_ = e\.p\.SendTo\(e\.relay\(env\.To\), wireMessage\(env\.Msg\)\)\n(\t\tif env)/$1/'
fi

[ "$mode" != list ] || exit 0
bugs=${BUGS:-}
for name in ${bugs//,/ }; do
  [[ $ran == *,$name,* ]] || fail "$name: no such bug"
done
[ "$failures" -eq 0 ] && echo "ok: every bug caught" || echo "$failures failed"
[ "$failures" -eq 0 ]

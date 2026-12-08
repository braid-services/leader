#!/usr/bin/env bash
# Checks the model of the election (README.md says what each check is).
#
#   spec/run.sh quick         typecheck, replay the traces in replay.qnt, and
#                             simulate the whole model (Node only)
#   spec/run.sh traces <dir>  write traces of fresh seeds to <dir>, for the
#                             core to replay: LEADER_TRACES=<dir> go test
#   spec/run.sh               quick, then TLC: every property of the abstract
#                             model must hold, every witness must be reached,
#                             and every bug variant must fail
#
# QUINT is the quint command (default: quint), WORKERS the TLC workers
# (default: 4), OUT the directory for TLC's logs (default: a new temporary
# one). TLC needs Java 17 or later. It exits 0 only when every check came
# out as expected.
set -uo pipefail

spec=$(cd "$(dirname "$0")" && pwd)
read -r -a quint <<<"${QUINT:-quint}"
workers=${WORKERS:-4}
failures=0

fail() {
  echo "FAIL $*"
  failures=$((failures + 1))
}

if [ "${1:-}" = traces ]; then
  dir=${2:?usage: spec/run.sh traces <dir>}
  mkdir -p "$dir"
  # gen <module> <step> <traces> <steps> <name>
  gen() {
    "${quint[@]}" run --main "$1" --step "$2" --mbt --max-samples "$3" --n-traces "$3" \
      --max-steps "$4" --invariant Safety --out-itf "$dir/$5_{seq}.itf.json" "$spec/election.qnt" >/dev/null ||
      fail "traces of $1"
  }
  gen mbt3 mbtStep 20 80 three
  gen mbt5 mbtStep 5 80 five
  gen mbt1 mbtStep 2 30 one
  gen mbt4 mbtStep 10 150 four
  gen mbt3 step 4 120 still
  ls "$dir"/*.itf.json | wc -l | xargs echo "traces in $dir:"
  [ "$failures" -eq 0 ]
  exit
fi

echo "== typecheck"
for f in election.qnt replay.qnt; do
  "${quint[@]}" typecheck "$spec/$f" || fail "typecheck $f"
done

echo "== replays"
for m in replayElect replayNoStore replayUnsavedVote replaySameTermClearsVote replayPreVoteLeader \
  replayStaleVoteCounted replayOlderState replayOlderStateVote replayStartUncommitted replayTransferSkipsVote \
  replayMembers replayTwoAtOnce replayChangePending replayRaftBug replayChangeBeforeTermCommit; do
  "${quint[@]}" test --backend typescript --main "$m" "$spec/replay.qnt" || fail "quint test --main $m"
done

echo "== simulation of the whole model"
sims=$(mktemp -d)
# sim <module> <step> <samples> <steps>: on a violation, its trace and seed.
sim() {
  local log=$sims/$1-$2.txt
  echo "-- $1, $3 runs of $4 steps"
  if "${quint[@]}" run --main "$1" --step "$2" --invariant Safety --max-samples "$3" --max-steps "$4" \
    "$spec/election.qnt" >"$log" 2>&1; then
    grep -E '^\[ok\]' "$log"
  else
    cat "$log"
    fail "simulation of $1"
  fi
}
sim elect step 20000 80
sim mbt3 step 10000 150
sim mbt5 step 5000 150
sim mbt1 step 2000 60
sim members4 step 20000 100
sim mbt3 mbtStep 100 100
sim mbt4 mbtStep 100 100

if [ "${1:-}" = quick ]; then
  [ "$failures" -eq 0 ] && echo "ok" || echo "$failures failed"
  [ "$failures" -eq 0 ]
  exit
fi

out=${OUT:-$(mktemp -d)}
mkdir -p "$out"
echo "{\"workers\": $workers}" >"$out/tlc.json"
echo "== TLC, $workers workers, logs in $out"

# tlc <log> <module> <args...>: one run from $out, where Apalache leaves its
# files, at the lowest priority. It prints what TLC reports.
tlc() {
  local log=$out/$1 mod=$2
  shift 2
  local start=$SECONDS
  (cd "$out" && nice -n 19 "${quint[@]}" verify --backend tlc --main "$mod" \
    --tlc-config "$out/tlc.json" --verbosity 3 "$@" "$spec/election.qnt") >"$log" 2>&1
  local code=$?
  local states depth
  states=$(grep -Eo '[0-9]+ distinct states found' "$log" | tail -1 | cut -d' ' -f1)
  depth=$(grep -Eo 'depth of the complete state graph search is [0-9]+' "$log" | grep -Eo '[0-9]+$')
  echo "     ${states:-?} distinct states, depth ${depth:-?}, $((SECONDS - start)) s"
  return $code
}

# hold <module> <invariant>: TLC explores every state and finds none that
# breaks it.
hold() {
  local mod=$1 inv=$2
  echo "-- $mod: $inv holds"
  if tlc "$mod-hold.txt" "$mod" --invariant "$inv" && grep -q 'No error has been found' "$out/$mod-hold.txt"; then
    echo "     ok"
  else
    fail "$mod: $inv (see $out/$mod-hold.txt)"
  fi
}

# reach <module> <witness>: TLC finds a state where it holds.
reach() {
  local mod=$1 obs=$2
  echo "-- $mod: $obs is reached"
  if tlc "$mod-$obs.txt" "$mod" --observation "$obs" && grep -q "Observed $obs" "$out/$mod-$obs.txt"; then
    echo "     ok"
  else
    fail "$mod: $obs not reached (see $out/$mod-$obs.txt)"
  fi
}

# breaks <module> <invariant>: TLC finds a state that breaks it.
breaks() {
  local mod=$1 inv=$2
  echo "-- $mod: $inv breaks"
  tlc "$mod-$inv.txt" "$mod" --invariant "$inv"
  if grep -q 'Invariant q_inv is violated' "$out/$mod-$inv.txt"; then
    echo "     ok, as expected"
  else
    fail "$mod: $inv held, or TLC failed (see $out/$mod-$inv.txt)"
  fi
}

hold safety Safety
hold handover Safety
hold members Safety

for w in LeaderElected SingletonStarted CheckpointCarried ReElected; do
  reach safety "$w"
done
reach handover HandedOver
for w in ChangeCommitted JoinedLeads; do
  reach members "$w"
done

breaks noStore VoteOnce
breaks unsavedVote VoteOnce
breaks sameTermClearsVote VoteOnce
breaks staleVoteCounted ElectionSafety
breaks preVoteLeader ElectionSafety
breaks transferSkipsVote ElectionSafety
breaks olderState CommittedSurvives
breaks olderStateVote CommittedSurvives
breaks startUncommitted SingletonCommitted
breaks twoAtOnce CommittedSurvives
breaks changePending CommittedSurvives
# changeBeforeTermCommit is replayed only: its break needs five nodes and
# three terms of the whole model, beyond TLC.

[ "$failures" -eq 0 ] && echo "ok: every check as expected" || echo "$failures failed"
[ "$failures" -eq 0 ]

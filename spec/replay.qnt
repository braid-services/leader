// Traces replayed step by step with Quint's own evaluator: each bug's
// against its variant, where it breaks the property named, and against the
// code as it is, where it does not; and the witnesses' against the code as
// it is. The traces are election.qnt's, at its end. Run with
// quint test --backend typescript --main <module> replay.qnt, for each module.

// The code as it is.
module replayElect {
  import election(BUG = "", N = 3, INIT = 3, MAX_TERM = 3, MAX_SEQ = 1, ABSTRACT = false, RESIGN = true, CHANGES = false).* from "./election"

  run singletonStartsTest = electZero.expect(SingletonStarted and Safety)

  // A checkpoint a majority held outlives its leader: 0 restarts, and 1
  // wins term 2 holding it.
  run checkpointCarriedTest =
    checkpointed
      .then(Restart(0))
      .then(Timeout(1))
      .then(Deliver(msg("prevote", 1, 2, 1)))
      .then(Deliver(msg("prevoteReply", 2, 1, 1)))
      .then(Deliver(msg("vote", 1, 2, 2)))
      .then(Deliver(msg("voteReply", 2, 1, 2)))
      .expect(leaderOf(2) == Set(1) and CheckpointCarried and Safety)

  // 1 wins the term 0 hands over, with 0's vote, which the lease does not hold back.
  run handedOverTest =
    handOver
      .then(Deliver(msg("vote", 1, 0, 2)))
      .then(Deliver(msg("voteReply", 0, 1, 2)))
      .expect(leaderOf(2) == Set(1) and HandedOver and Safety and role(0) == "follower")

  // A leader that loses its majority steps down at its next quorum check.
  run quorumLostTest =
    electZero
      .then(Timeout(0))
      .expect(role(0) == "leader" and s.v.get(0).acked == Set())
      .then(Timeout(0))
      .expect(role(0) == "follower" and s.v.get(0).singleton == "none" and Safety)

  // A singleton that fails ends the leadership, and backs off.
  run singletonFailsTest =
    electZero
      .then(SingletonExit(0))
      .then(Timeout(0))
      .expect(role(0) == "follower" and s.v.get(0).backoff and Safety)
      .then(BackoffDone(0))
      .then(Timeout(0))
      .expect(role(0) == "precandidate")

  // A follower that heard its leader ignores a pre-vote, and its term.
  run leaseTest =
    electZero
      .then(Timeout(2))
      .then(Deliver(msg("prevote", 2, 1, 0)))
      .expect(s.msgs.forall(m => not(m.kind == "prevoteReply" and m.src == 1 and m.dst == 2)))

  run noStoreHoldsTest = twoCandidates.then(Restart(0)).then(Deliver(msg("vote", 2, 0, 1)))
    .expect(s.v.get(0).term == 1 and s.v.get(0).vote == 0 and ans("voteReply", 0, 2, 1, false) != Blank and Safety)

  run unsavedVoteHoldsTest = twoCandidates.then(Restart(1)).then(Deliver(msg("vote", 2, 1, 1)))
    .expect(s.v.get(1).vote == 0 and ans("voteReply", 1, 2, 1, false) != Blank and Safety)

  run sameTermClearsVoteHoldsTest = twoCandidates.then(Deliver(msg("vote", 2, 1, 1)))
    .expect(s.v.get(1).vote == 0 and ans("voteReply", 1, 2, 1, false) != Blank and Safety)

  run preVoteLeaderHoldsTest = twoPreCandidates
    .then(Deliver(msg("prevoteReply", 1, 0, 0))).then(Deliver(msg("prevoteReply", 1, 2, 0)))
    .expect(elected == Set() and Safety)

  run staleVoteCountedHoldsTest = staleVote.expect(role(0) == "candidate" and Safety)

  run olderStateHoldsTest = duplicateHeartbeat
    .expect(s.v.get(1).version == { term: 1, seq: 1 } and ans("prevoteReply", 1, 2, 1, false) != Blank and Safety)

  run olderStateVoteHoldsTest = duplicateHeartbeat
    .expect(ans("prevoteReply", 1, 2, 1, false) != Blank and Safety)

  run startUncommittedHoldsTest = oneWinsThree
    .expect(leaderOf(3) == Set(1) and started.forall(d => d.version.term == 1) and Safety)

  run transferSkipsVoteHoldsTest = handOverRace
    .expect(leaderOf(2) == Set(2) and role(1) == "candidate" and Safety)
}

module replayNoStore {
  import election(BUG = "noStore", N = 3, INIT = 3, MAX_TERM = 3, MAX_SEQ = 1, ABSTRACT = false, RESIGN = true, CHANGES = false).* from "./election"
  run noStoreBreaksTest = twoCandidates.then(Restart(0)).then(Deliver(msg("vote", 2, 0, 1)))
    .expect(s.v.get(0).term == 1 and s.v.get(0).vote == 2 and not(VoteOnce))
}

module replayUnsavedVote {
  import election(BUG = "unsavedVote", N = 3, INIT = 3, MAX_TERM = 3, MAX_SEQ = 1, ABSTRACT = false, RESIGN = true, CHANGES = false).* from "./election"
  run unsavedVoteBreaksTest = twoCandidates.then(Restart(1)).then(Deliver(msg("vote", 2, 1, 1)))
    .expect(not(VoteOnce))
    .then(Deliver(msg("voteReply", 1, 0, 1))).then(Deliver(ans("voteReply", 1, 2, 1, true)))
    .expect(not(ElectionSafety))
}

module replaySameTermClearsVote {
  import election(BUG = "sameTermClearsVote", N = 3, INIT = 3, MAX_TERM = 3, MAX_SEQ = 1, ABSTRACT = false, RESIGN = true, CHANGES = false).* from "./election"
  run sameTermClearsVoteBreaksTest = twoCandidates.then(Deliver(msg("vote", 2, 1, 1)))
    .expect(not(VoteOnce))
}

module replayPreVoteLeader {
  import election(BUG = "preVoteLeader", N = 3, INIT = 3, MAX_TERM = 3, MAX_SEQ = 1, ABSTRACT = false, RESIGN = true, CHANGES = false).* from "./election"
  run preVoteLeaderBreaksTest = twoPreCandidates
    .then(Deliver(msg("prevoteReply", 1, 0, 0))).then(Deliver(msg("prevoteReply", 1, 2, 0)))
    .expect(not(ElectionSafety))
}

module replayStaleVoteCounted {
  import election(BUG = "staleVoteCounted", N = 3, INIT = 3, MAX_TERM = 3, MAX_SEQ = 1, ABSTRACT = false, RESIGN = true, CHANGES = false).* from "./election"
  run staleVoteCountedBreaksTest = staleVote.expect(not(ElectionSafety))
}

module replayOlderState {
  import election(BUG = "olderState", N = 3, INIT = 3, MAX_TERM = 3, MAX_SEQ = 1, ABSTRACT = false, RESIGN = true, CHANGES = false).* from "./election"
  run olderStateBreaksTest = duplicateHeartbeat
    .expect(s.v.get(1).version == { term: 1, seq: 0 })
    .then(Deliver(ans("prevoteReply", 1, 2, 1, true)))
    .then(Deliver(msg("vote", 2, 1, 2)))
    .then(Deliver(msg("voteReply", 1, 2, 2)))
    .expect(leaderOf(2) == Set(2) and not(CommittedSurvives))
}

module replayOlderStateVote {
  import election(BUG = "olderStateVote", N = 3, INIT = 3, MAX_TERM = 3, MAX_SEQ = 1, ABSTRACT = false, RESIGN = true, CHANGES = false).* from "./election"
  // 1 holds (1,1), and votes for 2, which holds (1,0).
  run olderStateVoteBreaksTest = duplicateHeartbeat
    .expect(s.v.get(1).version == { term: 1, seq: 1 })
    .then(Deliver(ans("prevoteReply", 1, 2, 1, true)))
    .then(Deliver(msg("vote", 2, 1, 2)))
    .then(Deliver(msg("voteReply", 1, 2, 2)))
    .expect(leaderOf(2) == Set(2) and not(CommittedSurvives))
}

module replayStartUncommitted {
  import election(BUG = "startUncommitted", N = 3, INIT = 3, MAX_TERM = 3, MAX_SEQ = 1, ABSTRACT = false, RESIGN = true, CHANGES = false).* from "./election"
  run startUncommittedBreaksTest = oneWinsThree.expect(leaderOf(3) == Set(1) and not(StartedSurvives))
}

module replayTransferSkipsVote {
  import election(BUG = "transferSkipsVote", N = 3, INIT = 3, MAX_TERM = 3, MAX_SEQ = 1, ABSTRACT = false, RESIGN = true, CHANGES = false).* from "./election"
  run transferSkipsVoteBreaksTest = handOverRace.expect(not(ElectionSafety))
}

// The code as it is, with changes to the voter set.
module replayMembers {
  import election(BUG = "", N = 4, INIT = 3, MAX_TERM = 3, MAX_SEQ = 2, ABSTRACT = false, RESIGN = true, CHANGES = true).* from "./election"

  run addThreeTest = addThree.expect(ChangeCommitted and Safety and s.v.get(3).voters == Set(0, 1, 2, 3))

  // A voter the set gained is elected, with the votes of three of its four.
  run threeLeadsTest = threeLeads.expect(leaderOf(2) == Set(3) and JoinedLeads and Safety)

  // A voter left out of the set is refused a pre-vote.
  run removeTwoTest = removeTwo
    .expect(ChangeCommitted and Safety and ans("prevoteReply", 1, 2, 1, false) != Blank)

  // A node outside the set it holds does not campaign.
  run outOfSetTest = electZero.then(Timeout(3))
    .expect(role(3) == "follower" and s.msgs.forall(m => m.src != 3))

  // The leader does not remove itself.
  run keepsItselfTest = electZero.then(ChangeVoters(0, Set(1, 2)))
    .expect(s.v.get(0).voters == Set(0, 1, 2) and s.v.get(0).version == { term: 1, seq: 0 })

  run twoAtOnceHoldsTest = swap
    .expect(s.v.get(0).voters == Set(0, 1, 2) and s.v.get(0).version == { term: 1, seq: 0 } and Safety)

  run changePendingHoldsTest = twoChanges
    .expect(s.v.get(0).voters == Set(0, 1, 2, 3) and s.v.get(0).version == { term: 1, seq: 1 } and Safety)
}

module replayTwoAtOnce {
  import election(BUG = "twoAtOnce", N = 4, INIT = 3, MAX_TERM = 3, MAX_SEQ = 2, ABSTRACT = false, RESIGN = true, CHANGES = true).* from "./election"
  run twoAtOnceBreaksTest = swapLost.expect(leaderOf(2) == Set(2) and not(CommittedSurvives))
}

module replayChangePending {
  import election(BUG = "changePending", N = 4, INIT = 3, MAX_TERM = 3, MAX_SEQ = 2, ABSTRACT = false, RESIGN = true, CHANGES = true).* from "./election"
  run changePendingBreaksTest = twoChangesLost.expect(leaderOf(2) == Set(2) and not(CommittedSurvives))
}

// Raft's bug of 2015, and the code as it is, which refuses the change.
module replayRaftBug {
  import election(BUG = "", N = 5, INIT = 4, MAX_TERM = 3, MAX_SEQ = 1, ABSTRACT = false, RESIGN = false, CHANGES = true).* from "./election"
  run changeBeforeTermCommitHoldsTest = newLeaderChanges
    .expect(s.v.get(1).voters == Set(0, 1, 2, 3) and s.v.get(1).version == { term: 2, seq: 0 } and Safety)
}

module replayChangeBeforeTermCommit {
  import election(BUG = "changeBeforeTermCommit", N = 5, INIT = 4, MAX_TERM = 3, MAX_SEQ = 1, ABSTRACT = false, RESIGN = false, CHANGES = true).* from "./election"
  run changeBeforeTermCommitBreaksTest = zeroWinsThree.expect(leaderOf(3) == Set(0) and not(CommittedSurvives))
}

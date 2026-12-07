# Invariants

What `leader` promises, a section each, as the code keeps it now. Each says
where the code keeps the promise and which tests fail when it does not:
every test named under **Guards** failed when the invariant was broken on
purpose (the edit is under **Broken on purpose**), and says so in the line
above its func (`// Guards I07.`). **Model** names the properties of the
formal model in `spec/election.qnt` that check it, each marked as a test
is, in the line above it; in a Model item, words in parentheses after a
name, and all after a colon, are prose. **FuzzCluster** names the property
its checker enforces, where one does. `scripts/invariants.sh` fails CI when
no test guards an invariant, a guard names none, two sections share an ID,
or a section's **Guards** or **Model** item differs from the tests or
properties marked for it.

IDs are stable: an invariant that goes keeps its number retired, and a new
one takes the next.

The breaks were made on 2026-12-06, each edit run with `go test -race` over
the package it broke, and over the root package for a break of the core,
and undone. "Hung" is a test that ran out `-timeout`. Where nothing failed,
the test named was written then, and fails with the edit. A bug of the
model's variants is named as `spec/README.md` names it, and put back by
`scripts/bugs.sh`; FuzzCluster's time to find it, its build included, is a
run of `scripts/bugs.sh fuzz` on 12 CPUs shared with other work, each bug
fuzzed from the repository's corpus alone. The fuzzer's runs are random:
a time is one run's unless a range is given.

- [I01](#i01-at-most-one-leader-per-term): At most one leader per term
- [I02](#i02-a-voter-votes-once-per-term-across-restarts): A voter votes once per term, across restarts
- [I03](#i03-a-checkpoint-answered-is-in-every-later-leaders-state): A checkpoint answered is in every later leader's state
- [I04](#i04-a-singleton-starts-only-from-a-state-a-majority-holds): A singleton starts only from a state a majority holds
- [I05](#i05-what-a-step-says-goes-out-once-its-save-is-done): What a step says goes out once its save is done
- [I06](#i06-one-singleton-at-a-time-on-a-node): One singleton at a time on a node
- [I07](#i07-a-leader-that-hears-from-no-majority-steps-down): A leader that hears from no majority steps down
- [I08](#i08-a-voter-cut-off-does-not-depose-the-leader): A voter cut off does not depose the leader
- [I09](#i09-followers-stick-to-the-leader-they-hear): Followers stick to the leader they hear
- [I10](#i10-resign-hands-over-to-a-follower-that-holds-the-state): Resign hands over to a follower that holds the state
- [I11](#i11-a-singleton-that-fails-moves-leadership): A singleton that fails moves leadership
- [I12](#i12-the-followers-of-a-leader-whose-elector-exits-campaign-at-once): The followers of a leader whose elector exits campaign at once
- [I13](#i13-no-peer-and-no-caller-holds-up-the-elector): No peer and no caller holds up the elector
- [I14](#i14-call-asks-again-only-what-never-reached-the-process): Call asks again only what never reached the process
- [I15](#i15-call-calls-only-a-leader-whose-process-runs): Call calls only a leader whose process runs
- [I16](#i16-a-lease-outlives-neither-its-term-nor-its-elector): A lease outlives neither its term nor its elector
- [I17](#i17-the-elector-takes-its-own-messages-only-from-their-senders): The elector takes its own messages only from their senders
- [I18](#i18-a-file-save-leaves-the-old-contents-or-the-new): A File save leaves the old contents or the new
- [I19](#i19-call-finds-the-leader-from-a-majoritys-answers): Call finds the leader from a majority's answers
- [I20](#i20-the-election-timer-restarts-on-news-of-an-election): The election timer restarts on news of an election

## I01 At most one leader per term

No two voters lead the same term.

- **Enforced by:** `deliver` counts a `VoteReply` only when it grants a
  vote of the candidate's own term; a majority of pre-votes only begins a
  campaign (`campaign(false)`), and a `TimeoutNow` too (`campaign(true)`),
  which asks for votes; one vote per voter and term (I02)
- **Guards:** TestConformance, TestStaleVoteReply, TestStalePreVoteReply,
  TestDeniedVote, FuzzCluster
- **Model:** ElectionSafety
- **FuzzCluster:** ElectionSafety, from each core's role and term
- **Broken on purpose:** `staleVoteCounted`: TestStaleVoteReply;
  FuzzCluster in 2 s, replaying the second input the corpus keeps for it,
  which breaks the property on each run; from the first alone, in 15 to
  131 s over five runs. From the seeds alone it took 155 s here, once a
  slow link held a message up to eight heartbeats, where four had found
  nothing in 10 minutes; on a runner, 9 and 37 minutes, and once not in
  45.
  `preVoteLeader`: TestConformance, TestStaleVoteReply,
  TestStalePreVoteReply; FuzzCluster in 2 s. `transferSkipsVote`:
  TestConformance; FuzzCluster in 1 s, replaying the input the corpus
  keeps for it, and from the seeds alone in 98 s here, up to 30 minutes on
  a runner.
  A denied vote of the candidate's term was counted: nothing failed;
  TestDeniedVote was written.

## I02 A voter votes once per term, across restarts

A voter grants its vote, or votes for itself, once per term, and a restart
does not let it vote again in a term it voted in.

- **Enforced by:** `onVote` grants only with no vote in the term, or a
  vote for the same candidate; `persist` saves the term and the vote
  whenever either changes, as part of the step; `New` starts from what was
  saved
- **Guards:** TestConformance, FuzzCluster
- **Model:** VoteOnce
- **FuzzCluster:** VoteOnce, from each core's term and vote
- **Broken on purpose:** `noStore`: TestConformance; FuzzCluster in 23 s.
  `unsavedVote`: TestConformance; FuzzCluster in 6 s.
  `sameTermClearsVote`: TestConformance; FuzzCluster in 1 s.

## I03 A checkpoint answered is in every later leader's state

A checkpoint whose `Lease.Checkpoint` returned, held by a majority in its
leader's term, is in the state of every leader of a later term, and so in
the state its singleton starts from, or a later one is.

- **Enforced by:** `onVote` grants only to a candidate whose version is at
  least the voter's own (`AtLeast`); `onHeartbeat` takes a heartbeat's
  state only when it is newer (`Newer`); the shell answers a checkpoint once
  a majority holds it (`committed`, `Effects.Commit`)
- **Guards:** TestConformance, TestVersionOrder, FuzzCluster
- **Model:** CommittedSurvives, StartedSurvives
- **FuzzCluster:** CommittedSurvives, from the checkpoints that returned and
  the state each singleton starts from, each stamped with the term of the
  singleton that wrote it, so that states order as their versions do
- **Broken on purpose:** `olderState`: TestConformance; FuzzCluster in
  1 s, replaying the input the corpus keeps for it, and from the seeds
  alone in 290 s here, up to 18 minutes on a runner. `olderStateVote`:
  TestConformance, and TestStartWaitsForThePrevious of the root package;
  FuzzCluster in 25 s. `Newer` compared the sequences of two terms:
  nothing failed; TestVersionOrder was written.

## I04 A singleton starts only from a state a majority holds

A leader starts its singleton only once a majority holds the state of its
own term, so that the state it starts from is the one the next leader
starts from, or an older one of the same lineage.

- **Enforced by:** `lead` leaves the singleton `NotStarted`; `advance`
  starts it once a version of the leader's term is committed, which a
  majority holds (`committed`)
- **Guards:** TestConformance, TestResignBeforeCommit, FuzzCluster
- **Model:** SingletonCommitted
- **FuzzCluster:** SingletonCommitted, from each step's `Start` and
  `Commit`, and each voter's last saved version
- **Broken on purpose:** `startUncommitted`: TestConformance,
  TestResignBeforeCommit; FuzzCluster in 1 s.

## I05 What a step says goes out once its save is done

The elector saves what a step changed before it sends what the step says,
starts or stops a singleton, or answers anyone: a vote or an
acknowledgement goes out only once it would outlast a crash. A save that
fails ends the elector, which its supervisor starts again from what the
Store holds.

- **Enforced by:** `elector.step`: the save first, and an error returned
  before any other effect
- **Guards:** TestVoteSavedFirst, TestSaveFails, TestCheckpointSaveFails,
  FuzzCluster
- **FuzzCluster:** ElectionSafety, CommittedSurvives and
  SingletonCommitted, with a crash losing the save under way: the checks
  see a step only once its save is done, so a vote lost with its save is
  seen as none, and an acknowledgement sent before it as a state not held
- **Broken on purpose:** the sends went before the save: nothing failed;
  TestVoteSavedFirst was written; FuzzCluster in 11 s, SingletonCommitted
  by acknowledgements not yet saved. A failed save was ignored: TestVoteSavedFirst;
  TestSaveFails was extended. A checkpoint whose save failed was answered
  as held: nothing failed; TestCheckpointSaveFails was written.

## I06 One singleton at a time on a node

A node that leads again before the singleton of its last term has exited
starts the next once it has, so that two terms' singletons never run on
one node, and a singleton's name is free when it starts; a start whose
term ended while it waited never happens.

- **Enforced by:** `elector.start` (`pending`), `stop`, `gone`
- **Guards:** TestStartWaitsForThePrevious
- **Broken on purpose:** `start` started at once beside the last:
  TestStartWaitsForThePrevious. `gone` kept the start it made: nothing
  failed; TestStartWaitsForThePrevious was extended.

## I07 A leader that hears from no majority steps down

A leader that heard from no majority since its last quorum check, one
election timeout before, steps down, and tells its singleton to exit with
`ReasonDemoted`: one cut off from the others leads for two election
timeouts at most.

- **Enforced by:** `fire` (`ElectionTimer` on a leader), `stepDown`; the
  shell's election timer, at the election timeout exactly for a leader
  (`arm`)
- **Guards:** TestCutOffLeaderStepsDown, TestCallWithoutMajority,
  TestBackoff, TestStaleAck, TestConformance
- **Broken on purpose:** the quorum check kept the leader: TestBackoff,
  TestConformance; TestCutOffLeaderStepsDown, TestCallWithoutMajority, and
  a test hung. An ack of an earlier term counted toward the check: nothing
  failed; TestStaleAck was written.

## I08 A voter cut off does not depose the leader

A voter asks whether it would win (a pre-vote) before it starts a term, so
one cut off from the others does not raise its term alone, and does not
depose the leader when it is back.

- **Enforced by:** `fire` begins a pre-vote round (`preCampaign`), and only
  a majority of pre-votes begins a campaign
- **Guards:** TestPreVoteKeepsTheLeader, TestStalePreVoteReply,
  TestConformance
- **Broken on purpose:** the election timer began a campaign:
  TestPreVoteKeepsTheLeader, TestFailoverOnStop; TestConformance,
  TestStalePreVoteReply.

## I09 Followers stick to the leader they hear

A follower that heard its leader since its election timer last fired, and
a leader, ignore a request for a vote or a pre-vote, and its term with it,
unless it follows a `TimeoutNow`: a voter cut off from the leader alone
cannot depose it through the others.

- **Enforced by:** `leased`
- **Guards:** TestFollowersStick, TestIgnored
- **Broken on purpose:** `leased` was always false: TestFollowersStick,
  TestIgnored.

## I10 Resign hands over to a follower that holds the state

A leader that resigns stops its singleton, waits for a follower to hold
the state its singleton left, and tells it to campaign at once; that
follower's vote requests pass the others' leases.

- **Enforced by:** `resign`, `exited` (`HandOver`), `broadcast` (the
  `TimeoutNow`, to a voter that holds the state), `deliver`
  (`campaign(true)`), `leased` (`Transfer`)
- **Guards:** TestResign, TestResignAfterASave, TestTimeoutNowToPreCandidate,
  TestTimeoutNowIgnored, TestHandOverWaitsForTheSingleton, TestConformance
- **Broken on purpose:** a `TimeoutNow` was ignored: TestResign (root and
  core), TestConformance. One to a pre-candidate was: nothing failed;
  TestTimeoutNowToPreCandidate was written. The hand-over timer fired at
  once: nothing failed; TestResignAfterASave was written. A `TimeoutNow`
  of an earlier term was taken, and one to a candidate: nothing failed;
  TestTimeoutNowIgnored was written. The hand-over timer stepped down a
  leader whose singleton was still stopping, and a stopped singleton's
  checkpoint was taken: nothing failed; TestHandOverWaitsForTheSingleton
  was written.

## I11 A singleton that fails moves leadership

A singleton that exits by itself, or cannot start, ends its node's
leadership, and its node campaigns again only after a backoff that grows
with each failure in a row, while the others elect one of themselves.

- **Enforced by:** `exited` on a running singleton (`fails`, `backOff`);
  the shell's backoff timer (`Effects.Backoff`); `elector.start`, whose
  failures it steps as `Exited`
- **Guards:** TestSingletonFailureMovesLeadership,
  TestStartFailureMovesLeadership, TestSingletonCannotStart, TestBackoff,
  TestCandidateBackingOff, TestConformance
- **Broken on purpose:** no backoff after a failure:
  TestSingletonFailureMovesLeadership; TestBackoff, TestConformance. A
  start that failed was not stepped as `Exited`:
  TestStartFailureMovesLeadership, TestSingletonCannotStart. A candidate
  backing off did not campaign again: nothing failed;
  TestCandidateBackingOff was written.

## I12 The followers of a leader whose elector exits campaign at once

A follower whose relay sees its leader's elector exit, not its link break,
campaigns within half an election timeout instead of waiting out its own,
though a heartbeat the leader sent before it exited arrives after the
news, or the exit is seen again; not if it follows another leader, or
another term, by then. A heartbeat that arrives only once it campaigns
has it follow that leader again, and its relay watch it again: it waits
out its own timer if the leader's node is gone, and fails over again if
only the elector exited.

- **Enforced by:** `relay` (its monitor, `PeerDown`, `Watch`), `handle`
  (`PeerDown`), `failover`, `fire`
- **Guards:** TestFailoverOnStop, TestFailoverOnlyForTheLeader,
  TestRelayWatchesAgain, TestFailoverWithinHalfAnElectionTimeout,
  TestFailover
- **Broken on purpose:** a `PeerDown` set no failover: TestFailoverOnStop,
  TestFailoverWithinHalfAnElectionTimeout, TestFailover. A `PeerDown` of a
  broken link, or of another voter than the leader, moved the timer:
  nothing failed; TestFailoverOnlyForTheLeader was written. The relay did
  not monitor the peer again when told to: nothing failed;
  TestRelayWatchesAgain was written. The draw was of two election
  timeouts, not half of one: TestFailoverOnStop locally, by its random
  draws, but on a CI runner not once;
  TestFailoverWithinHalfAnElectionTimeout was written, with each voter's
  jitter fixed. In v0.1.1 the `PeerDown` moved the election timer, which a
  heartbeat the leader sent before its node stopped, arriving after, set
  back: TestFailoverWithinHalfAnElectionTimeout, stopping on a heartbeat,
  in 22 of 400 runs; the failover was made a deadline of its own, and
  TestFailover was written, which delivers such a heartbeat. The failover
  fired the timer of a follower of another leader, or of none:
  TestFailover. It was drawn again at each `PeerDown`: TestFailover. It
  was kept once it fired: hung. The elector did not wake for it:
  TestFailoverOnStop, TestFailoverWithinHalfAnElectionTimeout,
  TestFailover.

## I13 No peer and no caller holds up the elector

A send to a peer, or a monitor of its elector, that waits for a dial holds
that peer's relay, and an answer to a caller on another node goes from a
goroutine: neither holds up the elector and its heartbeats.

- **Enforced by:** `relay`, `elector.reply`
- **Guards:** TestUnansweringVoter, TestUnansweringCaller,
  TestStrayPeersHoldUpNoHeartbeat
- **Broken on purpose:** the elector sent to its peers itself:
  TestUnansweringVoter. It answered every caller itself:
  TestUnansweringCaller. Each step of a leader put its heartbeat off by an
  interval: nothing failed; TestStrayPeersHoldUpNoHeartbeat was written.

## I14 Call asks again only what never reached the process

`Cluster.Call` calls again only when the call never reached the process,
a `*proc.LinkError` whose `Unsent` is set or `proc.ErrMailboxFull`, and
never after an answer or an error that may follow its handling, such as
`proc.ErrNoProc` from a singleton that exited first.

- **Enforced by:** `unsent`
- **Guards:** TestCallIsNotRepeated, TestUnsent
- **Broken on purpose:** `proc.ErrNoProc` was asked again:
  TestCallIsNotRepeated, TestUnsent. A `LinkError` was never asked again:
  TestUnsent.

## I15 Call calls only a leader whose process runs

`Cluster.Call` calls a node only once its elector says it leads, its
singleton runs and is not stopping, and a process is registered there as
the name called; until then it waits, so a call made during an election, a
hand-over or the singleton's start reaches the next leader's process.

- **Enforced by:** `Cluster.leader`, `elector.status` (no singleton once
  told to stop), `handle` (`Inquire`, `Registered`)
- **Guards:** TestCallWaitsForTheProcess, TestCallDuringHandOver
- **Broken on purpose:** a node was called whatever was registered there:
  TestCallWaitsForTheProcess. A leader was called with no singleton
  running: nothing failed; TestCallDuringHandOver was written.

## I16 A lease outlives neither its term nor its elector

`Lease.Checkpoint` fails with `ErrNotLeader` once the lease's term is over,
or the elector that gave it has ended, restarted or not; what `Lease.Save`
sends then reaches no one.

- **Enforced by:** `checkpoint` in the core (`NotLeader` for another term,
  or a voter that does not lead), `Lease.Checkpoint` (`proc.ErrNoProc`)
- **Guards:** TestDeposedLease, TestCheckpointOfADeposedLeader
- **Broken on purpose:** a gone elector's `proc.ErrNoProc` was returned:
  TestDeposedLease. The checkpoints waiting when the leader stepped down
  were dropped unanswered: nothing failed; TestCheckpointOfADeposedLeader
  was written.

## I17 The elector takes its own messages only from their senders

A `PeerDown` counts only from the relay of the peer it names; a
`Checkpoint` or a `Resign` only from the elector's own node; a `Peer` of a
kind this version does not know is dropped; and a call of a message the
elector answers no call of fails at once.

- **Enforced by:** `handle`
- **Guards:** TestStrayMessages
- **Broken on purpose:** a `PeerDown` from anyone: nothing failed;
  TestStrayMessages was extended. A `Checkpoint` from another node, a
  `Resign` from another node, a `Peer` of any kind, an unanswered call:
  TestStrayMessages, each.

## I18 A File save leaves the old contents or the new

`File`'s `Save` writes a temporary file, syncs it, renames it over the
file and syncs the directory, so a crash leaves the old contents or the
new, and a save that fails leaves the old.

- **Enforced by:** `file.Save`
- **Guards:** TestFile, TestFileFails, TestFileInADirectoryNotOpened
- **Broken on purpose:** the file was written in place: TestFileFails.
  It was written in place after its temporary: TestFile, TestFileFails.
  It was written though its directory, to sync, could not be opened:
  nothing failed; TestFileInADirectoryNotOpened was written.

## I19 Call finds the leader from a majority's answers

`Cluster.Call` believes the leader its own node's elector follows, when it
votes; or else the leader that the voter of the newest term knows, among
the first majority of the voters to answer, so that a voter that does not
answer holds it up no longer than the slowest of that majority. With no
majority answering, it says why.

- **Enforced by:** `Cluster.believed`, `newer`
- **Guards:** TestCallFromAVoterCutOffButFromTheLeader, TestNewer,
  TestUnansweringVoter, TestCallWithoutMajority
- **Broken on purpose:** the caller's own elector was not asked first, or
  was believed only when it knew no leader: nothing failed;
  TestCallFromAVoterCutOffButFromTheLeader was written. `newer` preferred
  an equal term, a different term, or an answer of the same term with its
  leader known over one without: nothing failed; TestNewer was written.
  Call waited for one answer more than a majority, or for every voter's:
  nothing failed; TestUnansweringVoter was extended. With no majority
  answering, Call returned no error: nothing failed;
  TestCallWithoutMajority was extended.

## I20 The election timer restarts on news of an election

A voter's election timer restarts when it hears its leader, grants a
vote, begins a pre-vote round or a campaign, wins, or steps down from
leading, so that it campaigns only after an election timeout with no such
news, and a leader checks its quorum every election timeout from its
election. Armed on a voter that does not lead, it fires at a random time
between one and two election timeouts, unless I12 brings it forward. The elector wakes for the first timer set, and fires
every one due.

- **Enforced by:** `Effects.ResetElection` (`onHeartbeat`, `onVote`,
  `preCampaign`, `campaign`, `lead`, `stepDown`), `elector.arm`, `next`,
  `due`
- **Guards:** TestElectionTimerRestarts, TestTimers,
  TestElectionTimerJitter
- **Broken on purpose:** the restart was dropped from `onVote`,
  `campaign` and `lead` in turn: nothing failed; TestElectionTimerRestarts
  was written, which fails with each. `next` took the last timer set, and
  `due` took an unset one as due: nothing failed; TestTimers was written.
  The jitter was dropped: some 30 tests failed locally, by split votes,
  but on a CI runner none did once, as a lone candidate may still win;
  TestElectionTimerJitter was written.

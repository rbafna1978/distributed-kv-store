# Interview notes

Private prep notes, not part of the README. "Old" means commit `f364890` (`git show f364890:<path>`). "New" line
numbers are from the `hardening` branch at the time of writing.

## 1. The election-timer livelock

**Symptom.** In the 5-node partition test (`ClusterFaultIT.minorityPartitionsWithAndWithoutLeader`,
`src/test/java/com/raftdb/it/ClusterFaultIT.java:81`), after the partition healed the cluster sometimes went many
seconds with no leader. Terms kept climbing and every node logged denied votes.

**Cause.** `convertToFollower` reset the election timer every time it ran, and it runs for *any* message with a
higher term, including a vote request that we then deny.
- Old: `RaftNode.java:237` calls `resetElectionTimer()` unconditionally inside `convertToFollower` (`:228`), and
  `handleRequestVote` calls `convertToFollower` at `:102` before deciding whether to grant the vote.
- So a node with a stale log, timing out and running for election, pushed back the timer of every node it asked.
  That included the nodes with the most up-to-date logs, which were the only ones that could win. The stale
  candidates lost every vote, the up-to-date ones never timed out, and nobody won.
- Raft (Figure 2) says reset the timer only when you *grant* a vote or hear from the current leader. Seeing a
  higher term is not on that list.

**Test that caught it.** It turned up while I was mutation-testing the partition IT (changing the code to break it
on purpose and checking the test notices). That IT flaked with no leader, and the logs showed the pattern above.
I pinned it down with a unit test:
`VotingTest.deniedVoteRequestsDoNotPostponeOurOwnElection` (`src/test/java/com/raftdb/raft/VotingTest.java:80`).
It sends a node a stream of higher-term vote requests that it must deny, and asserts the node still becomes a
candidate on its own. It failed before the fix and passes after.

**Fix.** New `RaftNode.java:353`: `if (wasLeader || electionTimer == null) resetElectionTimer();`. A deposed leader
has no running election timer, so it needs one. Otherwise the existing timer keeps running. Resets happen only where
Raft says: on granting a vote (in `handleRequestVote`) and on a valid AppendEntries or InstallSnapshot from the
leader. The same commit also stopped `convertToFollower` clearing `votedFor` within a term (old `:232`), which
could let a node vote twice in one term. New `:343-347` clears the vote only when the term goes up.

**Interviewer question.** "Why not reset the timer whenever you see a higher term? It seems harmless."
**Answer.** It hands control of your timer to any node that can send you a message, including nodes that can't win.
Liveness depends on a node with an up-to-date log timing out first. If losing candidates can keep pushing that node's
timer back, you get a livelock. Only a granted vote or a live leader is evidence that someone else is making
progress.

## 2. A write acknowledged even though a new leader overwrote it

**Symptom.** `ReadIndexTest.leaderReadSeesLatestWrite` read `null` for a key whose write the client had been told
succeeded. That is a lost acknowledged write, the one thing a consensus store must never do.

**Cause.** The leader matched a client's future to a log *index*, not to the entry it proposed.
- Old `RaftNode.java:219`: `pendingRequests.put(index, future)`.
- Old `applyLog` (`:312-332`): `pendingRequests.remove(lastApplied)` then `future.complete(true)` (`:328-330`), with no
  check of whose entry now sits at that index.
- Scenario: the leader appends `x=lost` at index 7 and gets partitioned before it replicates. The majority elects
  a new leader, which writes something else at index 7 and commits it. When the partition heals, the old leader
  becomes a follower, its index 7 is overwritten (log matching), and it applies the new index 7. Then it completes
  *its* pending future for index 7 as success. The client hears OK for a write that never happened.

**Test that caught it.** `leaderReadSeesLatestWrite` surfaced it. The direct regression test is
`ReplicationTest.overwrittenWriteIsNotAcknowledged` (`src/test/java/com/raftdb/raft/ReplicationTest.java:36`). It
isolates the leader, proposes `x` on it, commits other writes on the majority, heals, and asserts that `x` reads as
absent and that the old future fails with "Unknown outcome".

**Fix.** Three parts:
- New `RaftNode.java:35`, `:273`: a pending write remembers the term it was proposed in, `PendingWrite(term, future)`.
- New `applyLog` (`:439-443`) completes it only if the applied entry's term equals that term. Same index and same
  term means the same entry (Log Matching Property). A different term means it was overwritten, so it fails.
- New `failPending` (`:329-334`), called from `convertToFollower` (`:342`), fails every pending write the moment we
  stop being leader. The message is "Unknown outcome", not "Not Leader": the entry may still commit under the next
  leader, so the client must not assume it didn't happen. The HTTP layer maps that message to 504, not 503.
  Futures also time out (`orTimeout`), so a client never hangs.

**Interviewer question.** "When a leader steps down with writes in flight, what do you tell those clients, and how
do they retry safely?"
**Answer.** You can't say success or failure, because the entry may or may not commit under the next leader. So
the outcome is "unknown". The client retries with the same `(clientId, seq)`, and the state machine drops a
command whose seq it has already applied (`KVStore.apply`, dedup table, also kept in snapshots). A retry is
therefore applied at most once, whether or not the first attempt committed.

## 3. How ReadIndex proves the leader is still leader before answering a read

**Symptom (old code).** GETs were served from the local map on whatever node received them, with no check at all.
- Old `ClientServiceImpl.java:22` exempted GET from the leader check, and `:33-34` read
  `raftNode.getKvStore().get(...)`. Old `Main.java:115` (`GetHandler`) did the same over HTTP.
- A lagging follower, or a leader that had been partitioned and replaced without noticing, returned stale data.

**Cause.** Being in the `LEADER` state is only a belief. A partitioned leader keeps believing it until it hears a
higher term. Answering from local state without fresh proof of leadership is not linearizable.

**Test that caught it.**
- `ReadIndexTest.deposedLeaderCannotServeStaleRead` (`src/test/java/com/raftdb/raft/ReadIndexTest.java:61`) isolates
  the leader and writes `x=2` through the majority. It then checks the old node still thinks it is leader, and
  asserts that a read on it fails rather than returning `1`.
- At the cluster level, the minority-partition IT writes every shared key through the majority, then reads each
  one with a client pinned to the old leader. With ReadIndex disabled as a mutation, it caught the stale reads 3
  of 3 times.
- The recorded histories are also checked by the Wing–Gong linearizability checker
  (`src/test/java/com/raftdb/linearizability/Checker.java`).

**Fix (ReadIndex, Raft thesis §6.4).** `RaftNode.read` (`:284-307`):
1. Only a leader accepts reads.
2. Record a read index: the current `commitIndex`. Until this term's NOOP has committed, the leader may not know the
   true commit index, so the read index is at least the NOOP's index (`:298`). The NOOP is appended on election at
   `:381`.
3. Start a new round number (`++readRound`) and send AppendEntries to every follower right away.
4. Each reply in our current term, success or not, records that the follower still accepted us as leader in
   that round (`Replication.java:110`: `ackedRound.put(peerId, round)`).
5. `checkReads` (`RaftNode.java:312-324`) answers the read only when a majority, counting ourselves, has acked a
   round at or after the read's round (`Replication.acksFor`, `:67`), *and* we have applied up to the read index.
   Then it reads the local map.

Why this is a proof: a majority answered in our term *after* the read arrived. No other leader can have been
elected in a later term at that point without at least one of those voters having moved to the higher term, and then
it would have replied with that term and we would have stepped down. So at the moment of the read we were still the
only leader. Everything committed before the read is at or below the read index, and we have applied it. If we
lose leadership first, `failPending` fails the read with "Not Leader", which is safe to retry because a read
changes nothing.

**Interviewer question.** "Why not use a leader lease and skip the round trip?"
**Answer.** A lease is safe only if clocks drift within a known bound. The leader must stop serving before any
follower's election timer can fire, which depends on timing assumptions Raft otherwise doesn't need. ReadIndex
costs one heartbeat round trip and no disk write, and it is safe under arbitrary clock skew. On localhost the GET
p50 was the same before and after (0.94 ms in both `bench_results_before_run2.json` and
`bench_results_after.json`). A natural optimization is to batch many reads behind one round, and the round counter
already allows it.

## A single write, start to finish

A client sends `SET name=raft` with its `clientId` and the next `seq`. If it reaches a follower, the reply says
"Not Leader" plus the leader's id, and `KvClient` retries there. On the leader, `RaftNode.propose`
(`RaftNode.java:254`) wraps the command in a log entry for the current term. It writes the entry's
`[length][crc32][entry]` record to the log file without waiting for the disk (`PersistentState.appendBuffered`,
`:270`) and wakes the flusher thread (`:271`). The leader remembers the client's future under that index and term,
then immediately sends the entry to the followers (`Replication.replicate`, `:276`) instead of waiting for the next
heartbeat. Two disk writes now happen in parallel. The flusher (`flush`, `:468`) calls `PersistentState.sync`
(`PersistentState.java:120`): one `FileChannel.force` covers every entry appended since the last one, so 64
concurrent clients share an fsync instead of queueing behind 64 of them (group commit). Meanwhile each follower's
`handleAppendEntries` (`RaftNode.java:155`) checks that the entry before the new one matches its own log. If they
conflict, it truncates at the first mismatch, appends the new entries with an fsync (`:210`), and only then replies.
The leader commits an entry once a majority has it on disk, and it counts itself only after its own fsync has
covered the entry (`Replication.updateCommitIndex`, `Replication.java:216` and `:221`). It commits only an entry
from the current term, per Raft §5.4.2. `applyLog` then gives the command to `KVStore.apply`, which ignores it if
this client's seq has already been applied, so a retry can't double-apply. It completes the client's future only
because the applied entry's term matches the proposal's, and the gRPC or HTTP handler sends `{"status":"ok"}`.
Followers learn the new commit index on the next AppendEntries and apply the same entry the same way.

**Likely follow-up:** "Isn't it unsafe to send entries before the leader has them on disk?" No. If the leader
crashes, it loses only entries it never counted toward a majority. An entry commits only when a majority has it on
disk, with or without the leader. This is the optimisation in §10.2.1 of the Raft thesis.

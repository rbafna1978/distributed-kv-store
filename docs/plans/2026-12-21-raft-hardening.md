# Raft hardening plan

**Goal:** make the store safe under crashes and partitions, and prove it with tests and a benchmark.
**Spec:** the task brief (in order): immediate replication; durable term/vote/log; conflict-term backtracking + entry cap;
snapshots + InstallSnapshot; linearizable reads (ReadIndex); client timeouts, redirect, request IDs; config from file/env;
unit + 5-node fault-injection integration tests + linearizability checking; CI; Docker Compose; before/after bench; honest README.

## Global constraints
- Java 17 bytecode (`maven.compiler.release=17`), Maven, gRPC/protobuf as today. JUnit 5 is the only new dependency.
- Never invent or round numbers in the README: copy from `bench_results_*.json` and test output.
- Ports 8001-8005/9001-9005 belong to bench.py; tests pick free ports.

## Design decisions
- **Storage** (`storage/PersistentState`): `meta` file (term, votedFor) via write-tmp + fsync + atomic rename;
  `log` file of length-delimited `LogEntry` protos, appended then `force()`d; truncation = `FileChannel.truncate`;
  `snapshot` file (lastIndex, lastTerm, state-machine bytes) via tmp + rename, then log rewritten without the prefix.
  Torn tail on load is truncated. Every mutation is durable before the method returns, and all RPC handlers mutate
  under the node lock before replying.
- **Replication**: `propose` appends+fsyncs, then sends AppendEntries to every peer with no request in flight.
  A response triggers the next send if the peer is still behind. Heartbeat sends only to idle peers. RPC deadlines free stuck peers.
  At most `MAX_ENTRIES_PER_APPEND = 512` entries per RPC.
- **Backtracking**: follower returns `conflictTerm`/`conflictIndex` (Raft §5.3 optimisation). Leader jumps to the last
  entry of `conflictTerm` in its log, else to `conflictIndex`; `nextIndex` is clamped to `[1, lastIndex+1]`.
  Follower commit index = `min(leaderCommit, last new entry)`.
- **Snapshots**: every node snapshots at `lastApplied` when `lastApplied - snapshotIndex >= snapshotThreshold`.
  Leader sends `InstallSnapshot` (whole snapshot, one RPC) when `nextIndex <= snapshotIndex`.
- **Dedup**: `Command` carries `clientId`, `seq`; the state machine (KVStore) remembers the highest applied seq per client
  and skips older ones. Dedup table is part of the snapshot.
- **Reads**: ReadIndex. New leader appends a NOOP. A read records `readIndex` (commitIndex, or the NOOP index if no
  entry of this term is committed yet) and a round number, then waits for a majority to ack a heartbeat sent after it,
  and for `lastApplied >= readIndex`. Followers redirect.
- **Pending writes**: keyed by index with the expected term; failed on step-down, on overwrite, and after `requestTimeoutMs`.
- **Client** (`client/KvClient`): node map, cached leader, follows `leaderId` hints, per-attempt deadline, overall deadline,
  same `(clientId, seq)` on every retry of a write.
- **Config**: `RAFT_CONFIG` properties file and/or `RAFT_*` env vars (`RAFT_CLUSTER=id=host:raftPort:httpPort,...`).
- **Fault injection** for tests: `RAFT_ENABLE_FAULTS=true` enables `/admin/block?peers=...` (drop outgoing RPCs);
  `/admin/status` reports role/term/indices.

## Tasks (one commit or a few each; `mvn verify` after each)
1. JUnit + test harness; regression test + fix: `convertToFollower` keeps vote on same term.
2. Immediate replication (latency test on an in-JVM 3-node cluster).
3. Durable PersistentState + reload (restart tests: term, vote, log survive; torn tail).
4. Conflict-term backtracking + entry cap + follower commit fix (log-matching unit tests).
5. Snapshots + InstallSnapshot (compaction survives restart; lagging follower catches up via snapshot).
6. ReadIndex reads; follower redirect (stale-leader read test via partition).
7. Request timeouts, term-checked pending writes, dedup, KvClient with redirect.
8. Config from file/env; Dockerfile + docker-compose.yml.
9. Linearizability checker (+ its own unit tests); 5-node process ITs: leader kill/restart, follower restarts under load,
   minority partition (leader in minority), full-cluster restart, snapshot catch-up. Every acked write checked.
10. GitHub Actions `mvn -B verify`; after-bench; README rewrite.

## Review focus
- Leader isolated in a minority keeps accepting writes it can never commit: they must time out, never be acked.
- Old leader's pending write at index i overwritten by a new leader: must not be acked as success.
- Restarted node with a snapshot but a log that ends before/conflicts with it.
- Client retry after a timeout whose write did commit: must not apply twice.
- Read served by a deposed leader that hasn't noticed yet: ReadIndex must block it.

# Raft key-value store

A key-value store replicated with the Raft consensus algorithm, written in Java 17 with gRPC. It is a learning
project, not something to run in production: there is no membership change, no auth or TLS, and the limits below
are real. This README claims only what the tests and the benchmark in this repo show.

## What is tested

| Property | Evidence |
|---|---|
| Every write the cluster acknowledged survives leader crashes, follower crashes, minority partitions and a whole-cluster crash (SIGKILL) | `ClusterFaultIT`: 5 node processes, 5 concurrent clients; every acknowledged write is read back afterwards |
| Client-visible history is linearizable (reads never return stale or never-written values, even from a deposed leader) | `ClusterFaultIT` records every operation and checks each key's history with a Wing & Gong checker (`linearizability/Checker`) |
| Term, vote and log survive restart; a restarted node can't vote twice in a term | `RestartTest`, `PersistentStateTest` |
| A torn write at the end of the log is discarded on restart | `PersistentStateTest.tornTailIsDiscardedOnLoad` |
| A follower with a conflicting, longer log converges (old code looped forever) | `LogMatchingTest.longerConflictingFollowerConvergesInTwoRounds` |
| A write overwritten by a new leader is never reported as success | `ReplicationTest.overwrittenWriteIsNotAcknowledged` |
| A retried write is applied once | `KVStoreTest.retriedWriteIsAppliedOnce` |
| A lagging follower catches up from a snapshot, not by replaying the log | `SnapshotTest`, `ClusterFaultIT.laggingFollowerCatchesUpViaSnapshot` |

The fault tests were checked against deliberately broken builds: serving reads without the ReadIndex round fails
`minorityPartitionsWithAndWithoutLeader` (3 of 3 runs), and dropping on-disk state at startup fails
`wholeClusterKilledAndRestarted`.

What is **not** tested: power loss (crashes are SIGKILL, so the OS page cache survives; see Limitations), disk
corruption other than a torn tail, clock skew, message reordering or duplication beyond what gRPC over localhost
produces, and clusters other than 5 nodes on one machine (plus 1- and 3-node in-JVM unit tests).

## Benchmark: before and after

`bench.py` starts 5 local node processes on one machine (Apple M5, macOS, JDK 27 running Java 17 bytecode),
measures over HTTP, then kills the leader with SIGKILL 20 times. "Before" is the original code (commit `f364890`),
"after" is this branch, with and without group commit. Raw results: `bench_results_before_run1.json`,
`bench_results_before_run2.json`, `bench_results_after_no_group_commit.json`, `bench_results_after.json`. The table below is generated from those files by `scripts/bench_table.py`. One run of
each build per column, so treat small differences as noise.

<!-- bench-table:start -->
| Metric | Before, run 1 ¹ | Before, run 2 ¹ | After, no group commit | After |
|---|---|---|---|---|
| SET p50 (ms), 1 client, sequential | 49.08 | 49.02 | 16.0 | 11.33 |
| SET p99 (ms), 1 client, sequential | 54.92 | 55.95 | 20.33 | 16.41 |
| GET p50 (ms), 1 client, sequential | 0.89 | 0.94 | 0.94 | 0.96 |
| GET p99 (ms), 1 client, sequential | 1.81 | 1.41 | 2.71 | 3.06 |
| writes/sec, 1 client | 20.0 | 19.9 | 64.5 | 80.9 |
| SET p50 / p99 (ms), 1 client | 49.98 / 54.66 | 49.91 / 66.24 | 15.82 / 21.33 | 12.06 / 18.93 |
| writes/sec, 4 clients | 80.0 | 80.0 | 109.7 | 168.1 |
| SET p50 / p99 (ms), 4 clients | 50.02 / 56.39 | 50.03 / 55.55 | 36.77 / 48.02 | 23.51 / 35.24 |
| writes/sec, 16 clients | 320.0 | 318.5 | 198.0 | 539.6 |
| SET p50 / p99 (ms), 16 clients | 50.01 / 62.01 | 50.06 / 56.14 | 81.02 / 105.27 | 27.92 / 54.97 |
| writes/sec, 64 clients | 1277.0 | 35.2 | 234.5 | 1479.4 |
| SET p50 / p99 (ms), 64 clients | 49.89 / 58.89 | 49.93 / 63.6 | 275.79 / 440.37 | 42.31 / 74.51 |
| Leader-kill trials that got a new leader within 60 s | 2 of 20 | 2 of 20 | 20 of 20 | 20 of 20 |
| Failover time p50 / min / max (ms) ² | 715.5 / 591 / 840 | 987.0 / 749 / 1225 | 690.5 / 565 / 2361 | 700.0 / 575 / 2274 |
| Lost acknowledged writes / writes checked ³ | 0 / 400 | 0 / 400 | 0 / 4000 | 0 / 4000 |

¹ Both runs of the original build are shown. Its 64-client numbers disagree (1277.0 writes/s in run 1, 35.2 in run 2) because the laptop went into clamshell sleep for 271 s during run 2's 64-client phase (macOS `pmset -g log`, 2026-12-21 13:19:55), which froze every node. So run 2's 64-client figures measure the sleep, not the code; an earlier 5-trial run, `bench_results_original_5trials.json`, reached 1279.1. In both 20-trial runs the original got a new committing leader after only the first 2 leader kills, and in every later trial no node accepted a write within 60 s. Run 1 overlapped with this branch's unit tests on the same machine.
² Time from the SIGKILL until some node accepts a write (HTTP 200), polling every node. Only trials that got a new leader are counted.
³ Before each kill, 200 keys are written and acknowledged; after failover, each is read back. Trials with no new leader aren't checked, which is why the "before" columns cover fewer writes. In the "After" run each key is read from whichever node answers 200 (a leader), and 0 keys went unread; earlier runs read from the new leader only, where a 503 would have counted as lost.
<!-- bench-table:end -->

What the numbers show:
- **Latency.** The original code replicated only on the 50 ms heartbeat, so every write took about 50 ms. Now a
  write is sent the moment it is proposed: 11.33 ms p50 for one client, including an fsync on the leader and on a
  majority of followers before the acknowledgement. The original never wrote to disk.
- **Throughput.** Without group commit each proposal fsynced on its own while holding the node lock, so writes
  queued behind each other's fsync: 198.0 writes/s at 16 clients and 234.5 at 64, below the original's 320.0 and
  1277.0. With group commit the leader fsyncs outside the lock and one fsync covers every proposal that arrived
  meanwhile: 539.6 writes/s at 16 clients and 1479.4 at 64, with 64-client SET p50 / p99 of 42.31 / 74.51 ms
  (275.79 / 440.37 without it). That beats the original's run 1 at 16 and 64 clients while also writing to disk.
- **GET.** Before, a GET read the local map on whichever node got it, so it could be stale. After, it is a
  ReadIndex read on the leader (one heartbeat round trip, no disk write). On localhost the p50 is about the same.
- **Failover.** The original build elected a new leader in 2 of 20 trials. Each killed node came back with an
  empty log, and an empty follower caught up one entry per 50 ms heartbeat. Once a majority needed such a node, nothing
  could commit until it caught up. This branch got a new leader in all 20 trials, with p50 700.0 ms and a range of
  575 to 2274 ms, and lost none of the 4000 checked writes.

## Quick start

Requires Java 17+ and Maven.

```bash
mvn clean package          # builds target/raft-kv-store.jar and runs the unit tests
```

Start five nodes, one per terminal (or background them):

```bash
RAFT_CONFIG=cluster-local.properties java -jar target/raft-kv-store.jar node1
RAFT_CONFIG=cluster-local.properties java -jar target/raft-kv-store.jar node2
RAFT_CONFIG=cluster-local.properties java -jar target/raft-kv-store.jar node3
RAFT_CONFIG=cluster-local.properties java -jar target/raft-kv-store.jar node4
RAFT_CONFIG=cluster-local.properties java -jar target/raft-kv-store.jar node5
```

Each node keeps its state in `data/<nodeId>/`. Find the leader, then write and read through it:

```bash
for p in 9001 9002 9003 9004 9005; do curl -s localhost:$p/admin/status; echo; done
# {"id":"node3","state":"LEADER","term":2,"leader":"node3","commitIndex":1,...}

curl -X POST localhost:9003/api/set -d '{"key":"name","value":"raft"}'
# {"status":"ok"}
curl "localhost:9003/api/get?key=name"
# {"value":"raft"}
curl "localhost:9003/api/get?key=missing"
# {"value":null}
curl -X DELETE "localhost:9003/api/delete?key=name"
# {"status":"ok"}
```

A follower answers `503` with the leader's id and a `Location` header pointing at the leader's HTTP address:

```bash
curl -i -X POST localhost:9001/api/set -d '{"key":"name","value":"raft"}'
# HTTP/1.1 503 Service Unavailable
# Location: http://127.0.0.1:9003/api/set
# {"error":"Not Leader","leader":"node3"}
```

Kill the leader (Ctrl+C or `kill -9`) and another node reports `"state":"LEADER"`; in the benchmark's 20 leader
kills that took 700.0 ms at the median, ranging from 575 to 2274 ms.
Restart the killed node and it rejoins with its log.

### Docker Compose

```bash
docker compose up --build      # 5 nodes; HTTP on localhost:9001-9005, gRPC on 8001-8005
```

Each node has its own named volume, so `docker compose kill node3 && docker compose start node3` restarts it with
its state. In Compose, the `Location` header names the container (`node3:9003`), which only resolves inside the
Compose network. CI builds the image and checks that a write survives `docker compose kill` + `start` of every node.

## API

### HTTP (port `httpPort`)

| Request | Success | Errors |
|---|---|---|
| `POST /api/set` body `{"key":"k","value":"v"}` | `200 {"status":"ok"}` | `400` no key, `503` not leader, `504` timeout or outcome unknown |
| `GET /api/get?key=k` | `200 {"value":"v"}` or `{"value":null}` | `400`, `503`, `504` |
| `DELETE /api/delete?key=k` | `200 {"status":"ok"}` | `400`, `503`, `504` |
| `GET /admin/status` | node id, role, term, leader, commit/applied/last log/snapshot index | |
| `GET /admin/block?peers=a,b` | test only, exists only with `RAFT_ENABLE_FAULTS=true`: drop all Raft RPCs to those peers (empty list heals) | |

`504` on a write means the write may or may not have been applied. HTTP writes have no request id, so retrying one
after a `504` can apply it twice. Use the Java client when that matters.

The JSON parsing is minimal: values must not contain escaped quotes.

### gRPC client API and `KvClient`

`ClientService.ExecuteCommand` (see `src/main/proto/raft.proto`). `com.raftdb.client.KvClient` wraps it:

```java
try (KvClient kv = new KvClient(Map.of("node1", "127.0.0.1:8001", "node2", "127.0.0.1:8002", "node3", "127.0.0.1:8003"),
                                500,      // per-attempt deadline, ms
                                10_000)) { // overall deadline, ms
    kv.set("name", "raft");
    String v = kv.get("name");   // linearizable; null if absent
    kv.delete("name");
}
```

It follows `Not Leader` hints, retries across failovers until the overall deadline, and then throws
`KvClient.UnknownOutcomeException`. Every write carries `(clientId, seq)`, the same on every retry, and the state
machine applies each pair at most once. One `KvClient` per thread: deduplication assumes one write in flight per
client.

## Configuration

Settings come from a properties file named by `RAFT_CONFIG` and from environment variables, which win.
The env name is `RAFT_` plus the key in upper snake case.

| Key / env var | Default | Meaning |
|---|---|---|
| `cluster` / `RAFT_CLUSTER` | required | `id=host:raftPort:httpPort,...` for every member |
| `nodeId` / `RAFT_NODE_ID` | first CLI argument | this node's id |
| `dataDir` / `RAFT_DATA_DIR` | `data/<nodeId>` | where meta, log and snapshot live |
| `bindHost` / `RAFT_BIND_HOST` | `127.0.0.1` | interface both servers listen on (`0.0.0.0` in Docker) |
| `electionTimeoutMs` | 500 | election timeout, randomised in [t, 2t) |
| `heartbeatMs` | 50 | leader heartbeat interval |
| `requestTimeoutMs` | 3000 | a client read or write not done by then fails |
| `snapshotThreshold` | 10000 | applied entries between snapshots |
| `maxEntriesPerAppend` | 512 | cap on entries per AppendEntries |
| `enableFaults` | false | enables `/admin/block` (tests only) |

## Design

All Raft state on a node is guarded by one lock (`RaftNode.lock`). RPC handlers make their changes durable before
they reply.

**Storage** (`storage/PersistentState`), one directory per node:
- `meta`: current term and vote. Rewritten as tmp file, fsync, atomic rename, fsync of the directory.
- `log`: records of `[length][crc32][LogEntry protobuf]`, appended and fsynced (`FileChannel.force`) before the
  RPC reply or the client's acknowledgement. The leader's own appends use group commit: see Replication. Conflicting suffixes are removed with `truncate` + fsync. On startup,
  a partial or corrupt record at the tail (a crash mid-append) is cut off. It was never acknowledged.
- `snapshot`: last included index and term plus the state machine (data and dedup table), written atomically. After
  a snapshot the log file is rewritten without the covered prefix. Startup also handles a crash between those two steps.

**Elections.** Randomised timeout in [500, 1000) ms. The timer is reset only when granting a vote or hearing from
the current leader. It is not reset on stepping down to a higher term. Resetting it there let candidates with stale
logs keep the most up-to-date node from ever running; the partition test found that. Votes require an up-to-date log
(§5.4.1). A new leader appends a no-op so it can commit entries from earlier terms (§5.4.2).

**Replication.** `propose` appends to the log without fsync and sends AppendEntries to every idle follower at once.
A single flusher thread fsyncs whatever the leader has appended so far, outside the node lock, so every proposal
that arrives during one fsync shares the next (group commit). Followers write in parallel with the leader's fsync
(Raft thesis §10.2.1). The leader counts itself toward a majority only for entries its fsync has covered, and a
follower fsyncs before replying, so a commit always means a majority has the entry on disk. There is at
most one RPC in flight per follower. When it returns and the follower is still behind, the next one goes out
immediately, so entries batch under load. A follower whose RPC failed is retried at the heartbeat interval. Followers
reject a mismatched `prevLogIndex` with `conflictTerm`/`conflictIndex`, and the leader skips a whole term per round
trip (§5.3 optimisation), never past its own log. A follower commits only up to the last entry the request verified.

**Snapshots.** Each node snapshots on its own every `snapshotThreshold` applied entries. When a follower needs an
entry the leader has compacted away, the leader sends `InstallSnapshot` (one message, whole snapshot). If the
follower's log agrees at the snapshot point it keeps the suffix; otherwise it drops its log.

**Reads (ReadIndex, Raft thesis §6.4).** The leader records its commit index (or its no-op's index until that
commits), then waits until a majority answers a heartbeat sent after the read arrived. That proves it was still
leader. Then it waits until the state machine reaches that index and answers. Followers redirect. A read costs one
heartbeat round trip but no log write or fsync.

**Writes and failures.** A pending write remembers its log index and term. It succeeds only if the entry applied
at that index has that term. It fails as "Unknown outcome" if the leader steps down first (it may still commit), and
it times out after `requestTimeoutMs`.

**Exactly-once.** The state machine keeps the highest applied `seq` per `clientId` and skips older ones. The table
is part of the snapshot.

## Running the tests

```bash
mvn verify      # 56 unit tests (surefire), then 5 integration tests (failsafe) that start real node processes
```

Integration test logs go to `target/it-logs/<test>/`. `bench.py` (Python 3, standard library only) reproduces the
table above: `python3 bench.py out.json`, or `JAR=other.jar python3 bench.py out.json` to benchmark another build.

## Limitations

- **Crash-tested, not power-loss-tested.** Tests kill processes with SIGKILL, which keeps the OS page cache. On
  Linux `force()` is a real fsync. On macOS it does not issue `F_FULLFSYNC`, so the drive cache could still lose
  acknowledged writes on power loss.
- **No leader lease or check-quorum.** A leader cut off from the majority keeps believing it leads. It can't
  acknowledge anything (writes time out; ReadIndex reads fail), but clients pinned to it wait for timeouts instead of
  being redirected.
- **No membership changes.** The cluster is fixed by config.
- **Snapshots** are taken synchronously under the node lock (a pause proportional to the data size) and sent as a
  single gRPC message, so the state must stay under 64 MB.
- **One global lock** per node. Group commit batches the leader's fsyncs, but followers still fsync once per
  AppendEntries while holding that lock.
- **The dedup table never shrinks**: one entry per client id, forever.
- **HTTP writes have no request id** (see API). No auth, no TLS.
- The whole log file is read into memory on startup. Compaction keeps it small.

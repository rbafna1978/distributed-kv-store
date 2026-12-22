package com.raftdb.raft;

import com.raftdb.proto.AppendEntriesRequest;
import com.raftdb.proto.AppendEntriesResponse;
import com.raftdb.proto.InstallSnapshotRequest;
import com.raftdb.proto.InstallSnapshotResponse;
import com.google.protobuf.ByteString;
import com.raftdb.proto.LogEntry;
import io.grpc.stub.StreamObserver;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Leader-side replication. Every method runs with node.lock held (RPC callbacks take it themselves).
 * At most one AppendEntries is in flight per peer; when it returns and the peer is still behind, the next
 * one goes out at once, so a write is replicated as soon as it is proposed and batches form naturally under load.
 */
public class Replication {
    private final RaftNode node;
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();
    private final Set<String> inFlight = new HashSet<>();
    /** Peers whose last RPC failed: only the heartbeat retries them, not every new write. */
    private final Set<String> unreachable = new HashSet<>();
    /** Highest read round each peer has answered in our current term. */
    private final Map<String, Long> ackedRound = new HashMap<>();

    public Replication(RaftNode node) {
        this.node = node;
    }

    public void startLeader() {
        long lastLogIndex = node.getLastLogIndex();
        inFlight.clear();
        unreachable.clear();
        ackedRound.clear();
        for (String peerId : node.getConfig().getPeerIds()) {
            ackedRound.put(peerId, 0L);
            nextIndex.put(peerId, lastLogIndex + 1);
            matchIndex.put(peerId, 0L);
        }
    }

    /** Send to every idle peer that is behind; with heartbeat=true, to every idle peer. */
    public void replicate(boolean heartbeat) {
        for (String peerId : node.getConfig().getPeerIds()) {
            if (!inFlight.contains(peerId) && (heartbeat || (needsSend(peerId) && !unreachable.contains(peerId)))) {
                sendAppendEntries(peerId);
            }
        }
    }

    private boolean behind(String peerId) {
        return nextIndex.get(peerId) <= node.getLastLogIndex();
    }

    /** Behind on entries, or hasn't yet answered a request sent after the newest pending read. */
    private boolean needsSend(String peerId) {
        return behind(peerId) || ackedRound.get(peerId) < node.getReadRound();
    }

    /** Peers that answered, in our term, a request sent at or after the given read round. */
    int acksFor(long round) {
        int n = 0;
        for (long r : ackedRound.values()) if (r >= round) n++;
        return n;
    }

    private void sendAppendEntries(String peerId) {
        long next = nextIndex.get(peerId);
        if (next <= node.getSnapshotIndex()) {
            sendSnapshot(peerId); // the entries it needs are compacted away
            return;
        }
        long prevLogIndex = next - 1;
        LogEntry prevEntry = node.getLogEntry(prevLogIndex);
        long prevLogTerm = (prevEntry != null) ? prevEntry.getTerm() : 0;
        List<LogEntry> entries = node.getLogEntries(next);

        AppendEntriesRequest request = AppendEntriesRequest.newBuilder()
                .setTerm(node.getCurrentTerm())
                .setLeaderId(node.getConfig().getNodeId())
                .setPrevLogIndex(prevLogIndex)
                .setPrevLogTerm(prevLogTerm)
                .addAllEntries(entries)
                .setLeaderCommit(node.getCommitIndex())
                .build();
        long round = node.getReadRound();

        inFlight.add(peerId);
        node.getRaftClient().appendEntries(peerId, request, new StreamObserver<>() {
            @Override
            public void onNext(AppendEntriesResponse response) {
                node.lock.lock();
                try {
                    inFlight.remove(peerId);
                    unreachable.remove(peerId);
                    if (response.getTerm() > node.getCurrentTerm()) {
                        node.convertToFollower(response.getTerm());
                        return;
                    }
                    if (node.getState() != RaftState.LEADER || node.getCurrentTerm() != request.getTerm()) {
                        return;
                    }
                    // Any reply in our term means this peer still accepted us as leader when it answered.
                    if (round > ackedRound.get(peerId)) ackedRound.put(peerId, round);
                    if (response.getSuccess()) {
                        long newMatch = request.getPrevLogIndex() + request.getEntriesCount();
                        if (newMatch > matchIndex.get(peerId)) matchIndex.put(peerId, newMatch);
                        nextIndex.put(peerId, Math.max(nextIndex.get(peerId), newMatch + 1));
                        updateCommitIndex();
                    } else {
                        nextIndex.put(peerId, nextIndexAfterReject(response.getConflictTerm(), response.getConflictIndex(),
                                Replication.this::termAt, node.getLastLogIndex()));
                    }
                    node.checkReads();
                    if (needsSend(peerId)) sendAppendEntries(peerId);
                } finally {
                    node.lock.unlock();
                }
            }

            @Override
            public void onError(Throwable t) {
                node.lock.lock();
                try {
                    inFlight.remove(peerId);
                    unreachable.add(peerId); // the next heartbeat retries
                } finally {
                    node.lock.unlock();
                }
            }

            @Override
            public void onCompleted() {
            }
        });
    }

    private long termAt(long index) {
        LogEntry e = node.getLogEntry(index);
        return e == null ? -1 : e.getTerm();
    }

    private void sendSnapshot(String peerId) {
        InstallSnapshotRequest request = InstallSnapshotRequest.newBuilder()
                .setTerm(node.getCurrentTerm())
                .setLeaderId(node.getConfig().getNodeId())
                .setLastIncludedIndex(node.getSnapshotIndex())
                .setLastIncludedTerm(node.getSnapshotTerm())
                .setData(ByteString.copyFrom(node.getSnapshotData()))
                .build();
        inFlight.add(peerId);
        node.getRaftClient().installSnapshot(peerId, request, new StreamObserver<>() {
            @Override
            public void onNext(InstallSnapshotResponse response) {
                node.lock.lock();
                try {
                    inFlight.remove(peerId);
                    unreachable.remove(peerId);
                    if (response.getTerm() > node.getCurrentTerm()) {
                        node.convertToFollower(response.getTerm());
                        return;
                    }
                    if (node.getState() != RaftState.LEADER || node.getCurrentTerm() != request.getTerm()) return;
                    long idx = request.getLastIncludedIndex();
                    if (idx > matchIndex.get(peerId)) matchIndex.put(peerId, idx);
                    nextIndex.put(peerId, Math.max(nextIndex.get(peerId), idx + 1));
                    updateCommitIndex();
                    if (needsSend(peerId)) sendAppendEntries(peerId);
                } finally {
                    node.lock.unlock();
                }
            }

            @Override
            public void onError(Throwable t) {
                node.lock.lock();
                try {
                    inFlight.remove(peerId);
                    unreachable.add(peerId);
                } finally {
                    node.lock.unlock();
                }
            }

            @Override
            public void onCompleted() {
            }
        });
    }

    /**
     * Where to resume after a follower rejected AppendEntries: just past our last entry of the follower's
     * conflicting term if we have that term, else the first index the follower holds of it. Always inside our log.
     */
    static long nextIndexAfterReject(long conflictTerm, long conflictIndex, java.util.function.LongUnaryOperator termAt, long lastIndex) {
        long next = conflictIndex;
        if (conflictTerm > 0) {
            // Terms only grow along the log, so scan back until we pass conflictTerm.
            for (long i = lastIndex; i > 0 && termAt.applyAsLong(i) >= conflictTerm; i--) {
                if (termAt.applyAsLong(i) == conflictTerm) {
                    next = i + 1;
                    break;
                }
            }
        }
        return Math.max(1, Math.min(next, lastIndex + 1));
    }

    /** Commit the highest index stored on a majority whose entry is from the current term (Raft §5.4.2). */
    void updateCommitIndex() {
        long n = node.getLastLogIndex();
        int total = node.getConfig().getPeerIds().size() + 1;
        while (n > node.getCommitIndex()) {
            if (node.getLogEntry(n).getTerm() == node.getCurrentTerm()) {
                int count = node.getDurableIndex() >= n ? 1 : 0; // self, once our own fsync covers n
                for (Long match : matchIndex.values()) {
                    if (match >= n) count++;
                }
                if (count > total / 2) {
                    node.setCommitIndex(n);
                    break;
                }
            }
            n--;
        }
    }
}

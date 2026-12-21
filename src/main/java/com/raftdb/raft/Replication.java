package com.raftdb.raft;

import com.raftdb.proto.AppendEntriesRequest;
import com.raftdb.proto.AppendEntriesResponse;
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

    public Replication(RaftNode node) {
        this.node = node;
    }

    public void startLeader() {
        long lastLogIndex = node.getLastLogIndex();
        inFlight.clear();
        for (String peerId : node.getConfig().getPeerIds()) {
            nextIndex.put(peerId, lastLogIndex + 1);
            matchIndex.put(peerId, 0L);
        }
    }

    /** Send to every idle peer that is behind; with heartbeat=true, to every idle peer. */
    public void replicate(boolean heartbeat) {
        for (String peerId : node.getConfig().getPeerIds()) {
            if (!inFlight.contains(peerId) && (heartbeat || behind(peerId))) {
                sendAppendEntries(peerId);
            }
        }
    }

    private boolean behind(String peerId) {
        return nextIndex.get(peerId) <= node.getLastLogIndex();
    }

    private void sendAppendEntries(String peerId) {
        long next = nextIndex.get(peerId);
        long prevLogIndex = next - 1;
        LogEntry prevEntry = node.getLogEntry((int) prevLogIndex);
        long prevLogTerm = (prevEntry != null) ? prevEntry.getTerm() : 0;
        List<LogEntry> entries = node.getLogEntries((int) next);

        AppendEntriesRequest request = AppendEntriesRequest.newBuilder()
                .setTerm(node.getCurrentTerm())
                .setLeaderId(node.getConfig().getNodeId())
                .setPrevLogIndex(prevLogIndex)
                .setPrevLogTerm(prevLogTerm)
                .addAllEntries(entries)
                .setLeaderCommit(node.getCommitIndex())
                .build();

        inFlight.add(peerId);
        node.getRaftClient().appendEntries(peerId, request, new StreamObserver<>() {
            @Override
            public void onNext(AppendEntriesResponse response) {
                node.lock.lock();
                try {
                    inFlight.remove(peerId);
                    if (response.getTerm() > node.getCurrentTerm()) {
                        node.convertToFollower(response.getTerm());
                        return;
                    }
                    if (node.getState() != RaftState.LEADER || node.getCurrentTerm() != request.getTerm()) {
                        return;
                    }
                    if (response.getSuccess()) {
                        long newMatch = request.getPrevLogIndex() + request.getEntriesCount();
                        if (newMatch > matchIndex.get(peerId)) matchIndex.put(peerId, newMatch);
                        nextIndex.put(peerId, Math.max(nextIndex.get(peerId), newMatch + 1));
                        updateCommitIndex();
                    } else {
                        long currentNext = nextIndex.get(peerId);
                        if (response.getMatchIndex() > 0) {
                            nextIndex.put(peerId, response.getMatchIndex() + 1);
                        } else {
                            nextIndex.put(peerId, Math.max(1, currentNext - 1));
                        }
                    }
                    if (behind(peerId)) sendAppendEntries(peerId);
                } finally {
                    node.lock.unlock();
                }
            }

            @Override
            public void onError(Throwable t) {
                node.lock.lock();
                try {
                    inFlight.remove(peerId); // the next heartbeat retries
                } finally {
                    node.lock.unlock();
                }
            }

            @Override
            public void onCompleted() {
            }
        });
    }

    /** Commit the highest index stored on a majority whose entry is from the current term (Raft §5.4.2). */
    void updateCommitIndex() {
        long n = node.getLastLogIndex();
        int total = node.getConfig().getPeerIds().size() + 1;
        while (n > node.getCommitIndex()) {
            if (node.getLogEntry((int) n).getTerm() == node.getCurrentTerm()) {
                int count = 1; // self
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

package com.raftdb.raft;

import com.raftdb.TestSupport;
import com.raftdb.config.Config;
import com.raftdb.proto.AppendEntriesRequest;
import com.raftdb.proto.VoteRequest;
import com.raftdb.rpc.RaftClient;
import com.raftdb.storage.KVStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** Drives one node's RPC handlers directly; its peers are never started. */
class VotingTest {
    @TempDir Path dir;
    final Map<String, Config.Member> cluster = TestSupport.cluster(3);
    final List<RaftNode> nodes = new ArrayList<>();

    RaftNode node() {
        Config c = TestSupport.config("node1", cluster, dir);
        c.electionTimeoutMs = 60_000; // no spontaneous elections during the test
        RaftNode n = new RaftNode(c, new KVStore(), new RaftClient(c));
        nodes.add(n);
        return n;
    }

    @AfterEach
    void stop() { nodes.forEach(RaftNode::stop); }

    static VoteRequest vote(long term, String candidate, long lastIdx, long lastTerm) {
        return VoteRequest.newBuilder().setTerm(term).setCandidateId(candidate)
                .setLastLogIndex(lastIdx).setLastLogTerm(lastTerm).build();
    }

    static AppendEntriesRequest heartbeat(long term, String leader) {
        return AppendEntriesRequest.newBuilder().setTerm(term).setLeaderId(leader).build();
    }

    @Test
    void grantsAtMostOneVotePerTerm() {
        RaftNode n = node();
        assertTrue(n.handleRequestVote(vote(1, "node2", 0, 0)).getVoteGranted());
        assertFalse(n.handleRequestVote(vote(1, "node3", 0, 0)).getVoteGranted());
        assertTrue(n.handleRequestVote(vote(1, "node2", 0, 0)).getVoteGranted(), "repeat vote for same candidate is fine");
    }

    @Test
    void candidateSteppingDownInSameTermKeepsItsSelfVote() {
        RaftNode n = node();
        n.convertToCandidate();                       // term 1, voted for itself
        n.handleAppendEntries(heartbeat(1, "node2")); // node2 won term 1; we become follower, same term
        assertEquals(RaftState.FOLLOWER, n.getState());
        assertEquals("node1", n.getVotedFor(), "vote must survive a same-term step-down");
        assertFalse(n.handleRequestVote(vote(1, "node3", 0, 0)).getVoteGranted(),
                "second vote in term 1 would allow two leaders");
    }

    @Test
    void deniesCandidateWithStaleLog() {
        RaftNode n = node();
        n.handleAppendEntries(AppendEntriesRequest.newBuilder().setTerm(2).setLeaderId("node2")
                .addEntries(com.raftdb.proto.LogEntry.newBuilder().setTerm(2).setIndex(1)).build());
        assertFalse(n.handleRequestVote(vote(3, "node3", 0, 0)).getVoteGranted());
        assertFalse(n.handleRequestVote(vote(3, "node3", 5, 1)).getVoteGranted(), "longer log with older last term loses");
        assertTrue(n.handleRequestVote(vote(3, "node3", 1, 2)).getVoteGranted());
    }

    /**
     * Raft resets the election timer only when it grants a vote or hears from the leader. Resetting it on every
     * higher-term vote request lets candidates with stale logs keep the most up-to-date node from ever running.
     */
    @Test
    void deniedVoteRequestsDoNotPostponeOurOwnElection() {
        Config c = TestSupport.config("node1", cluster, dir);
        c.electionTimeoutMs = 300;
        RaftNode n = new RaftNode(c, new KVStore(), new RaftClient(c));
        nodes.add(n);
        n.handleAppendEntries(AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId("node2")
                .addEntries(com.raftdb.proto.LogEntry.newBuilder().setTerm(1).setIndex(1)).build());
        n.start();
        boolean ranForElection = false;
        long end = System.currentTimeMillis() + 2500;
        while (System.currentTimeMillis() < end && !ranForElection) {
            ranForElection = n.getState() == RaftState.CANDIDATE;
            assertFalse(n.handleRequestVote(vote(n.getCurrentTerm() + 1, "node3", 0, 0)).getVoteGranted());
            try { Thread.sleep(100); } catch (InterruptedException e) { throw new RuntimeException(e); }
        }
        assertTrue(ranForElection, "node with the better log never started an election");
    }
}

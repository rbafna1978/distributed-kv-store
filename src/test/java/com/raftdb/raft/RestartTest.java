package com.raftdb.raft;

import com.raftdb.LocalCluster;
import com.raftdb.proto.LogEntry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static com.raftdb.raft.ReplicationTest.set;
import static com.raftdb.raft.VotingTest.vote;
import static org.junit.jupiter.api.Assertions.*;

class RestartTest {
    @TempDir Path dir;

    @Test
    void voteAndTermSurviveRestart() {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> cfg.electionTimeoutMs = 60_000)) {
            RaftNode n = c.start("node1");
            assertTrue(n.handleRequestVote(vote(5, "node2", 0, 0)).getVoteGranted());
            c.stop("node1");
            RaftNode r = c.start("node1");
            assertEquals(5, r.getCurrentTerm());
            assertFalse(r.handleRequestVote(vote(5, "node3", 0, 0)).getVoteGranted(), "already voted in term 5");
        }
    }

    @Test
    void restartedFollowerKeepsItsLogAndAcknowledgedWritesSurviveFullRestart() throws Exception {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> {}).startAll()) {
            for (int i = 0; i < 20; i++) c.set("k" + i, "v" + i);
            long last = c.node(c.waitForLeader(10_000)).getCommitIndex();
            for (String id : c.members.keySet()) c.stop(id);
            int holding = 0;
            for (String id : c.members.keySet()) {
                if (c.start(id).getLastLogIndex() >= last) holding++;
            }
            assertTrue(holding >= 2, "a majority must reload every committed entry from disk, got " + holding);
            c.set("after", "restart");
            RaftNode newLeader = c.node(c.waitForLeader(10_000));
            assertTrue(newLeader.getLastLogIndex() >= last, "leader must hold all committed entries");
            for (int i = 0; i < 20; i++) assertEquals("v" + i, newLeader.getKvStore().get("k" + i));
        }
    }
}

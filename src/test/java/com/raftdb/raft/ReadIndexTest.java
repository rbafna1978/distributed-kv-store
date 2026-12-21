package com.raftdb.raft;

import com.raftdb.LocalCluster;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static com.raftdb.raft.ReplicationTest.set;
import static org.junit.jupiter.api.Assertions.*;

class ReadIndexTest {
    @TempDir Path dir;

    @Test
    void leaderReadSeesLatestWrite() throws Exception {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> {}).startAll()) {
            c.set("x", "1");
            RaftNode leader = c.node(c.waitForLeader(10_000));
            assertEquals("1", leader.read("x").get(3, TimeUnit.SECONDS));
            assertNull(leader.read("missing").get(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void readWithoutKeyFailsAloneAndLeavesNodeHealthy() throws Exception {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> {}).startAll()) {
            c.set("x", "1");
            RaftNode leader = c.node(c.waitForLeader(10_000));
            assertThrows(ExecutionException.class, () -> leader.read(null).get(1, TimeUnit.SECONDS), "must fail fast, not time out");
            leader.propose(set("y", "2")).get(3, TimeUnit.SECONDS);
            assertEquals("2", leader.read("y").get(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void singleNodeClusterElectsItselfAndServes() throws Exception {
        try (LocalCluster c = new LocalCluster(1, dir, cfg -> {}).startAll()) {
            RaftNode n = c.node(c.waitForLeader(5_000));
            n.propose(set("x", "1")).get(3, TimeUnit.SECONDS);
            assertEquals("1", n.read("x").get(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void followerRefusesReads() {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> {}).startAll()) {
            c.set("x", "1");
            String leader = c.waitForLeader(10_000);
            String follower = c.members.keySet().stream().filter(id -> !id.equals(leader)).findFirst().get();
            ExecutionException e = assertThrows(ExecutionException.class, () -> c.node(follower).read("x").get(3, TimeUnit.SECONDS));
            assertTrue(e.getCause().getMessage().contains("Not Leader"));
        }
    }

    /** A leader cut off from the majority still believes it leads; it must not answer reads with stale data. */
    @Test
    void deposedLeaderCannotServeStaleRead() throws Exception {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> cfg.requestTimeoutMs = 1500).startAll()) {
            c.set("x", "1");
            String old = c.waitForLeader(10_000);
            List<String> rest = c.members.keySet().stream().filter(id -> !id.equals(old)).toList();
            c.isolate(old);
            c.setVia(rest, "x", "2");
            String fresh = c.waitForLeaderAmong(rest, 10_000);
            assertEquals(RaftState.LEADER, c.node(old).getState(), "precondition: old leader hasn't noticed");

            Exception e = assertThrows(Exception.class, () -> c.node(old).read("x").get(5, TimeUnit.SECONDS),
                    "an isolated leader must not confirm a read");
            assertFalse(e instanceof java.util.concurrent.TimeoutException, "server should fail the read itself: " + e);
            assertEquals("2", c.node(fresh).read("x").get(3, TimeUnit.SECONDS));
        }
    }
}

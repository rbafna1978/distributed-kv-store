package com.raftdb.raft;

import com.raftdb.LocalCluster;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class SnapshotTest {
    @TempDir Path dir;

    @Test
    void laggingFollowerCatchesUpFromSnapshotAndLogStaysBounded() throws Exception {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> cfg.snapshotThreshold = 50).startAll()) {
            String leaderId = c.waitForLeader(10_000);
            String lagging = c.members.keySet().stream().filter(id -> !id.equals(leaderId)).findFirst().get();
            c.stop(lagging);
            for (int i = 0; i < 300; i++) c.set("k" + i, "v" + i);

            RaftNode leader = c.node(c.waitForLeader(10_000));
            assertTrue(leader.getSnapshotIndex() >= 250, "leader compacted to " + leader.getSnapshotIndex());
            assertTrue(Files.size(dir.resolve(leader.getConfig().getNodeId()).resolve("log")) < 50 * 200,
                    "log file should hold at most ~threshold entries");

            long target = leader.getCommitIndex();
            RaftNode f = c.start(lagging);
            long t0 = System.currentTimeMillis();
            while (f.getLastApplied() < target && System.currentTimeMillis() - t0 < 3000) LocalCluster.sleep(5);
            assertTrue(f.getLastApplied() >= target, "applied " + f.getLastApplied() + " of " + target);
            assertTrue(f.getSnapshotIndex() > 0, "follower must have installed a snapshot (its log was compacted away on the leader)");
            for (int i = 0; i < 300; i++) assertEquals("v" + i, f.getKvStore().get("k" + i));
        }
    }

    @Test
    void stateIsRebuiltFromSnapshotPlusLogAfterFullRestart() {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> cfg.snapshotThreshold = 40).startAll()) {
            for (int i = 0; i < 130; i++) c.set("k" + i, "v" + i);
            for (String id : c.members.keySet()) c.stop(id);
            for (String id : c.members.keySet()) c.start(id);
            c.set("after", "restart");
            RaftNode leader = c.node(c.waitForLeader(10_000));
            for (int i = 0; i < 130; i++) assertEquals("v" + i, leader.getKvStore().get("k" + i));
        }
    }
}

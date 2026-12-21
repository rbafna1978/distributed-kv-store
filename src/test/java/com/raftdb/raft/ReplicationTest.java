package com.raftdb.raft;

import com.raftdb.LocalCluster;
import com.raftdb.proto.Command;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ReplicationTest {
    @TempDir Path dir;

    static Command set(String k, String v) {
        return Command.newBuilder().setOperation(Command.Operation.SET).setKey(k).setValue(v).build();
    }

    @Test
    void writeCommitsWithoutWaitingForHeartbeat() throws Exception {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> { cfg.heartbeatMs = 400; cfg.electionTimeoutMs = 2000; }).startAll()) {
            RaftNode leader = c.node(c.waitForLeader(10_000));
            for (int i = 0; i < 5; i++) {
                long t0 = System.nanoTime();
                leader.propose(set("k" + i, "v" + i)).get(5, TimeUnit.SECONDS);
                long ms = (System.nanoTime() - t0) / 1_000_000;
                assertTrue(ms < 150, "write " + i + " took " + ms + "ms; heartbeat is 400ms");
            }
            assertEquals("v4", leader.getKvStore().get("k4"));
        }
    }
}

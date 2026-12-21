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

    /** A deposed leader's uncommitted write is overwritten by the new leader; it must never be reported as success. */
    @Test
    void overwrittenWriteIsNotAcknowledged() throws Exception {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> cfg.requestTimeoutMs = 60_000).startAll()) {
            c.set("warmup", "1");
            String old = c.waitForLeader(10_000);
            java.util.List<String> rest = c.members.keySet().stream().filter(id -> !id.equals(old)).toList();
            c.isolate(old);
            java.util.concurrent.CompletableFuture<Boolean> lost = c.node(old).propose(set("x", "lost"));
            c.setVia(rest, "y", "1");
            c.heal();
            String fresh = c.waitForLeaderAmong(rest, 10_000);
            // The old leader steps down, adopts the new leader's log (overwriting x) and applies past x's index.
            long t0 = System.currentTimeMillis();
            while (c.node(old).getLastApplied() < c.node(fresh).getCommitIndex() && System.currentTimeMillis() - t0 < 5000) LocalCluster.sleep(5);
            assertNull(c.node(fresh).read("x").get(3, TimeUnit.SECONDS), "x was never committed");
            java.util.concurrent.ExecutionException e = assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> lost.get(1, TimeUnit.SECONDS), "write that was overwritten must fail, not succeed");
            // It failed when the old leader stepped down, before anyone knew whether it would commit:
            // callers must not be told "Not Leader" (= not applied, safe to resend without a request ID).
            assertTrue(e.getCause().getMessage().startsWith("Unknown outcome"), e.getCause().getMessage());
        }
    }

    @Test
    void deadFollowerIsRetriedAtHeartbeatPaceNotPerWrite() {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> cfg.heartbeatMs = 50).startAll()) {
            c.set("warmup", "1");
            String leaderId = c.waitForLeader(10_000);
            String dead = c.members.keySet().stream().filter(id -> !id.equals(leaderId)).findFirst().get();
            c.stop(dead);
            LocalCluster.sleep(200);
            com.raftdb.rpc.RaftClient rc = c.node(leaderId).getRaftClient();
            long before = rc.sentTo(dead);
            long t0 = System.currentTimeMillis();
            for (int i = 0; i < 300; i++) c.set("k" + i, "v");
            long ms = System.currentTimeMillis() - t0;
            long sent = rc.sentTo(dead) - before;
            assertTrue(sent <= ms / 50 + 10, sent + " RPCs to a dead peer in " + ms + "ms for 300 writes; heartbeat is 50ms");
        }
    }

    @Test
    void writeThatCannotCommitTimesOut() {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> cfg.requestTimeoutMs = 500).startAll()) {
            c.set("warmup", "1");
            String old = c.waitForLeader(10_000);
            c.isolate(old);
            long t0 = System.currentTimeMillis();
            assertThrows(Exception.class, () -> c.node(old).propose(set("x", "1")).get(5, TimeUnit.SECONDS));
            assertTrue(System.currentTimeMillis() - t0 < 2000, "server should time the write out after ~500ms");
        }
    }
}

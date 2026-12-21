package com.raftdb.it;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Five real node processes under concurrent client load with injected faults. Each test checks that
 * (1) every write the cluster acknowledged is still readable afterwards and
 * (2) the full recorded history of reads and writes is linearizable.
 */
class ClusterFaultIT {
    @TempDir Path dir;
    static final int CLIENTS = 5;

    ProcessCluster cluster(TestInfo info, Map<String, String> env) throws Exception {
        return new ProcessCluster(5, dir, info.getTestMethod().get().getName(), env).startAll();
    }

    /** Stops the load, heals, and asserts no acked write was lost and the history is linearizable. */
    static void verify(ProcessCluster c, Workload w) throws Exception {
        w.stop();
        c.heal();
        c.waitForLeader(20_000);
        List<String> lost = w.finalCheck();
        int ops = w.history.ops().size();
        System.out.printf("[%s] acked unique writes=%d, acked shared writes=%d, ok reads=%d, unknown-outcome writes=%d, history ops=%d%n",
                Thread.currentThread().getStackTrace()[2].getMethodName(), w.acked.size(), w.ackedSharedWrites.get(),
                w.okReads.get(), w.unknown.get(), ops);
        assertTrue(w.acked.size() > 50, "workload too small to mean anything: " + w.acked.size());
        assertEquals(List.of(), lost, "acknowledged writes lost");
        assertEquals(List.of(), w.history.violations(), "keys with non-linearizable histories");
    }

    @Test
    void leaderKilledAndRestartedRepeatedly(TestInfo info) throws Exception {
        try (ProcessCluster c = cluster(info, Map.of())) {
            c.waitForLeader(20_000);
            Workload w = new Workload(c.clientAddresses()).start(CLIENTS);
            for (int i = 0; i < 3; i++) {
                ProcessCluster.sleep(1500);
                String leader = c.waitForLeader(20_000);
                c.kill(leader);
                ProcessCluster.sleep(1500);
                c.start(leader);
            }
            ProcessCluster.sleep(1500);
            verify(c, w);
        }
    }

    @Test
    void followersRestartedUnderLoad(TestInfo info) throws Exception {
        try (ProcessCluster c = cluster(info, Map.of())) {
            c.waitForLeader(20_000);
            Workload w = new Workload(c.clientAddresses()).start(CLIENTS);
            for (int i = 0; i < 3; i++) {
                ProcessCluster.sleep(1000);
                String leader = c.waitForLeader(20_000);
                List<String> followers = new ArrayList<>(c.running());
                followers.remove(leader);
                Collections.shuffle(followers);
                c.kill(followers.get(0));
                ProcessCluster.sleep(700);
                c.kill(followers.get(1)); // two of five down: still a majority
                ProcessCluster.sleep(1000);
                c.start(followers.get(0));
                c.start(followers.get(1));
            }
            ProcessCluster.sleep(1500);
            verify(c, w);
        }
    }

    @Test
    void minorityPartitionsWithAndWithoutLeader(TestInfo info) throws Exception {
        try (ProcessCluster c = cluster(info, Map.of())) {
            String leader = c.waitForLeader(20_000);
            Workload w = new Workload(c.clientAddresses()).start(CLIENTS);
            ProcessCluster.sleep(1000);

            // Leader plus one follower cut off: the old leader keeps "leading" a minority and must not ack anything.
            List<String> others = new ArrayList<>(c.running());
            others.remove(leader);
            List<String> minority = List.of(leader, others.get(0));
            c.partition(minority);
            // The majority elects a leader and commits a new value for every shared key...
            Map<String, String> majority = new LinkedHashMap<>(c.clientAddresses());
            minority.forEach(majority::remove);
            try (com.raftdb.client.KvClient m = new com.raftdb.client.KvClient(majority, 1000, 15_000)) {
                for (int k = 0; k < Workload.SHARED_KEYS; k++) assertTrue(w.write(m, "s" + k, "majority-" + k));
            }
            // ...so a client still pointed at the deposed leader must read those values or fail, never older ones.
            try (com.raftdb.client.KvClient sticky = new com.raftdb.client.KvClient(Map.of(leader, c.clientAddresses().get(leader)), 300, 600)) {
                for (int round = 0; round < 3; round++) {
                    for (int k = 0; k < Workload.SHARED_KEYS; k++) w.read(sticky, "s" + k);
                }
            }
            ProcessCluster.sleep(1000);
            c.heal();
            ProcessCluster.sleep(1500);

            // Two followers cut off.
            String l2 = c.waitForLeader(20_000);
            List<String> followers = new ArrayList<>(c.running());
            followers.remove(l2);
            c.partition(followers.subList(0, 2));
            ProcessCluster.sleep(3000);
            c.heal();
            ProcessCluster.sleep(1500);
            verify(c, w);
        }
    }

    @Test
    void wholeClusterKilledAndRestarted(TestInfo info) throws Exception {
        try (ProcessCluster c = cluster(info, Map.of())) {
            c.waitForLeader(20_000);
            Workload w = new Workload(c.clientAddresses()).start(CLIENTS);
            ProcessCluster.sleep(3000);
            for (String id : c.running()) c.kill(id); // every node at once, mid-load
            ProcessCluster.sleep(500);
            c.startAll();
            ProcessCluster.sleep(3000);
            verify(c, w);
        }
    }

    @Test
    void laggingFollowerCatchesUpViaSnapshot(TestInfo info) throws Exception {
        try (ProcessCluster c = cluster(info, Map.of("RAFT_SNAPSHOT_THRESHOLD", "100"))) {
            String leader = c.waitForLeader(20_000);
            String lagging = c.running().stream().filter(id -> !id.equals(leader)).findFirst().get();
            c.kill(lagging);
            Workload w = new Workload(c.clientAddresses()).start(CLIENTS);
            ProcessCluster.sleep(4000);
            long leaderSnapshot = c.statusLong(c.waitForLeader(20_000), "snapshotIndex");
            assertTrue(leaderSnapshot > 0, "leader should have compacted its log");
            c.start(lagging);
            long end = System.currentTimeMillis() + 15_000;
            while (c.statusLong(lagging, "snapshotIndex") < leaderSnapshot && System.currentTimeMillis() < end) ProcessCluster.sleep(100);
            assertTrue(c.statusLong(lagging, "snapshotIndex") >= leaderSnapshot, "restarted follower should install the leader's snapshot");
            verify(c, w);
            // The follower is a full replica again: same applied index as the leader once load stops.
            String l = c.waitForLeader(20_000);
            long target = c.statusLong(l, "commitIndex");
            end = System.currentTimeMillis() + 10_000;
            while (c.statusLong(lagging, "lastApplied") < target && System.currentTimeMillis() < end) ProcessCluster.sleep(100);
            assertTrue(c.statusLong(lagging, "lastApplied") >= target);
        }
    }
}

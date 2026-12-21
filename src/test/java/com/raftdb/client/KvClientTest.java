package com.raftdb.client;

import com.raftdb.LocalCluster;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class KvClientTest {
    @TempDir Path dir;

    static Map<String, String> addresses(LocalCluster c) {
        Map<String, String> m = new LinkedHashMap<>();
        c.members.forEach((id, mem) -> m.put(id, mem.host() + ":" + mem.raftPort()));
        return m;
    }

    @Test
    void findsLeaderFromAnyNodeAndReadsItsWrites() {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> {}).startAll();
             KvClient client = new KvClient(addresses(c), 1000, 10_000)) {
            c.waitForLeader(10_000);
            client.set("x", "1");
            assertEquals("1", client.get("x"));
            client.delete("x");
            assertNull(client.get("x"));
        }
    }

    @Test
    void followsLeaderAcrossFailover() {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> {}).startAll();
             KvClient client = new KvClient(addresses(c), 1000, 10_000)) {
            client.set("x", "1");
            c.stop(c.waitForLeader(10_000));
            client.set("y", "2");
            assertEquals("1", client.get("x"));
            assertEquals("2", client.get("y"));
        }
    }

    @Test
    void givesUpAtDeadlineWhenNoLeader() {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> {}).startAll();
             KvClient client = new KvClient(addresses(c), 300, 1500)) {
            client.set("x", "1");
            c.members.keySet().forEach(c::stop);
            long t0 = System.currentTimeMillis();
            assertThrows(KvClient.UnknownOutcomeException.class, () -> client.set("x", "2"));
            long ms = System.currentTimeMillis() - t0;
            assertTrue(ms >= 1400 && ms < 3000, "gave up after " + ms + "ms, deadline 1500ms");
        }
    }
}

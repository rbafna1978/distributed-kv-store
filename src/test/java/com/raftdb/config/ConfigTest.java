package com.raftdb.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ConfigTest {
    @TempDir Path dir;

    @Test
    void readsClusterAndTuningFromEnv() {
        Config c = Config.load(null, Map.of(
                "RAFT_NODE_ID", "b",
                "RAFT_CLUSTER", "a=10.0.0.1:7001:7101, b=10.0.0.2:7002:7102 ,c=10.0.0.3:7003:7103",
                "RAFT_HEARTBEAT_MS", "20",
                "RAFT_DATA_DIR", "/var/lib/raft"));
        assertEquals("b", c.getNodeId());
        assertEquals(java.util.List.of("a", "c"), c.getPeerIds());
        assertEquals(new Config.Member("10.0.0.3", 7003, 7103), c.getMember("c"));
        assertEquals(7002, c.getPort());
        assertEquals(20, c.heartbeatMs);
        assertEquals(500, c.electionTimeoutMs, "default");
        assertEquals(Path.of("/var/lib/raft"), c.getDataDir());
        assertFalse(c.enableFaults);
    }

    @Test
    void fileValuesAreOverriddenByEnv() throws Exception {
        Path f = dir.resolve("cluster.properties");
        Files.writeString(f, "cluster=n1=127.0.0.1:8001:9001,n2=127.0.0.1:8002:9002,n3=127.0.0.1:8003:9003\n"
                + "snapshotThreshold=77\nelectionTimeoutMs=900\n");
        Config c = Config.load("n1", Map.of("RAFT_CONFIG", f.toString(), "RAFT_ELECTION_TIMEOUT_MS", "1200"));
        assertEquals(77, c.snapshotThreshold);
        assertEquals(1200, c.electionTimeoutMs);
        assertEquals(Path.of("data", "n1"), c.getDataDir(), "default data dir");
    }

    @Test
    void rejectsMissingClusterAndUnknownNode() {
        assertThrows(IllegalArgumentException.class, () -> Config.load("a", Map.of()));
        assertThrows(IllegalArgumentException.class, () -> Config.load("z", Map.of("RAFT_CLUSTER", "a=h:1:2")));
        assertThrows(IllegalArgumentException.class, () -> Config.load("a", Map.of("RAFT_CLUSTER", "a=h:1")));
    }
}

package com.raftdb.config;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class Config {
    /** One cluster member: where its Raft/client gRPC port and its HTTP port listen. */
    public record Member(String host, int raftPort, int httpPort) {}

    private final String nodeId;
    private final Map<String, Member> members;
    private final List<String> peerIds;
    private final Path dataDir;

    public int electionTimeoutMs = 500;     // randomised in [t, 2t)
    public int heartbeatMs = 50;
    public int requestTimeoutMs = 3000;     // a client write/read not finished by then fails
    public int snapshotThreshold = 10_000;  // applied entries since the last snapshot before taking a new one
    public int maxEntriesPerAppend = 512;
    public String bindHost = "127.0.0.1";

    /** gRPC message limit; a snapshot is sent as one message, so state must stay below this. */
    public static final int MAX_MESSAGE_BYTES = 64 * 1024 * 1024;

    public Config(String nodeId, Map<String, Member> members, Path dataDir) {
        if (!members.containsKey(nodeId)) {
            throw new IllegalArgumentException("Unknown node: " + nodeId + " (cluster: " + members.keySet() + ")");
        }
        this.nodeId = nodeId;
        this.members = new LinkedHashMap<>(members);
        this.peerIds = new ArrayList<>(members.keySet());
        this.peerIds.remove(nodeId);
        this.dataDir = dataDir;
    }

    /** Temporary: the old hardcoded 5-node localhost cluster. */
    public Config(String nodeId) {
        this(nodeId, localCluster(), Path.of("data", nodeId));
    }

    private static Map<String, Member> localCluster() {
        Map<String, Member> m = new LinkedHashMap<>();
        for (int i = 1; i <= 5; i++) m.put("node" + i, new Member("127.0.0.1", 8000 + i, 9000 + i));
        return m;
    }

    public String getNodeId() { return nodeId; }
    public int getPort() { return members.get(nodeId).raftPort(); }
    public int getHttpPort() { return members.get(nodeId).httpPort(); }
    public List<String> getPeerIds() { return peerIds; }
    public Member getMember(String id) { return members.get(id); }
    public Map<String, Member> getMembers() { return members; }
    public Path getDataDir() { return dataDir; }
}

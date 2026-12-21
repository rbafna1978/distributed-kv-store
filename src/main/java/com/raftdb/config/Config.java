package com.raftdb.config;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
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
    public boolean enableFaults = false;    // test-only HTTP endpoint that drops RPCs to chosen peers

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

    /**
     * Builds a node's config from an optional properties file (path in RAFT_CONFIG) and RAFT_* environment
     * variables, which win. Keys: cluster (required, "id=host:raftPort:httpPort,..."), nodeId (or the argument),
     * dataDir (default data/<nodeId>), electionTimeoutMs, heartbeatMs, requestTimeoutMs, snapshotThreshold,
     * maxEntriesPerAppend, bindHost, enableFaults. Env name = RAFT_ + key in UPPER_SNAKE_CASE.
     */
    public static Config load(String nodeIdArg, Map<String, String> env) {
        Properties file = new Properties();
        String path = env.get("RAFT_CONFIG");
        if (path != null) {
            try (Reader r = Files.newBufferedReader(Path.of(path))) {
                file.load(r);
            } catch (IOException e) {
                throw new IllegalArgumentException("cannot read RAFT_CONFIG " + path, e);
            }
        }
        java.util.function.Function<String, String> get = key -> {
            String v = env.get("RAFT_" + key.replaceAll("([a-z])([A-Z])", "$1_$2").toUpperCase());
            return v != null ? v : file.getProperty(key);
        };

        String nodeId = nodeIdArg != null ? nodeIdArg : get.apply("nodeId");
        if (nodeId == null) throw new IllegalArgumentException("node id missing: pass it as the first argument or set RAFT_NODE_ID");
        String cluster = get.apply("cluster");
        if (cluster == null) throw new IllegalArgumentException("cluster missing: set RAFT_CLUSTER or cluster= in RAFT_CONFIG");
        Map<String, Member> members = new LinkedHashMap<>();
        for (String part : cluster.split(",")) {
            String[] kv = part.trim().split("=");
            String[] hp = kv.length == 2 ? kv[1].trim().split(":") : new String[0];
            if (hp.length != 3) throw new IllegalArgumentException("bad cluster entry '" + part + "', want id=host:raftPort:httpPort");
            members.put(kv[0].trim(), new Member(hp[0], Integer.parseInt(hp[1]), Integer.parseInt(hp[2])));
        }
        String dataDir = get.apply("dataDir");
        Config c = new Config(nodeId, members, dataDir != null ? Path.of(dataDir) : Path.of("data", nodeId));
        String v;
        if ((v = get.apply("electionTimeoutMs")) != null) c.electionTimeoutMs = Integer.parseInt(v);
        if ((v = get.apply("heartbeatMs")) != null) c.heartbeatMs = Integer.parseInt(v);
        if ((v = get.apply("requestTimeoutMs")) != null) c.requestTimeoutMs = Integer.parseInt(v);
        if ((v = get.apply("snapshotThreshold")) != null) c.snapshotThreshold = Integer.parseInt(v);
        if ((v = get.apply("maxEntriesPerAppend")) != null) c.maxEntriesPerAppend = Integer.parseInt(v);
        if ((v = get.apply("bindHost")) != null) c.bindHost = v;
        if ((v = get.apply("enableFaults")) != null) c.enableFaults = Boolean.parseBoolean(v);
        return c;
    }

    public String getNodeId() { return nodeId; }
    public int getPort() { return members.get(nodeId).raftPort(); }
    public int getHttpPort() { return members.get(nodeId).httpPort(); }
    public List<String> getPeerIds() { return peerIds; }
    public Member getMember(String id) { return members.get(id); }
    public Map<String, Member> getMembers() { return members; }
    public Path getDataDir() { return dataDir; }
}

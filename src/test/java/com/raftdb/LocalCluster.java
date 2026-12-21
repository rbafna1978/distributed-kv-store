package com.raftdb;

import com.raftdb.config.Config;
import com.raftdb.raft.RaftNode;
import com.raftdb.raft.RaftState;
import com.raftdb.rpc.ClientServiceImpl;
import com.raftdb.rpc.RaftClient;
import com.raftdb.rpc.RaftServiceImpl;
import com.raftdb.storage.KVStore;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;

import java.nio.file.Path;
import java.util.*;
import java.util.function.Consumer;

/** N Raft nodes in this JVM, talking real gRPC over localhost. Nodes can be crashed and restarted on the same data dir. */
public class LocalCluster implements AutoCloseable {
    public final Map<String, Config.Member> members;
    private final Path dataRoot;
    private final Consumer<Config> tune;
    private final Map<String, RaftNode> nodes = new LinkedHashMap<>();
    private final Map<String, Server> servers = new HashMap<>();
    private final Map<String, RaftClient> clients = new HashMap<>();

    public LocalCluster(int n, Path dataRoot, Consumer<Config> tune) {
        this.members = TestSupport.cluster(n);
        this.dataRoot = dataRoot;
        this.tune = tune;
    }

    public LocalCluster startAll() {
        members.keySet().forEach(this::start);
        return this;
    }

    public RaftNode start(String id) {
        try {
            Config c = TestSupport.config(id, members, dataRoot);
            tune.accept(c);
            RaftClient rc = new RaftClient(c);
            RaftNode node = new RaftNode(c, new KVStore(), rc);
            Server s = NettyServerBuilder.forAddress(new java.net.InetSocketAddress("127.0.0.1", c.getPort()))
                    .addService(new RaftServiceImpl(node)).addService(new ClientServiceImpl(node))
                    .maxInboundMessageSize(Config.MAX_MESSAGE_BYTES).build().start();
            node.start();
            nodes.put(id, node);
            servers.put(id, s);
            clients.put(id, rc);
            return node;
        } catch (java.io.IOException e) {
            throw new RuntimeException(e);
        }
    }

    /** Crash: stop timers, server and channels. Durable state stays on disk. */
    public void stop(String id) {
        RaftNode n = nodes.remove(id);
        if (n == null) return;
        n.stop();
        servers.remove(id).shutdownNow();
        clients.remove(id).shutdown();
    }

    public RaftNode node(String id) { return nodes.get(id); }

    /** Cut every link between the given nodes and the rest, in both directions. */
    public void isolate(String... ids) {
        Set<String> side = Set.of(ids);
        for (var e : clients.entrySet()) {
            for (String other : members.keySet()) {
                if (side.contains(e.getKey()) != side.contains(other)) e.getValue().blocked.add(other);
            }
        }
    }

    public void heal() {
        clients.values().forEach(c -> c.blocked.clear());
    }

    public String waitForLeaderAmong(Collection<String> ids, long timeoutMs) {
        long end = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < end) {
            for (String id : ids) {
                RaftNode n = nodes.get(id);
                if (n != null && n.getState() == RaftState.LEADER) return id;
            }
            sleep(10);
        }
        throw new AssertionError("no leader among " + ids);
    }
    public Collection<RaftNode> running() { return nodes.values(); }

    public String waitForLeader(long timeoutMs) {
        long end = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < end) {
            for (var e : nodes.entrySet()) if (e.getValue().getState() == RaftState.LEADER) return e.getKey();
            sleep(10);
        }
        throw new AssertionError("no leader within " + timeoutMs + "ms");
    }

    /** SET through whichever node is leader, retrying across leader changes (SET is idempotent). */
    public void set(String key, String value) {
        setVia(nodes.keySet(), key, value);
    }

    /** As set, but only through a leader among the given nodes (e.g. the majority side of a partition). */
    public void setVia(Collection<String> ids, String key, String value) {
        long end = System.currentTimeMillis() + 15_000;
        while (true) {
            try {
                node(waitForLeaderAmong(List.copyOf(ids), 5_000)).propose(com.raftdb.proto.Command.newBuilder()
                        .setOperation(com.raftdb.proto.Command.Operation.SET).setKey(key).setValue(value).build())
                        .get(3, java.util.concurrent.TimeUnit.SECONDS);
                return;
            } catch (Exception | AssertionError e) { // AssertionError: no leader yet
                if (System.currentTimeMillis() > end) throw new AssertionError("write " + key + " never succeeded", e);
                sleep(20);
            }
        }
    }

    public static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { throw new RuntimeException(e); }
    }

    @Override
    public void close() {
        new ArrayList<>(nodes.keySet()).forEach(this::stop);
    }
}

package com.raftdb.client;

import com.raftdb.proto.ClientServiceGrpc;
import com.raftdb.proto.Command;
import com.raftdb.proto.CommandResponse;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;

import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Blocking client. Finds the leader (following "Not Leader" hints), retries on timeouts and failover until an
 * overall deadline, and tags writes with (clientId, seq) so a retried write is applied at most once.
 * Not thread-safe: use one client per thread, since dedup assumes one write in flight per clientId.
 */
public class KvClient implements AutoCloseable {
    /** The deadline passed; a write may or may not have been applied. */
    public static class UnknownOutcomeException extends RuntimeException {
        public UnknownOutcomeException(String msg) { super(msg); }
    }

    private final List<String> ids;
    private final Map<String, ManagedChannel> channels = new HashMap<>();
    private final Map<String, ClientServiceGrpc.ClientServiceBlockingStub> stubs = new HashMap<>();
    private final long attemptTimeoutMs;
    private final long totalTimeoutMs;
    private final String clientId = UUID.randomUUID().toString();
    private long seq = 0;
    private String leader;
    private int next = 0;

    /** @param nodes node id -> "host:port" of its gRPC port */
    public KvClient(Map<String, String> nodes, long attemptTimeoutMs, long totalTimeoutMs) {
        this.ids = new ArrayList<>(nodes.keySet());
        this.attemptTimeoutMs = attemptTimeoutMs;
        this.totalTimeoutMs = totalTimeoutMs;
        nodes.forEach((id, addr) -> {
            String[] hp = addr.split(":");
            ManagedChannel ch = NettyChannelBuilder.forAddress(hp[0], Integer.parseInt(hp[1])).usePlaintext().build();
            channels.put(id, ch);
            stubs.put(id, ClientServiceGrpc.newBlockingStub(ch));
        });
    }

    public void set(String key, String value) {
        call(Command.newBuilder().setOperation(Command.Operation.SET).setKey(key).setValue(value)
                .setClientId(clientId).setSeq(++seq).build());
    }

    public void delete(String key) {
        call(Command.newBuilder().setOperation(Command.Operation.DELETE).setKey(key)
                .setClientId(clientId).setSeq(++seq).build());
    }

    /** Linearizable read; null if the key is absent. */
    public String get(String key) {
        CommandResponse r = call(Command.newBuilder().setOperation(Command.Operation.GET).setKey(key).build());
        return r.getFound() ? r.getValue() : null;
    }

    private CommandResponse call(Command cmd) {
        long deadline = System.currentTimeMillis() + totalTimeoutMs;
        String last = "no attempt";
        while (true) {
            long left = deadline - System.currentTimeMillis();
            if (left <= 0) throw new UnknownOutcomeException(cmd.getOperation() + " " + cmd.getKey() + " gave up: " + last);
            String target = leader != null ? leader : ids.get(next++ % ids.size());
            try {
                CommandResponse r = stubs.get(target).withDeadlineAfter(Math.min(attemptTimeoutMs, left), TimeUnit.MILLISECONDS)
                        .executeCommand(cmd);
                if (r.getSuccess()) {
                    leader = target;
                    return r;
                }
                last = target + ": " + r.getError();
                leader = r.getError().startsWith("Not Leader") && stubs.containsKey(r.getLeaderId()) && !r.getLeaderId().equals(target)
                        ? r.getLeaderId() : null;
            } catch (StatusRuntimeException e) {
                last = target + ": " + e.getStatus();
                leader = null;
            }
            if (leader == null) sleep(Math.min(50, Math.max(0, deadline - System.currentTimeMillis())));
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new UnknownOutcomeException("interrupted");
        }
    }

    @Override
    public void close() {
        channels.values().forEach(ManagedChannel::shutdownNow);
    }
}

package com.raftdb.rpc;

import com.raftdb.config.Config;
import com.raftdb.proto.RaftServiceGrpc;
import com.raftdb.proto.VoteRequest;
import com.raftdb.proto.VoteResponse;
import com.raftdb.proto.AppendEntriesRequest;
import com.raftdb.proto.AppendEntriesResponse;
import com.raftdb.proto.InstallSnapshotRequest;
import com.raftdb.proto.InstallSnapshotResponse;
import com.raftdb.util.Logger;
import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

public class RaftClient {
    private final Config config;
    private final Logger logger;
    private final Map<String, ManagedChannel> channels = new ConcurrentHashMap<>();
    private final Map<String, RaftServiceGrpc.RaftServiceStub> stubs = new ConcurrentHashMap<>();
    /** Fault injection: RPCs to these peers fail as if the network dropped them. Empty in normal operation. */
    public final java.util.Set<String> blocked = ConcurrentHashMap.newKeySet();

    public RaftClient(Config config) {
        this.config = config;
        this.logger = new Logger(RaftClient.class, config.getNodeId());
        initializeChannels();
    }

    private void initializeChannels() {
        for (String peerId : config.getPeerIds()) {
            Config.Member m = config.getMember(peerId);
            logger.info("Creating channel to " + peerId + " at " + m.host() + ":" + m.raftPort());
            ManagedChannel channel = io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
                    .forAddress(m.host(), m.raftPort())
                    .maxInboundMessageSize(Config.MAX_MESSAGE_BYTES)
                    .usePlaintext()
                    .build();
            channels.put(peerId, channel);
            stubs.put(peerId, RaftServiceGrpc.newStub(channel));
        }
    }

    private final Map<String, java.util.concurrent.atomic.AtomicLong> sent = new ConcurrentHashMap<>();

    /** RPCs attempted to a peer so far (blocked ones included). */
    public long sentTo(String peerId) {
        return sent.computeIfAbsent(peerId, p -> new java.util.concurrent.atomic.AtomicLong()).get();
    }

    private RaftServiceGrpc.RaftServiceStub stub(String peerId) {
        sent.computeIfAbsent(peerId, p -> new java.util.concurrent.atomic.AtomicLong()).incrementAndGet();
        if (blocked.contains(peerId)) return null;
        ManagedChannel ch = channels.get(peerId);
        // gRPC backs off reconnects for up to minutes and fails calls fast meanwhile; Raft's own timers already
        // pace retries (one per heartbeat), so reconnect now rather than ignore a peer that has come back.
        if (ch != null && ch.getState(false) == io.grpc.ConnectivityState.TRANSIENT_FAILURE) ch.resetConnectBackoff();
        return stubs.get(peerId);
    }

    public void requestVote(String peerId, VoteRequest request, StreamObserver<VoteResponse> observer) {
        RaftServiceGrpc.RaftServiceStub stub = stub(peerId);
        if (stub != null) {
            stub.withDeadlineAfter(config.electionTimeoutMs, TimeUnit.MILLISECONDS).requestVote(request, observer);
        } else {
            observer.onError(new RuntimeException("No connection to peer"));
        }
    }

    public void appendEntries(String peerId, AppendEntriesRequest request, StreamObserver<AppendEntriesResponse> observer) {
        RaftServiceGrpc.RaftServiceStub stub = stub(peerId);
        if (stub != null) {
            stub.withDeadlineAfter(config.electionTimeoutMs, TimeUnit.MILLISECONDS).appendEntries(request, observer);
        } else {
            observer.onError(new RuntimeException("No connection to peer"));
        }
    }

    public void installSnapshot(String peerId, InstallSnapshotRequest request, StreamObserver<InstallSnapshotResponse> observer) {
        RaftServiceGrpc.RaftServiceStub stub = stub(peerId);
        if (stub != null) {
            stub.withDeadlineAfter(10, TimeUnit.SECONDS).installSnapshot(request, observer);
        } else {
            observer.onError(new RuntimeException("No connection to peer"));
        }
    }

    public void shutdown() {
        for (ManagedChannel channel : channels.values()) {
            try {
                channel.shutdown().awaitTermination(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
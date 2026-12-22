package com.raftdb.raft;

import com.raftdb.config.Config;
import com.raftdb.proto.*;
import com.raftdb.rpc.RaftClient;
import com.raftdb.storage.KVStore;
import com.raftdb.storage.PersistentState;
import com.raftdb.util.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;

public class RaftNode {
    private final Config config;
    private final KVStore kvStore;
    private final RaftClient raftClient;
    private final Logger logger;
    public final ReentrantLock lock = new ReentrantLock();

    // Persistent state
    private final PersistentState persistentState;

    // Volatile state
    private long commitIndex = 0;
    private long lastApplied = 0;
    private RaftState state = RaftState.FOLLOWER;
    private String leaderId = null;

    // Client writes waiting to commit, by log index. The term tells us whether the entry that finally commits
    // at that index is still ours: a new leader may have overwritten it.
    private record PendingWrite(long term, CompletableFuture<Boolean> future) {}
    private final Map<Long, PendingWrite> pendingWrites = new ConcurrentHashMap<>();

    // ReadIndex (Raft thesis §6.4): a read waits for a heartbeat round started after it to reach a majority,
    // proving we were still leader, and for the state machine to reach the commit index seen at arrival.
    private record PendingRead(long round, long readIndex, String key, CompletableFuture<String> future) {}
    private final List<PendingRead> pendingReads = new ArrayList<>();
    private long readRound = 0;
    private long noopIndex = 0;

    // Components
    private final Election election;
    private final Replication replication;

    // Timers
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    // Group commit: the leader appends without fsync under the lock; one flusher thread fsyncs whatever has
    // accumulated, so proposals that arrive during an fsync share the next one.
    private final ExecutorService flusher = Executors.newSingleThreadExecutor();
    private final java.util.concurrent.atomic.AtomicBoolean flushQueued = new java.util.concurrent.atomic.AtomicBoolean();
    volatile boolean holdFlush = false; // test hook: delays the leader's fsync
    private ScheduledFuture<?> electionTimer;
    private ScheduledFuture<?> heartbeatTimer;

    public RaftNode(Config config, KVStore kvStore, RaftClient raftClient) {
        this.config = config;
        this.kvStore = kvStore;
        this.raftClient = raftClient;
        this.logger = new Logger(RaftNode.class, config.getNodeId());
        this.persistentState = new PersistentState(config.getDataDir());
        
        this.election = new Election(this);
        this.replication = new Replication(this);

        if (persistentState.getSnapshotIndex() > 0) {
            kvStore.restore(persistentState.getSnapshotData());
            commitIndex = lastApplied = persistentState.getSnapshotIndex();
        }
    }

    public void start() {
        logger.info("Starting RaftNode...");
        resetElectionTimer();
    }

    // --- State Accessors ---
    public long getCurrentTerm() { return persistentState.getCurrentTerm(); }
    public String getVotedFor() { return persistentState.getVotedFor(); }
    public RaftState getState() { return state; }
    public String getLeaderId() { return leaderId; }
    public Config getConfig() { return config; }
    public RaftClient getRaftClient() { return raftClient; }
    public Logger getLogger() { return logger; }
    public KVStore getKvStore() { return kvStore; }

    // --- Log Access ---
    public LogEntry getLogEntry(long index) { return persistentState.getEntry(index); }

    public List<LogEntry> getLogEntries(long fromIndex) {
        return persistentState.getEntries(fromIndex, config.maxEntriesPerAppend);
    }

    public long getLastLogIndex() { return persistentState.getLastLogIndex(); }
    public long getLastLogTerm() { return persistentState.getLastLogTerm(); }
    public long getCommitIndex() { return commitIndex; }
    public long getLogSyncs() { return persistentState.getLogSyncs(); }
    long getDurableIndex() { return persistentState.getDurableIndex(); }
    public long getLastApplied() { return lastApplied; }
    public long getSnapshotIndex() { return persistentState.getSnapshotIndex(); }
    public long getSnapshotTerm() { return persistentState.getSnapshotTerm(); }
    public byte[] getSnapshotData() { return persistentState.getSnapshotData(); }

    public void setCommitIndex(long index) {
        this.commitIndex = index;
        applyLog();
    }

    // --- RPC Handlers ---

    public VoteResponse handleRequestVote(VoteRequest request) {
        lock.lock();
        try {
            if (request.getTerm() > getCurrentTerm()) {
                convertToFollower(request.getTerm());
            }

            boolean voteGranted = false;
            if (request.getTerm() >= getCurrentTerm()) {
                String currentVotedFor = getVotedFor();
                if ((currentVotedFor == null || currentVotedFor.equals(request.getCandidateId())) &&
                    isLogUpToDate(request.getLastLogIndex(), request.getLastLogTerm())) {
                    voteGranted = true;
                    persistentState.setTermAndVote(getCurrentTerm(), request.getCandidateId());
                    resetElectionTimer();
                }
            }
            
            logger.info("Vote request from " + request.getCandidateId() + " term " + request.getTerm() + 
                        " (myTerm: " + getCurrentTerm() + ") -> " + (voteGranted ? "GRANTED" : "DENIED"));

            return VoteResponse.newBuilder()
                    .setTerm(getCurrentTerm())
                    .setVoteGranted(voteGranted)
                    .build();
        } finally {
            lock.unlock();
        }
    }

    private boolean isLogUpToDate(long candidateLastIdx, long candidateLastTerm) {
        long myLastTerm = getLastLogTerm();
        long myLastIdx = getLastLogIndex();
        
        if (candidateLastTerm != myLastTerm) {
            return candidateLastTerm > myLastTerm;
        }
        return candidateLastIdx >= myLastIdx;
    }

    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        lock.lock();
        try {
            if (request.getTerm() > getCurrentTerm()) {
                convertToFollower(request.getTerm());
            }

            AppendEntriesResponse.Builder response = AppendEntriesResponse.newBuilder();
            response.setTerm(getCurrentTerm());

            if (request.getTerm() < getCurrentTerm()) {
                return response.setSuccess(false).build();
            }

            // Valid leader found
            if (state != RaftState.FOLLOWER) {
                convertToFollower(request.getTerm());
            }
            leaderId = request.getLeaderId();
            resetElectionTimer();

            // Entries up to our snapshot are committed, so they match the leader's; skip them.
            long prevIndex = request.getPrevLogIndex();
            long prevTerm = request.getPrevLogTerm();
            List<LogEntry> incoming = request.getEntriesList();
            long snap = persistentState.getSnapshotIndex();
            if (prevIndex < snap) {
                int skip = (int) Math.min(incoming.size(), snap - prevIndex);
                incoming = incoming.subList(skip, incoming.size());
                prevIndex = snap;
                prevTerm = persistentState.getSnapshotTerm();
            }

            // Log consistency check
            LogEntry prevEntry = getLogEntry(prevIndex);
            if (prevEntry == null) {
                return response.setSuccess(false).setConflictTerm(0).setConflictIndex(getLastLogIndex() + 1).build();
            }
            if (prevEntry.getTerm() != prevTerm) {
                long conflictTerm = prevEntry.getTerm();
                long first = prevEntry.getIndex();
                while (first > snap + 1 && getLogEntry(first - 1).getTerm() == conflictTerm) first--;
                return response.setSuccess(false).setConflictTerm(conflictTerm).setConflictIndex(first).build();
            }

            // Append new entries
            int i = 0;
            for (; i < incoming.size(); i++) {
                LogEntry mine = getLogEntry(incoming.get(i).getIndex());
                if (mine == null) break;
                if (mine.getTerm() != incoming.get(i).getTerm()) {
                    persistentState.truncateFrom(mine.getIndex()); // conflict: drop it and everything after
                    break;
                }
            }
            persistentState.append(incoming.subList(i, incoming.size())); // durable before we reply

            // Update commit index
            // Only entries this request verified are known to match the leader; anything past them may be stale.
            long lastNew = prevIndex + incoming.size();
            // Entries we already had may be unsynced leftovers from when we were leader; success claims them durable.
            if (persistentState.getDurableIndex() < lastNew) persistentState.sync();
            if (request.getLeaderCommit() > commitIndex && lastNew > commitIndex) {
                setCommitIndex(Math.min(request.getLeaderCommit(), lastNew));
            }

            return response.setSuccess(true).build();

        } finally {
            lock.unlock();
        }
    }

    public InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest request) {
        lock.lock();
        try {
            if (request.getTerm() > getCurrentTerm() || (request.getTerm() == getCurrentTerm() && state != RaftState.FOLLOWER)) {
                convertToFollower(request.getTerm());
            }
            InstallSnapshotResponse response = InstallSnapshotResponse.newBuilder().setTerm(getCurrentTerm()).build();
            if (request.getTerm() < getCurrentTerm()) return response;
            leaderId = request.getLeaderId();
            resetElectionTimer();
            if (request.getLastIncludedIndex() <= lastApplied) return response; // we already have all of it

            byte[] data = request.getData().toByteArray();
            persistentState.saveSnapshot(request.getLastIncludedIndex(), request.getLastIncludedTerm(), data);
            kvStore.restore(data);
            lastApplied = request.getLastIncludedIndex();
            commitIndex = Math.max(commitIndex, lastApplied);
            logger.info("Installed snapshot through index " + lastApplied + " from " + leaderId);
            return response;
        } finally {
            lock.unlock();
        }
    }

    // --- Client Operations ---

    public CompletableFuture<Boolean> propose(Command command) {
        CompletableFuture<Boolean> future = new CompletableFuture<>();
        lock.lock();
        try {
            if (state != RaftState.LEADER) {
                future.completeExceptionally(new RuntimeException("Not Leader"));
                return future;
            }

            long index = getLastLogIndex() + 1;
            LogEntry entry = LogEntry.newBuilder()
                    .setTerm(getCurrentTerm())
                    .setIndex(index)
                    .setCommand(command)
                    .build();
            
            persistentState.appendBuffered(List.of(entry));
            requestFlush();

            pendingWrites.put(index, new PendingWrite(getCurrentTerm(), future));
            future.orTimeout(config.requestTimeoutMs, TimeUnit.MILLISECONDS)
                  .whenComplete((ok, ex) -> pendingWrites.remove(index));
            replication.replicate(false); // followers fsync in parallel with our own fsync (Raft thesis §10.2.1)
        } finally {
            lock.unlock();
        }
        return future;
    }

    /** Linearizable read on the leader; fails with "Not Leader" elsewhere. */
    public CompletableFuture<String> read(String key) {
        CompletableFuture<String> future = new CompletableFuture<>();
        if (key == null) {
            future.completeExceptionally(new IllegalArgumentException("key required"));
            return future;
        }
        lock.lock();
        try {
            if (state != RaftState.LEADER) {
                future.completeExceptionally(new RuntimeException("Not Leader"));
                return future;
            }
            // Until our NOOP commits we don't know the full commit index; the NOOP's index is a safe bound.
            LogEntry atCommit = getLogEntry(commitIndex);
            long readIndex = atCommit != null && atCommit.getTerm() == getCurrentTerm() ? commitIndex : Math.max(commitIndex, noopIndex);
            pendingReads.add(new PendingRead(++readRound, readIndex, key, future));
            future.orTimeout(config.requestTimeoutMs, TimeUnit.MILLISECONDS);
            replication.replicate(false);
            checkReads();
        } finally {
            lock.unlock();
        }
        return future;
    }

    long getReadRound() { return readRound; }

    /** Completes reads whose round a majority acknowledged and whose index is applied. Lock held. */
    void checkReads() {
        if (pendingReads.isEmpty()) return;
        int majority = (config.getPeerIds().size() + 1) / 2 + 1;
        pendingReads.removeIf(r -> {
            if (r.future().isDone()) return true;
            if (replication.acksFor(r.round()) + 1 >= majority && lastApplied >= r.readIndex()) {
                r.future().complete(kvStore.get(r.key()));
                return true;
            }
            return false;
        });
    }

    /**
     * On losing leadership: reads can't be confirmed; writes may or may not still commit, so their outcome is
     * unknown. That must not read as "Not Leader", which tells callers the request was never proposed.
     */
    private void failPending() {
        pendingReads.forEach(r -> r.future().completeExceptionally(new RuntimeException("Not Leader")));
        pendingReads.clear();
        pendingWrites.values().forEach(w -> w.future().completeExceptionally(new RuntimeException("Unknown outcome: lost leadership before the write committed; it may still commit")));
        pendingWrites.clear();
    }

    // --- State Transitions ---

    public void convertToFollower(long term) {
        long oldTerm = getCurrentTerm();
        boolean wasLeader = state == RaftState.LEADER;
        state = RaftState.FOLLOWER;
        failPending();
        if (term > oldTerm) {
            // A vote is only ever cleared by moving to a new term; clearing it within a term allows two votes.
            persistentState.setTermAndVote(term, null);
            leaderId = null;
        }
        if (oldTerm != term) logger.info("Converting to FOLLOWER. Term: " + oldTerm + " -> " + term);
        
        if (heartbeatTimer != null) heartbeatTimer.cancel(false);
        // Only a leader lacks an election timer. Otherwise keep the running one: per Raft it is reset only on
        // granting a vote or hearing from the leader (both call resetElectionTimer themselves).
        if (wasLeader || electionTimer == null) resetElectionTimer();
    }

    public void convertToCandidate() {
        lock.lock();
        try {
            state = RaftState.CANDIDATE;
            persistentState.setTermAndVote(getCurrentTerm() + 1, config.getNodeId());
            leaderId = null;
            logger.info("Converting to CANDIDATE. New Term: " + getCurrentTerm());
            
            election.startElection();
            resetElectionTimer();
        } finally {
            lock.unlock();
        }
    }

    public void convertToLeader() {
        if (state != RaftState.CANDIDATE) return;
        
        state = RaftState.LEADER;
        leaderId = config.getNodeId();
        logger.info("Became LEADER for term " + getCurrentTerm());
        
        if (electionTimer != null) electionTimer.cancel(false);
        
        replication.startLeader();
        noopIndex = getLastLogIndex() + 1;
        persistentState.appendBuffered(List.of(LogEntry.newBuilder().setTerm(getCurrentTerm()).setIndex(noopIndex)
                .setCommand(Command.newBuilder().setOperation(Command.Operation.NOOP)).build()));
        requestFlush();
        startHeartbeatTimer();
    }

    // --- Timers ---

    public void resetElectionTimer() {
        if (state == RaftState.LEADER) return;

        if (electionTimer != null && !electionTimer.isDone()) {
            electionTimer.cancel(false);
        }
        
        long timeout = config.electionTimeoutMs + (long) (Math.random() * config.electionTimeoutMs);
        electionTimer = scheduler.schedule(this::handleElectionTimeout, timeout, TimeUnit.MILLISECONDS);
    }
    
    private void handleElectionTimeout() {
        lock.lock();
        try {
            if (state != RaftState.LEADER) {
                logger.info("Election timeout. Starting new election.");
                convertToCandidate();
            }
        } finally {
            lock.unlock();
        }
    }

    private void startHeartbeatTimer() {
        if (heartbeatTimer != null && !heartbeatTimer.isDone()) {
            heartbeatTimer.cancel(false);
        }
        heartbeatTimer = scheduler.scheduleAtFixedRate(() -> {
            lock.lock();
            try {
                if (state == RaftState.LEADER) {
                    replication.replicate(true);
                    if (getDurableIndex() < getLastLogIndex()) requestFlush(); // retry a flush that failed
                } else {
                    heartbeatTimer.cancel(false);
                }
            } finally {
                lock.unlock();
            }
        }, 0, config.heartbeatMs, TimeUnit.MILLISECONDS);
    }

    private void applyLog() {
        while (commitIndex > lastApplied) {
            lastApplied++;
            LogEntry entry = getLogEntry(lastApplied);
            if (entry == null) continue;
            
            kvStore.apply(entry.getCommand());

            PendingWrite w = pendingWrites.remove(lastApplied);
            if (w != null) {
                if (w.term() == entry.getTerm()) w.future().complete(true);
                else w.future().completeExceptionally(new RuntimeException("Not Leader: entry overwritten by a newer leader"));
            }
        }
        checkReads();
        if (lastApplied - persistentState.getSnapshotIndex() >= config.snapshotThreshold) {
            // ponytail: snapshot taken synchronously under the lock; O(state size) pause. Copy-on-write state if it hurts.
            persistentState.saveSnapshot(lastApplied, getLogEntry(lastApplied).getTerm(), kvStore.snapshot());
        }
    }

    public String statusJson() {
        lock.lock();
        try {
            return String.format("{\"id\":\"%s\",\"state\":\"%s\",\"term\":%d,\"leader\":%s,\"commitIndex\":%d,"
                            + "\"lastApplied\":%d,\"lastLogIndex\":%d,\"snapshotIndex\":%d}",
                    config.getNodeId(), state, getCurrentTerm(), leaderId == null ? "null" : "\"" + leaderId + "\"",
                    commitIndex, lastApplied, getLastLogIndex(), getSnapshotIndex());
        } finally {
            lock.unlock();
        }
    }

    private void requestFlush() {
        if (flushQueued.compareAndSet(false, true)) flusher.execute(this::flush);
    }

    private void flush() {
        flushQueued.set(false); // appends from here on queue another flush
        while (holdFlush) {
            try { Thread.sleep(5); } catch (InterruptedException e) { return; }
        }
        try {
            persistentState.sync();
        } catch (RuntimeException e) {
            logger.error("fsync of the log failed: {}", e.getMessage()); // entries stay uncounted
            return;
        }
        lock.lock();
        try {
            if (state == RaftState.LEADER) replication.updateCommitIndex();
        } finally {
            lock.unlock();
        }
    }

    public void stop() {
        flusher.shutdownNow();
        scheduler.shutdownNow();
        lock.lock();
        try {
            persistentState.close();
        } finally {
            lock.unlock();
        }
    }
}
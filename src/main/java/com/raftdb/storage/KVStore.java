package com.raftdb.storage;

import com.google.protobuf.InvalidProtocolBufferException;
import com.raftdb.proto.Command;
import com.raftdb.proto.KvSnapshot;

import java.util.concurrent.ConcurrentHashMap;

public class KVStore {
    private final ConcurrentHashMap<String, String> map = new ConcurrentHashMap<>();
    // ponytail: one entry per client forever; expire idle sessions if clients are short-lived and many.
    private final ConcurrentHashMap<String, Long> lastSeq = new ConcurrentHashMap<>();

    /** Applies a committed command, skipping a write whose (clientId, seq) was already applied. */
    public void apply(Command cmd) {
        if (!cmd.getClientId().isEmpty()) {
            Long last = lastSeq.get(cmd.getClientId());
            if (last != null && cmd.getSeq() <= last) return;
            lastSeq.put(cmd.getClientId(), cmd.getSeq());
        }
        switch (cmd.getOperation()) {
            case SET -> map.put(cmd.getKey(), cmd.getValue());
            case DELETE -> map.remove(cmd.getKey());
            default -> { } // NOOP
        }
    }

    public void set(String key, String value) {
        map.put(key, value);
    }

    public String get(String key) {
        return map.get(key);
    }

    public void delete(String key) {
        map.remove(key);
    }

    /** Serialised state; the caller must stop applying entries while this runs (RaftNode holds its lock). */
    public byte[] snapshot() {
        return KvSnapshot.newBuilder().putAllData(map).putAllLastSeq(lastSeq).build().toByteArray();
    }

    public void restore(byte[] snapshot) {
        try {
            KvSnapshot s = KvSnapshot.parseFrom(snapshot);
            map.clear();
            map.putAll(s.getDataMap());
            lastSeq.clear();
            lastSeq.putAll(s.getLastSeqMap());
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt snapshot", e);
        }
    }
}

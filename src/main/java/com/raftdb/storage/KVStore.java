package com.raftdb.storage;

import com.google.protobuf.InvalidProtocolBufferException;
import com.raftdb.proto.KvSnapshot;

import java.util.concurrent.ConcurrentHashMap;

public class KVStore {
    private final ConcurrentHashMap<String, String> map = new ConcurrentHashMap<>();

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
        return KvSnapshot.newBuilder().putAllData(map).build().toByteArray();
    }

    public void restore(byte[] snapshot) {
        try {
            KvSnapshot s = KvSnapshot.parseFrom(snapshot);
            map.clear();
            map.putAll(s.getDataMap());
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt snapshot", e);
        }
    }
}

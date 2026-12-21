package com.raftdb.storage;

import com.raftdb.proto.Command;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class KVStoreTest {
    static Command set(String client, long seq, String k, String v) {
        return Command.newBuilder().setOperation(Command.Operation.SET).setClientId(client).setSeq(seq).setKey(k).setValue(v).build();
    }

    @Test
    void retriedWriteIsAppliedOnce() {
        KVStore kv = new KVStore();
        kv.apply(set("a", 1, "x", "1"));
        kv.apply(set("b", 1, "x", "2"));
        kv.apply(set("a", 1, "x", "1")); // a's retry of seq 1, which already committed
        assertEquals("2", kv.get("x"));
        kv.apply(set("a", 2, "x", "3"));
        assertEquals("3", kv.get("x"));
    }

    @Test
    void writesWithoutClientIdAreAlwaysApplied() {
        KVStore kv = new KVStore();
        kv.apply(Command.newBuilder().setOperation(Command.Operation.SET).setKey("x").setValue("1").build());
        kv.apply(Command.newBuilder().setOperation(Command.Operation.DELETE).setKey("x").build());
        assertNull(kv.get("x"));
    }

    @Test
    void dedupTableSurvivesSnapshot() {
        KVStore kv = new KVStore();
        kv.apply(set("a", 5, "x", "1"));
        KVStore restored = new KVStore();
        restored.restore(kv.snapshot());
        restored.apply(set("a", 5, "x", "stale"));
        assertEquals("1", restored.get("x"));
    }
}

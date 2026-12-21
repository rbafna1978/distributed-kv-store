package com.raftdb.linearizability;

import java.util.*;

/** A concurrent client history: every operation with its invocation and completion time. */
public class History {
    /** Completion time of a write whose outcome the client never learned (it may take effect at any later time). */
    public static final long UNKNOWN = Long.MAX_VALUE;

    /** value null = key absent (a DELETE writes null). */
    public record Op(String key, boolean write, String value, long invoke, long complete) {
        public static Op write(String v, long invoke, long complete) { return new Op("k", true, v, invoke, complete); }
        public static Op read(String v, long invoke, long complete) { return new Op("k", false, v, invoke, complete); }
    }

    private final List<Op> ops = Collections.synchronizedList(new ArrayList<>());

    public void add(Op op) { ops.add(op); }

    public List<Op> ops() {
        synchronized (ops) { return new ArrayList<>(ops); }
    }

    /** Keys whose operations admit no linearization (empty = the whole history is linearizable). */
    public List<String> violations() {
        Map<String, List<Op>> byKey = new TreeMap<>();
        for (Op op : ops()) byKey.computeIfAbsent(op.key(), k -> new ArrayList<>()).add(op);
        List<String> bad = new ArrayList<>();
        byKey.forEach((k, list) -> { if (!Checker.linearizable(list)) bad.add(k); });
        return bad;
    }
}

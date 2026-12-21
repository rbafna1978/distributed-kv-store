package com.raftdb.linearizability;

import java.util.*;

/**
 * Linearizability of one register's history (Wing & Gong search, memoised on (linearized set, value) as in
 * Lowe / Porcupine). A key-value store is linearizable iff each key's sub-history is, so callers split by key.
 * Initial value: absent (null).
 */
public final class Checker {
    private Checker() {}

    public static boolean linearizable(List<History.Op> history) {
        History.Op[] ops = history.toArray(new History.Op[0]);
        Arrays.sort(ops, Comparator.comparingLong(History.Op::invoke));
        return search(ops, new BitSet(ops.length), 0, null, new HashSet<>());
    }

    private record State(BitSet done, String value) {}

    private static boolean search(History.Op[] ops, BitSet done, int count, String value, Set<State> seen) {
        if (count == ops.length) return true;
        if (!seen.add(new State((BitSet) done.clone(), value))) return false;

        // An op may go next only if no pending op finished before it started.
        long minComplete = Long.MAX_VALUE;
        for (int i = done.nextClearBit(0); i < ops.length; i = done.nextClearBit(i + 1)) {
            minComplete = Math.min(minComplete, ops[i].complete());
        }
        // A read that matches the current value can always be taken now: it changes nothing and only removes
        // a constraint. Taking it greedily keeps the search small.
        for (int i = done.nextClearBit(0); i < ops.length && ops[i].invoke() <= minComplete; i = done.nextClearBit(i + 1)) {
            if (!ops[i].write() && Objects.equals(ops[i].value(), value)) {
                done.set(i);
                boolean ok = search(ops, done, count + 1, value, seen);
                done.clear(i);
                return ok;
            }
        }
        for (int i = done.nextClearBit(0); i < ops.length && ops[i].invoke() <= minComplete; i = done.nextClearBit(i + 1)) {
            if (ops[i].write()) {
                done.set(i);
                if (search(ops, done, count + 1, ops[i].value(), seen)) return true;
                done.clear(i);
            }
        }
        return false;
    }
}

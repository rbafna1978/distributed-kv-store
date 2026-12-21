package com.raftdb.linearizability;

import org.junit.jupiter.api.Test;

import java.util.List;

import static com.raftdb.linearizability.History.Op.*;
import static org.junit.jupiter.api.Assertions.*;

class CheckerTest {
    static final long INF = History.UNKNOWN;

    @Test
    void sequentialWriteThenReadIsLinearizable() {
        assertTrue(Checker.linearizable(List.of(write("1", 0, 10), read("1", 20, 30))));
    }

    @Test
    void readOfOverwrittenValueAfterBothWritesFinishIsNot() {
        assertFalse(Checker.linearizable(List.of(write("1", 0, 10), write("2", 20, 30), read("1", 40, 50))));
    }

    @Test
    void readConcurrentWithWriteMaySeeEitherValue() {
        assertTrue(Checker.linearizable(List.of(write("1", 0, 10), write("2", 20, 50), read("1", 30, 40))));
        assertTrue(Checker.linearizable(List.of(write("1", 0, 10), write("2", 20, 50), read("2", 30, 40))));
    }

    @Test
    void readsMustNotGoBackInTime() {
        // r1 sees the new value, then a later read sees the old one: impossible on one register.
        assertFalse(Checker.linearizable(List.of(write("1", 0, 10), write("2", 20, 100), read("2", 30, 40), read("1", 50, 60))));
    }

    @Test
    void unknownWriteMayOrMayNotHaveHappened() {
        assertTrue(Checker.linearizable(List.of(write("1", 0, INF), read(null, 10, 20))));
        assertTrue(Checker.linearizable(List.of(write("1", 0, INF), read("1", 10, 20))));
        assertFalse(Checker.linearizable(List.of(write("1", 0, INF), read("1", 10, 20), read(null, 30, 40))),
                "once observed, an unknown write has happened");
    }

    @Test
    void lostAcknowledgedWriteIsCaught() {
        assertFalse(Checker.linearizable(List.of(write("1", 0, 10), read(null, 20, 30))));
    }

    @Test
    void valueNobodyWroteIsCaught() {
        assertFalse(Checker.linearizable(List.of(write("1", 0, 10), read("7", 20, 30))));
    }

    @Test
    void deleteIsAWriteOfAbsent() {
        assertTrue(Checker.linearizable(List.of(write("1", 0, 10), write(null, 20, 30), read(null, 40, 50))));
    }

    @Test
    void checksEachKeySeparately() {
        History h = new History();
        h.add(new History.Op("a", true, "1", 0, 10));
        h.add(new History.Op("b", false, "1", 20, 30)); // key b was never written
        assertEquals(List.of("b"), h.violations());
    }

    @Test
    void handlesLargeConcurrentHistoryQuickly() {
        java.util.List<History.Op> ops = new java.util.ArrayList<>();
        long t = 0;
        for (int i = 0; i < 400; i++) { // 4 overlapping clients, 100 rounds
            ops.add(write("v" + i, t, t + 30));
            ops.add(read(i == 0 ? null : "v" + (i - 1), t + 1, t + 2));
            t += 10;
        }
        long t0 = System.currentTimeMillis();
        Checker.linearizable(ops);
        assertTrue(System.currentTimeMillis() - t0 < 5000);
    }
}

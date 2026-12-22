package com.raftdb.storage;

import com.raftdb.proto.Command;
import com.raftdb.proto.LogEntry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PersistentStateTest {
    @TempDir Path dir;

    static LogEntry e(long index, long term) {
        return LogEntry.newBuilder().setIndex(index).setTerm(term)
                .setCommand(Command.newBuilder().setKey("k" + index).setValue("v" + index)).build();
    }

    @Test
    void freshStateIsEmpty() {
        PersistentState s = new PersistentState(dir);
        assertEquals(0, s.getCurrentTerm());
        assertNull(s.getVotedFor());
        assertEquals(0, s.getLastLogIndex());
        assertEquals(0, s.getLastLogTerm());
        s.close();
    }

    @Test
    void bufferedAppendIsDurableOnlyAfterSync() {
        PersistentState s = new PersistentState(dir);
        s.append(List.of(e(1, 1)));
        assertEquals(1, s.getDurableIndex());
        s.appendBuffered(List.of(e(2, 1), e(3, 1)));
        assertEquals(3, s.getLastLogIndex());
        assertEquals(1, s.getDurableIndex());
        assertEquals(3, s.sync());
        s.truncateFrom(3);
        assertEquals(2, s.getDurableIndex());
        s.close();
        PersistentState again = new PersistentState(dir);
        assertEquals(2, again.getLastLogIndex());
        assertEquals(2, again.getDurableIndex());
        again.close();
    }

    @Test
    void termAndVoteSurviveRestart() {
        PersistentState s = new PersistentState(dir);
        s.setTermAndVote(7, "node3");
        s.close();
        PersistentState r = new PersistentState(dir);
        assertEquals(7, r.getCurrentTerm());
        assertEquals("node3", r.getVotedFor());
        r.setTermAndVote(8, null);
        r.close();
        assertNull(new PersistentState(dir).getVotedFor());
    }

    @Test
    void logAppendsAndTruncationsSurviveRestart() {
        PersistentState s = new PersistentState(dir);
        s.append(List.of(e(1, 1), e(2, 1), e(3, 2)));
        s.truncateFrom(3);
        s.append(List.of(e(3, 3), e(4, 3)));
        s.close();
        PersistentState r = new PersistentState(dir);
        assertEquals(4, r.getLastLogIndex());
        assertEquals(3, r.getLastLogTerm());
        assertEquals(e(3, 3), r.getEntry(3));
        assertEquals(List.of(e(2, 1), e(3, 3)), r.getEntries(2, 2));
    }

    @Test
    void tornTailIsDiscardedOnLoad() throws Exception {
        PersistentState s = new PersistentState(dir);
        s.append(List.of(e(1, 1), e(2, 1)));
        s.close();
        // A crash mid-append leaves a partial record at the end of the file.
        Files.write(dir.resolve("log"), new byte[]{0, 0, 0, 40, 1, 2, 3}, StandardOpenOption.APPEND);
        PersistentState r = new PersistentState(dir);
        assertEquals(2, r.getLastLogIndex());
        r.append(List.of(e(3, 2)));
        r.close();
        assertEquals(e(3, 2), new PersistentState(dir).getEntry(3));
    }

    static List<LogEntry> range(long from, long to, long term) {
        List<LogEntry> l = new java.util.ArrayList<>();
        for (long i = from; i <= to; i++) l.add(e(i, term));
        return l;
    }

    @Test
    void snapshotCompactsLogAndSurvivesRestart() {
        PersistentState s = new PersistentState(dir);
        s.append(range(1, 10, 1));
        s.saveSnapshot(6, 1, new byte[]{42});
        assertNull(s.getEntry(5));
        assertEquals(e(7, 1), s.getEntry(7));
        assertEquals(10, s.getLastLogIndex());
        s.close();

        PersistentState r = new PersistentState(dir);
        assertEquals(6, r.getSnapshotIndex());
        assertEquals(1, r.getSnapshotTerm());
        assertArrayEquals(new byte[]{42}, r.getSnapshotData());
        assertFalse(r.getEntry(6).hasCommand(), "index 6 is the snapshot marker");
        assertEquals(1, r.getEntry(6).getTerm());
        assertEquals(List.of(e(7, 1), e(8, 1)), r.getEntries(7, 2));
        r.truncateFrom(9);
        r.append(List.of(e(9, 2)));
        r.close();
        PersistentState again = new PersistentState(dir);
        assertEquals(9, again.getLastLogIndex());
        assertEquals(2, again.getLastLogTerm());
    }

    @Test
    void snapshotThatConflictsWithLogReplacesWholeLog() {
        PersistentState s = new PersistentState(dir);
        s.append(range(1, 5, 1));
        s.saveSnapshot(4, 2, new byte[]{1}); // leader's entry 4 has term 2: our 1..5 are not its log
        assertEquals(4, s.getLastLogIndex());
        assertEquals(2, s.getLastLogTerm());
        s.close();
        PersistentState r = new PersistentState(dir);
        assertEquals(4, r.getLastLogIndex());
        r.append(List.of(e(5, 2)));
        assertEquals(e(5, 2), r.getEntry(5));
    }

    @Test
    void snapshotBeyondLogEndReplacesWholeLog() {
        PersistentState s = new PersistentState(dir);
        s.append(range(1, 3, 1));
        s.saveSnapshot(100, 4, new byte[]{1});
        assertEquals(100, s.getLastLogIndex());
        assertEquals(4, s.getLastLogTerm());
        assertNull(s.getEntry(3));
    }
}

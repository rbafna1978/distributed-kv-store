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
}

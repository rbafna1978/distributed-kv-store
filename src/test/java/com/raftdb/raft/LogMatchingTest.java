package com.raftdb.raft;

import com.raftdb.LocalCluster;
import com.raftdb.proto.AppendEntriesRequest;
import com.raftdb.proto.AppendEntriesResponse;
import com.raftdb.proto.Command;
import com.raftdb.proto.LogEntry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** Follower-side log matching and leader-side backtracking (Raft §5.3). */
class LogMatchingTest {
    @TempDir Path dir;

    static List<LogEntry> entries(long fromIndex, long... terms) {
        List<LogEntry> l = new ArrayList<>();
        for (int i = 0; i < terms.length; i++) {
            l.add(LogEntry.newBuilder().setIndex(fromIndex + i).setTerm(terms[i])
                    .setCommand(Command.newBuilder().setKey("k" + (fromIndex + i)).setValue("t" + terms[i])).build());
        }
        return l;
    }

    static AppendEntriesRequest ae(long term, long prevIdx, long prevTerm, List<LogEntry> es, long commit) {
        return AppendEntriesRequest.newBuilder().setTerm(term).setLeaderId("node2").setPrevLogIndex(prevIdx)
                .setPrevLogTerm(prevTerm).addAllEntries(es).setLeaderCommit(commit).build();
    }

    /** A follower holding the given terms at indexes 1..n, written by a leader of term max(terms). */
    RaftNode follower(LocalCluster c, long... terms) {
        RaftNode n = c.start("node1");
        long t = terms.length == 0 ? 1 : terms[terms.length - 1];
        assertTrue(n.handleAppendEntries(ae(t, 0, 0, entries(1, terms), 0)).getSuccess());
        return n;
    }

    LocalCluster cluster() {
        return new LocalCluster(3, dir, cfg -> cfg.electionTimeoutMs = 60_000);
    }

    @Test
    void shortFollowerReportsWhereItsLogEnds() {
        try (LocalCluster c = cluster()) {
            RaftNode f = follower(c, 1, 1);
            AppendEntriesResponse r = f.handleAppendEntries(ae(1, 10, 1, List.of(), 0));
            assertFalse(r.getSuccess());
            assertEquals(0, r.getConflictTerm());
            assertEquals(3, r.getConflictIndex());
        }
    }

    @Test
    void conflictingFollowerReportsTermAndItsFirstIndex() {
        try (LocalCluster c = cluster()) {
            RaftNode f = follower(c, 1, 1, 2, 2, 2);
            AppendEntriesResponse r = f.handleAppendEntries(ae(3, 5, 3, List.of(), 0));
            assertFalse(r.getSuccess());
            assertEquals(2, r.getConflictTerm());
            assertEquals(3, r.getConflictIndex());
        }
    }

    @Test
    void leaderSkipsToEndOfConflictTermWhenItHasIt() {
        long[] leaderTerms = {0, 1, 1, 2, 2, 4};
        assertEquals(5, Replication.nextIndexAfterReject(2, 3, i -> leaderTerms[(int) i], 5));
    }

    @Test
    void leaderSkipsWholeConflictTermWhenItLacksIt() {
        long[] leaderTerms = {0, 1, 1, 4};
        assertEquals(3, Replication.nextIndexAfterReject(2, 3, i -> leaderTerms[(int) i], 3));
    }

    @Test
    void nextIndexIsClampedToLeaderLog() {
        long[] leaderTerms = {0, 1, 1};
        assertEquals(3, Replication.nextIndexAfterReject(0, 50, i -> leaderTerms[(int) i], 2));
        assertEquals(1, Replication.nextIndexAfterReject(0, 0, i -> leaderTerms[(int) i], 2));
    }

    /** The old code looped forever here: it jumped to the follower's last index, past the end of the leader's log. */
    @Test
    void longerConflictingFollowerConvergesInTwoRounds() {
        try (LocalCluster c = cluster()) {
            RaftNode f = follower(c, 1, 1, 2, 2, 2, 2, 2, 2);
            long[] leaderTerms = {0, 1, 1, 3};
            long next = 4;
            int rounds = 0;
            AppendEntriesResponse r;
            do {
                rounds++;
                long prev = next - 1;
                List<LogEntry> send = new ArrayList<>();
                for (long i = next; i <= 3; i++) send.addAll(entries(i, leaderTerms[(int) i]));
                r = f.handleAppendEntries(ae(3, prev, leaderTerms[(int) prev], send, 0));
                if (!r.getSuccess()) next = Replication.nextIndexAfterReject(r.getConflictTerm(), r.getConflictIndex(), i -> leaderTerms[(int) i], 3);
            } while (!r.getSuccess() && rounds < 10);
            assertTrue(r.getSuccess());
            assertEquals(2, rounds);
            assertEquals(3, f.getLastLogIndex());
            assertEquals(3, f.getLastLogTerm());
        }
    }

    @Test
    void followerCommitsOnlyUpToLastEntryItVerified() {
        try (LocalCluster c = cluster()) {
            RaftNode f = follower(c, 1, 1, 1); // entries 2,3 are from a deposed leader and may not match
            assertTrue(f.handleAppendEntries(ae(2, 1, 1, List.of(), 3)).getSuccess());
            assertEquals(1, f.getCommitIndex(), "must not commit unverified entries 2 and 3");
        }
    }

    @Test
    void staleDuplicateAppendDoesNotTruncateNewerEntries() {
        try (LocalCluster c = cluster()) {
            RaftNode f = follower(c, 1, 1, 1);
            assertTrue(f.handleAppendEntries(ae(1, 0, 0, entries(1, 1), 0)).getSuccess());
            assertEquals(3, f.getLastLogIndex());
        }
    }

    @Test
    void restartedFollowerCatchesUpInBatches() {
        try (LocalCluster c = new LocalCluster(3, dir, cfg -> cfg.maxEntriesPerAppend = 7).startAll()) {
            String leaderId = c.waitForLeader(10_000);
            String lagging = c.members.keySet().stream().filter(id -> !id.equals(leaderId)).findFirst().get();
            c.stop(lagging);
            for (int i = 0; i < 300; i++) c.set("k" + i, "v" + i);
            long target = c.node(c.waitForLeader(10_000)).getLastLogIndex();
            long t0 = System.currentTimeMillis();
            RaftNode f = c.start(lagging);
            while (f.getLastLogIndex() < target && System.currentTimeMillis() - t0 < 2000) LocalCluster.sleep(5);
            assertTrue(f.getLastLogIndex() >= target, "caught up to " + f.getLastLogIndex() + " of " + target);
        }
    }
}

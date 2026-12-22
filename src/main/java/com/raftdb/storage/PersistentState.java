package com.raftdb.storage;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.raftdb.proto.LogEntry;
import com.raftdb.proto.SnapshotFile;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.zip.CRC32;

import static java.nio.file.StandardOpenOption.*;

/**
 * Raft's persistent state (Figure 2) plus the latest snapshot, kept in memory and on disk.
 * Every mutating method has fsynced its change before it returns, so callers may reply to an RPC right after,
 * except appendBuffered: its entries are durable only once getDurableIndex() covers them (group commit).
 *
 * Files in the data dir:
 *   meta      term + votedFor, replaced atomically (write tmp, fsync, rename, fsync dir)
 *   snapshot  SnapshotFile proto (last included index/term + state machine bytes), replaced atomically
 *   log       records of [int length][int crc32][LogEntry bytes] for entries after the snapshot;
 *             appended, truncated in place, rewritten after a snapshot; a bad or partial tail is cut off on load
 */
public class PersistentState implements Closeable {
    private final Path dir;
    private long currentTerm = 0;
    private String votedFor = null;
    private byte[] snapshotData = new byte[0];
    /** entries.get(0) is a marker for the snapshot point (index snapshotIndex, its term, no command). */
    private final List<LogEntry> entries = new ArrayList<>();
    /** offsets.get(i) = byte offset in the log file of entries.get(i + 1). */
    private final List<Long> offsets = new ArrayList<>();
    private FileChannel log;
    private long logSyncs = 0;
    /** Entries up to here are fsynced. */
    private long durableIndex;
    /** Bumped whenever the log is truncated or rewritten, so an fsync that raced with it claims nothing. */
    private long logGeneration = 0;
    /**
     * Set when an fsync of the log fails. After a failed fsync the OS may have dropped the dirty pages, so a later
     * successful fsync proves nothing: from then on the log never claims more durability.
     */
    private boolean syncFailed = false;

    public PersistentState(Path dir) {
        this.dir = dir;
        try {
            Files.createDirectories(dir);
            loadMeta();
            loadSnapshot();
            log = FileChannel.open(dir.resolve("log"), CREATE, READ, WRITE);
            loadLog();
            fsyncDir();
            durableIndex = getLastLogIndex();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public synchronized long getCurrentTerm() { return currentTerm; }
    public synchronized String getVotedFor() { return votedFor; }

    public synchronized void setTermAndVote(long term, String vote) {
        if (term == currentTerm && Objects.equals(vote, votedFor)) return;
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bytes);
            out.writeLong(term);
            out.writeBoolean(vote != null);
            out.writeUTF(vote == null ? "" : vote);
            writeAtomically("meta", bytes.toByteArray());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        currentTerm = term;
        votedFor = vote;
    }

    public synchronized long getSnapshotIndex() { return entries.get(0).getIndex(); }
    public synchronized long getSnapshotTerm() { return entries.get(0).getTerm(); }
    public synchronized byte[] getSnapshotData() { return snapshotData; }

    public synchronized long getLastLogIndex() { return getSnapshotIndex() + entries.size() - 1; }
    public synchronized long getLastLogTerm() { return entries.get(entries.size() - 1).getTerm(); }

    /** The entry at index, or null if it is compacted away or past the end. At the snapshot index: the marker. */
    public synchronized LogEntry getEntry(long index) {
        long i = index - getSnapshotIndex();
        return i < 0 || i >= entries.size() ? null : entries.get((int) i);
    }

    /** Up to max entries starting at from (from must be after the snapshot index). */
    public synchronized List<LogEntry> getEntries(long from, int max) {
        long i = from - getSnapshotIndex();
        if (i < 1 || i >= entries.size()) return List.of();
        return new ArrayList<>(entries.subList((int) i, (int) Math.min(entries.size(), i + max)));
    }

    public synchronized long getLogSyncs() { return logSyncs; }
    public synchronized long getDurableIndex() { return durableIndex; }

    /** Appends entries whose indexes continue the log, and fsyncs. */
    public synchronized void append(List<LogEntry> newEntries) {
        if (newEntries.isEmpty()) return;
        appendBuffered(newEntries);
        checkSyncable();
        try {
            log.force(false);
        } catch (IOException e) {
            syncFailed = true;
            throw new UncheckedIOException(e);
        }
        logSyncs++;
        durableIndex = getLastLogIndex();
    }

    /**
     * fsyncs everything appended so far and returns the durable index. The fsync runs without holding this
     * object's lock, so appends continue meanwhile; those later appends are left for the next sync.
     */
    public long sync() {
        long target, generation;
        FileChannel ch;
        synchronized (this) {
            if (durableIndex >= getLastLogIndex()) return durableIndex;
            checkSyncable();
            target = getLastLogIndex();
            generation = logGeneration;
            ch = log;
        }
        try {
            ch.force(false);
        } catch (java.nio.channels.ClosedChannelException e) {
            return getDurableIndex(); // log was rewritten (which fsyncs it) or closed
        } catch (IOException e) {
            synchronized (this) { syncFailed = true; }
            throw new UncheckedIOException(e);
        }
        synchronized (this) {
            logSyncs++;
            if (generation == logGeneration && target > durableIndex) durableIndex = target;
            return durableIndex;
        }
    }

    private void checkSyncable() {
        if (syncFailed) throw new UncheckedIOException(new IOException("an earlier fsync of the log failed; restart the node"));
    }

    /** Appends entries whose indexes continue the log, without fsync: see sync() and getDurableIndex(). */
    public synchronized void appendBuffered(List<LogEntry> newEntries) {
        if (newEntries.isEmpty()) return;
        try {
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            long pos = log.size();
            List<Long> newOffsets = new ArrayList<>();
            for (LogEntry e : newEntries) {
                if (e.getIndex() != getLastLogIndex() + 1 + newOffsets.size()) {
                    throw new IllegalStateException("append out of order: " + e.getIndex() + " after " + getLastLogIndex());
                }
                newOffsets.add(pos + buf.size());
                writeRecord(buf, e.toByteArray());
            }
            log.write(ByteBuffer.wrap(buf.toByteArray()), pos);
            entries.addAll(newEntries);
            offsets.addAll(newOffsets);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Deletes the entry at index and everything after it, and fsyncs. Committed (snapshotted) entries can't be removed. */
    public synchronized void truncateFrom(long index) {
        long i = index - getSnapshotIndex();
        if (i >= entries.size()) return;
        if (i < 1) throw new IllegalArgumentException("cannot truncate at or before the snapshot: " + index);
        try {
            log.truncate(offsets.get((int) i - 1));
            log.force(false);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        entries.subList((int) i, entries.size()).clear();
        offsets.subList((int) i - 1, offsets.size()).clear();
        logGeneration++;
        durableIndex = Math.min(durableIndex, getLastLogIndex());
    }

    /**
     * Stores a snapshot covering everything up to index (whose entry has the given term) and drops those entries.
     * If our log has no entry at index with that term, the rest of our log can't be trusted and is dropped too
     * (Raft §7, InstallSnapshot receiver rules 6-7).
     */
    public synchronized void saveSnapshot(long index, long term, byte[] data) {
        if (index <= getSnapshotIndex()) return;
        try {
            writeAtomically("snapshot", SnapshotFile.newBuilder().setLastIncludedIndex(index)
                    .setLastIncludedTerm(term).setData(ByteString.copyFrom(data)).build().toByteArray());
            LogEntry at = getEntry(index);
            List<LogEntry> keep = at != null && at.getTerm() == term
                    ? new ArrayList<>(entries.subList((int) (index - getSnapshotIndex()) + 1, entries.size()))
                    : List.of();
            snapshotData = data;
            entries.clear();
            entries.add(marker(index, term));
            rewriteLog(keep);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized void close() {
        try {
            log.close();
        } catch (IOException ignored) {
        }
    }

    // --- disk format ---

    private static LogEntry marker(long index, long term) {
        return LogEntry.newBuilder().setIndex(index).setTerm(term).build();
    }

    private static void writeRecord(ByteArrayOutputStream buf, byte[] data) throws IOException {
        CRC32 crc = new CRC32();
        crc.update(data);
        DataOutputStream out = new DataOutputStream(buf);
        out.writeInt(data.length);
        out.writeInt((int) crc.getValue());
        out.write(data);
    }

    /** Replaces the log file with exactly these entries (which follow the marker). */
    private void rewriteLog(List<LogEntry> keep) throws IOException {
        Path tmp = dir.resolve("log.tmp");
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        offsets.clear();
        for (LogEntry e : keep) {
            offsets.add((long) buf.size());
            writeRecord(buf, e.toByteArray());
        }
        try (FileChannel ch = FileChannel.open(tmp, CREATE, WRITE, TRUNCATE_EXISTING)) {
            ch.write(ByteBuffer.wrap(buf.toByteArray()));
            ch.force(true);
        }
        log.close();
        Files.move(tmp, dir.resolve("log"), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        fsyncDir();
        log = FileChannel.open(dir.resolve("log"), CREATE, READ, WRITE);
        entries.addAll(keep);
        logGeneration++;
        durableIndex = getLastLogIndex(); // the new file was fsynced with everything in it
    }

    private void loadMeta() throws IOException {
        Path p = dir.resolve("meta");
        if (!Files.exists(p)) return;
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(Files.readAllBytes(p)))) {
            currentTerm = in.readLong();
            boolean hasVote = in.readBoolean();
            String v = in.readUTF();
            votedFor = hasVote ? v : null;
        }
    }

    private void loadSnapshot() throws IOException {
        Path p = dir.resolve("snapshot");
        if (!Files.exists(p)) {
            entries.add(marker(0, 0));
            return;
        }
        SnapshotFile f = SnapshotFile.parseFrom(Files.readAllBytes(p));
        snapshotData = f.getData().toByteArray();
        entries.add(marker(f.getLastIncludedIndex(), f.getLastIncludedTerm()));
    }

    private void loadLog() throws IOException {
        long size = log.size();
        ByteBuffer all = ByteBuffer.allocate((int) size); // ponytail: whole log read on start; compaction keeps it small
        while (all.hasRemaining() && log.read(all, all.position()) > 0) { }
        all.flip();
        List<LogEntry> read = new ArrayList<>();
        List<Long> readOffsets = new ArrayList<>();
        long good = 0;
        while (all.remaining() >= 8) {
            int len = all.getInt();
            int crcValue = all.getInt();
            if (len < 0 || len > all.remaining()) break;
            byte[] data = new byte[len];
            all.get(data);
            CRC32 crc = new CRC32();
            crc.update(data);
            if ((int) crc.getValue() != crcValue) break;
            LogEntry e;
            try {
                e = LogEntry.parseFrom(data);
            } catch (InvalidProtocolBufferException ex) {
                break;
            }
            if (!read.isEmpty() && e.getIndex() != read.get(read.size() - 1).getIndex() + 1) break;
            readOffsets.add(good);
            read.add(e);
            good += 8 + len;
        }

        long snap = getSnapshotIndex();
        boolean startsRight = read.isEmpty() || read.get(0).getIndex() == snap + 1;
        if (startsRight) {
            entries.addAll(read);
            offsets.addAll(readOffsets);
            if (good < size) {
                log.truncate(good); // partial or corrupt tail from a crash mid-append; it was never acknowledged
                log.force(false);
            }
            return;
        }
        // We crashed between writing a snapshot and rewriting the log: keep only what follows the snapshot,
        // and only if the log agrees with the snapshot at its last included index.
        List<LogEntry> keep = new ArrayList<>();
        boolean agrees = read.stream().noneMatch(e -> e.getIndex() == snap && e.getTerm() != getSnapshotTerm());
        if (agrees) for (LogEntry e : read) if (e.getIndex() > snap) keep.add(e);
        if (!keep.isEmpty() && keep.get(0).getIndex() != snap + 1) keep.clear();
        rewriteLog(keep);
    }

    private void writeAtomically(String name, byte[] data) throws IOException {
        Path tmp = dir.resolve(name + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, CREATE, WRITE, TRUNCATE_EXISTING)) {
            ch.write(ByteBuffer.wrap(data));
            ch.force(true);
        }
        Files.move(tmp, dir.resolve(name), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        fsyncDir();
    }

    /** Makes renames and file creation durable. Linux supports this; some platforms refuse to open a directory. */
    private void fsyncDir() {
        try (FileChannel ch = FileChannel.open(dir, READ)) {
            ch.force(true);
        } catch (IOException ignored) {
        }
    }
}

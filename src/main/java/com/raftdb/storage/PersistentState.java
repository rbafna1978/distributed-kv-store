package com.raftdb.storage;

import com.google.protobuf.InvalidProtocolBufferException;
import com.raftdb.proto.LogEntry;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

import static java.nio.file.StandardOpenOption.*;

/**
 * Raft's persistent state (Figure 2): currentTerm, votedFor and the log, kept in memory and on disk.
 * Every mutating method has fsynced its change before it returns, so callers may reply to an RPC right after.
 *
 * Files in the data dir:
 *   meta  term + votedFor, replaced atomically (write tmp, fsync, rename, fsync dir)
 *   log   records of [int length][int crc32][LogEntry bytes], appended; a bad or partial tail is cut off on load
 */
public class PersistentState implements Closeable {
    private final Path dir;
    private long currentTerm = 0;
    private String votedFor = null;
    /** entries.get(i) has index i; index 0 is a sentinel (term 0) that is never written. */
    private final List<LogEntry> entries = new ArrayList<>();
    /** offsets.get(i) = byte offset in the log file where entry i+1 starts. */
    private final List<Long> offsets = new ArrayList<>();
    private final FileChannel log;

    public PersistentState(Path dir) {
        this.dir = dir;
        try {
            Files.createDirectories(dir);
            entries.add(LogEntry.newBuilder().setTerm(0).setIndex(0).build());
            loadMeta();
            log = FileChannel.open(dir.resolve("log"), CREATE, READ, WRITE);
            loadLog();
            fsyncDir();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public synchronized long getCurrentTerm() { return currentTerm; }
    public synchronized String getVotedFor() { return votedFor; }

    public synchronized void setTermAndVote(long term, String vote) {
        if (term == currentTerm && java.util.Objects.equals(vote, votedFor)) return;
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

    public synchronized long getLastLogIndex() { return entries.size() - 1; }
    public synchronized long getLastLogTerm() { return entries.get(entries.size() - 1).getTerm(); }

    /** The entry at index, or null if there is none. Index 0 is the sentinel. */
    public synchronized LogEntry getEntry(long index) {
        return index < 0 || index >= entries.size() ? null : entries.get((int) index);
    }

    /** Up to max entries starting at from. */
    public synchronized List<LogEntry> getEntries(long from, int max) {
        if (from >= entries.size()) return List.of();
        return new ArrayList<>(entries.subList((int) from, (int) Math.min(entries.size(), from + max)));
    }

    /** Appends entries whose indexes continue the log, and fsyncs. */
    public synchronized void append(List<LogEntry> newEntries) {
        if (newEntries.isEmpty()) return;
        try {
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            long pos = log.size();
            List<Long> newOffsets = new ArrayList<>();
            for (LogEntry e : newEntries) {
                if (e.getIndex() != entries.size() + newOffsets.size()) {
                    throw new IllegalStateException("append out of order: " + e.getIndex() + " after " + getLastLogIndex());
                }
                newOffsets.add(pos + buf.size());
                writeRecord(buf, e.toByteArray());
            }
            log.write(ByteBuffer.wrap(buf.toByteArray()), pos);
            log.force(false);
            entries.addAll(newEntries);
            offsets.addAll(newOffsets);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Deletes the entry at index and everything after it, and fsyncs. */
    public synchronized void truncateFrom(long index) {
        if (index >= entries.size()) return;
        if (index < 1) throw new IllegalArgumentException("cannot truncate the sentinel");
        try {
            log.truncate(offsets.get((int) index - 1));
            log.force(false);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        entries.subList((int) index, entries.size()).clear();
        offsets.subList((int) index - 1, offsets.size()).clear();
    }

    @Override
    public synchronized void close() {
        try {
            log.close();
        } catch (IOException ignored) {
        }
    }

    // --- disk format ---

    private static void writeRecord(ByteArrayOutputStream buf, byte[] data) throws IOException {
        CRC32 crc = new CRC32();
        crc.update(data);
        DataOutputStream out = new DataOutputStream(buf);
        out.writeInt(data.length);
        out.writeInt((int) crc.getValue());
        out.write(data);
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

    private void loadLog() throws IOException {
        long size = log.size();
        ByteBuffer all = ByteBuffer.allocate((int) size); // ponytail: whole log read into memory on start; fine while compaction keeps it small
        while (all.hasRemaining() && log.read(all, all.position()) > 0) { }
        all.flip();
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
            if (e.getIndex() != entries.size()) break;
            offsets.add(good);
            entries.add(e);
            good += 8 + len;
        }
        if (good < size) {
            log.truncate(good); // partial or corrupt tail from a crash mid-append; it was never acknowledged
            log.force(false);
        }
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

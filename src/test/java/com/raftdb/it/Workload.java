package com.raftdb.it;

import com.raftdb.client.KvClient;
import com.raftdb.linearizability.History;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Concurrent clients doing random reads and writes on a few shared keys (to test linearizability) and writes
 * to keys only they write (to check that every acknowledged write survives). Every operation is recorded.
 */
public class Workload {
    public final History history = new History();
    /** Unique-key writes the cluster acknowledged: key -> value. */
    public final Map<String, String> acked = new ConcurrentHashMap<>();
    public final AtomicInteger ackedSharedWrites = new AtomicInteger();
    public final AtomicInteger okReads = new AtomicInteger();
    public final AtomicInteger unknown = new AtomicInteger();
    private final Map<String, String> addresses;
    private final AtomicBoolean stop = new AtomicBoolean();
    private final List<Thread> threads = new ArrayList<>();
    static final int SHARED_KEYS = 6;

    public Workload(Map<String, String> addresses) {
        this.addresses = addresses;
    }

    public Workload start(int clients) {
        for (int c = 0; c < clients; c++) {
            int id = c;
            Thread t = new Thread(() -> run(id), "client-" + c);
            threads.add(t);
            t.start();
        }
        return this;
    }

    private void run(int id) {
        try (KvClient client = new KvClient(addresses, 500, 8000)) {
            ThreadLocalRandom rnd = ThreadLocalRandom.current();
            for (int n = 0; !stop.get(); n++) {
                if (n % 3 == 2) {
                    String key = "u" + id + "-" + n, value = "v" + n;
                    if (write(client, key, value)) acked.put(key, value);
                } else {
                    String key = "s" + rnd.nextInt(SHARED_KEYS);
                    if (rnd.nextBoolean()) {
                        if (write(client, key, "c" + id + "-" + n)) ackedSharedWrites.incrementAndGet();
                    } else {
                        read(client, key);
                    }
                }
            }
        }
    }

    /** @return true if acknowledged */
    boolean write(KvClient client, String key, String value) {
        long t0 = System.nanoTime();
        try {
            client.set(key, value);
            history.add(new History.Op(key, true, value, t0, System.nanoTime()));
            return true;
        } catch (KvClient.UnknownOutcomeException e) {
            unknown.incrementAndGet();
            history.add(new History.Op(key, true, value, t0, History.UNKNOWN));
            return false;
        }
    }

    void read(KvClient client, String key) {
        long t0 = System.nanoTime();
        try {
            String v = client.get(key);
            history.add(new History.Op(key, false, v, t0, System.nanoTime()));
            okReads.incrementAndGet();
        } catch (KvClient.UnknownOutcomeException e) {
            // A failed read has no effect; leave it out.
        }
    }

    public void stop() throws InterruptedException {
        stop.set(true);
        for (Thread t : threads) t.join();
    }

    /** After faults heal: read every key once more (recorded), so a lost write would contradict the history. */
    public List<String> finalCheck() {
        List<String> lost = new ArrayList<>();
        try (KvClient client = new KvClient(addresses, 1000, 20_000)) {
            for (int k = 0; k < SHARED_KEYS; k++) read(client, "s" + k);
            for (var e : new TreeMap<>(acked).entrySet()) {
                long t0 = System.nanoTime();
                String v = client.get(e.getKey());
                history.add(new History.Op(e.getKey(), false, v, t0, System.nanoTime()));
                if (!e.getValue().equals(v)) lost.add(e.getKey() + "=" + e.getValue() + " but read " + v);
            }
        }
        return lost;
    }
}

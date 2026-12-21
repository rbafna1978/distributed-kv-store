package com.raftdb.it;

import com.raftdb.TestSupport;
import com.raftdb.config.Config;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Real node processes started from the shaded jar, each with its own data dir; crashed with SIGKILL. */
public class ProcessCluster implements AutoCloseable {
    public final Map<String, Config.Member> members;
    private final Path dataRoot;
    private final Path logDir;
    private final Map<String, String> extraEnv;
    private final Map<String, Process> procs = new HashMap<>();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(500)).build();

    public ProcessCluster(int n, Path dataRoot, String testName, Map<String, String> extraEnv) throws IOException {
        this.members = TestSupport.cluster(n);
        this.dataRoot = dataRoot;
        this.logDir = Path.of("target", "it-logs", testName);
        this.extraEnv = extraEnv;
        Files.createDirectories(logDir);
    }

    public ProcessCluster startAll() {
        members.keySet().forEach(this::start);
        return this;
    }

    public void start(String id) {
        String cluster = members.entrySet().stream()
                .map(e -> e.getKey() + "=127.0.0.1:" + e.getValue().raftPort() + ":" + e.getValue().httpPort())
                .collect(Collectors.joining(","));
        String java = ProcessHandle.current().info().command().orElse("java");
        ProcessBuilder pb = new ProcessBuilder(java, "-jar", Path.of("target", "raft-kv-store.jar").toAbsolutePath().toString(), id);
        pb.environment().put("RAFT_CLUSTER", cluster);
        pb.environment().put("RAFT_DATA_DIR", dataRoot.resolve(id).toString());
        pb.environment().put("RAFT_ENABLE_FAULTS", "true");
        pb.environment().putAll(extraEnv);
        pb.redirectErrorStream(true);
        pb.redirectOutput(ProcessBuilder.Redirect.appendTo(logDir.resolve(id + ".log").toFile()));
        try {
            procs.put(id, pb.start());
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /** SIGKILL: no shutdown hooks, no flushing. Only what was fsynced survives. */
    public void kill(String id) {
        Process p = procs.remove(id);
        if (p == null) return;
        p.destroyForcibly();
        try {
            p.waitFor();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    public Set<String> running() { return new TreeSet<>(procs.keySet()); }

    public Map<String, String> clientAddresses() {
        Map<String, String> m = new LinkedHashMap<>();
        members.forEach((id, mem) -> m.put(id, "127.0.0.1:" + mem.raftPort()));
        return m;
    }

    private String get(String id, String path) {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + members.get(id).httpPort() + path))
                    .timeout(Duration.ofMillis(1000)).build();
            return http.send(req, HttpResponse.BodyHandlers.ofString()).body();
        } catch (Exception e) {
            return null;
        }
    }

    /** Field from /admin/status, or null if the node doesn't answer. */
    public String status(String id, String field) {
        String json = get(id, "/admin/status");
        if (json == null) return null;
        Matcher m = Pattern.compile("\"" + field + "\":\"?([^,\"}]*)").matcher(json);
        return m.find() ? m.group(1) : null;
    }

    public long statusLong(String id, String field) {
        String v = status(id, field);
        return v == null ? -1 : Long.parseLong(v);
    }

    /** The running node that reports LEADER with the highest term. */
    public String waitForLeader(long timeoutMs) {
        long end = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < end) {
            String best = null;
            long bestTerm = -1;
            for (String id : running()) {
                if ("LEADER".equals(status(id, "state"))) {
                    long t = statusLong(id, "term");
                    if (t > bestTerm) { best = id; bestTerm = t; }
                }
            }
            if (best != null) return best;
            sleep(50);
        }
        throw new AssertionError("no leader within " + timeoutMs + "ms; logs in " + logDir.toAbsolutePath());
    }

    /** Drop all Raft RPCs between the given nodes and the rest, both directions. */
    public void partition(Collection<String> side) {
        for (String id : running()) {
            List<String> others = members.keySet().stream().filter(o -> side.contains(o) != side.contains(id)).toList();
            if (get(id, "/admin/block?peers=" + String.join(",", others)) == null) throw new AssertionError("could not partition " + id);
        }
    }

    public void heal() {
        for (String id : running()) get(id, "/admin/block?peers=");
    }

    public static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { throw new RuntimeException(e); }
    }

    @Override
    public void close() {
        new ArrayList<>(procs.keySet()).forEach(this::kill);
    }
}

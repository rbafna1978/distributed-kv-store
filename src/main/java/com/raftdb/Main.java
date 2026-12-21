package com.raftdb;

import com.raftdb.config.Config;
import com.raftdb.proto.Command;
import com.raftdb.raft.RaftNode;
import com.raftdb.rpc.ClientServiceImpl;
import com.raftdb.rpc.RaftClient;
import com.raftdb.rpc.RaftServiceImpl;
import com.raftdb.storage.KVStore;
import com.raftdb.util.Logger;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;

public class Main {
    public static void main(String[] args) throws IOException, InterruptedException {
        Config config;
        try {
            config = Config.load(args.length > 0 ? args[0] : null, System.getenv());
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.err.println("Usage: RAFT_CLUSTER=id=host:raftPort:httpPort,... java -jar raft-kv-store.jar <nodeId>");
            System.exit(1);
            return;
        }
        Logger logger = new Logger(Main.class, config.getNodeId());

        KVStore kvStore = new KVStore();
        RaftClient raftClient = new RaftClient(config);
        RaftNode raftNode = new RaftNode(config, kvStore, raftClient);

        Server grpcServer = NettyServerBuilder.forAddress(new InetSocketAddress(config.bindHost, config.getPort()))
                .addService(new RaftServiceImpl(raftNode))
                .addService(new ClientServiceImpl(raftNode))
                .maxInboundMessageSize(Config.MAX_MESSAGE_BYTES)
                .build()
                .start();
        logger.info("gRPC server on " + config.bindHost + ":" + config.getPort() + ", data in " + config.getDataDir());

        raftNode.start();

        HttpServer http = HttpServer.create(new InetSocketAddress(config.bindHost, config.getHttpPort()), 0);
        new HttpApi(raftNode, config).register(http);
        http.setExecutor(Executors.newCachedThreadPool());
        http.start();
        logger.info("HTTP API on " + config.bindHost + ":" + config.getHttpPort());

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down...");
            http.stop(0);
            grpcServer.shutdown();
            raftClient.shutdown();
            raftNode.stop();
        }));

        grpcServer.awaitTermination();
    }

    /** JSON-over-HTTP API for curl and bench.py. Writes and reads run on the leader; others answer 503 + leader. */
    static class HttpApi {
        private final RaftNode node;
        private final Config config;

        HttpApi(RaftNode node, Config config) {
            this.node = node;
            this.config = config;
        }

        void register(HttpServer http) {
            http.createContext("/api/set", ex -> {
                if (!method(ex, "POST")) return;
                String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                if (jsonField(body, "key").isEmpty()) { send(ex, 400, "{\"error\":\"key required\"}"); return; }
                Command cmd = Command.newBuilder().setOperation(Command.Operation.SET)
                        .setKey(jsonField(body, "key")).setValue(jsonField(body, "value")).build();
                respond(ex, node.propose(cmd).thenApply(ok -> "{\"status\":\"ok\"}"));
            });
            http.createContext("/api/get", ex -> {
                if (!method(ex, "GET")) return;
                String key = query(ex).get("key");
                if (key == null || key.isEmpty()) { send(ex, 400, "{\"error\":\"key required\"}"); return; }
                respond(ex, node.read(key).thenApply(v -> "{\"value\":" + (v == null ? "null" : quote(v)) + "}"));
            });
            http.createContext("/api/delete", ex -> {
                if (!method(ex, "DELETE")) return;
                String key = query(ex).get("key");
                if (key == null || key.isEmpty()) { send(ex, 400, "{\"error\":\"key required\"}"); return; }
                Command cmd = Command.newBuilder().setOperation(Command.Operation.DELETE).setKey(key).build();
                respond(ex, node.propose(cmd).thenApply(ok -> "{\"status\":\"ok\"}"));
            });
            http.createContext("/admin/status", ex -> send(ex, 200, node.statusJson()));
            if (config.enableFaults) {
                // Test-only: drop all Raft RPCs to the listed peers (empty list heals). Lets tests partition processes.
                http.createContext("/admin/block", ex -> {
                    String peers = query(ex).getOrDefault("peers", "");
                    node.getRaftClient().blocked.clear();
                    Arrays.stream(peers.split(",")).filter(p -> !p.isBlank()).forEach(node.getRaftClient().blocked::add);
                    send(ex, 200, "{\"blocked\":" + quote(node.getRaftClient().blocked.toString()) + "}");
                });
            }
        }

        private void respond(HttpExchange ex, CompletableFuture<String> result) {
            result.whenComplete((json, err) -> {
                try {
                    if (err == null) {
                        send(ex, 200, json);
                        return;
                    }
                    String msg = ClientServiceImpl.describe(err);
                    if (msg.startsWith("Not Leader")) {
                        String leader = node.getLeaderId();
                        Config.Member m = leader == null ? null : config.getMember(leader);
                        if (m != null) ex.getResponseHeaders().set("Location", "http://" + m.host() + ":" + m.httpPort() + ex.getRequestURI());
                        send(ex, 503, "{\"error\":" + quote(msg) + ",\"leader\":" + (leader == null ? "null" : quote(leader)) + "}");
                    } else if (msg.contains("Timeout") || msg.startsWith("Unknown outcome")) {
                        send(ex, 504, "{\"error\":\"timeout: outcome unknown\"}");
                    } else {
                        send(ex, 500, "{\"error\":" + quote(msg) + "}");
                    }
                } catch (IOException e) {
                    ex.close();
                }
            });
        }

        private static boolean method(HttpExchange ex, String m) throws IOException {
            if (m.equals(ex.getRequestMethod())) return true;
            send(ex, 405, "{\"error\":\"method not allowed\"}");
            return false;
        }

        private static void send(HttpExchange ex, int code, String body) throws IOException {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(code, bytes.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(bytes);
            }
        }

        private static Map<String, String> query(HttpExchange ex) {
            Map<String, String> m = new HashMap<>();
            String q = ex.getRequestURI().getRawQuery();
            if (q == null) return m;
            for (String pair : q.split("&")) {
                int eq = pair.indexOf('=');
                if (eq > 0) m.put(URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8),
                        URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8));
            }
            return m;
        }

        // ponytail: minimal JSON (flat string fields, no escapes inside input values); use a JSON library if the API grows.
        static String jsonField(String json, String key) {
            int k = json.indexOf("\"" + key + "\"");
            if (k < 0) return "";
            int start = json.indexOf('"', json.indexOf(':', k) + 1);
            int end = json.indexOf('"', start + 1);
            return start < 0 || end < 0 ? "" : json.substring(start + 1, end);
        }

        static String quote(String s) {
            return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
        }
    }
}

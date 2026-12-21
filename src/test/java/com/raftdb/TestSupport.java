package com.raftdb;

import com.raftdb.config.Config;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

public final class TestSupport {
    private TestSupport() {}

    public static int freePort() {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /** An n-node localhost cluster on free ports: node1..nodeN. */
    public static Map<String, Config.Member> cluster(int n) {
        Map<String, Config.Member> m = new LinkedHashMap<>();
        for (int i = 1; i <= n; i++) m.put("node" + i, new Config.Member("127.0.0.1", freePort(), freePort()));
        return m;
    }

    public static Config config(String id, Map<String, Config.Member> cluster, Path dataRoot) {
        return new Config(id, cluster, dataRoot.resolve(id));
    }
}

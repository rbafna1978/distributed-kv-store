#!/usr/bin/env python3
"""Benchmark and leader-failure test for the Raft KV store.

Run from the repo root after `mvn clean package`:
    python3 bench.py [output.json]

Uses only the Python standard library. It starts the 5 nodes itself,
writes their logs to bench_logs/, and saves results to the given file
(default bench_results.json). Set JAR=path to benchmark a different build.
"""
import json
import os
import shutil
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

JAR = os.environ.get("JAR", "target/raft-kv-store.jar")
NODES = {f"node{i}": 8000 + i for i in range(1, 6)}   # gRPC ports from Config.java
HTTP = {n: p + 1000 for n, p in NODES.items()}         # HTTP API is gRPC port + 1000
TIMEOUT = 2.0                                          # seconds per request
TRIALS = 20                                            # leader-kill trials
CLUSTER_ENV = ",".join(f"{n}=127.0.0.1:{p}:{p + 1000}" for n, p in NODES.items())


def post_set(port, key, value):
    """Returns (status_code, latency_ms). Status 0 means timeout or connection error."""
    body = json.dumps({"key": key, "value": value}).encode()
    req = urllib.request.Request(f"http://127.0.0.1:{port}/api/set", data=body, method="POST")
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
            r.read()
            code = r.status
    except urllib.error.HTTPError as e:
        code = e.code
    except Exception:
        code = 0
    return code, (time.perf_counter() - t0) * 1000


def get(port, key):
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/get?key={key}", timeout=TIMEOUT) as r:
            val = json.loads(r.read())["value"]
    except Exception:
        val = None
    return val, (time.perf_counter() - t0) * 1000


def read_from_leader(nodes, key, wait_s=10):
    """(True, value) from the first node that answers 200 (only a leader does), or (False, None) if none did.
    A 503 from a node that was just deposed says nothing about whether the key exists."""
    deadline = time.time() + wait_s
    while time.time() < deadline:
        for n in nodes():
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{HTTP[n]}/api/get?key={key}", timeout=TIMEOUT) as r:
                    return True, json.loads(r.read())["value"]
            except Exception:
                pass
        time.sleep(0.05)
    return False, None


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p / 100))]


class Cluster:
    def __init__(self):
        self.procs = {}
        os.makedirs("bench_logs", exist_ok=True)
        shutil.rmtree("bench_data", ignore_errors=True)   # each run starts from empty disks

    def start(self, node):
        log = open(f"bench_logs/{node}.log", "a")
        # Builds that read config from the environment use these; older builds ignore them.
        env = dict(os.environ, RAFT_CLUSTER=CLUSTER_ENV, RAFT_DATA_DIR=f"bench_data/{node}")
        self.procs[node] = subprocess.Popen(
            ["java", "-jar", JAR, node, str(NODES[node])], stdout=log, stderr=subprocess.STDOUT, env=env)

    def start_all(self):
        for n in NODES:
            self.start(n)

    def kill(self, node):
        self.procs[node].kill()
        self.procs[node].wait()

    def stop_all(self):
        for p in self.procs.values():
            if p.poll() is None:
                p.kill()

    def alive(self):
        return [n for n, p in self.procs.items() if p.poll() is None]

    def find_leader(self, wait_s=15):
        """The leader is the only node that accepts a write (200); followers return 503."""
        deadline = time.time() + wait_s
        while time.time() < deadline:
            for n in self.alive():
                code, _ = post_set(HTTP[n], "__probe__", "x")
                if code == 200:
                    return n
            time.sleep(0.05)
        return None

    def find_stable_leader(self, wait_s=30, hold_s=2):
        """A leader that still accepts writes hold_s later, so measurements don't start mid-election."""
        deadline = time.time() + wait_s
        while time.time() < deadline:
            first = self.find_leader(wait_s=max(1, deadline - time.time()))
            time.sleep(hold_s)
            if first and self.find_leader(wait_s=1) == first:
                return first
        return None


def sequential_latency(leader, n=500):
    set_lat, get_lat, fails = [], [], 0
    for i in range(n):
        code, ms = post_set(HTTP[leader], f"seq{i}", f"v{i}")
        if code == 200:
            set_lat.append(ms)
        else:
            fails += 1
        _, gms = get(HTTP[leader], f"seq{i}")
        get_lat.append(gms)
    return {
        "writes": n, "failed": fails,
        "set_p50_ms": round(statistics.median(set_lat), 2) if set_lat else None,
        "set_p99_ms": round(pct(set_lat, 99), 2) if set_lat else None,
        "get_p50_ms": round(statistics.median(get_lat), 2),
        "get_p99_ms": round(pct(get_lat, 99), 2),
    }


def throughput(leader, threads, seconds=10):
    ok, lat, lock, stop = [0], [], threading.Lock(), time.time() + seconds

    def worker(tid):
        i = 0
        while time.time() < stop:
            code, ms = post_set(HTTP[leader], f"t{tid}_{i}", "v")
            with lock:
                if code == 200:
                    ok[0] += 1
                    lat.append(ms)
            i += 1

    ts = [threading.Thread(target=worker, args=(t,)) for t in range(threads)]
    t0 = time.time()
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    dur = time.time() - t0
    return {
        "threads": threads,
        "writes_per_sec": round(ok[0] / dur, 1),
        "p50_ms": round(statistics.median(lat), 2) if lat else None,
        "p99_ms": round(pct(lat, 99), 2) if lat else None,
    }


def failover_trial(cluster, trial, keys=200):
    """Write keys, kill the leader, wait for a new one, check every acknowledged write survived."""
    leader = cluster.find_leader(wait_s=60)
    if not leader:
        return {"trial": trial, "old_leader": None, "new_leader": None, "acked_writes": 0,
                "lost_writes": None, "failover_ms": None, "note": "no leader before the kill"}
    acked = []
    for i in range(keys):
        k = f"f{trial}_{i}"
        code, _ = post_set(HTTP[leader], k, k)
        if code == 200:
            acked.append(k)

    cluster.kill(leader)
    t0 = time.time()
    new_leader = cluster.find_leader(wait_s=60)
    failover_ms = (time.time() - t0) * 1000

    # No leader within 60s means the cluster is unavailable; whether writes were lost is then unknown (None).
    # A key counts as lost only if a leader answered and the value was wrong; a key no leader would serve
    # within 10s is "unverified" rather than lost.
    lost, unverified = None, None
    if new_leader:
        reads = [(k, read_from_leader(cluster.alive, k)) for k in acked]
        lost = [k for k, (ok, v) in reads if ok and v != k]
        unverified = [k for k, (ok, _) in reads if not ok]
    cluster.start(leader)          # bring the old leader back as a follower
    time.sleep(2)
    return {"trial": trial, "old_leader": leader, "new_leader": new_leader,
            "acked_writes": len(acked), "lost_writes": None if lost is None else len(lost),
            "unverified_writes": None if unverified is None else len(unverified),
            "failover_ms": round(failover_ms) if new_leader else None}


def main():
    if not os.path.exists(JAR):
        sys.exit(f"{JAR} not found. Run `mvn clean package` first.")
    cluster = Cluster()
    try:
        cluster.start_all()
        leader = cluster.find_stable_leader(wait_s=30)
        if not leader:
            sys.exit("No leader elected within 30s. Check bench_logs/.")
        print(f"Leader: {leader}")

        results = {"sequential": sequential_latency(leader)}
        print("sequential:", results["sequential"])

        results["throughput"] = []
        for t in (1, 4, 16, 64):
            r = throughput(leader, t)
            results["throughput"].append(r)
            print("throughput:", r)

        results["failover"] = []
        for trial in range(TRIALS):
            r = failover_trial(cluster, trial)
            results["failover"].append(r)
            print("failover:", r)
        ok = [r["failover_ms"] for r in results["failover"] if r["new_leader"]]
        results["failover_summary"] = {
            "trials": TRIALS,
            "trials_without_new_leader": TRIALS - len(ok),
            "failover_p50_ms": statistics.median(ok) if ok else None,
            "failover_max_ms": max(ok) if ok else None,
            "acked_writes_checked": sum(r["acked_writes"] for r in results["failover"] if r["lost_writes"] is not None),
            "lost_writes": sum(r["lost_writes"] for r in results["failover"] if r["lost_writes"] is not None),
            "unverified_writes": sum(r.get("unverified_writes") or 0 for r in results["failover"]),
        }
        print("failover summary:", results["failover_summary"])

        out = sys.argv[1] if len(sys.argv) > 1 else "bench_results.json"
        with open(out, "w") as f:
            json.dump(results, f, indent=2)
        print("Saved", out)
    finally:
        cluster.stop_all()


if __name__ == "__main__":
    main()

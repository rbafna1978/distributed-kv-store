#!/usr/bin/env python3
"""Regenerate the README benchmark table from the bench_results_*.json files.

Usage: python3 scripts/bench_table.py   (rewrites README.md between the bench-table markers)
Every number in the table comes from these files; nothing is typed by hand.
"""
import json
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parent.parent
RUNS = [
    ("Before, run 1 ¹", "bench_results_before_run1.json"),
    ("Before, run 2 ¹", "bench_results_before_run2.json"),
    ("After, no group commit", "bench_results_after_no_group_commit.json"),
    ("After", "bench_results_after.json"),
]
EARLIER = "bench_results_original_5trials.json"  # the user's first run of the old code, 5 kill trials
START, END = "<!-- bench-table:start -->", "<!-- bench-table:end -->"


def load(name):
    return json.loads((ROOT / name).read_text())


def tput(d, threads):
    return next(t for t in d["throughput"] if t["threads"] == threads)


def failover_ms(d):
    return [t["failover_ms"] for t in d["failover"] if t.get("failover_ms") is not None]


def table():
    data = [load(f) for _, f in RUNS]
    rows = [
        ("SET p50 (ms), 1 client, sequential", lambda d: d["sequential"]["set_p50_ms"]),
        ("SET p99 (ms), 1 client, sequential", lambda d: d["sequential"]["set_p99_ms"]),
        ("GET p50 (ms), 1 client, sequential", lambda d: d["sequential"]["get_p50_ms"]),
        ("GET p99 (ms), 1 client, sequential", lambda d: d["sequential"]["get_p99_ms"]),
    ]
    for n in (1, 4, 16, 64):
        rows.append((f"writes/sec, {n} client{'s' if n > 1 else ''}", lambda d, n=n: tput(d, n)["writes_per_sec"]))
        rows.append((f"SET p50 / p99 (ms), {n} client{'s' if n > 1 else ''}",
                     lambda d, n=n: f'{tput(d, n)["p50_ms"]} / {tput(d, n)["p99_ms"]}'))
    s = lambda d: d["failover_summary"]
    rows += [
        ("Leader-kill trials that got a new leader within 60 s",
         lambda d: f'{s(d)["trials"] - s(d)["trials_without_new_leader"]} of {s(d)["trials"]}'),
        ("Failover time p50 / min / max (ms) ²",
         lambda d: f'{s(d)["failover_p50_ms"]} / {min(failover_ms(d))} / {s(d)["failover_max_ms"]}'),
        ("Lost acknowledged writes / writes checked ³",
         lambda d: f'{s(d)["lost_writes"]} / {s(d)["acked_writes_checked"]}'),
    ]
    out = ["| Metric | " + " | ".join(h for h, _ in RUNS) + " |", "|---" * (len(RUNS) + 1) + "|"]
    out += [f"| {label} | " + " | ".join(str(f(d)) for d in data) + " |" for label, f in rows]

    r1, r2, early = data[0], data[1], load(EARLIER)
    s2 = s(r2)
    out += [
        "",
        f"¹ Both runs of the original build are shown. Its 64-client numbers disagree ({tput(r1, 64)['writes_per_sec']} "
        f"writes/s in run 1, {tput(r2, 64)['writes_per_sec']} in run 2) because the laptop went into clamshell sleep "
        f"for 271 s during run 2's 64-client phase (macOS `pmset -g log`, 2026-12-21 13:19:55), which froze every "
        f"node. So run 2's 64-client figures measure the sleep, not the code; an earlier 5-trial run, `{EARLIER}`, "
        f"reached {tput(early, 64)['writes_per_sec']}. In both 20-trial runs the original got a new committing leader "
        f"after only the first {s2['trials'] - s2['trials_without_new_leader']} leader kills, and in every later trial "
        f"no node accepted a write within 60 s. Run 1 overlapped with this branch's unit tests on the same machine.",
        "² Time from the SIGKILL until some node accepts a write (HTTP 200), polling every node. Only trials that got a "
        "new leader are counted.",
        "³ Before each kill, 200 keys are written and acknowledged; after failover, each is read back. Trials with no "
        "new leader aren't checked, which is why the \"before\" columns cover fewer writes. In the \"After\" run each key "
        f"is read from whichever node answers 200 (a leader), and {s(data[-1])['unverified_writes']} keys went unread; "
        "earlier runs read from the new leader only, where a 503 would have counted as lost.",
    ]
    return "\n".join(out)


def main():
    readme = ROOT / "README.md"
    text = readme.read_text()
    new, n = re.subn(re.escape(START) + ".*?" + re.escape(END), lambda _: f"{START}\n{table()}\n{END}", text,
                     flags=re.S)
    if n != 1:
        raise SystemExit(f"expected one {START} ... {END} block in README.md, found {n}")
    readme.write_text(new)


if __name__ == "__main__":
    main()

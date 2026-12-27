#!/usr/bin/env python3
"""Compare broker performance with Kafka's own producer benchmark and kcat.

    harness/bench.py                 # 3 rounds, about 6 minutes
    harness/bench.py --rounds 1      # quick look
    harness/bench.py --clusters      # three nodes each, three copies of everything
    harness/bench.py --wait 60       # wait up to an hour for a quiet machine

A round only starts when the rest of the machine leaves enough CPU idle.

Brokers never run at the same time, and the order alternates between rounds so
that drift on a shared machine does not favour one of them. Each starts with an
empty data directory and gets a warm-up, because the JVM is slow until compiled.
Medians are reported with the lowest and highest round next to them.

Client and broker share one machine, so results are only good for comparison.
"""

import argparse
import re
import shutil
import statistics
import subprocess
import time
from pathlib import Path

from targets import ALL_TARGETS, KAFKA, KCAT_IMAGE, RUN, TARGETS, java

RESULT = re.compile(
    r"([\d.]+) records/sec \(([\d.]+) MB/sec\), ([\d.]+) ms avg latency, ([\d.]+) ms max latency, "
    r"(\d+) ms 50th, (\d+) ms 95th, (\d+) ms 99th, (\d+) ms 99.9th"
)


def produce(t, topic, records, size, rate=-1, **props):
    settings = {"bootstrap.servers": t.bootstrap, "acks": "all", **{k.replace("_", "."): v for k, v in props.items()}}
    result = java("kafka-producer-perf-test", "--topic", topic, "--num-records", records,
                  "--record-size", size, "--throughput", rate,
                  "--producer-props", *(f"{k}={v}" for k, v in settings.items()), quick_start=False)
    lines = RESULT.findall(result.stdout)
    if result.returncode or not lines or "Exception" in result.stdout + result.stderr:
        raise RuntimeError(f"producer failed on {t.name}: {result.stdout[-500:]}{result.stderr[-1000:]}")
    return [float(x) for x in lines[-1]]


def consume(t, topic, records, size, reads=6):
    """Median speed of reading the topic repeatedly, without container startup."""
    # An empty format discards the records inside kcat, so no pipe is measured.
    script = (
        "now() { cut -d' ' -f1 /proc/uptime; }; "
        f"for i in $(seq {reads}); do s=$(now); "
        f"kcat -b {t.bootstrap} -C -t {topic} -o beginning -c {records} -q -f '' || exit 1; "
        'echo "$s $(now)"; done'
    )
    result = subprocess.run(["docker", "run", "--rm", "--network", "host", "--entrypoint", "sh", KCAT_IMAGE,
                             "-c", script], capture_output=True, text=True, timeout=300)
    if result.returncode:
        raise RuntimeError(f"consumer failed on {t.name}: {result.stderr[-1000:]}")
    times = [float(end) - float(start) for start, end in map(str.split, result.stdout.splitlines())]
    return records * size / statistics.median(times) / 2**20


def cpu_busy(seconds=5):
    """Share of all CPU time in use, 0 to 1."""
    def sample():
        fields = [int(x) for x in Path("/proc/stat").read_text().split("\n", 1)[0].split()[1:9]]
        return sum(fields), fields[3] + fields[4]
    total, idle = sample()
    time.sleep(seconds)
    total2, idle2 = sample()
    return 1 - (idle2 - idle) / (total2 - total)


def wait_until_quiet(limit, minutes):
    deadline = time.monotonic() + minutes * 60
    while (busy := cpu_busy()) > limit:
        if time.monotonic() > deadline:
            raise SystemExit(f"other programs use {busy:.0%} of the CPU (limit {limit:.0%}), so results would "
                             "mean little; try later, or see --wait and --max-busy")
        time.sleep(10)
    return busy


def measure(name):
    t = ALL_TARGETS[name]()
    m = {"startup s": t.start()}
    try:
        for topic in ("warm", "large", "small", "paced"):
            made = java("kafka-topics", "--bootstrap-server", t.bootstrap, "--create", "--topic", topic, "--partitions", 6)
            if made.returncode:
                raise RuntimeError(made.stderr)
        produce(t, "warm", 500_000, 1000)
        cpu = t.usage()[1]
        m["produce 1 KB, MB/s"] = produce(t, "large", 1_000_000, 1000, batch_size=65536, linger_ms=5)[1]
        m["produce 100 B, MB/s"] = produce(t, "small", 5_000_000, 100, batch_size=65536, linger_ms=5)[1]
        paced = produce(t, "paced", 160_000, 1000, rate=20_000)
        m["latency at 20 MB/s: p50 ms"], m["latency at 20 MB/s: p99 ms"] = paced[4], paced[6]
        m["latency at 20 MB/s: p99.9 ms"] = paced[7]
        m["consume 1 KB, MB/s"] = consume(t, "large", 1_000_000, 1000)
        m["broker peak memory MiB"], total = t.usage()
        m["broker CPU s"] = total - cpu
    finally:
        t.stop()
        # About 1.8 GB per node.
        for node in getattr(t, "nodes", [t]):
            shutil.rmtree(node.dir / "data", ignore_errors=True)
    return m


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--target", choices=ALL_TARGETS, action="append")
    parser.add_argument("--clusters", action="store_true", help="compare clusters of three nodes")
    parser.add_argument("--max-busy", type=float, default=0.25, help="CPU share other programs may use")
    parser.add_argument("--wait", type=float, default=0, help="minutes to wait for a quiet machine")
    args = parser.parse_args()
    names = args.target or (["kafka-cluster", "rusty-cluster"] if args.clusters else list(TARGETS))
    if not KAFKA.exists():
        raise SystemExit("run harness/setup.sh first")
    RUN.mkdir(parents=True, exist_ok=True)
    if shutil.disk_usage(RUN).free < 10 * 2**30:
        raise SystemExit("less than 10 GB of disk space free")

    runs = {name: [] for name in names}
    for i in range(args.rounds):
        for name in names if i % 2 == 0 else names[::-1]:
            busy = wait_until_quiet(args.max_busy, args.wait)
            print(f"round {i + 1}: {name} (other programs: {busy:.0%} CPU)", flush=True)
            runs[name].append(measure(name))

    print(f"\n{'':30}" + "".join(f"{n:>28}" for n in names))
    for metric in runs[names[0]][0]:
        cells = []
        for name in names:
            v = [r[metric] for r in runs[name]]
            cells.append(f"{statistics.median(v):.6g} ({min(v):.5g}-{max(v):.5g})")
        print(f"{metric:30}" + "".join(f"{c:>28}" for c in cells))


if __name__ == "__main__":
    main()

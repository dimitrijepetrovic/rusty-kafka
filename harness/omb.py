#!/usr/bin/env python3
"""Run OpenMessaging Benchmark against clusters of three nodes.

    harness/setup-omb.sh          # once: downloads and builds it
    harness/omb.py                # 3 rounds of each workload, about an hour
    harness/omb.py --rounds 1 --workload steady

An independent check on bench.py: its own load generator, with producers and consumers at the same time and
latency from producer to consumer. Everything runs on one machine, so this compares the brokers, but says
nothing about real networks.
"""

import argparse
import json
import os
import shutil
import statistics
import subprocess
import time
from pathlib import Path

from bench import wait_until_quiet
from targets import (ALL_TARGETS, MORE_TARGETS, RUN, Kafka, KafkaCluster, KafkaNode, Service, Target,
                     usage)

OMB = RUN.parent / "omb"
KEEP_FREE = 12 * 2**30
PROFILE = [Path("/sys/firmware/acpi/platform_profile"),
           Path("/sys/devices/system/cpu/cpu0/cpufreq/energy_performance_preference")]

DRIVER = """name: {name}
driverClass: io.openmessaging.benchmark.driver.kafka.KafkaBenchmarkDriver
replicationFactor: {copies}
topicConfig: |
  min.insync.replicas={min_copies}
  segment.bytes={segment_bytes}
  retention.bytes=268435456
commonConfig: |
  bootstrap.servers={bootstrap}
producerConfig: |
  acks=all
  linger.ms=1
  batch.size=131072
consumerConfig: |
  auto.offset.reset=earliest
  enable.auto.commit=false
  max.partition.fetch.bytes=10485760
"""

WORKLOAD = """name: {name}
topics: {topics}
partitionsPerTopic: {partitions}
messageSize: {record_bytes}
payloadFile: {payload}
subscriptionsPerTopic: 1
consumerPerSubscription: {clients}
producersPerTopic: {clients}
producerRate: {rate}
consumerBacklogSizeGB: 0
warmupDurationMinutes: 1
testDurationMinutes: {minutes}
"""

# Records that come with the benchmark, by their size.
PAYLOADS = {100: "payload/payload-100b.data", 1024: "payload/payload-1Kb.data"}

# A rate of 0 lets the benchmark look for the highest one that consumers can follow. That
# only works if the disk keeps up: after a pause of some seconds the benchmark goes down
# to about 2 records per second and stays there.
WORKLOADS = {
    "light": dict(topics=1, partitions=16, clients=1, rate=10_000),
    "steady": dict(topics=1, partitions=16, clients=4, rate=50_000),
    "fast": dict(topics=1, partitions=16, clients=4, rate=100_000),
    "many partitions": dict(topics=10, partitions=30, clients=1, rate=50_000),
    "highest rate": dict(topics=1, partitions=16, clients=4, rate=0),
}


# Those of Redpanda need harness/setup-redpanda.sh.
OMB_TARGETS = ("kafka-cluster", "rusty-cluster", "redpanda-cluster", "redpanda-cluster-caching",
               "redpanda-cluster-no-flush",
               # Single nodes.
               "kafka", "rusty", "rusty-direct", "redpanda", "redpanda-no-flush")


class TidyKafkaNode(KafkaNode):
    # Kafka keeps deleted files for a minute, which would fill the disk. Rusty never does.
    more_settings = "log.segment.delete.delay.ms=1000\n"


class TidyKafkaCluster(KafkaCluster):
    node = TidyKafkaNode


class TidyKafka(Kafka):
    settings = Kafka.settings + TidyKafkaNode.more_settings


TIDY = {"kafka-cluster": TidyKafkaCluster, "kafka": TidyKafka}


def free():
    return shutil.disk_usage(Target.data_root).free


class TooSlow(RuntimeError):
    pass


def power_profile():
    """What the desktop's power setting changes. It can halve the speed of the processor."""
    return ", ".join(p.read_text().strip() for p in PROFILE if p.exists()) or "unknown"


def finished(work):
    """The result, once it is complete."""
    try:
        return json.loads((work / "result").read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return None


def written():
    """Bytes written so far to the drive with the data."""
    device = os.stat(Target.data_root).st_dev
    stat = Path(f"/sys/dev/block/{os.major(device)}:{os.minor(device)}/stat")
    # There is none for files in memory.
    return int(stat.read_text().split()[6]) * 512 if stat.exists() else 0


def measure(name, workload, keep, profile, segment_mb=64, minutes=1, client=None, **changes):
    """`client` are the CPUs and the memory for the load generator, and `changes` are to the workload."""
    if free() < 2 * KEEP_FREE:
        raise SystemExit(f"only {free() >> 30} GB of disk space free")
    cluster = {**ALL_TARGETS, **MORE_TARGETS, **TIDY}[name]()
    nodes = getattr(cluster, "nodes", [cluster])
    work = RUN / "omb" / name
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    (work / "driver.yaml").write_text(DRIVER.format(
        name=name, bootstrap=cluster.bootstrap, copies=len(nodes), min_copies=min(len(nodes), 2),
        segment_bytes=segment_mb * 2**20))
    settings = {"record_bytes": 1024, **WORKLOADS[workload], **changes}
    (work / "workload.yaml").write_text(WORKLOAD.format(
        name=workload, minutes=minutes, payload=PAYLOADS[settings["record_bytes"]], **settings))
    classes = [str(OMB / f"{m}/target/classes") for m in ("benchmark-framework", "driver-kafka", "driver-api")]
    libraries = [str(OMB / f"{m}/target/dependency/*") for m in ("benchmark-framework", "driver-kafka")]
    heap = "8G" if client else "4G"
    command = ["java", f"-Xms{heap}", f"-Xmx{heap}", "-XX:+UseG1GC", "-cp", ":".join(classes + libraries),
               "io.openmessaging.benchmark.Benchmark", "-d", str(work / "driver.yaml"),
               "-o", str(work / "result"), str(work / "workload.yaml")]
    cluster.start()
    try:
        _, cpu = cluster.usage()
        with open(work / "log", "w") as log:
            if client:
                process = Service(f"client-{name}", command, *client, log, dict(os.environ), OMB)
            else:
                process = subprocess.Popen(command, cwd=OMB, stdout=log, stderr=log, env=dict(os.environ))
            samples = []
            deadline = time.monotonic() + 360 + 60 * minutes
            try:
                # It never exits, as its Kafka driver leaves a thread behind.
                while not (r := finished(work)):
                    if process.poll() is not None:
                        raise RuntimeError(f"exit {process.returncode}, see {work}/log")
                    if (now := power_profile()) != profile:
                        raise SystemExit(f"power profile changed from {profile} to {now}")
                    if free() < KEEP_FREE:
                        raise RuntimeError("disk full")
                    if time.monotonic() > deadline:
                        raise TooSlow("too slow")
                    samples.append((time.monotonic(), cluster.usage()[1], usage(process.pid)[1], written()))
                    time.sleep(0.5)
                memory, total = cluster.usage()
            finally:
                process.kill()
                process.wait()
        shutil.copy(work / "result", keep)
    finally:
        cluster.stop()
        for node in nodes:
            shutil.rmtree(node.dir / "data", ignore_errors=True)
    mean = statistics.mean
    # Most of the measured time, but neither the warm-up nor the end.
    end = samples[-1][0] - 5
    window = [s for s in samples if end - 60 * minutes + 10 <= s[0] <= end]
    seconds, broker, load, drive = (b - a for a, b in zip(window[0], window[-1]))
    return {
        "published, 1000/s": mean(r["publishRate"]) / 1000,
        "consumed, 1000/s": mean(r["consumeRate"]) / 1000,
        "publish errors, 1/s": mean(r["publishErrorRate"]),
        "largest backlog, 1000": max(r["backlog"]) / 1000,
        "publish p50, ms": r["aggregatedPublishLatency50pct"],
        "publish p99, ms": r["aggregatedPublishLatency99pct"],
        "publish p99.9, ms": r["aggregatedPublishLatency999pct"],
        "end to end p50, ms": r["aggregatedEndToEndLatency50pct"],
        "end to end p99, ms": r["aggregatedEndToEndLatency99pct"],
        "end to end p99.9, ms": r["aggregatedEndToEndLatency999pct"],
        "peak memory, MiB": memory,
        "CPU, s": total - cpu,
        "CPUs of the broker": broker / seconds,
        "CPUs of the clients": load / seconds,
        "written to the drive, MB/s": drive / seconds / 1e6,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--target", choices=OMB_TARGETS, action="append")
    parser.add_argument("--workload", choices=WORKLOADS, action="append")
    parser.add_argument("--max-busy", type=float, default=0.25, help="CPU share other programs may use")
    parser.add_argument("--wait", type=float, default=0, help="minutes to wait for a quiet machine")
    parser.add_argument("--memory", help="limit for each node, page cache included, such as 4G")
    parser.add_argument("--segment-mb", type=int, default=64, help="size of segments; Kafka's default is 1024")
    parser.add_argument("--minutes", type=int, default=1, help="length of each run after a minute of warm-up")
    args = parser.parse_args()
    Target.memory = args.memory
    if not (OMB / "benchmark-framework/target/dependency").exists():
        raise SystemExit("run harness/setup-omb.sh first")
    names = args.target or list(OMB_TARGETS[:2])
    runs, failed = {}, 0
    kept = RUN / "omb-results" / time.strftime("%Y-%m-%d-%H%M")
    kept.mkdir(parents=True)
    profile = power_profile()
    print(f"raw results: {kept}\npower profile: {profile}", flush=True)
    for i in range(args.rounds):
        for workload in args.workload or WORKLOADS:
            for name in names if i % 2 == 0 else names[::-1]:
                busy = wait_until_quiet(args.max_busy, args.wait)
                try:
                    result = measure(name, workload, kept / f"{workload}-{name}-{i + 1}.json".replace(" ", "-"),
                                     profile, args.segment_mb, args.minutes)
                except RuntimeError as e:
                    failed += 1
                    print(f"round {i + 1}, {workload}, {name}: FAILED, {e}", flush=True)
                    continue
                runs.setdefault(workload, {}).setdefault(name, []).append(result)
                brief = ", ".join(f"{k} {v:.4g}" for k, v in result.items())
                print(f"round {i + 1}, {workload}, {name} (other programs: {busy:.0%} CPU): {brief}", flush=True)
    for workload, results in runs.items():
        names = list(results)
        print(f"\n{workload:24}" + "".join(f"{n:>28}" for n in names))
        for metric in results[names[0]][0]:
            values = [[r[metric] for r in results[n]] for n in names]
            cells = [f"{statistics.median(v):.4g} ({min(v):.4g}-{max(v):.4g})" for v in values]
            print(f"{metric:24}" + "".join(f"{c:>28}" for c in cells))
    if failed:
        raise SystemExit(f"{failed} measurements failed")


if __name__ == "__main__":
    main()

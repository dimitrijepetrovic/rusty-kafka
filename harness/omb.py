#!/usr/bin/env python3
"""Run OpenMessaging Benchmark against clusters of three nodes.

    harness/setup-omb.sh          # once: downloads and builds it
    harness/omb.py                # 3 rounds of each workload, about 45 minutes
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

from bench import wait_until_quiet
from targets import CLUSTERS, RUN, KafkaCluster, KafkaNode

OMB = RUN.parent / "omb"
KEEP_FREE = 12 * 2**30

DRIVER = """name: {name}
driverClass: io.openmessaging.benchmark.driver.kafka.KafkaBenchmarkDriver
replicationFactor: 3
topicConfig: |
  min.insync.replicas=2
  segment.bytes=67108864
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
messageSize: 1024
payloadFile: payload/payload-1Kb.data
subscriptionsPerTopic: 1
consumerPerSubscription: {clients}
producersPerTopic: {clients}
producerRate: {rate}
consumerBacklogSizeGB: 0
warmupDurationMinutes: 1
testDurationMinutes: 1
"""

# A rate of 0 lets the benchmark look for the highest one that consumers can follow.
WORKLOADS = {
    "light": dict(topics=1, partitions=16, clients=1, rate=10_000),
    "steady": dict(topics=1, partitions=16, clients=4, rate=50_000),
    "many partitions": dict(topics=10, partitions=30, clients=1, rate=50_000),
    "highest rate": dict(topics=1, partitions=16, clients=4, rate=0),
}


class TidyKafkaNode(KafkaNode):
    # Kafka keeps deleted files for a minute, which would fill the disk. Rusty never does.
    more_settings = "log.segment.delete.delay.ms=1000\n"


class TidyKafkaCluster(KafkaCluster):
    node = TidyKafkaNode


def free():
    return shutil.disk_usage(RUN).free


def measure(name, workload):
    if free() < 2 * KEEP_FREE:
        raise SystemExit(f"only {free() >> 30} GB of disk space free")
    cluster = TidyKafkaCluster() if name == "kafka-cluster" else CLUSTERS[name]()
    work = RUN / "omb" / name
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    (work / "driver.yaml").write_text(DRIVER.format(name=name, bootstrap=cluster.bootstrap))
    (work / "workload.yaml").write_text(WORKLOAD.format(name=workload, **WORKLOADS[workload]))
    classes = [str(OMB / f"{m}/target/classes") for m in ("benchmark-framework", "driver-kafka", "driver-api")]
    libraries = [str(OMB / f"{m}/target/dependency/*") for m in ("benchmark-framework", "driver-kafka")]
    command = ["java", "-Xms4G", "-Xmx4G", "-XX:+UseG1GC", "-cp", ":".join(classes + libraries),
               "io.openmessaging.benchmark.Benchmark", "-d", str(work / "driver.yaml"),
               "-o", str(work / "result"), str(work / "workload.yaml")]
    cluster.start()
    try:
        _, cpu = cluster.usage()
        with open(work / "log", "w") as log:
            process = subprocess.Popen(command, cwd=OMB, stdout=log, stderr=log, env=dict(os.environ))
            deadline = time.monotonic() + 420
            while process.poll() is None:
                full = free() < KEEP_FREE
                if full or time.monotonic() > deadline:
                    process.kill()
                    process.wait()
                    raise RuntimeError(f"{name}, {workload}: " + ("disk full" if full else "too slow"))
                time.sleep(0.5)
        results = list(work.glob("result*"))
        if process.returncode or not results:
            raise RuntimeError(f"{name}, {workload}: exit {process.returncode}, see {work}/log")
        r = json.loads(results[0].read_text())
        memory, total = cluster.usage()
    finally:
        cluster.stop()
        for node in cluster.nodes:
            shutil.rmtree(node.dir / "data", ignore_errors=True)
    mean = statistics.mean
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
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--target", choices=("kafka-cluster", "rusty-cluster"), action="append")
    parser.add_argument("--workload", choices=WORKLOADS, action="append")
    parser.add_argument("--max-busy", type=float, default=0.25, help="CPU share other programs may use")
    parser.add_argument("--wait", type=float, default=0, help="minutes to wait for a quiet machine")
    args = parser.parse_args()
    if not (OMB / "benchmark-framework/target/dependency").exists():
        raise SystemExit("run harness/setup-omb.sh first")
    names = args.target or ["kafka-cluster", "rusty-cluster"]
    runs = {}
    for i in range(args.rounds):
        for workload in args.workload or WORKLOADS:
            for name in names if i % 2 == 0 else names[::-1]:
                busy = wait_until_quiet(args.max_busy, args.wait)
                result = measure(name, workload)
                runs.setdefault(workload, {}).setdefault(name, []).append(result)
                brief = ", ".join(f"{k} {v:.4g}" for k, v in result.items())
                print(f"round {i + 1}, {workload}, {name} (other programs: {busy:.0%} CPU): {brief}", flush=True)
    for workload, results in runs.items():
        print(f"\n{workload:24}" + "".join(f"{n:>28}" for n in names))
        for metric in results[names[0]][0]:
            values = [[r[metric] for r in results[n]] for n in names]
            cells = [f"{statistics.median(v):.4g} ({min(v):.4g}-{max(v):.4g})" for v in values]
            print(f"{metric:24}" + "".join(f"{c:>28}" for c in cells))


if __name__ == "__main__":
    main()

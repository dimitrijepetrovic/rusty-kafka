#!/usr/bin/env python3
"""Kill the node that leads while Kafka's own producer writes, over and over.

    harness/failover.py                  # 5 rounds with SIGKILL
    harness/failover.py --rounds 20
    harness/failover.py --graceful       # with SIGTERM

Afterwards every record that the producer was told is safe must be there, exactly once
and at the offset that it was told.
"""

import argparse
import json
import re
import subprocess
import sys
import threading
import time

from targets import KAFKA, RustyCluster

TOPIC = "failover"
PARTITIONS = 3


def tool(name, *args, **kwargs):
    kwargs = {"capture_output": True, "text": True, "timeout": 60, **kwargs}
    return subprocess.run([str(KAFKA / "bin" / name), *args], **kwargs)


def describe(bootstrap):
    """Leader and nodes in sync of every partition."""
    out = tool("kafka-topics.sh", "--bootstrap-server", bootstrap, "--describe", "--topic", TOPIC).stdout
    found = re.findall(r"Partition: (\d+)\s+Leader: (\S+)\s+Replicas: \S+\s+Isr: (\S*)", out)
    return {int(p): (leader, set(isr.split(","))) for p, leader, isr in found}


def wait_for(what, check):
    deadline = time.monotonic() + 60
    while not (result := check()):
        if time.monotonic() > deadline:
            raise RuntimeError(f"{what}: not within 60 s")
    return result


def consume(bootstrap, partition, count):
    out = tool(
        "kafka-console-consumer.sh", "--bootstrap-server", bootstrap, "--topic", TOPIC,
        "--partition", str(partition), "--offset", "earliest", "--timeout-ms", "5000",
        "--formatter-property", "print.offset=true", "--max-messages", str(count + 1000),
    ).stdout
    return [(int(o), int(v)) for o, v in re.findall(r"^Offset:(\d+)\t(\d+)$", out, re.M)]


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--rate", type=int, default=2000, help="records per second")
    parser.add_argument("--graceful", action="store_true", help="stop nodes instead of killing them")
    args = parser.parse_args()

    cluster = RustyCluster()
    cluster.start()
    producer = None
    try:
        made = tool(
            "kafka-topics.sh", "--bootstrap-server", cluster.bootstrap,
            "--create", "--topic", TOPIC, "--partitions", str(PARTITIONS), "--replication-factor", "3",
        )
        assert made.returncode == 0, made.stdout + made.stderr
        acked, failed, times = {}, [], []
        # The tool switches retries off, unlike all normal producers.
        config = cluster.nodes[0].dir / "producer.properties"
        # With small batches it moves on to the next partition often enough to time pauses.
        config.write_text("retries=2147483647\nenable.idempotence=true\nbatch.size=500\n")
        producer = subprocess.Popen(
            [str(KAFKA / "bin/kafka-verifiable-producer.sh"), "--bootstrap-server", cluster.bootstrap,
             "--topic", TOPIC, "--throughput", str(args.rate), "--acks", "-1",
             "--command-config", str(config)],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
        )

        def collect():
            for line in producer.stdout:
                event = json.loads(line)
                if event["name"] == "producer_send_success":
                    acked[int(event["value"])] = (event["partition"], event["offset"])
                    times.append((time.monotonic(), event["partition"]))
                elif event["name"] == "producer_send_error":
                    failed.append(event)

        reader = threading.Thread(target=collect)
        reader.start()
        wait_for("first record", lambda: acked)
        pauses = []
        for round_ in range(args.rounds):
            state = wait_for(
                "everyone in sync",
                lambda: (s := describe(cluster.bootstrap))
                and all(len(isr) == 3 for _, isr in s.values()) and s,
            )
            partition = round_ % PARTITIONS
            leader = int(state[partition][0])
            node = cluster.nodes[leader - 1]
            before = time.monotonic()
            node.stop() if args.graceful else node.kill()
            # What the producer reports late can still be from before.
            wait_for("another leader", lambda: describe(cluster.bootstrap).get(partition, ("none",))[0]
                     not in ("none", str(leader)))
            led = time.monotonic()
            wait_for("records after that", lambda: any(t > led and p == partition for t, p in times[-2000:]))
            # The longest time without a record in that partition around the failure.
            own = [t for t, p in list(times) if p == partition and t > before - 1]
            pauses.append(max(b - a for a, b in zip(own, own[1:])))
            print(f"round {round_ + 1}: node {leader} gone, partition {partition} paused "
                  f"for {pauses[-1]:.2f} s, {len(acked)} records so far", flush=True)
            node.start(fresh=False)
        wait_for("everyone in sync", lambda: (s := describe(cluster.bootstrap))
                 and all(len(isr) == 3 for _, isr in s.values()))
        producer.terminate()
        producer.wait(60)
        reader.join()

        problems = len(failed)
        if failed:
            print(f"{len(failed)} records were refused, such as {failed[0]}")
        for partition in range(PARTITIONS):
            expected = {v: o for v, (p, o) in acked.items() if p == partition}
            found = consume(cluster.bootstrap, partition, len(expected))
            offsets = dict((v, o) for o, v in found)
            lost = [v for v, o in expected.items() if offsets.get(v) != o]
            twice = len(found) - len(offsets)
            order = [v for _, v in found] == sorted(offsets)
            gaps = [o for o, _ in found] != list(range(len(found)))
            print(f"partition {partition}: {len(expected)} confirmed, {len(found)} found, {len(lost)} lost, "
                  f"{twice} twice{'' if order else ', OUT OF ORDER'}{', GAPS' if gaps else ''}")
            problems += len(lost) + twice + (not order) + gaps
        print("no problems" if problems == 0 else f"{problems} PROBLEMS")
        return problems != 0
    finally:
        if producer and producer.poll() is None:
            producer.kill()
        cluster.kill()


if __name__ == "__main__":
    sys.exit(main())

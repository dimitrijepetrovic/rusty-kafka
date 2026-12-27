#!/usr/bin/env python3
"""Run the same black-box checks against Apache Kafka and rusty-kafka.

    harness/conformance.py                  # both brokers
    harness/conformance.py --target kafka   # validate the harness itself
    harness/conformance.py --target rusty-cluster   # three nodes of rusty-kafka
    harness/conformance.py -k offsets       # only cases whose name contains "offsets"

A case asserts what it expects and returns the behaviour it observed. It passes
only if the assertions hold; with several targets, the observations must also match.
"""

import argparse
import json
import re
import socket
import struct
import subprocess
import sys
import tempfile
import time
import traceback
from concurrent.futures import ThreadPoolExecutor

from targets import (
    ALL_TARGETS, KAFKA, ROOT, TARGETS, Cluster, RustyCluster, RustyNode, java, java_command, kcat,
)

CASES = []


def case(fn):
    CASES.append(fn)
    return fn


def case_for(kind):
    """A case that is left out for other targets."""
    def add(fn):
        fn.kind = kind
        return case(fn)
    return add


def ok(result):
    assert result.returncode == 0, f"exit {result.returncode}: {result.stderr[-1500:]}{result.stdout[-500:]}"
    return result.stdout


def topics(t, *args):
    return java("kafka-topics", "--bootstrap-server", t.bootstrap, *args)


def create(t, topic, partitions=1, **configs):
    extra = [x for k, v in configs.items() for x in ("--config", f"{k.replace('_', '.')}={v}")]
    ok(topics(t, "--create", "--topic", topic, "--partitions", partitions, *extra))


def produce(t, topic, lines, *args):
    result = java("kafka-console-producer", "--bootstrap-server", t.bootstrap,
                  "--topic", topic, *args, stdin="".join(l + "\n" for l in lines))
    ok(result)
    # The console producer exits 0 even when sends fail.
    assert "ERROR" not in result.stdout + result.stderr, result.stderr[-1500:]


def consume(t, topic, count, *args, partition=0, offset="earliest"):
    # --partition assigns directly, so no consumer group is involved.
    out = ok(java("kafka-console-consumer", "--bootstrap-server", t.bootstrap,
                  "--topic", topic, "--partition", partition, "--offset", offset,
                  "--max-messages", count, "--timeout-ms", 20000, *args))
    return out.splitlines()


def offsets(t, topic, when):
    return ok(java("kafka-get-offsets", "--bootstrap-server", t.bootstrap,
                   "--topic", topic, "--time", when)).split()


def exception(result):
    text = result.stdout + result.stderr
    found = re.search(r"(\w+Exception)", text)
    assert found, f"expected an exception, got: {text[-800:]}"
    return re.findall(r"errors\.(\w+Exception)", text)[:1] or [found[1]]


@case
def topic_create_list_describe(t):
    create(t, "t.describe", 3)
    listed = "t.describe" in ok(topics(t, "--list")).split()
    text = ok(topics(t, "--describe", "--topic", "t.describe"))
    assert listed
    assert "PartitionCount: 3" in text
    rows = re.findall(r"Partition: (\d+)\s+Leader: (\d+)\s+Replicas: (\S+)\s+Isr: (\S+)", text)
    assert len(rows) == 3
    # Clusters start with a random node, but give each one of them something to lead.
    leaders = [leader for _, leader, _, _ in rows]
    assert len(set(leaders)) == len(getattr(t, "nodes", [t])), rows
    return [(p, replicas.split(",").index(leader), sorted(replicas.split(",")), sorted(isr.split(",")))
            for p, leader, replicas, isr in rows]


@case
def topic_create_errors(t):
    create(t, "t.dup")
    return {
        "duplicate": exception(topics(t, "--create", "--topic", "t.dup")),
        "name": exception(topics(t, "--create", "--topic", "bad/name")),
        "replication": exception(topics(t, "--create", "--topic", "t.rf", "--replication-factor", 4)),
        "partitions": exception(topics(t, "--create", "--topic", "t.zero", "--partitions", 0)),
        "config": exception(topics(t, "--create", "--topic", "t.cfg", "--config", "max.message.bytes=-5")),
    }


@case
def topic_add_partitions(t):
    create(t, "t-grow", 1)
    produce(t, "t-grow", ["before"])
    ok(topics(t, "--alter", "--topic", "t-grow", "--partitions", 4))
    shrink = exception(topics(t, "--alter", "--topic", "t-grow", "--partitions", 2))
    ends = offsets(t, "t-grow", -1)
    assert len(ends) == 4 and ends[0] == "t-grow:0:1"
    return ends, shrink


@case
def topic_delete_and_recreate(t):
    create(t, "t-del")
    produce(t, "t-del", ["old"])
    ok(topics(t, "--delete", "--topic", "t-del"))
    assert "t-del" not in ok(topics(t, "--list")).split()
    create(t, "t-del")
    ends = offsets(t, "t-del", -1)
    assert ends == ["t-del:0:0"], ends
    return ends


@case
def roundtrip_java(t):
    create(t, "rt-java")
    lines = [f"h:{i}\tk{i}\tvalue {i} žćš" for i in range(200)]
    produce(t, "rt-java", lines, "--reader-property", "parse.key=true", "--reader-property", "parse.headers=true")
    got = consume(t, "rt-java", 200, "--formatter-property", "print.key=true",
                  "--formatter-property", "print.headers=true", "--formatter-property", "print.offset=true")
    assert got == [f"Offset:{i}\t{line}" for i, line in enumerate(lines)], got[:3]
    return got


def roundtrip_codec(t, codec):
    topic = f"rt-{codec}"
    lines = [f"compressible compressible {i}" for i in range(500)]
    create(t, topic)
    produce(t, topic, lines, "--compression-codec", codec)
    from_java = consume(t, topic, 500)
    from_kcat = ok(kcat(t, "-C", "-t", topic, "-p", 0, "-o", "beginning", "-e", "-q")).splitlines()
    assert from_java == lines and from_kcat == lines
    return len(from_kcat)


@case
def roundtrip_gzip(t):
    return roundtrip_codec(t, "gzip")


@case
def roundtrip_snappy(t):
    return roundtrip_codec(t, "snappy")


@case
def roundtrip_lz4(t):
    return roundtrip_codec(t, "lz4")


@case
def roundtrip_zstd(t):
    return roundtrip_codec(t, "zstd")


@case
def librdkafka_to_java(t):
    create(t, "rt-rdkafka")
    lines = [f"m{i}" for i in range(1000)]
    ok(kcat(t, "-P", "-t", "rt-rdkafka", "-p", 0, stdin="\n".join(lines) + "\n"))
    ok(kcat(t, "-P", "-t", "rt-rdkafka", "-p", 0, "-X", "enable.idempotence=true",
            stdin="\n".join(lines) + "\n"))
    got = consume(t, "rt-rdkafka", 2000)
    assert got == lines + lines
    return len(got)


@case
def keyed_partitioning_keeps_order(t):
    create(t, "keyed", 3)
    produce(t, "keyed", [f"k{i % 10}\t{i}" for i in range(3000)], "--reader-property", "parse.key=true")
    layout = []
    for p in range(3):
        out = ok(kcat(t, "-C", "-t", "keyed", "-p", p, "-o", "beginning", "-e", "-q", "-f", "%o %k %s\n"))
        rows = [r.split() for r in out.splitlines()]
        assert [int(r[0]) for r in rows] == list(range(len(rows)))
        by_key = {}
        for _, key, value in rows:
            assert int(value) > by_key.get(key, -1), "order lost"
            by_key[key] = int(value)
        layout.append((len(rows), sorted(by_key)))
    assert sum(n for n, _ in layout) == 3000
    return layout


@case
def fetch_from_offset(t):
    create(t, "seek")
    # Small batches, so the offset falls in the middle of the log and of a batch.
    ok(kcat(t, "-P", "-t", "seek", "-p", 0, "-X", "batch.num.messages=7",
            stdin="".join(f"{i}\n" for i in range(5000))))
    middle = consume(t, "seek", 3, offset=2503)
    tail = ok(kcat(t, "-C", "-t", "seek", "-p", 0, "-o", -2, "-e", "-q")).split()
    assert middle == ["2503", "2504", "2505"] and tail == ["4998", "4999"], (middle, tail)
    past = kcat(t, "-C", "-t", "seek", "-p", 0, "-o", 9999, "-e", "-X", "auto.offset.reset=error")
    assert "out of range" in past.stderr.lower(), past.stderr
    return middle, tail


@case
def offsets_by_time(t):
    create(t, "times")
    empty = [offsets(t, "times", w) for w in (-1, -2, -3)]
    produce(t, "times", ["a", "b", "c"])
    time.sleep(1.1)
    between = int(time.time() * 1000)
    time.sleep(0.1)
    produce(t, "times", ["d", "e"])
    found = {w: offsets(t, "times", w) for w in (-1, -2)}
    by_time = offsets(t, "times", between), offsets(t, "times", 1), offsets(t, "times", between + 3_600_000)
    assert found[-1] == ["times:0:5"] and found[-2] == ["times:0:0"]
    assert by_time[0] == ["times:0:3"] and by_time[1] == ["times:0:0"], by_time
    # -3 is the record with the highest timestamp; d and e may share one.
    newest = int(offsets(t, "times", -3)[0].rsplit(":", 1)[1])
    assert newest in (3, 4), newest
    return empty, found, by_time


@case
def auto_create_topic(t):
    ok(kcat(t, "-P", "-t", "auto-made", stdin="hello\n"))
    assert consume(t, "auto-made", 1) == ["hello"]
    return re.findall(r"PartitionCount: \d+", ok(topics(t, "--describe", "--topic", "auto-made")))


@case
def message_size_limit(t):
    create(t, "small", max_message_bytes=2000)
    ok(kcat(t, "-P", "-t", "small", "-p", 0, stdin="fits\n"))
    big = kcat(t, "-P", "-t", "small", "-p", 0, stdin="x" * 5000 + "\n")
    assert big.returncode != 0 or "failed" in big.stderr.lower(), big.stderr
    assert "too large" in big.stderr.lower(), big.stderr
    ends = offsets(t, "small", -1)
    assert ends == ["small:0:1"]
    return ends


@case
def idempotent_producer_load(t):
    create(t, "load", 4)
    ok(java("kafka-producer-perf-test", "--topic", "load", "--num-records", 200000,
            "--record-size", 100, "--throughput", -1, "--producer-props",
            f"bootstrap.servers={t.bootstrap}", "acks=all", "enable.idempotence=true"))
    total = sum(int(x.rsplit(":", 1)[1]) for x in offsets(t, "load", -1))
    assert total == 200000, total
    return total


def groups(t, *args):
    return java("kafka-consumer-groups", "--bootstrap-server", t.bootstrap, *args)


def group_consume(t, group, topic, count, *args):
    """Read `count` records as the only member of a group, then commit and leave."""
    return ok(java("kafka-console-consumer", "--bootstrap-server", t.bootstrap, "--topic", topic,
                   "--group", group, "--max-messages", count, "--timeout-ms", 20000, *args)).splitlines()


def group_offsets(t, group):
    """Partition -> (committed, end, lag), as the admin tool reports them."""
    text = ok(groups(t, "--describe", "--group", group))
    rows = re.findall(rf"^{re.escape(group)}\s+\S+\s+(\d+)\s+(\S+)\s+(\S+)\s+(\S+)", text, re.M)
    return {int(p): (at, end, lag) for p, at, end, lag in sorted(rows)}


def member_counts(t, group):
    """How many partitions each member has."""
    text = ok(groups(t, "--describe", "--group", group, "--members"))
    # The instance id column exists only if some member has one.
    return sorted(int(n) for n in re.findall(rf"^{re.escape(group)}\s.*\s(\d+)\s*$", text, re.M))


def until(check, seconds=60):
    """Wait until check() is true. Each check runs a tool, which paces the loop."""
    deadline = time.monotonic() + seconds
    while not check():
        assert time.monotonic() < deadline, f"still not true after {seconds}s"
        time.sleep(0.2)


class Consumer:
    """A console consumer that stays in its group until the end of the `with` block."""

    def __init__(self, t, group, topic, **configs):
        extra = [x for k, v in configs.items() for x in ("--command-property", f"{k.replace('_', '.')}={v}")]
        self.command, self.env = java_command("kafka-console-consumer", [
            "--bootstrap-server", t.bootstrap, "--topic", topic, "--group", group, "--from-beginning", *extra])

    def __enter__(self):
        self.out = tempfile.TemporaryFile("w+")
        self.proc = subprocess.Popen(self.command, env=self.env, stdout=self.out, stderr=subprocess.DEVNULL)
        return self

    def lines(self):
        self.out.seek(0)
        # The last one may be incomplete.
        return self.out.read().split("\n")[:-1]

    def quit(self):
        self.proc.terminate()
        self.proc.wait(30)

    def kill(self):
        self.proc.kill()
        self.proc.wait()

    def __exit__(self, *_):
        if self.proc.poll() is None:
            self.kill()
        self.out.close()


def features(address, version):
    """What a broker announces besides its APIs: the supported and the finalized features."""
    host, port = address.split(",")[0].split(":")
    body = struct.pack(">hhih", 18, version, 1, -1) + b"\0" + b"\2x\2y\0"
    with socket.create_connection((host, int(port)), 10) as s:
        s.sendall(struct.pack(">i", len(body)) + body)
        f = s.makefile("rb"); r = f.read(struct.unpack(">i", f.read(4))[0])
    at = 6
    def varint():
        nonlocal at
        value = shift = 0
        while True:
            b = r[at]; at += 1; value |= (b & 127) << shift; shift += 7
            if b < 128: return value
    n = varint() - 1; at += 7 * n + 4
    out = {}
    for _ in range(varint()):
        tag, size = varint(), varint(); end = at + size
        if tag in (0, 2):
            items = []
            for _ in range(varint() - 1):
                l = varint() - 1; name = r[at:at+l].decode(); at += l
                items.append((name, *struct.unpack(">hh", r[at:at+4]))); at += 5
            out[tag] = items
        at = end
    return out.get(0, []), out.get(2, [])


@case
def features_do_not_break_old_clients(t):
    """Java clients that ask with version 3 fail if a supported feature starts at level 0."""
    old, new = features(t.bootstrap, 3), features(t.bootstrap, 4)
    assert all(low > 0 for _, low, _ in old[0]), old
    # Kafka has some that do not matter here.
    return [[f for f in kind if f[0] == "transaction.version"] for kind in (*old, *new)]


@case
def group_resumes_where_it_stopped(t):
    create(t, "g-resume")
    lines = [f"m{i}" for i in range(20)]
    produce(t, "g-resume", lines)
    first = group_consume(t, "resume", "g-resume", 7, "--from-beginning")
    between = group_offsets(t, "resume")
    second = group_consume(t, "resume", "g-resume", 13)
    other = group_consume(t, "resume-other", "g-resume", 20, "--from-beginning")
    assert first + second == lines and other == lines, (first, second)
    assert between == {0: ("7", "20", "13")}, between
    return between, group_offsets(t, "resume")


@case
def group_librdkafka(t):
    create(t, "g-rdkafka", 3)
    lines = [f"m{i}" for i in range(300)]
    # All partitions need some, as the group commits nothing for empty ones, and the
    # Java client would then start at their end.
    for p in range(3):
        ok(kcat(t, "-P", "-t", "g-rdkafka", "-p", str(p), stdin="\n".join(lines[p::3]) + "\n"))
    args = ["-G", "rdkafka", "-X", "auto.offset.reset=earliest", "-q"]
    result = kcat(t, *args, "-e", "g-rdkafka")
    # Kafka says so for a moment after its start, and kcat gives up where others retry.
    while "Coordinator load in progress" in result.stderr:
        time.sleep(1)
        result = kcat(t, *args, "-e", "g-rdkafka")
    first = ok(result).split()
    assert sorted(first) == sorted(lines), len(first)
    produce(t, "g-rdkafka", ["one more"])
    # Offsets are shared with the Java client, in both directions.
    assert group_consume(t, "rdkafka", "g-rdkafka", 1) == ["one more"]
    produce(t, "g-rdkafka", ["and another"])
    assert ok(kcat(t, *args, "-e", "g-rdkafka")).splitlines() == ["and another"]
    lags = [lag for _, _, lag in group_offsets(t, "rdkafka").values()]
    assert set(lags) <= {"0", "-"}, lags
    return len(first)


def share_and_take_over(t, name, **configs):
    """Two members share the partitions; when one is killed, the other gets everything."""
    topic = f"g-{name}"
    create(t, topic, 4)
    lines = [f"k{i}\t{i}" for i in range(400)]
    with Consumer(t, name, topic, session_timeout_ms=6000, **configs) as a:
        until(lambda: member_counts(t, name) == [4])
        with Consumer(t, name, topic, session_timeout_ms=6000, **configs) as b:
            until(lambda: member_counts(t, name) == [2, 2])
            produce(t, topic, lines, "--reader-property", "parse.key=true")
            until(lambda: len(a.lines()) + len(b.lines()) >= 400)
            assert a.lines() and b.lines(), "one member got everything"
            assert sorted(map(int, a.lines() + b.lines())) == list(range(400))
            # Longer than the auto-commit interval of 5s, so that nothing is read twice.
            until(lambda: all(lag == "0" for _, _, lag in group_offsets(t, name).values()))
            b.kill()
            produce(t, topic, [f"k{i}\t{i + 400}" for i in range(400)], "--reader-property", "parse.key=true")
            until(lambda: len(set(a.lines()) | set(b.lines())) == 800)
            seen = a.lines() + b.lines()
            assert len(seen) == 800, f"{len(seen) - 800} records read twice"
        assert member_counts(t, name) == [4]
        busy = exception(groups(t, "--delete", "--group", name))
        a.quit()
    # Leaving is immediate, unlike being killed.
    state = ok(groups(t, "--describe", "--group", name, "--state"))
    assert "Empty" in state, state
    return busy


@case
def group_takeover_eager(t):
    return share_and_take_over(t, "eager")


@case
def group_takeover_cooperative(t):
    return share_and_take_over(
        t, "cooperative",
        partition_assignment_strategy="org.apache.kafka.clients.consumer.CooperativeStickyAssignor")


@case
def group_static_member_restarts(t):
    create(t, "g-static", 2)

    def members():
        """(member id, instance id, partitions), by instance id."""
        text = ok(groups(t, "--describe", "--group", "static", "--members"))
        rows = re.findall(r"^static\s+(\S+)\s+(\S+)\s+\S+\s+\S+\s+(\d+)", text, re.M)
        return sorted(rows, key=lambda row: row[1])

    with Consumer(t, "static", "g-static", group_instance_id="one") as a, \
            Consumer(t, "static", "g-static", group_instance_id="two") as b:
        until(lambda: [m[2] for m in members()] == ["1", "1"])
        before = members()
        b.quit()
        # Still a member, so its partition is kept for it.
        assert members() == before
        with Consumer(t, "static", "g-static", group_instance_id="two"):
            until(lambda: members() != before)
            after = members()
        assert [m[1:] for m in after] == [("one", "1"), ("two", "1")], after
        assert after[0] == before[0] and after[1][0] != before[1][0], (before, after)
        a.kill()
    removed = java("kafka-consumer-groups", "--bootstrap-server", t.bootstrap, "--list", "--state")
    return [m[1:] for m in after], re.findall(r"^static\s.*", ok(removed), re.M)


@case
def group_admin(t):
    create(t, "g-admin", 2)
    for p in range(2):
        ok(kcat(t, "-P", "-t", "g-admin", "-p", p, stdin="".join(f"{i}\n" for i in range(10))))
    group_consume(t, "admin", "g-admin", 20, "--from-beginning")
    listed = "admin" in ok(groups(t, "--list")).split()
    reset = ["--reset-offsets", "--group", "admin", "--topic"]
    ok(groups(t, *reset, "g-admin:1", "--to-offset", 4, "--execute"))
    moved = group_offsets(t, "admin")
    again = group_consume(t, "admin", "g-admin", 6)
    ok(groups(t, *reset, "g-admin", "--shift-by", -3, "--execute"))
    shifted = group_offsets(t, "admin")
    deletion = ok(groups(t, "--delete-offsets", "--group", "admin", "--topic", "g-admin:0"))
    remaining = group_offsets(t, "admin")
    assert listed
    assert moved == {0: ("10", "10", "0"), 1: ("4", "10", "6")}, moved
    assert again == [str(i) for i in range(4, 10)], again
    assert {p: at for p, (at, _, _) in shifted.items()} == {0: "7", 1: "7"}, shifted
    assert remaining == {1: ("7", "10", "3")}, remaining
    ok(groups(t, "--delete", "--group", "admin"))
    assert "admin" not in ok(groups(t, "--list")).split()
    missing = groups(t, "--describe", "--group", "admin")
    gone = groups(t, "--delete", "--group", "admin")
    return moved, shifted, deletion.split(), exception(missing), exception(gone)


def configs(t, topic, *args):
    return java("kafka-configs", "--bootstrap-server", t.bootstrap, "--entity-type", "topics",
                "--entity-name", topic, *args)


def alter(t, topic, *settings):
    return configs(t, topic, "--alter", "--add-config", ",".join(settings))


@case
def config_alter(t):
    create(t, "altered", retention_ms=1000000)
    shown = lambda: sorted(re.findall(r"^  (\S+=\S+)", ok(configs(t, "altered", "--describe")), re.M))
    before = shown()
    ok(alter(t, "altered", "segment.ms=5000", "cleanup.policy=[compact,delete]", "min.cleanable.dirty.ratio=0.25"))
    after = shown()
    ok(configs(t, "altered", "--alter", "--delete-config", "retention.ms,segment.ms"))
    reduced = shown()
    assert before == ["retention.ms=1000000"], before
    assert after == ["cleanup.policy=compact,delete", "min.cleanable.dirty.ratio=0.25",
                     "retention.ms=1000000", "segment.ms=5000"], after
    assert reduced == after[:2], reduced
    errors = [exception(alter(t, "altered", bad)) for bad in (
        "retention.ms=soon", "retention.ms=-2", "cleanup.policy=shred", "segment.bytes=1",
        "min.cleanable.dirty.ratio=1.5", "no.such.setting=1")]
    assert shown() == reduced
    return after, errors


@case
def config_defaults(t):
    """The values of all settings that this broker has, where nobody has set any."""
    create(t, "defaults")
    text = ok(configs(t, "defaults", "--describe", "--all"))
    names = ["cleanup.policy", "delete.retention.ms", "max.compaction.lag.ms", "max.message.bytes",
             "min.cleanable.dirty.ratio", "min.compaction.lag.ms", "retention.bytes", "retention.ms",
             "segment.bytes", "segment.ms"]
    values = {n: re.search(rf"^  {re.escape(n)}=(\S*)", text, re.M)[1] for n in names}
    assert values["retention.ms"] == "604800000", values
    return values


@case
def retention_by_time(t):
    create(t, "old", retention_ms=1000, segment_ms=100)
    produce(t, "old", [f"m{i}" for i in range(10)])
    until(lambda: offsets(t, "old", -2) == ["old:0:10"])
    ends = offsets(t, "old", -1)
    ok(alter(t, "old", "retention.ms=-1"))
    produce(t, "old", ["kept"])
    # Offset 3 is gone, so the consumer is sent to the earliest.
    got = ok(kcat(t, "-C", "-t", "old", "-p", 0, "-o", 3, "-X", "auto.offset.reset=earliest",
                  "-e", "-q", "-f", "%o %s\n")).splitlines()
    assert ends == ["old:0:10"] and got == ["10 kept"], (ends, got)
    return ends, got


@case
def retention_by_size(t):
    create(t, "big", retention_bytes=3200, segment_ms=100)
    for i in range(5):
        ok(kcat(t, "-P", "-t", "big", "-p", 0, stdin=str(i) * 1000 + "\n"))
        time.sleep(0.15)
    until(lambda: offsets(t, "big", -2) == ["big:0:2"])
    time.sleep(1.5)  # Several more checks, which must not delete any more.
    got = [line[:3] for line in consume(t, "big", 3)]
    assert got == ["222", "333", "444"], got
    return offsets(t, "big", -2), offsets(t, "big", -1)


def keyed(t, topic, *records):
    """Sends "key:value" records; no value makes a tombstone."""
    ok(kcat(t, "-P", "-t", topic, "-p", 0, "-K", ":", "-Z", stdin="".join(r + "\n" for r in records)))


def rows(t, topic, *args):
    return ok(kcat(t, "-C", "-t", topic, "-p", 0, "-o", "beginning", "-e", "-q",
                   "-f", "%o %k:%s\n", *args)).splitlines()


@case
def compaction(t):
    create(t, "compacted", cleanup_policy="compact", segment_ms=100, min_cleanable_dirty_ratio=0.01,
           delete_retention_ms=2000)
    keyed(t, "compacted", "a:1", "b:1", "a:2")
    keyed(t, "compacted", "c:1", "b:")
    keyed(t, "compacted", "end:0")
    until(lambda: rows(t, "compacted")[0] == "2 a:2")
    with_tombstone = rows(t, "compacted")
    # Tombstones go with the first compaction after their time is up.
    count = 0

    def tombstone_gone():
        nonlocal count
        count += 1
        keyed(t, "compacted", f"end:{count}")
        return not any(" b:" in row for row in rows(t, "compacted"))

    until(tombstone_gone)
    left = rows(t, "compacted")
    middle = ok(kcat(t, "-C", "-t", "compacted", "-p", 0, "-o", 1, "-c", 1, "-q", "-f", "%o %k:%s\n"))
    assert with_tombstone == ["2 a:2", "3 c:1", "4 b:", "5 end:0"], with_tombstone
    assert left[:2] == ["2 a:2", "3 c:1"] and left[-1] == f"{5 + count} end:{count}", left
    assert middle == "2 a:2\n", middle
    start = offsets(t, "compacted", -2)
    assert start == ["compacted:0:0"], start
    return with_tombstone, left[:2], middle, start


@case
def compacted_topics_need_keys(t):
    create(t, "keys-only", cleanup_policy="compact")
    refused = kcat(t, "-P", "-t", "keys-only", "-p", 0, stdin="no key\n")
    java_refused = java("kafka-console-producer", "--bootstrap-server", t.bootstrap,
                        "--topic", "keys-only", stdin="no key\n")
    keyed(t, "keys-only", "k:v")
    assert offsets(t, "keys-only", -1) == ["keys-only:0:1"]
    return re.findall(r"failed.*?: (Broker.*)", refused.stderr), exception(java_refused)


def txn(t, scenario, name=None):
    """Runs a scenario of Txn.java and returns what it reports, by line."""
    out = ok(subprocess.run(
        ["java", "-XX:TieredStopAtLevel=1", "-XX:+UseSerialGC", "-cp", f"{KAFKA}/libs/*",
         str(ROOT / "harness/Txn.java"), t.bootstrap, scenario, name or f"txn-{scenario}"],
        capture_output=True, text=True, timeout=150))
    # Which partition of its offsets topic Kafka lists here is an internal matter.
    out = re.sub(r"__consumer_offsets-\d+(, )?", "", out)
    assert "stuck" not in out, out
    # Such as what the client logs when it gives up.
    assert all(": " in line for line in out.splitlines()), out[:2000]
    return dict(line.split(": ", 1) for line in out.splitlines())


@case
def txn_visibility(t):
    seen = txn(t, "visibility")
    assert seen["open, committed"] == " | end 0", seen
    assert seen["open, uncommitted"] == "0=a 1=b | end 2", seen
    assert seen["last, committed"] == "0=a 1=b 5=d | end 7", seen
    return seen


@case
def txn_interleaved(t):
    seen = txn(t, "interleaved")
    assert seen["all done, committed"] == "1=b1 3=b2 5=b3 8=a3 | end 10", seen
    return seen


@case
def txn_fencing(t):
    return txn(t, "fencing")


@case
def txn_offsets(t):
    seen = txn(t, "offsets")
    assert (seen["aborted"], seen["committed"]) == ("null", "m2 3"), seen
    return seen


@case
def txn_times(t):
    return txn(t, "times")


@case
def txn_timeout(t):
    seen = txn(t, "timeout")
    assert seen["timed out, committed"] == " | end 2", seen
    return seen


@case
def txn_refusals(t):
    return txn(t, "refusals")


@case
def txn_many(t):
    seen = txn(t, "many")
    assert seen == {"failures": "[]", "records": "1782", "complete and in order": "true",
                    "aborted ones seen": "false"}, seen
    return seen


@case
def txn_compaction(t):
    return txn(t, "compaction")


@case
def txn_librdkafka(t):
    """kcat puts everything it sends into one transaction."""
    create(t, "txn-kcat", 2)
    lines = [f"m{i}" for i in range(5000)]
    for _ in range(2):
        ok(kcat(t, "-P", "-t", "txn-kcat", "-p", 0, "-X", "transactional.id=kcat",
                stdin="\n".join(lines) + "\n"))
    got = ok(kcat(t, "-C", "-t", "txn-kcat", "-p", 0, "-o", "beginning", "-e", "-q",
                  "-X", "isolation.level=read_committed")).splitlines()
    assert got == lines + lines, len(got)
    ends = offsets(t, "txn-kcat", -1)
    assert ends == ["txn-kcat:0:10002", "txn-kcat:1:0"], ends
    return ends


@case
def txn_tools(t):
    """Kafka's own tool for administrators."""
    create(t, "txn-tool")
    ok(kcat(t, "-P", "-t", "txn-tool", "-p", 0, "-X", "transactional.id=tool", stdin="x\n"))
    tool = lambda *args: ok(java("kafka-transactions", "--bootstrap-server", t.bootstrap, *args))
    listed = [r.split() for r in tool("list").splitlines() if r.startswith("tool ")]
    pattern = [r.split()[0] for r in tool("list", "--transactional-id-pattern", "to+l").splitlines()[1:]]
    described = dict(zip(*(r.split("\t") for r in tool("describe", "--transactional-id", "tool").splitlines())))
    producers = [r.split() for r in
                 tool("describe-producers", "--topic", "txn-tool", "--partition", "0").splitlines()]
    hanging = tool("find-hanging", "--broker-id", "1").splitlines()[1:]
    assert len(listed) == 1 and listed[0][-1] == "CompleteCommit", listed
    described = {k.strip(): v.strip() for k, v in described.items()}
    # Ids and times are different every time.
    described = {k: v for k, v in described.items() if k in ("TransactionalId", "ProducerEpoch", "TransactionState")}
    header, row = producers
    row = [v for k, v in zip(header, row) if k not in ("ProducerId", "LastTimestamp")]
    return pattern, described, row, hanging


@case
def zz_transaction_survives_kill(t):
    before = txn(t, "beforeCrash", "txn-crash")
    t.kill()
    t.start(fresh=False)
    after = txn(t, "afterCrash", "txn-crash")
    assert after["after, committed"] == "2=committed | end 4", after
    assert after["offset"] == "1", after
    return before, after


@case
def zz_compaction_survives_kill(t):
    """Killed at some point during repeated compaction, nothing current may be lost."""
    create(t, "c-crash", cleanup_policy="compact", segment_ms=1, min_cleanable_dirty_ratio=0.001)
    expected, sent = {}, 0
    for round in range(6):
        for _ in range(2):
            records = {f"k{i * (round + 1) % 5000}": f"{sent + i}" for i in range(20000)}
            keyed(t, "c-crash", *(f"{k}:{v}" for k, v in records.items()))
            expected |= records
            sent += len(records)
        time.sleep(0.2 * round)
        t.kill()
        t.start(fresh=False)
        got = dict(row.split(" ", 1)[1].split(":") for row in rows(t, "c-crash"))
        assert got == expected, f"round {round}: {len(got)} keys instead of {len(expected)}"
    keyed(t, "c-crash", "end:1")
    until(lambda: len(rows(t, "c-crash")) == len(expected) + 1)
    return offsets(t, "c-crash", -1) == [f"c-crash:0:{sent + 1}"]


@case
def zz_group_survives_broker_restart(t):
    """A running consumer carries on, and committed offsets are still there."""
    create(t, "g-crash", 2)
    lines = [f"m{i}" for i in range(100)]
    # Both partitions need some, or the first group may have no offset for one of them, and
    # would then start at its end.
    for p in range(2):
        ok(kcat(t, "-P", "-t", "g-crash", "-p", str(p), stdin="\n".join(lines[p::2]) + "\n"))
    group_consume(t, "stopped", "g-crash", 100, "--from-beginning")
    before = group_offsets(t, "stopped")
    with Consumer(t, "running", "g-crash", auto_commit_interval_ms=200) as c:
        until(lambda: len(c.lines()) == 100)
        until(lambda: all(lag == "0" for _, _, lag in group_offsets(t, "running").values()))
        t.kill()
        t.start(fresh=False)
        assert group_offsets(t, "stopped") == before
        ok(kcat(t, "-P", "-t", "g-crash", stdin="after 1\nafter 2\n"))
        until(lambda: len(c.lines()) >= 102)
        assert sorted(c.lines()) == sorted(lines + ["after 1", "after 2"])
    assert sorted(group_consume(t, "stopped", "g-crash", 2)) == ["after 1", "after 2"]
    return len(before)


@case
def zz_kill_and_restart(t):
    """Takes the broker down, so it runs alone. Acknowledged records must survive kill -9."""
    create(t, "crash", 2)
    lines = [f"m{i}" for i in range(20000)]
    for p in range(2):
        ok(kcat(t, "-P", "-t", "crash", "-p", p, "-X", "acks=all", stdin="\n".join(lines) + "\n"))
    describe = lambda: re.findall(r"TopicId: (\S+)", ok(topics(t, "--describe", "--topic", "crash")))
    before = describe()
    t.kill()
    t.start(fresh=False)
    for p in range(2):
        got = ok(kcat(t, "-C", "-t", "crash", "-p", p, "-o", "beginning", "-e", "-q")).splitlines()
        assert got == lines, f"partition {p}: {len(got)} records"
    assert describe() == before
    ok(kcat(t, "-P", "-t", "crash", "-p", 0, stdin="after\n"))
    ends = offsets(t, "crash", -1)
    assert ends == ["crash:0:20001", "crash:1:20000"], ends
    return ends


def placement(t, topic):
    """(leader, replicas, in sync) of each partition."""
    out = ok(topics(t, "--describe", "--topic", topic))
    rows = re.findall(r"Partition: \d+\s+Leader: (\S+)\s+Replicas: (\S+)\s+Isr: (\S*)", out)
    return [(leader, replicas, ",".join(sorted(isr.split(",")))) for leader, replicas, isr in rows]


def reassign(t, moves, action):
    """`moves` has the new replicas by topic and partition."""
    plan = {"version": 1, "partitions": [
        {"topic": topic, "partition": p, "replicas": replicas} for (topic, p), replicas in moves.items()]}
    with tempfile.NamedTemporaryFile("w", suffix=".json") as file:
        json.dump(plan, file)
        file.flush()
        return java("kafka-reassign-partitions", "--bootstrap-server", t.bootstrap,
                    "--reassignment-json-file", file.name, action)


def move(t, moves):
    ok(reassign(t, moves, "--execute"))
    until(lambda: "still in progress" not in ok(reassign(t, moves, "--verify")))


@case
def log_dirs(t):
    create(t, "dirs", 2)
    produce(t, "dirs", ["x" * 1000] * 20)
    out = ok(java("kafka-log-dirs", "--bootstrap-server", t.bootstrap, "--describe", "--topic-list", "dirs"))
    brokers = json.loads(out.splitlines()[-1])["brokers"]
    found = [(p["partition"], p["size"], p["offsetLag"], p["isFuture"])
             for b in brokers for d in b["logDirs"] for p in d["partitions"]]
    copies = len(found) // 2
    assert sum(size for _, size, _, _ in found) > 20_000 * copies, found
    return sorted((p, lag, future) for p, _, lag, future in found)


@case_for(Cluster)
def partitions_move(t):
    ok(topics(t, "--create", "--topic", "move", "--replica-assignment", "1:2,2:3"))
    produce(t, "move", [f"r{i}" for i in range(500)])
    ends = offsets(t, "move", -1)
    before = placement(t, "move")
    move(t, {("move", 0): [3, 1], ("move", 1): [1]})
    until(lambda: [p[1:] for p in placement(t, "move")] == [("3,1", "1,3"), ("1", "1")])
    assert offsets(t, "move", -1) == ends, ends
    lines = [l for p in (0, 1) for n in [int(ends[p].rsplit(":", 1)[1])] if n
             for l in consume(t, "move", n, partition=p)]
    assert sorted(lines) == sorted(f"r{i}" for i in range(500)), len(lines)
    unknown = reassign(t, {("move", 0): [1, 9]}, "--execute")
    assert unknown.returncode != 0 or "rror" in unknown.stdout + unknown.stderr, unknown
    return before, [p[1:] for p in placement(t, "move")]


@case_for(Cluster)
def zz_leadership_returns(t):
    ok(topics(t, "--create", "--topic", "lead", "--replica-assignment", "1:2:3"))
    first = t.nodes[0]
    first.kill()
    until(lambda: placement(t, "lead")[0][0] in ("2", "3"))
    first.start(fresh=False)
    until(lambda: placement(t, "lead")[0][2] == "1,2,3")
    moved = placement(t, "lead")[0][0]
    elect = ("--bootstrap-server", t.bootstrap, "--election-type", "preferred", "--topic", "lead", "--partition", 0)
    ok(java("kafka-leader-election", *elect))
    until(lambda: placement(t, "lead") == [("1", "1,2,3", "1,2,3")])
    again = ok(java("kafka-leader-election", *elect))
    return moved, placement(t, "lead"), again


@case_for(RustyCluster)
def zz_nodes_come_and_go(t):
    """Kafka needs other steps for this."""
    ok(topics(t, "--create", "--topic", "swap", "--replica-assignment", "1:2:3"))
    lines = [f"r{i}" for i in range(500)]
    produce(t, "swap", lines)
    third, fourth = t.nodes[2], RustyNode(4)
    unregister = lambda: java("kafka-cluster", "unregister", "--bootstrap-server", t.bootstrap, "--id", 3)
    everywhere = lambda: {name.split()[1]: None for name in ok(topics(t, "--describe")).splitlines()
                          if name.startswith("Topic:")}
    fourth.start()
    try:
        until(lambda: "(id: 4 " in java("kafka-broker-api-versions", "--bootstrap-server", t.bootstrap).stdout)
        refused = unregister()
        assert "Move them" in refused.stdout + refused.stderr, refused
        moves = {}
        for topic in everywhere():
            for p, row in enumerate(placement(t, topic)):
                replicas = [int(r) for r in row[1].split(",")]
                if 3 in replicas:
                    moves[topic, p] = [4 if r == 3 else r for r in replicas]
        move(t, moves)
        ok(unregister())
        assert third.proc.wait(30) != 0
        assert consume(t, "swap", 500) == lines
        # And back, with an empty disk.
        third.node_joins = True
        third.start()
        until(lambda: "(id: 3 " in java("kafka-broker-api-versions", "--bootstrap-server", t.bootstrap).stdout)
        move(t, {("swap", 0): [3, 1, 2]})
        until(lambda: placement(t, "swap")[0][2] == "1,2,3")
        return placement(t, "swap")[0][1:]
    finally:
        fourth.stop()


def attempt(name, target, fn):
    began = time.monotonic()
    try:
        result = ("ok", fn(target))
    except Exception as error:  # a failing case must not stop the others
        traceback.print_exc()
        result = ("FAIL", str(error))
    print(f"  {name:5} {result[0]:4} {fn.__name__} ({time.monotonic() - began:.1f}s)", flush=True)
    return result


def run(name, selected, workers):
    """Cases use their own topics, so they run concurrently, except those that kill the broker."""
    target = ALL_TARGETS[name]()
    selected = [c for c in selected if isinstance(target, getattr(c, "kind", object))]
    print(f"== {name}: started in {target.start():.2f}s", flush=True)
    try:
        shared = [c for c in selected if not c.__name__.startswith("zz_")]
        with ThreadPoolExecutor(workers) as pool:
            done = pool.map(lambda fn: (fn.__name__, attempt(name, target, fn)), shared)
            results = dict(done)
        for fn in selected:
            if fn not in shared:
                results[fn.__name__] = attempt(name, target, fn)
        return results
    finally:
        target.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", choices=ALL_TARGETS, action="append")
    parser.add_argument("-k", default="", help="only cases whose name contains this")
    parser.add_argument("--workers", type=int, default=8, help="concurrent cases per broker")
    args = parser.parse_args()
    selected = [c for c in CASES if args.k in c.__name__]
    if not selected:
        sys.exit("no case matches")
    names = args.target or list(TARGETS)
    with ThreadPoolExecutor(len(names)) as pool:
        results = dict(zip(names, pool.map(lambda n: run(n, selected, args.workers), names)))

    bad = sum(r[0] != "ok" for per in results.values() for r in per.values())
    # Replicas and the like depend on the number of nodes, so clusters have their own comparison.
    alone = [n for n in results if not issubclass(ALL_TARGETS[n], Cluster)]
    for alike in alone, [n for n in results if n not in alone]:
        for name in (fn.__name__ for fn in selected):
            seen = {n: results[n][name] for n in alike if name in results[n]}
            if all(s[0] == "ok" for s in seen.values()) and len({repr(s[1]) for s in seen.values()}) > 1:
                bad += 1
                print(f"DIFFERS {name}")
                for n, s in seen.items():
                    print(f"    {n}: {str(s[1])[:600]}")
    ran = ", ".join(f"{len(per)} on {name}" for name, per in results.items())
    print(f"cases: {ran}; {bad} problem(s)")
    sys.exit(bool(bad))


if __name__ == "__main__":
    main()

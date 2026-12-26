"""Start, stop and kill the brokers under test, and run client tools against them."""

import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

# So that `finally` also stops the brokers when a script is told to end.
signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))

ROOT = Path(__file__).resolve().parent.parent
KAFKA = ROOT / "build" / "kafka_2.13-4.4.0"
RUN = ROOT / "build" / "run"
KCAT_IMAGE = "edenhill/kcat:1.7.1"


class Target:
    # Start of the names of cases that make no sense here.
    not_applicable = ()
    name = ""
    port = 0

    def __init__(self):
        self.dir = RUN / self.name
        self.proc = None

    @property
    def bootstrap(self):
        return f"127.0.0.1:{self.port}"

    def prepare(self):
        """Hook: one-time setup of a fresh data directory."""

    def command(self):
        raise NotImplementedError

    def env(self):
        return dict(os.environ)

    def _port_open(self):
        with socket.socket() as s:
            s.settimeout(0.2)
            return s.connect_ex(("127.0.0.1", self.port)) == 0

    def launch(self, fresh=True):
        # Without this check a leftover broker would silently be tested instead.
        if self._port_open():
            raise RuntimeError(f"port {self.port} is already in use")
        if fresh:
            shutil.rmtree(self.dir, ignore_errors=True)
            self.dir.mkdir(parents=True)
            self.prepare()
        with open(self.dir / "broker.log", "ab") as log:
            self.began = time.monotonic()
            self.proc = subprocess.Popen(
                self.command(), stdout=log, stderr=log, env=self.env()
            )

    def wait(self):
        while not self._port_open():
            if self.proc.poll() is not None:
                raise RuntimeError(f"{self.name} exited; see {self.dir}/broker.log")
            if time.monotonic() - self.began > 120:
                self.kill()
                raise RuntimeError(f"{self.name} did not start within 120s")
            time.sleep(0.01)
        return time.monotonic() - self.began

    def start(self, fresh=True):
        self.launch(fresh)
        return self.wait()

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(60)
            except subprocess.TimeoutExpired:
                self.kill()
                raise RuntimeError(f"{self.name} ignored SIGTERM for 60s")
        self.proc = None

    def kill(self):
        if self.proc:
            self.proc.kill()
            self.proc.wait()
        self.proc = None

    def usage(self):
        """Peak RSS in MiB and CPU seconds used so far."""
        status = Path(f"/proc/{self.proc.pid}/status").read_text()
        hwm = next(l for l in status.splitlines() if l.startswith("VmHWM"))
        # After the last ')': the command name may itself contain spaces.
        stat = Path(f"/proc/{self.proc.pid}/stat").read_text().rsplit(")", 1)[1].split()
        ticks = int(stat[11]) + int(stat[12])
        return int(hwm.split()[1]) / 1024, ticks / os.sysconf("SC_CLK_TCK")


class Kafka(Target):
    name = "kafka"
    port = 19092

    def prepare(self):
        (self.dir / "server.properties").write_text(
            f"""process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=127.0.0.1:19093
listeners=PLAINTEXT://127.0.0.1:{self.port},CONTROLLER://127.0.0.1:19093
advertised.listeners=PLAINTEXT://127.0.0.1:{self.port},CONTROLLER://127.0.0.1:19093
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs={self.dir}/data
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
share.coordinator.state.topic.replication.factor=1
share.coordinator.state.topic.min.isr=1
group.initial.rebalance.delay.ms=0
log.initial.task.delay.ms=500
log.retention.check.interval.ms=500
log.cleaner.backoff.ms=500
"""
        )
        storage = str(KAFKA / "bin/kafka-storage.sh")
        env = self.env()
        uuid = subprocess.run(
            [storage, "random-uuid"], env=env, check=True, capture_output=True, text=True
        ).stdout.split()[-1]
        subprocess.run(
            [storage, "format", "--standalone", "-t", uuid,
             "-c", str(self.dir / "server.properties")],
            env=env, check=True, capture_output=True,
        )

    def command(self):
        return [str(KAFKA / "bin/kafka-server-start.sh"), str(self.dir / "server.properties")]

    def env(self):
        return dict(os.environ, LOG_DIR=str(self.dir / "logs"))


class Rusty(Target):
    name = "rusty"
    port = 19192

    def command(self):
        return [
            str(ROOT / "target/release/rusty-kafka"),
            "--data-dir", str(self.dir / "data"),
            "--listen", self.bootstrap,
            "--group-initial-rebalance-delay-ms", "0",
            "--retention-check-interval-ms", "500",
            "--compaction-check-interval-ms", "500",
        ]


class RustyNode(Rusty):
    def __init__(self, node):
        self.name = f"rusty-cluster/{node}"
        self.port = 19290 + node
        self.node = node
        super().__init__()

    def command(self):
        nodes = ",".join(f"{n}=127.0.0.1:{19390 + n}" for n in (1, 2, 3))
        return super().command() + [
            "--node-id", str(self.node), "--cluster", nodes,
            "--default-replication-factor", "3", "--min-insync-replicas", "2",
        ]


class RustyCluster:
    """Three nodes, each with a copy of everything. `kill` kills all of them."""

    name = "rusty-cluster"
    # Transactions are refused in a cluster until their state is replicated.
    not_applicable = ("txn_", "zz_transaction_")

    def __init__(self):
        self.nodes = [RustyNode(n) for n in (1, 2, 3)]
        self.bootstrap = ",".join(n.bootstrap for n in self.nodes)

    def start(self, fresh=True):
        # A node only serves clients once it has found a majority of the others.
        try:
            for node in self.nodes:
                node.launch(fresh)
            return max([node.wait() for node in self.nodes])
        except BaseException:
            self.kill()
            raise

    def stop(self):
        for node in self.nodes:
            node.stop()

    def kill(self):
        for node in self.nodes:
            node.kill()


TARGETS = {t.name: t for t in (Kafka, Rusty)}
# Only on request, as it has no counterpart to be compared with yet.
EXTRA_TARGETS = {RustyCluster.name: RustyCluster}


def java_command(tool, args, quick_start=True):
    """Command line and environment for one of Kafka's own tools.

    quick_start trades peak speed for JVM startup time. Turn it off when the
    tool's own throughput is being measured.
    """
    env = dict(os.environ, LOG_DIR=str(RUN / "tool-logs"))
    if quick_start:
        archive = RUN.parent / f"cds-{tool}.jsa"
        env["KAFKA_JVM_PERFORMANCE_OPTS"] = (
            "-XX:TieredStopAtLevel=1 -XX:+UseSerialGC -Xshare:auto -Xlog:cds=off -Xlog:cds+dynamic=off "
            f"-XX:+AutoCreateSharedArchive -XX:SharedArchiveFile={archive}"
        )
    return [str(KAFKA / f"bin/{tool}.sh"), *map(str, args)], env


def java(tool, *args, stdin=None, timeout=120, quick_start=True):
    """Run one of Kafka's own command-line tools to its end."""
    command, env = java_command(tool, args, quick_start)
    return subprocess.run(command, input=stdin, capture_output=True, text=True, timeout=timeout, env=env)


def kcat(target, *args, stdin=None, timeout=120):
    """Run kcat (librdkafka) in Docker on the host network."""
    return subprocess.run(
        ["docker", "run", "--rm", "-i", "--network", "host", KCAT_IMAGE,
         "-b", target.bootstrap, *map(str, args)],
        input=stdin, capture_output=True, text=True, timeout=timeout,
    )

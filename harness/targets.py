"""Start, stop and kill the brokers under test, and run client tools against them."""

import json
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
REDPANDA = ROOT / "build" / "redpanda-26.3.2"
RUN = ROOT / "build" / "run"
KCAT_IMAGE = "edenhill/kcat:1.7.1"


class Service:
    """A program in a systemd service of its own, limited to some CPUs and an amount of memory.

    CPUs are given as "0-7". AllowedCPUs= would be the stricter setting, but systemd only grants it to root and
    ignores it otherwise, without a word.
    """

    def __init__(self, name, command, cpus, memory, log, env=None, cwd=None):
        self.unit = f"rusty-kafka-bench-{name.replace('/', '-')}-{os.getpid()}.service"
        options = ["--user", "--wait", "--pipe", "--collect", "--quiet", "--expand-environment=no",
                   f"--unit={self.unit}", f"--working-directory={cwd or ROOT}",
                   "-p", f"CPUAffinity={cpus}", "-p", f"CPUQuota={100 * count(cpus)}%",
                   "-p", f"MemoryMax={memory}", "-p", "MemorySwapMax=0", "-p", "LimitNOFILE=524288",
                   # Java ends with 143 when it is told to stop.
                   "-p", "SuccessExitStatus=143"]
        # Services do not inherit the environment.
        for key, value in (env or {}).items():
            if key == "PATH" or os.environ.get(key) != value:
                options.append(f"--setenv={key}={value}")
        self.client = subprocess.Popen(["systemd-run", *options, *command], stdin=subprocess.DEVNULL,
                                       stdout=log, stderr=log)
        self.returncode = None
        deadline = time.monotonic() + 10
        while not (pid := int(self._show("MainPID") or 0)):
            if self.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError(f"{self.unit} did not start")
            time.sleep(0.01)
        self.pid = pid
        # At first the process belongs to systemd, which then limits it and starts the program.
        while not self._limited(cpus, memory):
            if self.poll() is not None or time.monotonic() > deadline:
                self.kill()
                self.wait()
                raise RuntimeError(f"{self.unit} is not limited as it should be")
            time.sleep(0.01)

    def _limited(self, cpus, memory):
        first, last = map(int, cpus.split("-"))
        group = Path("/sys/fs/cgroup" + self._show("ControlGroup"))
        try:
            return (os.sched_getaffinity(self.pid) == set(range(first, last + 1))
                    and int((group / "memory.max").read_text()) == size(memory)
                    and int((group / "memory.swap.max").read_text()) == 0)
        except (ProcessLookupError, FileNotFoundError, ValueError):
            return False

    def _show(self, what):
        return subprocess.run(["systemctl", "--user", "show", self.unit, "-p", what, "--value"],
                              capture_output=True, text=True).stdout.strip()

    def poll(self):
        self.returncode = self.client.poll()
        return self.returncode

    def wait(self, timeout=None):
        self.returncode = self.client.wait(timeout)
        return self.returncode

    def send_signal(self, number):
        subprocess.run(["systemctl", "--user", "kill", f"--signal={int(number)}", self.unit],
                       capture_output=True)

    def kill(self):
        self.send_signal(signal.SIGKILL)


def count(cpus):
    """How many CPUs there are in a range such as "0-7"."""
    first, last = map(int, cpus.split("-"))
    return last - first + 1


def size(memory):
    """In bytes, of one such as "16G"."""
    assert memory.endswith("G"), "give the memory in GB, such as 16G"
    return int(memory[:-1]) << 30


def usage(pid):
    """Peak RSS in MiB and CPU seconds used so far."""
    status = Path(f"/proc/{pid}/status").read_text()
    hwm = next(l for l in status.splitlines() if l.startswith("VmHWM"))
    # After the last ')': the command name may itself contain spaces.
    stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    ticks = int(stat[11]) + int(stat[12])
    return int(hwm.split()[1]) / 1024, ticks / os.sysconf("SC_CLK_TCK")


class Target:
    name = ""
    port = 0
    # Of each node, with its share of the page cache, such as "4G". None is without a limit.
    memory = None
    # Those of a single broker, such as "0-7". It is then also tuned to use all of them.
    cpus = None
    # Where the data goes. Files in memory count towards the limit of the broker, so it then gets `storage_memory`
    # in addition, such as "12G".
    data_root = RUN
    storage_memory = "0G"

    def __init__(self):
        self.dir = self.data_root / self.name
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
            limit = []
            if self.cpus:
                memory = f"{(size(self.memory) + size(self.storage_memory)) >> 30}G"
                self.proc = Service(self.name, self.command(), self.cpus, memory, log, self.env())
                return
            if self.memory:
                # Becomes the broker, so that the process id stays the same.
                limit = ["systemd-run", "--user", "--scope", "--quiet",
                         "-p", f"MemoryMax={self.memory}", "-p", "MemorySwapMax=0"]
            self.proc = subprocess.Popen(
                limit + self.command(), stdout=log, stderr=log, env=self.env()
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
        return usage(self.proc.pid)


class Kafka(Target):
    name = "kafka"
    port = 19092

    controller_port = 19093
    node = 1
    # A single node replicates nothing.
    settings = """controller.quorum.bootstrap.servers=127.0.0.1:19093
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
share.coordinator.state.topic.replication.factor=1
share.coordinator.state.topic.min.isr=1
"""
    # Says who takes part in Raft at first.
    format_options = ("--standalone",)

    def cluster_id(self):
        return self.storage("random-uuid").split()[-1]

    def storage(self, *args):
        command = [str(KAFKA / "bin/kafka-storage.sh"), *args]
        return subprocess.run(command, env=self.env(), check=True, capture_output=True, text=True).stdout

    def prepare(self):
        listeners = f"PLAINTEXT://127.0.0.1:{self.port},CONTROLLER://127.0.0.1:{self.controller_port}"
        (self.dir / "server.properties").write_text(
            f"""process.roles=broker,controller
node.id={self.node}
listeners={listeners}
advertised.listeners={listeners}
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs={self.dir}/data
group.initial.rebalance.delay.ms=0
log.initial.task.delay.ms=500
log.retention.check.interval.ms=500
log.cleaner.backoff.ms=500
{self.tuning()}{self.settings}"""
        )
        self.storage("format", *self.format_options, "-t", self.cluster_id(),
                     "-c", str(self.dir / "server.properties"))

    def tuning(self):
        # It has 3 network threads by default, however many CPUs there are.
        return f"num.network.threads={count(self.cpus)}\nnum.io.threads={count(self.cpus)}\n" if self.cpus else ""

    def command(self):
        return [str(KAFKA / "bin/kafka-server-start.sh"), str(self.dir / "server.properties")]

    def env(self):
        env = dict(os.environ, LOG_DIR=str(self.dir / "logs"))
        if self.cpus:
            # A quarter of the memory instead of 1 GB. The page cache gets the rest.
            heap = size(self.memory) >> 22
            env["KAFKA_HEAP_OPTS"] = f"-Xms{heap}M -Xmx{heap}M"
        return env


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


class DirectRusty(Rusty):
    name = "rusty-direct"
    port = 19193

    def command(self):
        return super().command() + ["--direct-io", "true"]


class RustyNode(Rusty):
    node_joins = False

    def __init__(self, node):
        self.name = f"rusty-cluster/{node}"
        self.port = 19290 + node
        self.node = node
        super().__init__()

    def command(self):
        nodes = ",".join(f"{n}=127.0.0.1:{19390 + n}" for n in sorted({1, 2, 3, self.node}))
        return super().command() + (["--join"] if self.node > 3 or self.node_joins else []) + [
            "--node-id", str(self.node), "--cluster", nodes,
            "--default-replication-factor", "3", "--min-insync-replicas", "2",
        ]


class KafkaNode(Kafka):
    ports = 19500
    controller_ports = 19600
    cluster = "kafka-cluster"
    more_settings = ""
    format_options = ()

    def __init__(self, node):
        self.name = f"{self.cluster}/{node}"
        self.port = self.ports + node
        self.controller_port = self.controller_ports + node
        self.node = node
        super().__init__()

    def cluster_id(self):
        return "MDEyMzQ1Njc4OWFiY2RlZg"

    @property
    def settings(self):
        voters = ",".join(f"{n}@127.0.0.1:{self.controller_ports + n}" for n in (1, 2, 3))
        return (f"controller.quorum.voters={voters}\ndefault.replication.factor=3\nmin.insync.replicas=2\n"
                + self.more_settings)


class ImpatientKafkaNode(KafkaNode):
    ports = 19700
    controller_ports = 19800
    cluster = "kafka-cluster-3s"
    more_settings = "broker.session.timeout.ms=3000\nbroker.heartbeat.interval.ms=500\n"


class RedpandaNode(Target):
    """From the files of its container image, so that memory and CPU are measured as for the others."""

    ports = 20190
    cluster = "redpanda-cluster"
    # By default, it flushes to the drive before it confirms a write. The others do not.
    write_caching = "false"
    options = ()
    others = (1, 2, 3)

    def __init__(self, node):
        self.name = f"{self.cluster}/{node}"
        self.port = self.ports + node
        self.node = node
        super().__init__()

    def prepare(self):
        (self.dir / "data").mkdir()
        seeds = [dict(host=dict(address="127.0.0.1", port=self.ports + 100 + n)) for n in self.others]
        config = dict(redpanda=dict(
            data_directory=str(self.dir / "data"),
            node_id=self.node,
            seed_servers=seeds,
            empty_seed_starts_cluster=False,
            # Would not start again after more kills than this in a row.
            crash_loop_limit=1000,
            rpc_server=dict(address="127.0.0.1", port=self.port + 100),
            advertised_rpc_api=dict(address="127.0.0.1", port=self.port + 100),
            kafka_api=[dict(address="127.0.0.1", port=self.port)],
            advertised_kafka_api=[dict(address="127.0.0.1", port=self.port)],
            admin=[dict(address="127.0.0.1", port=self.port + 200)],
        ))
        properties = dict(
            default_topic_replications=len(self.others),
            auto_create_topics_enabled=True,
            write_caching_default=self.write_caching,
            group_initial_rebalance_delay=0,
            log_compaction_interval_ms=500,
            # Otherwise it raises the `segment.ms` of topics to 10 minutes.
            log_segment_ms_min=1,
            enable_metrics_reporter=False,
        )
        # JSON is YAML, too.
        (self.dir / "redpanda.yaml").write_text(json.dumps(config))
        (self.dir / ".bootstrap.yaml").write_text(json.dumps(properties))

    def memory_options(self):
        if self.memory is None:
            return ["--memory", "4G"]
        # It keeps 1.5 GB for the system by default, but the limit is for the broker alone.
        return ["--memory", f"{(size(self.memory) >> 20) - 296}M", "--reserve-memory", "200M"]

    def cpu_options(self):
        if self.cpus:
            # Nobody else uses these, so its threads may spin, as it does by default.
            return ["--smp", str(count(self.cpus)), "--cpuset", self.cpus]
        # These are for three nodes and the clients on one machine.
        return ["--smp", "4", "--overprovisioned"]

    def command(self):
        lib = REDPANDA / "lib"
        return [
            str(lib / "ld.so"), "--library-path", str(lib), str(REDPANDA / "libexec/redpanda"),
            "--redpanda-cfg", str(self.dir / "redpanda.yaml"),
            # It would take all cores and all memory.
            *self.cpu_options(), *self.memory_options(), *self.options,
        ]


class CachingRedpandaNode(RedpandaNode):
    ports = 20590
    cluster = "redpanda-cluster-caching"
    write_caching = "true"


class FlushlessRedpandaNode(RedpandaNode):
    ports = 20990
    cluster = "redpanda-cluster-no-flush"
    options = ("--unsafe-bypass-fsync", "1")


class SingleRedpanda(RedpandaNode):
    ports = 21390
    cluster = "redpanda"
    others = (1,)

    def __init__(self):
        super().__init__(1)


class SingleFlushlessRedpanda(SingleRedpanda):
    ports = 21790
    cluster = "redpanda-no-flush"
    options = FlushlessRedpandaNode.options


class Cluster:
    """Three nodes, each with a copy of everything. `kill` kills all of them."""

    name = ""
    node = None

    def __init__(self):
        self.dir = RUN / self.name
        self.nodes = [self.node(n) for n in (1, 2, 3)]
        self.bootstrap = ",".join(n.bootstrap for n in self.nodes)

    def start(self, fresh=True):
        # A node may only serve clients once it has found a majority of the others.
        try:
            for node in self.nodes:
                node.launch(fresh)
            took = max([node.wait() for node in self.nodes])
            # New topics need all of them.
            deadline = time.monotonic() + 60
            while java("kafka-broker-api-versions", "--bootstrap-server", self.bootstrap).stdout.count("(id: ") < 3:
                if time.monotonic() > deadline:
                    raise RuntimeError(f"{self.name}: not all nodes have joined within 60s")
            return took
        except BaseException:
            self.kill()
            raise

    def stop(self):
        # At the same time, as the last ones of Kafka would wait for the others.
        for node in self.nodes:
            if node.proc:
                node.proc.send_signal(signal.SIGTERM)
        for node in self.nodes:
            node.stop()

    def kill(self):
        for node in self.nodes:
            node.kill()

    def usage(self):
        """Of all nodes together."""
        return tuple(map(sum, zip(*(node.usage() for node in self.nodes))))


class RustyCluster(Cluster):
    name = "rusty-cluster"
    node = RustyNode


class KafkaCluster(Cluster):
    name = "kafka-cluster"
    node = KafkaNode


class ImpatientKafkaCluster(Cluster):
    """Gives up on silent nodes after 3 seconds, as rusty does, and not 9."""

    name = "kafka-cluster-3s"
    node = ImpatientKafkaNode


class RedpandaCluster(Cluster):
    name = "redpanda-cluster"
    node = RedpandaNode


class CachingRedpandaCluster(Cluster):
    """Confirms writes before they are flushed, but still flushes all the time."""

    name = "redpanda-cluster-caching"
    node = CachingRedpandaNode


class FlushlessRedpandaCluster(Cluster):
    """Leaves flushing to the drive. Closest to Kafka and rusty, but not meant for production."""

    name = "redpanda-cluster-no-flush"
    node = FlushlessRedpandaNode


TARGETS = {t.name: t for t in (Kafka, Rusty)}
# Only for omb.py.
MORE_TARGETS = {"rusty-direct": DirectRusty, "redpanda": SingleRedpanda,
                "redpanda-no-flush": SingleFlushlessRedpanda}
CLUSTERS = {t.name: t for t in (KafkaCluster, ImpatientKafkaCluster, RustyCluster, RedpandaCluster,
                                  CachingRedpandaCluster, FlushlessRedpandaCluster)}
ALL_TARGETS = {**TARGETS, **CLUSTERS}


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

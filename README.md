# rusty-kafka

A message broker in Rust that speaks the Apache Kafka protocol, so existing Kafka clients work with it
unchanged. The log and its replication are written from scratch.

> **This is an experiment, focused on throughput and latency.** It explores how fast a broker for Kafka clients
> can be in Rust, and compares it with Apache Kafka and Redpanda: see
> [One broker at a time](#one-broker-at-a-time). It is not meant for production, or for data that you cannot
> afford to lose.

Status: a single node stores topics and serves producers, consumers and consumer groups, including
transactions. Several nodes can form a cluster that keeps all of that going when nodes fail: see
[Clusters](#clusters). As with Kafka, **records older than 7 days are deleted** unless the topic or
`--retention-ms` says otherwise. There is no authentication or encryption, so keep it on a trusted network.

## Run

    cargo run --release -- --data-dir /path/to/data

It listens on `127.0.0.1:9092`. Use `--listen` and `--advertise` for other machines, and `--help` for the
rest.

### In a container

    docker build -f deploy/docker/Dockerfile -t rusty-kafka:0.1.0 .
    docker run -v rusty-kafka:/data -p 127.0.0.1:9092:9092 rusty-kafka:0.1.0

The broker runs as user 65532, without a shell in the image. For clients on other machines, replace the flags at the
end: `rusty-kafka:0.1.0 --listen 0.0.0.0:9092 --advertise host1:9092`.

### On Kubernetes

    helm install my deploy/helm/rusty-kafka --set image.repository=... --set replicas=3
    helm upgrade my deploy/helm/rusty-kafka --reuse-values --set join=true     # once all are ready

This needs Kubernetes 1.31 or later. `replicas` is 1 by default, for a single node. `values.yaml` explains the rest.

- **Do not leave out the second step** for a cluster. With `join`, a node that loses its volume cannot vote again in
  decisions that it no longer knows. To replace such a node, see
  [below](#adding-removing-and-replacing-nodes).
- With `join`, the cluster grows by raising `replicas`. It cannot shrink, nor can a single node become a cluster.
- Each node gets a machine of its own, as they would compete for the drive otherwise.
- Only pods in the same namespace may connect, unless `networkPolicy.clientsFrom` says otherwise.
- Clients are sent to the names of the pods, which are only known within Kubernetes. Nothing is set up yet for clients
  outside of it.
- A pod gets a new address when it restarts, and Kubernetes' DNS can give out the old one for a while (30 seconds in
  the test). A single node is out of reach that long. In a cluster, the others take over.

## Clusters

    rusty-kafka --data-dir /path/to/data --node-id 1 --listen host1:9092 \
        --cluster 1=host1:9093,2=host2:9093,3=host3:9093 \
        --default-replication-factor 3 --min-insync-replicas 2

Start every node like this, with its own `--node-id`, `--listen` and data directory, but the same `--cluster`
list and the same defaults for topics. Nodes talk to each other on the addresses in the list, in a protocol
of their own. So they cannot join a cluster of Apache Kafka.

The nodes agree on topics, their settings, who has which partition, and producer ids through Raft. Any node
accepts any change, as long as a majority is running. A node starts serving clients once it has found a
majority.

Partitions are replicated as in Kafka. Each has a leader, and the other nodes copy from it. Those that keep
up are "in sync". Consumers only see what all nodes in sync have, and producers with `acks=all` only get
their confirmation then. When the leader fails, another node in sync takes over: after 0.2 to 0.3 seconds
if it was stopped in an orderly way, or 3 to 5 seconds if it was killed. A node that comes back drops
what the others do not have, copies what it missed, and counts as in sync again. **Both flags default to 1,
as in Kafka**: without them, new topics are on one node only, and are gone if its disk is lost.

Consumer groups and transactions are shared out between the nodes, by name. What a node must remember about
them goes into the topics `__consumer_offsets` and `__transaction_state`, which are replicated like all
others, on up to three nodes. The next leader reads them and goes on: members stay in their group, and a
transaction that was being committed or aborted is completed. As in Kafka, clients cannot write to these
topics, but what is in them is a format of its own.

After a failure, leaders return to the first node of each partition's list within five minutes
(`--leader-rebalance-interval-ms`), or at once with `kafka-leader-election.sh --election-type preferred`.
`kafka-reassign-partitions.sh` moves partitions to other nodes while they are used.

### Adding, removing and replacing nodes

To add a node, start it with an empty data directory, `--join`, and a `--cluster` list with itself and at
least one of the others. It first copies what the cluster has decided, then gets a vote. Partitions only go
there if you create or move them there.

To remove a node, move its partitions away with `kafka-reassign-partitions.sh`, and then run:

    kafka-cluster.sh unregister --bootstrap-server host1:9092 --id 3

The node learns this and ends. **If a node has lost its disk, do the same**, then start it with an empty data
directory and `--join`, and move the partitions back. Never start one of the first nodes with an empty data
directory and *without* `--join`: it would vote again in decisions that it no longer knows.

`--cluster` decides which nodes there are only when a cluster starts for the first time. After that, it only
says where to find them.

What a cluster cannot do yet:

- A partition with no node in sync left waits for one, however long that takes
  (`unclean.leader.election.enable` is not offered). If their disks are lost, its topic has to be deleted
  before the nodes can be removed.
- Moves run as fast as they can. `kafka-reassign-partitions.sh --throttle` is refused.
- A leader whose disk fails refuses requests, but does not hand over until it is stopped.
- As in Kafka, a confirmed record is in the memory of all nodes in sync, not necessarily on their disks. A
  power cut that hits all of them together, or within a few seconds, can lose it.
- The data directory of a single node cannot be turned into one of a cluster, or the reverse.
- The format of the files and of the protocol between nodes may change without a way to upgrade.

## Milestones

| | | |
|---|---|---|
| 0 | Harness that runs the same tests and benchmark against Apache Kafka and this broker | built |
| 1 | Topics, produce, fetch, on-disk log, crash recovery | built |
| 2 | Consumer groups and offsets | built |
| | Retention and compaction | built |
| 3 | Transactions | built |
| 4 | Replication and Raft-based metadata | built |

Connect, Streams, MirrorMaker and tiered storage are out of scope.

## Differences from Kafka

- These topic settings work as in Kafka: `cleanup.policy`, `retention.ms`, `retention.bytes`, `segment.ms`,
  `segment.bytes`, `max.message.bytes`, `min.insync.replicas`, `delete.retention.ms`, `min.cleanable.dirty.ratio`,
  `min.compaction.lag.ms` and `max.compaction.lag.ms`. All others are refused, not ignored. So are changes
  to settings of the broker, which are command line flags here.
- Records cannot be deleted on request (`kafka-delete-records`).
- As with Kafka's defaults, an acknowledged write has reached the operating system but not necessarily the
  disk. It survives a crash of the broker, not a power cut.
- `--direct-io true` writes and reads the log past the page cache. An acknowledged write is then with the
  drive, but may still be in the drive's own cache, so a power cut can lose it all the same. The newest
  records are kept in memory for consumers and followers that keep up, up to 128 MiB for all partitions
  together (more with over 2,000 of them). It was slower in the benchmark below, and is off by default.
- Batch headers and checksums are verified, but the records inside a batch only for
  compacted topics.
- Damage at the end of a log is cut off at startup. Damage in older data that was already synced stops
  the broker from starting, because cutting there would lose good data.
- Consumer groups use the "classic" protocol, the default of Kafka's Java client and of librdkafka. A
  client set to `group.protocol=consumer` is not supported, nor are share groups.
- Committed offsets survive a restart of the broker, but group membership does not. Consumers notice, join
  again and carry on from their last commit, so they may see records twice that they had not committed.
- Offsets and the state of transactions are kept in files of their own, not in `__consumer_offsets` and
  `__transaction_state` topics. So `kafka-transactions.sh describe` does not list the partition of
  `__consumer_offsets` that a transaction writes to.
- Transactions work with both the current protocol (`transaction.version` 2) and that of older clients.
  Not supported: aborting a hanging transaction by hand (`kafka-transactions.sh abort`), as the broker does
  that itself when it starts, and two-phase commit with other systems (KIP-939).
- Kafka's Java client 4.4.0 sometimes sends the request to commit before the records of the transaction. This
  broker refuses that, and the producer has to be restarted. It happened in about 1 of 50 runs of 300 short
  transactions each. Kafka refuses it too, but only once the previous transaction is complete, which takes it
  longer: it did not happen there in 213 runs.
- Fetch sessions are not offered, so consumers of very many partitions send larger requests.

## One broker at a time

The fairest of the comparisons here: one broker runs at a time, so none competes with another for the drive, and
each may use 4 GB of memory, page cache included (a hard limit without swap). OpenMessaging Benchmark, measured
on 2026-12-28 with little else running: 100,000 records/s of 1 KB on 16 partitions, `acks=all`. Publish latency,
median of 3 rounds (lowest to highest).

Segments of 1 GB, Kafka's default, and three minutes for each run:

| | Median | 99th percentile | 99.9th percentile | Peak memory | CPU time |
|---|---|---|---|---|---|
| Kafka 4.4.0 | 0.74 ms (0.74–0.74) | 1.4 ms (1.4–1.4) | 1.5 ms (1.5–1.5) | 1133 MiB | 261 s |
| rusty-kafka | 0.67 ms (0.67–0.67) | 1.3 ms (1.3–1.3) | 1.3 ms (1.3–1.3) | 30 MiB | 132 s |
| rusty-kafka, `--direct-io true` | 0.75 ms (0.75–0.75) | 1.4 ms (1.4–1.4) | 3.1 ms (3.0–3.4) | 139 MiB | 146 s |
| Redpanda 26.3.2, no flush | 0.94 ms (0.94–0.95) | 2.0 ms (2.0–2.0) | 7.1 ms (5.2–9.1) | 3034 MiB | 293 s |
| Redpanda 26.3.2, default | 115 ms (114–121) | 2458 ms (2298–2514) | 2861 ms (2835–2900) | 3059 MiB | 106 s |

Segments of 64 MB, and a minute for each run:

| | Median | 99th percentile | 99.9th percentile | Peak memory | CPU time |
|---|---|---|---|---|---|
| Kafka 4.4.0 | 0.74 ms (0.74–0.74) | 1.4 ms (1.4–1.4) | 1.6 ms (1.6–1.6) | 1142 MiB | 144 s |
| rusty-kafka | 0.67 ms (0.67–0.67) | 1.3 ms (1.3–1.3) | 1.3 ms (1.3–1.3) | 24 MiB | 66 s |
| rusty-kafka, `--direct-io true` | 0.75 ms (0.75–0.76) | 2.5 ms (2.5–2.6) | 6.0 ms (5.8–6.3) | 132 MiB | 72 s |
| Redpanda 26.3.2, no flush | 0.94 ms (0.93–0.95) | 2.0 ms (2.0–2.1) | 5.9 ms (5.5–10.6) | 3035 MiB | 151 s |
| Redpanda 26.3.2, default | 108 ms (105–117) | 2187 ms (1057–2485) | 2583 ms (1200–2934) | 3050 MiB | 57 s |

Peak memory is what the process holds itself, without page cache. Redpanda takes nearly all of its share at the
start. By default it also flushes before it confirms, which the others here do not: see
[Compared with Redpanda](#compared-with-redpanda).

With direct I/O, every write has to wait while the drive flushes. Finished segments are flushed, which happens
often with segments of 64 MB.

The processor (Core i9-12900H, a laptop's) ran with the `performance` power profile, and was at its limit of
temperature in all runs. With `balanced` everything takes longer: Kafka's 99.9th percentile was 4 ms then, and
that of rusty-kafka 1.8 ms. So `harness/omb.py` stops when the profile changes.

    harness/omb.py --memory 4G --workload fast --target kafka --target rusty --target rusty-direct \
        --target redpanda --target redpanda-no-flush
    # and again with --segment-mb 1024 --minutes 3

### Highest throughput

Measured on 2026-12-28 on the same machine, with the `performance` profile. The broker had 8 CPUs (4 fast cores)
and 16 GB of memory, page cache included, in a systemd service of its own, and the load generator the other 12
CPUs. Kafka got 8 network threads and a heap of 4 GB, and Redpanda a thread for each CPU. Records of 1 KB, 16
partitions, 8 producers and 8 consumers, `acks=all`, segments of 256 MB. "Highest rate" is the highest at which
producers and consumers followed for a minute, to within about 10%:

| | Highest rate | Kept up when run 3 times | 99th percentile then | Broker CPUs at 400 MB/s | at 800 MB/s |
|---|---|---|---|---|---|
| Kafka 4.4.0 | 1300 MB/s | 3 | 317–1579 ms | 1.7 | 2.7 |
| rusty-kafka | 1700 MB/s | 2 | 180–1043 ms | 0.8 | 1.2 |
| rusty-kafka, `--direct-io true` | 1500 MB/s | 3 | 276–341 ms | 0.9 | 1.5 |
| Redpanda 26.3.2, no flush | 1400 MB/s | 2 | 292–666 ms | spins | spins |
| Redpanda 26.3.2, default | 162 MB/s | 1 | 2234–4271 ms | spins | |

**This is mostly the limit of the drive, not of the brokers.** Kafka and rusty-kafka used only about 3 of their 8
CPUs at these rates, while the drive (a consumer NVMe, 95% full) took 1.3 to 1.7 GB/s with pauses in between.
The [next section](#highest-throughput-without-a-drive) is without it.
Results also vary too much between runs to rank the first four. At 400 MB/s all four had a 99th percentile below
6 ms; at 800 MB/s it was 40 ms to 1.6 s, in a single run each. The CPU time per record is the clearer difference.

    harness/throughput.py

### Highest throughput without a drive

The same with all data in `/dev/shm`, so this is about the software alone and not what a real system would reach.
Each broker got 12 GB for the data in addition to its 16 GB. Segments of 64 MB. Flushing does nothing there, so
Redpanda has no disadvantage by default. All kept up in 3 of 3 runs at their highest rate:

| | Highest rate, 8 CPUs | Highest rate, 4 CPUs | 99th percentile at 1600 MB/s, 8 CPUs | Broker CPUs for that | Peak memory |
|---|---|---|---|---|---|
| Kafka 4.4.0 | 1900 MB/s | 1700 MB/s | 15.6 ms | 5.1 | 3027 MiB |
| rusty-kafka | 2000 MB/s | 1900 MB/s | 1.6 ms | 3.1 | 519 MiB |
| Redpanda 26.3.2 | 1500 MB/s | 1200 MB/s | too much | | 9264 MiB |

With 8 CPUs, Kafka and rusty-kafka were held up by the load generator, which used 11 of its 12 CPUs: they had 3 to
4 to spare. So their limits are higher than this. With 4 CPUs (2 fast cores), and 16 for the load generator, Kafka
used 3.8 of them and rusty-kafka 3.6, which is closer to their own limits. Offered more than they could take, they
settled at about 1765 and 1930 MB/s, and Redpanda at about 1220. The 99th percentile at 1600 MB/s is of one run.
Redpanda is meant for one thread per core, and has two per core here.

    harness/throughput.py --in-memory --start 1600
    harness/throughput.py --in-memory --start 800 --cpus 0-3 --client-cpus 4-19

### Small records

Records of 100 bytes instead of 1 KB, again in `/dev/shm`, with 4 CPUs for the broker and 16 for the load generator.
Measured on 2026-12-28. Median of 3 runs at each broker's highest rate (lowest to highest):

| | Highest rate | Kept up | 99th percentile | Broker CPUs | Peak memory |
|---|---|---|---|---|---|
| Kafka 4.4.0 | 3.4 million/s | 3 of 3 | 10.5 ms (8.1–1019) | 1.8 (1.3–1.9) | 2988 MiB |
| rusty-kafka | 3.2 million/s | 3 of 3 | 2.0 ms (1.8–1068) | 0.8 (0.6–0.8) | 127 MiB |
| Redpanda 26.3.2 | 3.4 million/s | 1 of 3 | 1083 ms (8.2–1114) | 2.4 (2.3–3.7) | 7345 MiB |

**This does not show which broker is the fastest.** Offered more, all three settled at 3.1 to 3.5 million records/s,
without using all of their CPUs. So the load generator was most likely the limit. What it does show is that
rusty-kafka needs less than half of Kafka's CPU time for about the same number of records. Redpanda polls all the
time, so its CPU use cannot be compared. The rates are at the edge of what the setup can do: Kafka and rusty-kafka
also had one run each that kept up, but with a 99th percentile of about a second.

    harness/throughput.py --in-memory --record-bytes 100 --start 1600 --highest 25600 --cpus 0-3 --client-cpus 4-19

## Compared with Apache Kafka

The latencies in this section are of three nodes that share one drive and hold each other up there. For a single
broker they are much shorter: see [One broker at a time](#one-broker-at-a-time).

Measured on 2026-12-26 with Kafka 4.4.0. All nodes and clients shared one machine with 20 cores that also had
other work to do (9 to 16% CPU before each benchmark round). So the numbers are only good for comparison, and
say nothing about real networks or separate disks.

All 45 conformance cases for a single node give the same results on both, with one node and with three, except
that `txn_many` fails now and then, for the reason given above. So do
the two that need a cluster: leadership that returns, and partitions that move. Replacing nodes is only tested
here, as Kafka needs other steps for that.

Three nodes, three copies of everything, `acks=all`, median of 3 rounds (lowest to highest):

| | Kafka | rusty-kafka |
|---|---|---|
| Produce 1 KB records, MB/s | 159 (132–167) | 185 (181–195) |
| Produce 100 B records, MB/s | 85 (78–96) | 97 (92–99) |
| Latency at 20 MB/s, median | 2 ms (2–3) | 1 ms (1–1) |
| Latency at 20 MB/s, 99th percentile | 184 ms (170–1914) | 108 ms (58–116) |
| Consume 1 KB records, MB/s | 1103 (1096–1122) | 1200 (1135–1272) |
| Peak memory of all nodes | 3255 MiB | 49 MiB |
| CPU time of all nodes | 77 s | 34 s |

Kafka ran with its default heap of 1 GB per node; smaller ones were not tried. Memory is what the processes
hold themselves, without the page cache that both rely on by default.

Longest pause for clients when a node fails, over 6 rounds each:

| | Kafka | Kafka, 3 s timeout | rusty-kafka |
|---|---|---|---|
| Killed, producer | 10.6–12.0 s | 3.2–6.7 s | 3.1–4.7 s |
| Killed, copying with transactions | 9.6–12.7 s | 2.9–6.5 s | 2.9–4.2 s |
| Stopped in an orderly way, producer | 0.2–0.6 s | | 0.2–0.3 s |
| Stopped in an orderly way, copying | 0.3–0.9 s | | 0.1–0.9 s |

Most of the difference after a kill is a setting: Kafka gives up on a silent node after 9 seconds
(`broker.session.timeout.ms`), and this broker after 3. The shorter time is more easily mistaken about a node
that is only slow. Neither lost a confirmed record or had one twice.

[OpenMessaging Benchmark](https://openmessaging.cloud/docs/benchmarks/) as an independent check, measured on
2026-12-27 with producers and consumers at the same time, and little else running on the machine. Three nodes,
three copies, `acks=all`, 1 KB records, Kafka client 3.6.1, a minute for each run. Median of 3 rounds, or 5 with
300 partitions (lowest to highest):

| | Kafka | rusty-kafka | with `--direct-io true` |
|---|---|---|---|
| **50,000 records/s, 16 partitions**, publish latency, median | 3.6 ms (3.5–3.6) | 1.3 ms (1.2–1.3) | 1.6 ms (1.6–1.7) |
| 99th percentile | 10 ms (10–10) | 2.6 ms (2.5–227) | 53 ms (49–158) |
| 99.9th percentile | 15 ms (14–136) | 34 ms (10–751) | 127 ms (124–276) |
| **100,000 records/s, 16 partitions**, median | 3.5 ms (3.5–3.6) | 1.4 ms (1.4–1.4) | 2.1 ms (2.0–2.2) |
| 99th percentile | 11 ms (11–11) | 2.9 ms (2.7–2.9) | 83 ms (69–116) |
| 99.9th percentile | 15 ms (15–17) | 145 ms (6–265) | 188 ms (125–323) |
| **50,000 records/s, 300 partitions**, median | 12 ms (12–12) | 1.6 ms (1.6–1.7) | 8.5 ms (8.3–9.2) |
| 99th percentile | 19 ms (19–20) | 3.8 ms (3.4–16) | 52 ms (33–72) |
| 99.9th percentile | 33 ms (31–144) | 12 ms (8–233) | 105 ms (83–192) |
| Peak memory of all nodes, 100,000 records/s | 3428 MiB (3409–3449) | 146 MiB (125–158) | 734 MiB (607–947) |
| CPU time of all nodes, 100,000 records/s | 1089 s (1084–1092) | 623 s (620–633) | 628 s (604–652) |

So this broker is faster for nearly all records, but with 16 partitions its slowest one in a thousand takes
longer than Kafka's. All kept up with the rate.

The disk used here sometimes finishes no request at all, not even of other programs, for about 8 s. The cause
is not known. It did not happen during these measurements, but did once while a run was starting. Earlier on
the same day, with more running on the machine, 5 of 13 runs of this broker with 300 partitions had pauses of
8 to 28 s, and none of 8 of Kafka.

There is no result for the highest possible rate. The disk used here stops writing for seconds under that load,
with either broker, and the benchmark does not recover from that.

## Compared with Redpanda

Measured on 2026-12-27 in the same way, with three nodes on one drive and Redpanda 26.3.2, limited to 4 cores and 4 GB of memory per node.

By default, Redpanda confirms a write only once it is flushed to the drive. Kafka and this broker do not flush
before they confirm. For a like-for-like comparison, Redpanda ran here with `--unsafe-bypass-fsync 1`, which is
not meant for production, as a power cut can lose confirmed records. Median of 3 rounds (lowest to highest):

| | Kafka | rusty-kafka | Redpanda, no flush |
|---|---|---|---|
| **50,000 records/s, 16 partitions**, publish latency, median | 3.7 ms (3.7–3.7) | 1.3 ms (1.3–1.3) | 1.7 ms (1.7–1.7) |
| 99th percentile | 10 ms (10–10) | 2.6 ms (2.6–2.6) | 4.6 ms (4.4–4.9) |
| 99.9th percentile | 14 ms (14–16) | 213 ms (38–227) | 13 ms (9–16) |
| **100,000 records/s, 16 partitions**, median | 3.5 ms (3.5–3.6) | 1.4 ms (1.4–1.4) | 2.0 ms (2.0–2.1) |
| 99th percentile | 11 ms (11–11) | 3.0 ms (2.8–408) | 9.8 ms (9.7–18) |
| 99.9th percentile | 17 ms (15–85) | 760 ms (21–846) | 40 ms (28–91) |
| **50,000 records/s, 300 partitions**, median | 12 ms (12–13) | 1.6 ms (1.6–1.6) | 2.4 ms (2.4–2.8) |
| 99th percentile | 20 ms (20–22) | 3.6 ms (3.5–4.9) | 15 ms (14–8123) |
| 99.9th percentile | 34 ms (34–41) | 11 ms (8–194) | 31 ms (29–8834) |
| Peak memory of all nodes, 100,000 records/s | 3470 MiB | 384 MiB | 9924 MiB |
| CPU time of all nodes, 100,000 records/s | 1084 s | 592 s | 767 s |

Redpanda takes the memory it is given at the start and uses it as its cache. The other two use the page cache of
the system as well, which was not limited and is not counted. The disk stood still for 8 s in one of Redpanda's
runs with 300 partitions, as described above.

With flushing, Redpanda was far slower on this disk: at 50,000 records/s with 16 partitions, the median was
389 ms and the 99th percentile 3.0 s by default, and 26 ms and 2.2 s with `write_caching_default`. It is a
consumer drive that three nodes shared, and took about 9 ms for each flush. A server drive that is protected
against power cuts should do much better, so this says little about Redpanda elsewhere.

Of the 47 conformance cases for three nodes, 25 give the same results on Redpanda as on Kafka. Many cases check
exact behaviour, so the other 22 do not mean that applications break. For example, starting a transaction takes
up an offset, `kafka-leader-election.sh` and newer versions of some requests are not supported, and some settings
are accepted that Kafka refuses. Not every difference was looked into.

## Tests

    cargo test                       # parts by themselves, every API version over TCP, a cluster of three
    DIRECT_IO=1 cargo test --lib     # parts by themselves, with direct I/O
    harness/setup.sh                 # once: downloads Apache Kafka 4.4.0 and kcat into build/ and docker
    cargo build --release
    harness/conformance.py           # same cases against both brokers, results compared
    harness/conformance.py --target kafka-cluster --target rusty-cluster   # three nodes each
    harness/failover.py              # kills leading nodes while a producer writes, then looks for lost records
    harness/failover.py --copy       # the same with a consumer group that copies with transactions
    harness/failover.py --target kafka-cluster      # or kafka-cluster-3s, which gives up on nodes sooner
    harness/bench.py                 # throughput, latency, memory, CPU
    harness/bench.py --clusters      # the same with three nodes each
    harness/setup-omb.sh             # once: downloads and builds OpenMessaging Benchmark in build/
    harness/omb.py                   # runs it against both, with three nodes each
    harness/setup-redpanda.sh        # once: gets Redpanda into build/; then --target redpanda-cluster works
                                     # above, and in omb.py also redpanda-cluster-caching and -no-flush
                                     # and, for a single broker, redpanda and redpanda-no-flush

`tests/replication.rs` plays random histories of nodes with crashes, power cuts, delayed messages and
partitions that move, and checks that nothing confirmed changes or gets lost. `src/raft/tests.rs` does the
same for Raft, with nodes that are added, removed, and come back without their data.
`SEEDS=12000 cargo test --test replication` plays more of them than the usual 240; `FIRST_SEED` repeats a
particular one.

The harness needs Java, Docker and Python 3. The conformance cases drive the brokers from outside with
Kafka's own command line tools, with kcat, which uses librdkafka, and with `harness/Txn.java`, which runs
transactions through Kafka's Java client.

## Licence

MIT or Apache-2.0, at your option.

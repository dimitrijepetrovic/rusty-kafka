# rusty-kafka

A message broker in Rust that speaks the Apache Kafka protocol, so existing Kafka clients work with it
unchanged. It is a learning project: the log is written from scratch, and replication will be too.

Status: a single node stores topics and serves producers, consumers and consumer groups, including
transactions. Several nodes can form a cluster that shares out the partitions, but **there is no replication
yet**: see [Clusters](#clusters). As with Kafka, **records older than 7 days are deleted** unless the topic or `--retention-ms` says otherwise. There
is no authentication or encryption, so keep it on a trusted network.

## Run

    cargo run --release -- --data-dir /path/to/data

It listens on `127.0.0.1:9092`. Use `--listen` and `--advertise` for other machines, and `--help` for the
rest.

## Clusters

    rusty-kafka --data-dir /path/to/data --node-id 1 --listen host1:9092 \
        --cluster 1=host1:9093,2=host2:9093,3=host3:9093

Start every node like this, with its own `--node-id`, `--listen` and data directory, but the same `--cluster`
list and the same defaults for topics. Nodes talk to each other on the addresses in the list, in a protocol
of their own. So they cannot join a cluster of Apache Kafka.

The nodes agree on topics, their settings, who has which partition, and producer ids through Raft. Any node
accepts any change, as long as a majority is running. A node starts serving clients once it has found a
majority. What a cluster cannot do yet:

- Each partition is on one node only. While that node is down, the partition is unavailable, and **if its
  disk is lost, so is the data**.
- Nodes that are down are still listed as brokers, and new topics can be placed on them.
- Each consumer group belongs to one node, which keeps its offsets. While that node is down, the group
  stands still.
- Transactions are refused. Idempotent producers work.
- Nodes cannot be added or removed: the list must stay as it was when the cluster was created. A node that
  has lost its data directory must not be started again with an empty one, since it may have voted before.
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
| 4 | Replication and Raft-based metadata | in progress: a cluster shares its metadata through Raft; partitions, groups and transactions are not replicated yet |

Connect, Streams, MirrorMaker and tiered storage are out of scope.

## Differences from Kafka

- These topic settings work as in Kafka: `cleanup.policy`, `retention.ms`, `retention.bytes`, `segment.ms`,
  `segment.bytes`, `max.message.bytes`, `delete.retention.ms`, `min.cleanable.dirty.ratio`,
  `min.compaction.lag.ms` and `max.compaction.lag.ms`. All others are refused, not ignored. So are changes
  to settings of the broker, which are command line flags here.
- Records cannot be deleted on request (`kafka-delete-records`).
- As with Kafka's defaults, an acknowledged write has reached the operating system but not necessarily the
  disk. It survives a crash of the broker, not a power cut.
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
- Fetch sessions are not offered, so consumers of very many partitions send larger requests.

## Tests

    cargo test                       # parts by themselves, every API version over TCP, a cluster of three
    harness/setup.sh                 # once: downloads Apache Kafka 4.4.0 and kcat into build/ and docker
    cargo build --release
    harness/conformance.py           # same cases against both brokers, results compared
    harness/conformance.py --target rusty-cluster   # three nodes, without the transaction cases
    harness/bench.py                 # throughput, latency, memory, CPU

The harness needs Java, Docker and Python 3. The conformance cases drive the brokers from outside with
Kafka's own command line tools, with kcat, which uses librdkafka, and with `harness/Txn.java`, which runs
transactions through Kafka's Java client.

## Licence

MIT or Apache-2.0, at your option.

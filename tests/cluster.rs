//! Three nodes in one process, each with a runtime of its own so that it can be
//! killed together with everything it was doing.

mod common;

use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::*;
use kafka_protocol::ResponseError;
use kafka_protocol::messages::create_partitions_request::CreatePartitionsTopic;
use kafka_protocol::messages::create_topics_request::CreatableReplicaAssignment;
use kafka_protocol::messages::delete_topics_request::DeleteTopicState;
use kafka_protocol::messages::incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestGroup;
use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;
use kafka_protocol::messages::txn_offset_commit_request::{
    TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::Request;
use kafka_protocol::records::RecordBatchDecoder;
use rusty_kafka::catalog::Catalog;
use rusty_kafka::cluster::{Cluster, Config, Proposal};
use rusty_kafka::metadata::{Address, Metadata};
use rusty_kafka::raft::Raft;
use rusty_kafka::raft::store::Store;
use rusty_kafka::server;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::task::block_in_place;
use tokio::time::sleep;
use uuid::Uuid;

const OFFSETS: &str = "__consumer_offsets";
const PATIENCE: Duration = Duration::from_secs(30);

struct Nodes {
    addresses: BTreeMap<i32, String>,
    dir: TempDir,
    running: BTreeMap<i32, (Runtime, u16)>,
    /// Where to find the running ones, for tasks at work while that changes.
    ports: Ports,
}

type Ports = Arc<Mutex<BTreeMap<i32, u16>>>;

impl Nodes {
    async fn start() -> Self {
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let addresses = (1..).zip(listeners.iter().map(|l| l.local_addr().unwrap().to_string())).collect();
        drop(listeners);
        let mut nodes = Self {
            addresses,
            dir: tempfile::tempdir().unwrap(),
            running: BTreeMap::new(),
            ports: Ports::default(),
        };
        nodes.run(&[1, 2, 3]).await;
        nodes
    }

    fn dir(&self, id: i32) -> PathBuf {
        self.dir.path().join(id.to_string())
    }

    /// Starts nodes and waits until they accept clients.
    async fn run(&mut self, ids: &[i32]) {
        let mut starting = Vec::new();
        for id in ids {
            let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build();
            let runtime = runtime.unwrap();
            let node = run_node(*id, self.addresses.clone(), self.dir(*id));
            let (ready, port) = tokio::sync::oneshot::channel();
            runtime.spawn(async move { node(ready).await });
            starting.push((*id, runtime, port));
        }
        for (id, runtime, port) in starting {
            let port = tokio::time::timeout(PATIENCE, port).await.expect("node does not start").unwrap();
            self.running.insert(id, (runtime, port));
            self.ports.lock().unwrap().insert(id, port);
        }
    }

    fn kill(&mut self, id: i32) {
        let (runtime, _) = self.running.remove(&id).unwrap();
        self.ports.lock().unwrap().remove(&id);
        block_in_place(|| runtime.shutdown_timeout(Duration::from_secs(5)));
    }

    async fn client(&self, id: i32) -> Client {
        Client::connect(self.running[&id].1).await
    }

    async fn metadata(&self, id: i32) -> MetadataResponse {
        self.client(id).await.call(&MetadataRequest::default().with_topics(None), 12).await
    }

    /// Waits until all running nodes say the same and it is as expected.
    async fn agree(&self, expected: impl Fn(&MetadataResponse) -> bool) -> MetadataResponse {
        let start = Instant::now();
        loop {
            let mut answers = Vec::new();
            for id in self.running.keys() {
                answers.push(self.metadata(*id).await);
            }
            if expected(&answers[0]) && answers.iter().all(|a| *a == answers[0]) {
                return answers.remove(0);
            }
            assert!(start.elapsed() < PATIENCE, "no agreement: {answers:#?}");
            sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for Nodes {
    /// Dropping a runtime waits for it, which is not allowed here.
    fn drop(&mut self) {
        std::mem::take(&mut self.running)
            .into_values()
            .for_each(|(runtime, _)| runtime.shutdown_background());
    }
}

type Ready = tokio::sync::oneshot::Sender<u16>;

fn run_node(
    id: i32,
    nodes: BTreeMap<i32, String>,
    dir: PathBuf,
) -> impl FnOnce(Ready) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
    move |ready| {
        Box::pin(async move {
            // What was running here before may need a moment to let go.
            let listener = loop {
                match TcpListener::bind(&nodes[&id]).await {
                    Ok(listener) => break listener,
                    Err(_) => sleep(Duration::from_millis(20)).await,
                }
            };
            let catalog = loop {
                match Catalog::open_member(&dir, defaults(), id, nodes.keys().copied()) {
                    Ok(catalog) => break Arc::new(catalog),
                    Err(e) if format!("{e:#}").contains("in use") => sleep(Duration::from_millis(20)).await,
                    Err(e) => panic!("{e:#}"),
                }
            };
            let config = Config { id, nodes, tick: Duration::from_millis(20) };
            let cluster = Cluster::open(&dir, config, Arc::clone(&catalog)).unwrap();
            let calls = cluster.calls();
            tokio::spawn(async move { panic!("node {id} failed: {:#}", cluster.run(listener).await) });

            let clients = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = clients.local_addr().unwrap().port();
            catalog.join(Address { host: "127.0.0.1".into(), port }).await;
            let broker = broker(&dir, catalog, calls, id, port);
            ready.send(port).unwrap();
            server::serve(clients, broker).await;
        })
    }
}

fn topic<'a>(m: &'a MetadataResponse, wanted: &str) -> Option<&'a metadata_response::MetadataResponseTopic> {
    m.topics.iter().find(|t| t.name.as_ref() == Some(&name(wanted)))
}

fn leaders(m: &MetadataResponse, wanted: &str) -> Vec<i32> {
    topic(m, wanted).map(|t| t.partitions.iter().map(|p| p.leader_id.0).collect()).unwrap_or_default()
}

fn without_epochs(m: &MetadataResponse) -> Vec<metadata_response::MetadataResponseTopic> {
    let mut topics = m.topics.clone();
    topics.iter_mut().flat_map(|t| &mut t.partitions).for_each(|p| p.leader_epoch = 0);
    topics
}

/// The first partition of a topic, if it has a leader: that leader and the number of nodes in sync.
fn state(m: &MetadataResponse, wanted: &str) -> Option<(i32, usize)> {
    let p = &topic(m, wanted)?.partitions[0];
    (p.error_code == 0).then_some((p.leader_id.0, p.isr_nodes.len()))
}

async fn try_create(c: &mut Client, request: &CreateTopicsRequest) -> i16 {
    c.call(&request.clone().with_timeout_ms(10_000), 7).await.topics[0].error_code
}

async fn write(c: &mut Client, topic: &str, partition: i32, value: &str) -> i16 {
    let mut request = produce(topic, Uuid::nil(), 9, batch(value));
    request.topic_data[0].partition_data[0].index = partition;
    c.call(&request, 9).await.responses[0].partition_responses[0].error_code
}

/// Number of bytes, or an error.
async fn read(c: &mut Client, topic: &str, partition: i32) -> Result<usize, i16> {
    let mut request = fetch(topic, Uuid::nil(), 12, 0);
    request.topics[0].partitions[0].partition = partition;
    let response = c.call(&request, 12).await;
    let p = &response.responses[0].partitions[0];
    if p.error_code == 0 { Ok(p.records.as_ref().map_or(0, |r| r.len())) } else { Err(p.error_code) }
}

/// All records that consumers may see in the first partition.
async fn read_all(c: &mut Client, topic: &str) -> Vec<String> {
    let mut values = Vec::new();
    loop {
        let mut request = fetch(topic, Uuid::nil(), 12, values.len() as i64);
        request.max_wait_ms = 100;
        let mut response = c.call(&request, 12).await;
        let p = &mut response.responses[0].partitions[0];
        assert_eq!(p.error_code, 0);
        let mut records = p.records.take().unwrap_or_default();
        if records.is_empty() {
            return values;
        }
        for r in RecordBatchDecoder::decode_all(&mut records).unwrap().into_iter().flat_map(|s| s.records) {
            assert_eq!(r.offset, values.len() as i64);
            values.push(String::from_utf8(r.value.unwrap().to_vec()).unwrap());
        }
    }
}

async fn set_retention(c: &mut Client, topic: &str, value: &str) -> i16 {
    set_config(c, topic, "retention.ms", value).await
}

async fn set_config(c: &mut Client, topic: &str, key: &str, value: &str) -> i16 {
    let config = AlterableConfig::default().with_name(s(key)).with_value(Some(s(value)));
    let resource = AlterConfigsResource::default()
        .with_resource_type(2)
        .with_resource_name(s(topic))
        .with_configs(vec![config]);
    let request = IncrementalAlterConfigsRequest::default().with_resources(vec![resource]);
    c.call(&request, 1).await.responses[0].error_code
}

#[tokio::test(flavor = "multi_thread")]
async fn any_node_can_change_what_all_nodes_know() {
    let nodes = Nodes::start().await;
    let m = nodes.agree(|m| m.brokers.len() == 3).await;
    assert!(!m.cluster_id.unwrap().is_empty());
    let mut clients = Vec::new();
    for id in 1..=3 {
        clients.push(nodes.client(id).await);
    }

    // Whoever is asked must know about the change afterwards.
    for (i, c) in clients.iter_mut().enumerate() {
        let topic_name = format!("t{i}");
        assert_eq!(try_create(c, &creation(&topic_name, 6)).await, 0);
        let m = nodes.metadata(i as i32 + 1).await;
        let mut sorted = leaders(&m, &topic_name);
        sorted.sort_unstable();
        assert_eq!(sorted, [1, 1, 2, 2, 3, 3]);
    }

    // Data goes to the node that has the partition, and to no other.
    let m = nodes.agree(|m| m.topics.len() == 3).await;
    for (partition, leader) in (0..).zip(leaders(&m, "t0")) {
        for (id, c) in (1..).zip(&mut clients) {
            let expected = if id == leader { 0 } else { ResponseError::NotLeaderOrFollower.code() };
            assert_eq!(write(c, "t0", partition, "x").await, expected);
            let expected = if id == leader { Ok(batch("x").len()) } else { Err(expected) };
            assert_eq!(read(c, "t0", partition).await, expected);
        }
        assert_eq!(write(&mut clients[0], "t0", 6, "x").await, ResponseError::UnknownTopicOrPartition.code());
    }

    // Only one of several can win.
    let [a, b, c] = &mut clients[..] else { unreachable!() };
    let request = creation("contested", 1);
    let codes = tokio::join!(try_create(a, &request), try_create(b, &request), try_create(c, &request));
    let mut codes = [codes.0, codes.1, codes.2];
    codes.sort_unstable();
    let taken = ResponseError::TopicAlreadyExists.code();
    assert_eq!(codes, [0, taken, taken]);

    // All changes reach the other nodes.
    let mut chosen = creation("chosen", -1);
    let assign = |partition, node| {
        CreatableReplicaAssignment::default()
            .with_partition_index(partition)
            .with_broker_ids(vec![BrokerId(node)])
    };
    chosen.topics[0].replication_factor = -1;
    chosen.topics[0].assignments = vec![assign(1, 2), assign(0, 3)];
    assert_eq!(try_create(a, &chosen).await, 0);
    let more = CreatePartitionsTopic::default().with_name(name("t0")).with_count(7);
    let response = b.call(&CreatePartitionsRequest::default().with_topics(vec![more]), 3).await;
    assert_eq!(response.results[0].error_code, 0);
    assert_eq!(set_retention(b, "t0", "123456").await, 0);
    let gone = DeleteTopicState::default().with_name(Some(name("t1")));
    let response = c.call(&DeleteTopicsRequest::default().with_topics(vec![gone]), 6).await;
    assert_eq!(response.responses[0].error_code, 0);
    let m = nodes
        .agree(|m| topic(m, "t1").is_none() && leaders(m, "t0").len() == 7 && leaders(m, "chosen") == [3, 2])
        .await;
    let new = leaders(&m, "t0")[6];
    assert_eq!(write(&mut nodes.client(new).await, "t0", 6, "x").await, 0);

    // Two nodes must never hand out the same producer id.
    let mut ids = HashSet::new();
    for id in [1, 2, 3, 1, 2, 3] {
        let request = InitProducerIdRequest::default().with_transactional_id(None);
        let response = nodes.client(id).await.call(&request, 4).await;
        assert_eq!(response.error_code, 0);
        assert!(ids.insert(response.producer_id.0));
    }

    // The first question for a coordinator creates its topic, which is not for others to change.
    let find = |group: &str| FindCoordinatorRequest::default().with_coordinator_keys(vec![s(group)]);
    let first = nodes.client(1).await.call(&find("g"), 4).await;
    assert!([0, ResponseError::CoordinatorNotAvailable.code()].contains(&first.coordinators[0].error_code));
    let ready = |m: &MetadataResponse| {
        let leaders = leaders(m, OFFSETS);
        !leaders.is_empty() && !leaders.contains(&-1)
    };
    let m = nodes.agree(ready).await;
    assert!(topic(&m, OFFSETS).unwrap().is_internal);
    assert_eq!(topic(&m, OFFSETS).unwrap().partitions[0].replica_nodes.len(), 3);
    let mut c = nodes.client(leaders(&m, OFFSETS)[0]).await;
    let refused = ResponseError::InvalidTopicException.code();
    assert_eq!(write(&mut c, OFFSETS, 0, "x").await, refused);
    assert_eq!(set_retention(&mut c, OFFSETS, "1").await, refused);
    assert_eq!(try_create(&mut c, &creation("__transaction_state", 1)).await, refused);
    let request = DeleteTopicsRequest::default().with_topic_names(vec![name(OFFSETS)]);
    assert_eq!(c.call(&request, 5).await.responses[0].error_code, refused);

    // All nodes must send a consumer group to the same place.
    let mut used = HashSet::new();
    for i in 0..20 {
        let request = find(&format!("g{i}"));
        let mut answers = HashSet::new();
        for id in 1..=3 {
            let response = nodes.client(id).await.call(&request, 4).await;
            let found = &response.coordinators[0];
            assert_eq!(found.error_code, 0);
            assert_eq!(found.port, i32::from(nodes.running[&found.node_id.0].1));
            answers.insert(found.node_id.0);
        }
        assert_eq!(answers.len(), 1);
        used.extend(answers);
    }
    assert_eq!(used.len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_majority_carries_on_and_the_others_catch_up() {
    let mut nodes = Nodes::start().await;
    let m = nodes.agree(|m| m.brokers.len() == 3 && m.controller_id.0 > 0).await;
    let leader = m.controller_id.0;
    let others: Vec<_> = (1..=3).filter(|id| *id != leader).collect();
    assert_eq!(try_create(&mut nodes.client(leader).await, &creation("before", 3)).await, 0);
    let m = nodes.agree(|m| topic(m, "before").is_some()).await;
    let partition = leaders(&m, "before").iter().position(|l| *l == leader).unwrap() as i32;
    assert_eq!(write(&mut nodes.client(leader).await, "before", partition, "x").await, 0);

    nodes.kill(leader);
    let mut c = nodes.client(others[0]).await;
    assert_eq!(try_create(&mut c, &creation("after", 3)).await, 0);
    let gone = DeleteTopicState::default().with_name(Some(name("after")));
    c.call(&DeleteTopicsRequest::default().with_topics(vec![gone]), 6).await;
    assert_eq!(try_create(&mut c, &creation("after", 6)).await, 0);
    // So many that the entries are not available one by one any more.
    for i in 0..120 {
        assert_eq!(set_retention(&mut c, "before", &(1_000_000 + i).to_string()).await, 0);
    }
    nodes.run(&[leader]).await;
    let same = |m: &MetadataResponse| {
        leaders(m, "after").len() == 6 && m.controller_id.0 > 0 && m.brokers.len() == 3
    };
    let m = nodes.agree(same).await;
    let mut c = nodes.client(leader).await;
    assert_eq!(read(&mut c, "before", partition).await, Ok(batch("x").len()));
    let own = leaders(&m, "after").iter().position(|l| *l == leader).unwrap() as i32;
    assert_eq!(write(&mut c, "after", own, "x").await, 0);

    // Everything is there again after all have been down.
    (1..=3).for_each(|id| nodes.kill(id));
    for id in 1..=3 {
        // Without snapshots, the files would only ever grow.
        let (_, saved) = Store::open::<Proposal, Metadata>(&nodes.dir(id)).unwrap();
        let snapshot = Raft::new(id, &[1, 2, 3], saved, 1).ready().snapshot;
        assert!(snapshot.is_some_and(|s| s.index >= 100), "node {id} has no recent snapshot");
    }
    nodes.run(&[1, 2, 3]).await;
    let again = nodes.agree(same).await;
    assert_eq!((without_epochs(&again), &again.cluster_id), (without_epochs(&m), &m.cluster_id));
    // Clients must be able to tell that the leaders have started again.
    for (new, old) in again.topics.iter().zip(&m.topics) {
        assert!(
            new.partitions.iter().zip(&old.partitions).all(|(new, old)| new.leader_epoch > old.leader_epoch)
        );
    }
    let mut c = nodes.client(leader).await;
    assert_eq!(read(&mut c, "before", partition).await, Ok(batch("x").len()));

    // With just one node left, nothing can change, but reading goes on.
    others.iter().for_each(|id| nodes.kill(*id));
    assert_eq!(read(&mut c, "before", partition).await, Ok(batch("x").len()));
    assert_eq!(try_create(&mut c, &creation("minority", 1)).await, ResponseError::RequestTimedOut.code());
    let request = MetadataRequest::default()
        .with_allow_auto_topic_creation(false)
        .with_topics(Some(vec![MetadataRequestTopic::default().with_name(Some(name("minority")))]));
    let m = c.call(&request, 12).await;
    assert_eq!(m.topics[0].error_code, ResponseError::UnknownTopicOrPartition.code());
}

#[tokio::test(flavor = "multi_thread")]
async fn records_outlive_the_node_that_took_them() {
    let mut nodes = Nodes::start().await;
    let mut request = creation("t", 1);
    request.topics[0].replication_factor = 3;
    assert_eq!(try_create(&mut nodes.client(1).await, &request).await, 0);
    let mut c = nodes.client(1).await;
    assert_eq!(set_config(&mut c, "t", "min.insync.replicas", "2").await, 0);

    let mut written = Vec::new();
    let mut epoch = -1;
    for round in 0..4 {
        let m = nodes.agree(|m| state(m, "t").is_some_and(|(_, isr)| isr == 3)).await;
        let (leader, _) = state(&m, "t").unwrap();
        let new_epoch = topic(&m, "t").unwrap().partitions[0].leader_epoch;
        assert!(new_epoch > epoch);
        epoch = new_epoch;
        let mut c = nodes.client(leader).await;
        for i in 0..50 {
            let value = format!("{round}-{i}");
            assert_eq!(write(&mut c, "t", 0, &value).await, 0);
            written.push(value);
        }
        nodes.kill(leader);
        let m = nodes.agree(|m| state(m, "t").is_some_and(|(new, _)| new != leader)).await;
        let (next, _) = state(&m, "t").unwrap();
        assert_eq!(topic(&m, "t").unwrap().partitions[0].offline_replicas, [BrokerId(leader)]);
        let mut c = nodes.client(next).await;
        let value = format!("{round}-after");
        assert_eq!(write(&mut c, "t", 0, &value).await, 0);
        written.push(value);
        assert_eq!(read_all(&mut c, "t").await, written);
        nodes.run(&[leader]).await;
    }
    nodes.agree(|m| state(m, "t").is_some_and(|(_, isr)| isr == 3)).await;

    // The same after all have been down.
    (1..=3).for_each(|id| nodes.kill(id));
    nodes.run(&[1, 2, 3]).await;
    let m = nodes.agree(|m| state(m, "t").is_some_and(|(_, isr)| isr == 3)).await;
    let mut c = nodes.client(state(&m, "t").unwrap().0).await;
    assert_eq!(read_all(&mut c, "t").await, written);

    // Every node says what it knows about producers, not just the leader.
    for id in 1..=3 {
        let topic = describe_producers_request::TopicRequest::default()
            .with_name(name("t"))
            .with_partition_indexes(vec![0]);
        let request = DescribeProducersRequest::default().with_topics(vec![topic]);
        let r = nodes.client(id).await.call(&request, 0).await;
        assert_eq!(r.topics[0].partitions[0].error_code, 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn producers_learn_when_too_few_have_their_records() {
    let mut nodes = Nodes::start().await;
    let mut request = creation("t", -1);
    request.topics[0].replication_factor = -1;
    request.topics[0].assignments =
        vec![CreatableReplicaAssignment::default().with_broker_ids(vec![BrokerId(1), BrokerId(2)])];
    assert_eq!(try_create(&mut nodes.client(3).await, &request).await, 0);
    let mut c = nodes.client(1).await;
    assert_eq!(set_config(&mut c, "t", "min.insync.replicas", "2").await, 0);
    assert_eq!(write(&mut c, "t", 0, "a").await, 0);

    nodes.kill(2);
    // It still counts as in sync, but does not answer.
    let mut request = produce("t", Uuid::nil(), 9, batch("b"));
    request.timeout_ms = 50;
    let response = c.call(&request, 9).await;
    assert_eq!(
        response.responses[0].partition_responses[0].error_code,
        ResponseError::RequestTimedOut.code()
    );
    // Consumers must not see it before that is decided.
    assert_eq!(read_all(&mut c, "t").await, ["a"]);
    nodes.agree(|m| state(m, "t") == Some((1, 1))).await;
    assert_eq!(read_all(&mut c, "t").await, ["a", "b"]);
    assert_eq!(write(&mut c, "t", 0, "c").await, ResponseError::NotEnoughReplicas.code());
    request.acks = 1;
    request.topic_data[0].partition_data[0].records = Some(batch("d"));
    assert_eq!(c.call(&request, 9).await.responses[0].partition_responses[0].error_code, 0);

    // Without its only node in sync, the partition waits.
    nodes.run(&[2]).await;
    nodes.agree(|m| state(m, "t") == Some((1, 2))).await;
    assert_eq!(write(&mut c, "t", 0, "e").await, 0);
    nodes.kill(2);
    nodes.agree(|m| state(m, "t") == Some((1, 1))).await;
    nodes.kill(1);
    nodes.run(&[2]).await;
    let m = nodes.agree(|m| topic(m, "t").unwrap().partitions[0].leader_id == BrokerId(-1)).await;
    assert_eq!(topic(&m, "t").unwrap().partitions[0].error_code, ResponseError::LeaderNotAvailable.code());
    let mut c = nodes.client(2).await;
    assert_eq!(write(&mut c, "t", 0, "f").await, ResponseError::NotLeaderOrFollower.code());
    nodes.run(&[1]).await;
    let m = nodes.agree(|m| state(m, "t").is_some_and(|(_, isr)| isr == 2)).await;
    assert_eq!(state(&m, "t").unwrap().0, 1);
    assert_eq!(read_all(&mut nodes.client(1).await, "t").await, ["a", "b", "d", "e"]);
}

/// A client that carries on while nodes come and go.
struct Persistent {
    ports: Ports,
    connections: BTreeMap<u16, Client>,
}

impl Persistent {
    fn new(nodes: &Nodes) -> Self {
        Self { ports: Arc::clone(&nodes.ports), connections: BTreeMap::new() }
    }

    async fn try_ask<R: Request>(&mut self, node: i32, request: &R, version: i16) -> Option<R::Response> {
        let port = *self.ports.lock().unwrap().get(&node)?;
        let mut client = match self.connections.remove(&port) {
            Some(client) => client,
            None => Client(tokio::net::TcpStream::connect(("127.0.0.1", port)).await.ok()?),
        };
        client.0.set_nodelay(true).ok()?;
        let answer = client.try_call(request, version);
        let response = tokio::time::timeout(Duration::from_secs(15), answer).await.ok()?.ok()?;
        self.connections.insert(port, client);
        Some(response)
    }

    async fn leader(&mut self, topic: &str, partition: usize) -> Option<i32> {
        let any = *self.ports.lock().unwrap().keys().next()?;
        let m = self.try_ask(any, &MetadataRequest::default().with_topics(None), 12).await?;
        leaders(&m, topic).get(partition).copied()
    }

    /// `kind` is 0 for a group and 1 for a transactional id.
    async fn coordinator(&mut self, kind: i8, key: &str) -> Option<i32> {
        let any = *self.ports.lock().unwrap().keys().next()?;
        let request =
            FindCoordinatorRequest::default().with_key_type(kind).with_coordinator_keys(vec![s(key)]);
        let r = self.try_ask(any, &request, 4).await?;
        (r.coordinators[0].error_code == 0).then_some(r.coordinators[0].node_id.0)
    }

    /// Repeats a request until it succeeds. Only errors that may go away are allowed.
    async fn insist<R: Request>(
        &mut self,
        place: Place<'_>,
        request: &R,
        version: i16,
        error: impl Fn(&R::Response) -> i16,
    ) -> R::Response {
        use ResponseError::*;
        let start = Instant::now();
        let mut last = None;
        loop {
            let node = match place {
                Place::Leader(topic, partition) => self.leader(topic, partition).await,
                Place::Coordinator(kind, key) => self.coordinator(kind, key).await,
            };
            if let Some(node) = node
                && let Some(response) = self.try_ask(node, request, version).await
            {
                last = ResponseError::try_from_code(error(&response));
                match last {
                    None => return response,
                    Some(
                        NotLeaderOrFollower
                        | LeaderNotAvailable
                        | NotEnoughReplicas
                        | NotEnoughReplicasAfterAppend
                        | RequestTimedOut
                        | NotCoordinator
                        | CoordinatorNotAvailable
                        | CoordinatorLoadInProgress
                        | ConcurrentTransactions
                        | UnstableOffsetCommit,
                    ) => {}
                    Some(e) => panic!("API {} at {place:?}: {e}", R::KEY),
                }
            }
            assert!(start.elapsed() < PATIENCE, "API {} at {place:?}: still {last:?}", R::KEY);
            sleep(Duration::from_millis(20)).await;
        }
    }

    async fn offset(&mut self, group: &str) -> i64 {
        let wanted = OffsetFetchRequestGroup::default().with_group_id(GroupId(s(group))).with_topics(None);
        let request = OffsetFetchRequest::default().with_groups(vec![wanted]).with_require_stable(true);
        let error = |r: &OffsetFetchResponse| {
            let partitions = r.groups[0].topics.iter().flat_map(|t| &t.partitions);
            partitions.map(|p| p.error_code).fold(r.groups[0].error_code, i16::max)
        };
        let r = self.insist(Place::Coordinator(0, group), &request, 8, error).await;
        r.groups[0].topics.first().map_or(-1, |t| t.partitions[0].committed_offset)
    }

    /// What consumers see that skip aborted transactions. Waits for open ones to end.
    async fn committed(&mut self, topic: &str, partition: i32) -> Vec<String> {
        let (mut values, mut offset, mut aborting) = (Vec::new(), 0, HashSet::new());
        let start = Instant::now();
        loop {
            let mut request = fetch(topic, Uuid::nil(), 12, offset).with_isolation_level(1);
            request.max_wait_ms = 100;
            request.topics[0].partitions[0].partition = partition;
            let error = |r: &FetchResponse| r.responses[0].partitions[0].error_code;
            let place = Place::Leader(topic, partition as usize);
            let mut r = self.insist(place, &request, 12, error).await;
            let p = &mut r.responses[0].partitions[0];
            let mut records = p.records.take().unwrap_or_default();
            if records.is_empty() {
                if p.last_stable_offset == p.high_watermark && offset == p.high_watermark {
                    return values;
                }
                assert!(start.elapsed() < PATIENCE, "{topic}-{partition}: a transaction stays open");
                continue;
            }
            let mut aborted = p.aborted_transactions.take().unwrap_or_default();
            for r in RecordBatchDecoder::decode_all(&mut records).unwrap().into_iter().flat_map(|s| s.records)
            {
                aborted.retain(|a| {
                    let begins = a.first_offset <= r.offset;
                    if begins {
                        aborting.insert(a.producer_id.0);
                    }
                    !begins
                });
                if r.offset < offset {
                    continue;
                }
                offset = r.offset + 1;
                if r.control {
                    aborting.remove(&r.producer_id);
                } else if !aborting.contains(&r.producer_id) {
                    values.push(String::from_utf8(r.value.unwrap().to_vec()).unwrap());
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Place<'a> {
    Leader(&'a str, usize),
    Coordinator(i8, &'a str),
}

const SPREAD: i32 = 6;

/// Runs transactions that write their number to every partition of "t" and commit
/// it for a group, until told to stop. Every third one is aborted. Returns the numbers
/// of the others.
async fn transact(mut c: Persistent, id: String, stop: Arc<AtomicBool>) -> Vec<i64> {
    let tid = || TransactionalId(s(&id));
    let request = InitProducerIdRequest::default()
        .with_transactional_id(Some(tid()))
        .with_transaction_timeout_ms(120_000);
    let r = c.insist(Place::Coordinator(1, &id), &request, 5, |r| r.error_code).await;
    let mut producer = (r.producer_id, r.producer_epoch);
    let mut committed = Vec::new();
    for number in 0.. {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        for partition in 0..SPREAD {
            let records = transactional_batch(&format!("{id}-{number}"), producer, 0);
            let mut request = produce("t", Uuid::nil(), 12, records).with_transactional_id(Some(tid()));
            request.topic_data[0].partition_data[0].index = partition;
            let error = |r: &ProduceResponse| r.responses[0].partition_responses[0].error_code;
            c.insist(Place::Leader("t", partition as usize), &request, 12, error).await;
        }
        let partition = TxnOffsetCommitRequestPartition::default().with_committed_offset(number);
        let topic =
            TxnOffsetCommitRequestTopic::default().with_name(name("t")).with_partitions(vec![partition]);
        let request = TxnOffsetCommitRequest::default()
            .with_transactional_id(tid())
            .with_group_id(GroupId(s(&id)))
            .with_producer_id(producer.0)
            .with_producer_epoch(producer.1)
            .with_generation_id_or_member_epoch(-1)
            .with_topics(vec![topic]);
        c.insist(Place::Coordinator(0, &id), &request, 5, |r| r.topics[0].partitions[0].error_code).await;
        let commit = number % 3 != 2;
        let request = EndTxnRequest::default()
            .with_transactional_id(tid())
            .with_producer_id(producer.0)
            .with_producer_epoch(producer.1)
            .with_committed(commit);
        let r = c.insist(Place::Coordinator(1, &id), &request, 5, |r| r.error_code).await;
        assert_eq!((r.producer_id, r.producer_epoch), (producer.0, producer.1 + 1));
        producer = (r.producer_id, r.producer_epoch);
        if commit {
            committed.push(number);
        }
    }
    committed
}

/// Joins a group once and stays its member until told to stop, committing offsets.
/// Returns the last one.
async fn take_part(mut c: Persistent, group: &str, stop: Arc<AtomicBool>) -> i64 {
    let place = Place::Coordinator(0, group);
    let needs_id = ResponseError::MemberIdRequired.code();
    let error = |r: &JoinGroupResponse| if r.error_code == needs_id { 0 } else { r.error_code };
    let first = c.insist(place, &joining(group, &s("")), 9, error).await;
    let joined = c.insist(place, &joining(group, &first.member_id), 9, |r| r.error_code).await;
    let assignment = SyncGroupRequestAssignment::default()
        .with_member_id(joined.member_id.clone())
        .with_assignment(Bytes::from_static(b"all"));
    let sync = SyncGroupRequest::default()
        .with_group_id(GroupId(s(group)))
        .with_member_id(joined.member_id.clone())
        .with_generation_id(joined.generation_id)
        .with_protocol_type(joined.protocol_type.clone())
        .with_protocol_name(joined.protocol_name.clone())
        .with_assignments(vec![assignment]);
    assert_eq!(c.insist(place, &sync, 5, |r| r.error_code).await.assignment, "all");
    let mut offset = 0;
    while !stop.load(Ordering::Relaxed) {
        let request = HeartbeatRequest::default()
            .with_group_id(GroupId(s(group)))
            .with_member_id(joined.member_id.clone())
            .with_generation_id(joined.generation_id);
        c.insist(place, &request, 4, |r| r.error_code).await;
        assert_eq!(c.offset(group).await, if offset == 0 { -1 } else { offset });
        offset += 1;
        let partition = OffsetCommitRequestPartition::default().with_committed_offset(offset);
        let topic = OffsetCommitRequestTopic::default().with_name(name("t")).with_partitions(vec![partition]);
        let request = OffsetCommitRequest::default()
            .with_group_id(GroupId(s(group)))
            .with_member_id(joined.member_id.clone())
            .with_generation_id_or_member_epoch(joined.generation_id)
            .with_topics(vec![topic]);
        c.insist(place, &request, 8, |r| r.topics[0].partitions[0].error_code).await;
        sleep(Duration::from_millis(10)).await;
    }
    // Known after the last failure too.
    let request = sync.with_assignments(Vec::new());
    assert_eq!(c.insist(place, &request, 5, |r| r.error_code).await.assignment, "all");
    offset
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_reaches_partitions_that_are_away() {
    let mut nodes = Nodes::start().await;
    let mut request = creation("t", -1);
    request.topics[0].replication_factor = -1;
    request.topics[0].assignments =
        vec![CreatableReplicaAssignment::default().with_broker_ids(vec![BrokerId(1)])];
    assert_eq!(try_create(&mut nodes.client(3).await, &request).await, 0);
    let mut c = Persistent::new(&nodes);
    let tid = || TransactionalId(s("x"));
    let request = InitProducerIdRequest::default()
        .with_transactional_id(Some(tid()))
        .with_transaction_timeout_ms(120_000);
    let r = c.insist(Place::Coordinator(1, "x"), &request, 5, |r| r.error_code).await;
    let records = transactional_batch("v", (r.producer_id, r.producer_epoch), 0);
    let request = produce("t", Uuid::nil(), 12, records).with_transactional_id(Some(tid()));
    let error = |r: &ProduceResponse| r.responses[0].partition_responses[0].error_code;
    c.insist(Place::Leader("t", 0), &request, 12, error).await;

    nodes.kill(1);
    let m = nodes.agree(|m| topic(m, "t").unwrap().partitions[0].leader_id == BrokerId(-1)).await;
    assert_eq!(leaders(&m, "t"), [-1]);
    let request = EndTxnRequest::default()
        .with_transactional_id(tid())
        .with_producer_id(r.producer_id)
        .with_producer_epoch(r.producer_epoch)
        .with_committed(true);
    c.insist(Place::Coordinator(1, "x"), &request, 5, |r| r.error_code).await;
    nodes.run(&[1]).await;
    assert_eq!(c.committed("t", 0).await, ["v"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn groups_and_transactions_outlive_their_coordinators() {
    let mut nodes = Nodes::start().await;
    let mut request = creation("t", SPREAD);
    request.topics[0].replication_factor = 3;
    let mut c = nodes.client(1).await;
    assert_eq!(try_create(&mut c, &request).await, 0);
    assert_eq!(set_config(&mut c, "t", "min.insync.replicas", "2").await, 0);

    let stop = Arc::new(AtomicBool::new(false));
    let workers: Vec<_> = (0..4)
        .map(|i| tokio::spawn(transact(Persistent::new(&nodes), format!("tx{i}"), Arc::clone(&stop))))
        .collect();
    let member = tokio::spawn(take_part(Persistent::new(&nodes), "g", Arc::clone(&stop)));
    for round in 0..6u64 {
        sleep(Duration::from_millis(500 + round * 77)).await;
        let id = 1 + (round % 3) as i32;
        nodes.kill(id);
        sleep(Duration::from_millis(1200)).await;
        nodes.run(&[id]).await;
        nodes
            .agree(|m| {
                m.topics.len() == 3
                    && m.topics.iter().flat_map(|t| &t.partitions).all(|p| p.isr_nodes.len() == 3)
            })
            .await;
    }
    stop.store(true, Ordering::Relaxed);

    let mut c = Persistent::new(&nodes);
    let mut expected = BTreeMap::new();
    for (i, worker) in workers.into_iter().enumerate() {
        let id = format!("tx{i}");
        let numbers = worker.await.unwrap();
        assert!(numbers.len() > 10, "{numbers:?}");
        assert_eq!(c.offset(&id).await, *numbers.last().unwrap());
        expected.insert(id.clone(), numbers.iter().map(|n| format!("{id}-{n}")).collect::<Vec<_>>());
    }
    let offset = member.await.unwrap();
    assert!(offset > 10);
    assert_eq!(c.offset("g").await, offset);
    for partition in 0..SPREAD {
        let mut found: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for value in c.committed("t", partition).await {
            found.entry(value.split('-').next().unwrap().to_owned()).or_default().push(value);
        }
        assert_eq!(found, expected, "partition {partition}");
    }
}

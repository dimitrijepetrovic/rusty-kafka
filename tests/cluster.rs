//! Three nodes in one process, each with a runtime of its own so that it can be
//! killed together with everything it was doing.

mod common;

use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;
use kafka_protocol::ResponseError;
use kafka_protocol::messages::create_partitions_request::CreatePartitionsTopic;
use kafka_protocol::messages::create_topics_request::CreatableReplicaAssignment;
use kafka_protocol::messages::delete_topics_request::DeleteTopicState;
use kafka_protocol::messages::incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::*;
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

const PATIENCE: Duration = Duration::from_secs(30);

struct Nodes {
    addresses: BTreeMap<i32, String>,
    dir: TempDir,
    running: BTreeMap<i32, (Runtime, u16)>,
}

impl Nodes {
    async fn start() -> Self {
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let addresses = (1..).zip(listeners.iter().map(|l| l.local_addr().unwrap().to_string())).collect();
        drop(listeners);
        let mut nodes = Self { addresses, dir: tempfile::tempdir().unwrap(), running: BTreeMap::new() };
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
        }
    }

    fn kill(&mut self, id: i32) {
        let (runtime, _) = self.running.remove(&id).unwrap();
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
            tokio::spawn(async move { panic!("node {id} failed: {:#}", cluster.run(listener).await) });

            let clients = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = clients.local_addr().unwrap().port();
            catalog.join(Address { host: "127.0.0.1".into(), port }).await;
            let broker = broker(&dir, catalog, id, port);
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

async fn set_retention(c: &mut Client, topic: &str, value: &str) -> i16 {
    let config = AlterableConfig::default().with_name(s("retention.ms")).with_value(Some(s(value)));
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
    let request = InitProducerIdRequest::default()
        .with_transactional_id(Some(TransactionalId(s("tx"))))
        .with_transaction_timeout_ms(1000);
    let response = nodes.client(1).await.call(&request, 4).await;
    assert_eq!(response.error_code, ResponseError::UnsupportedVersion.code());

    // All nodes must send a consumer group to the same place.
    let mut used = HashSet::new();
    for i in 0..20 {
        let request = FindCoordinatorRequest::default().with_coordinator_keys(vec![s(&format!("g{i}"))]);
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
    assert_eq!((&again.topics, &again.cluster_id), (&m.topics, &m.cluster_id));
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

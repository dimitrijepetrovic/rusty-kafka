//! Talks to a real server over TCP, in every advertised version of every API.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::ResponseError;
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::messages::add_partitions_to_txn_request::{
    AddPartitionsToTxnTopic, AddPartitionsToTxnTransaction,
};
use kafka_protocol::messages::create_partitions_request::CreatePartitionsTopic;
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreatableTopicConfig};
use kafka_protocol::messages::delete_topics_request::DeleteTopicState;
use kafka_protocol::messages::describe_configs_request::DescribeConfigsResource;
use kafka_protocol::messages::describe_producers_request::TopicRequest;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::leave_group_request::MemberIdentity;
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::offset_delete_request::{
    OffsetDeleteRequestPartition, OffsetDeleteRequestTopic,
};
use kafka_protocol::messages::offset_fetch_request::{
    OffsetFetchRequestGroup, OffsetFetchRequestTopic, OffsetFetchRequestTopics,
};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;
use kafka_protocol::messages::txn_offset_commit_request::{
    TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{
    Decodable, HeaderVersion, Request, StrBytes, encode_request_header_into_buffer,
};
use kafka_protocol::records::{
    Compression, Record, RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use rusty_kafka::catalog::{Catalog, Defaults};
use rusty_kafka::config::{SETTINGS, TopicSettings};
use rusty_kafka::groups::{Groups, Settings};
use rusty_kafka::handlers::{APIS, Broker};
use rusty_kafka::server;
use rusty_kafka::transactions::Transactions;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

struct Server {
    port: u16,
    _dir: TempDir,
}

async fn start() -> Server {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let defaults = Defaults { partitions: 1, settings: TopicSettings::default() };
    let catalog = Catalog::open(dir.path(), defaults).unwrap();
    let settings =
        Settings { initial_rebalance_delay: Duration::ZERO, offsets_retention: Duration::from_secs(3600) };
    let broker = Broker {
        groups: Groups::open(dir.path(), settings, &catalog).unwrap(),
        transactions: Transactions::open(dir.path()).unwrap(),
        catalog,
        node_id: 1,
        advertised_host: "127.0.0.1".into(),
        advertised_port: port,
        auto_create_topics: true,
        // The records here have timestamps from 1970, which retention would act on.
        retention_check_interval: Duration::from_secs(3600),
        compaction_check_interval: Duration::from_millis(50),
        transaction_check_interval: Duration::from_millis(50),
    };
    tokio::spawn(server::serve(listener, Arc::new(broker)));
    Server { port, _dir: dir }
}

struct Client(TcpStream);

impl Client {
    async fn connect(server: &Server) -> Self {
        let socket = TcpStream::connect(("127.0.0.1", server.port)).await.unwrap();
        // Otherwise every request waits some 40 ms for a delayed ACK.
        socket.set_nodelay(true).unwrap();
        Self(socket)
    }

    async fn send<R: Request>(&mut self, request: &R, version: i16) {
        let mut buf = BytesMut::new();
        let header = RequestHeader::default()
            .with_request_api_key(R::KEY)
            .with_request_api_version(version)
            .with_correlation_id(42);
        encode_request_header_into_buffer(&mut buf, &header).unwrap();
        request.encode(&mut buf, version).unwrap();
        self.0.write_u32(buf.len() as u32).await.unwrap();
        self.0.write_all(&buf).await.unwrap();
    }

    async fn frame(&mut self) -> std::io::Result<Bytes> {
        let mut buf = vec![0; self.0.read_u32().await? as usize];
        self.0.read_exact(&mut buf).await?;
        Ok(buf.into())
    }

    async fn call<R: Request>(&mut self, request: &R, version: i16) -> R::Response {
        self.send(request, version).await;
        let mut frame = self.frame().await.unwrap_or_else(|e| panic!("API {} v{version}: {e}", R::KEY));
        let header = ResponseHeader::decode(&mut frame, R::Response::header_version(version)).unwrap();
        assert_eq!(header.correlation_id, 42);
        let response = R::Response::decode(&mut frame, version).unwrap();
        assert!(frame.is_empty(), "API {} v{version}: trailing bytes", R::KEY);
        response
    }
}

fn versions(key: ApiKey) -> std::ops::RangeInclusive<i16> {
    let (_, min, max) = APIS.iter().find(|a| a.0 == key).unwrap();
    *min..=*max
}

fn s(text: &str) -> StrBytes {
    StrBytes::from_string(text.to_owned())
}

fn name(text: &str) -> TopicName {
    TopicName(s(text))
}

fn creation(topic: &str, partitions: i32) -> CreateTopicsRequest {
    CreateTopicsRequest::default().with_topics(vec![
        CreatableTopic::default()
            .with_name(name(topic))
            .with_num_partitions(partitions)
            .with_replication_factor(1),
    ])
}

fn batch(value: &str) -> Bytes {
    let record = Record {
        transactional: false,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: -1,
        producer_id: -1,
        producer_epoch: -1,
        timestamp_type: TimestampType::Creation,
        offset: 0,
        sequence: -1,
        timestamp: 1000,
        key: None,
        value: Some(Bytes::copy_from_slice(value.as_bytes())),
        headers: IndexMap::new(),
    };
    let mut buf = BytesMut::new();
    let options = RecordEncodeOptions { version: 2, compression: Compression::None };
    RecordBatchEncoder::encode(&mut buf, [&record], &options).unwrap();
    buf.freeze()
}

/// Names the topic by name or id, whichever the version uses.
fn produce(topic: &str, id: Uuid, version: i16, records: Bytes) -> ProduceRequest {
    let data = TopicProduceData::default()
        .with_partition_data(vec![PartitionProduceData::default().with_records(Some(records))]);
    let data = if version >= 13 { data.with_topic_id(id) } else { data.with_name(name(topic)) };
    ProduceRequest::default().with_acks(-1).with_timeout_ms(1000).with_topic_data(vec![data])
}

fn fetch(topic: &str, id: Uuid, version: i16, offset: i64) -> FetchRequest {
    let partition = FetchPartition::default().with_fetch_offset(offset).with_partition_max_bytes(1 << 20);
    let t = FetchTopic::default().with_partitions(vec![partition]);
    let t = if version >= 13 { t.with_topic_id(id) } else { t.with_topic(name(topic)) };
    FetchRequest::default().with_max_bytes(1 << 20).with_min_bytes(1).with_topics(vec![t])
}

async fn create(client: &mut Client, topic: &str) -> Uuid {
    let response = client.call(&creation(topic, 1), 7).await;
    assert_eq!(response.topics[0].error_code, 0);
    response.topics[0].topic_id
}

#[tokio::test(flavor = "multi_thread")]
async fn admin_apis_in_every_version() {
    let server = start().await;
    let c = &mut Client::connect(&server).await;

    for v in versions(ApiKey::ApiVersions) {
        let r = c
            .call(
                &ApiVersionsRequest::default()
                    .with_client_software_name(s("t"))
                    .with_client_software_version(s("1")),
                v,
            )
            .await;
        assert_eq!((r.error_code, r.api_keys.len()), (0, APIS.len()));
        if v >= 3 {
            assert_eq!(r.finalized_features[0].max_version_level, 2);
        }
    }
    for v in versions(ApiKey::CreateTopics) {
        let topic = format!("create-{v}");
        let ok = c.call(&creation(&topic, 2), v).await;
        assert_eq!(ok.topics[0].error_code, 0);
        let again = c.call(&creation(&topic, 2), v).await;
        assert_eq!(again.topics[0].error_code, ResponseError::TopicAlreadyExists.code());
        let mut bad = creation("bad", 1);
        bad.topics[0].configs =
            vec![CreatableTopicConfig::default().with_name(s("flush.ms")).with_value(Some(s("1")))];
        let refused = c.call(&bad, v).await;
        assert_eq!(refused.topics[0].error_code, ResponseError::InvalidConfig.code());
    }
    for v in versions(ApiKey::Metadata) {
        let topics = vec![
            MetadataRequestTopic::default().with_name(Some(name("create-2"))),
            MetadataRequestTopic::default().with_name(Some(name("no/such"))),
        ];
        let r = c.call(&MetadataRequest::default().with_topics(Some(topics)), v).await;
        assert_eq!((r.brokers[0].port, r.topics[0].partitions.len()), (i32::from(server.port), 2));
        assert_eq!(r.topics[1].error_code, ResponseError::InvalidTopicException.code());
        let all = MetadataRequest::default().with_topics(if v == 0 { Some(vec![]) } else { None });
        assert_eq!(c.call(&all, v).await.topics.len(), versions(ApiKey::CreateTopics).count());
    }
    for v in versions(ApiKey::DescribeConfigs) {
        let resource =
            |topic| DescribeConfigsResource::default().with_resource_type(2).with_resource_name(s(topic));
        let request =
            DescribeConfigsRequest::default().with_resources(vec![resource("create-2"), resource("nope")]);
        let r = c.call(&request, v).await;
        assert_eq!((r.results[0].error_code, r.results[0].configs.len()), (0, SETTINGS.len()));
        assert_eq!(r.results[1].error_code, ResponseError::UnknownTopicOrPartition.code());
    }
    for v in versions(ApiKey::CreatePartitions) {
        let topic = |n: &str, count| {
            CreatePartitionsTopic::default().with_name(name(n)).with_count(count).with_assignments(None)
        };
        let request = CreatePartitionsRequest::default()
            .with_topics(vec![topic("create-2", 3 + i32::from(v)), topic("create-3", 1)]);
        let r = c.call(&request, v).await;
        assert_eq!(r.results[0].error_code, 0);
        assert_eq!(r.results[1].error_code, ResponseError::InvalidPartitions.code());
    }
    let mut ids = Vec::new();
    for v in versions(ApiKey::InitProducerId) {
        let r = c.call(&InitProducerIdRequest::default().with_transactional_id(None), v).await;
        assert_eq!(r.error_code, 0);
        assert!(!ids.contains(&r.producer_id));
        ids.push(r.producer_id);
    }
    for v in versions(ApiKey::DeleteTopics) {
        create(c, "victim").await;
        let request = if v >= 6 {
            let topic = |n| DeleteTopicState::default().with_name(Some(name(n)));
            DeleteTopicsRequest::default().with_topics(vec![topic("victim"), topic("nope")])
        } else {
            DeleteTopicsRequest::default().with_topic_names(vec![name("victim"), name("nope")])
        };
        let r = c.call(&request, v).await;
        assert_eq!(r.responses[0].error_code, 0);
        assert_eq!(r.responses[1].error_code, ResponseError::UnknownTopicOrPartition.code());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn data_apis_in_every_version() {
    let server = start().await;
    let c = &mut Client::connect(&server).await;
    let id = create(c, "data").await;
    let mut end = 0;
    for v in versions(ApiKey::Produce) {
        let r = c.call(&produce("data", id, v, batch(&format!("m{end}"))), v).await;
        let p = &r.responses[0].partition_responses[0];
        assert_eq!((p.error_code, p.base_offset), (0, end));
        end += 1;
        let r = c.call(&produce("nope", Uuid::from_u128(9), v, batch("x")), v).await;
        assert_ne!(r.responses[0].partition_responses[0].error_code, 0);
        let r = c.call(&produce("data", id, v, Bytes::from_static(b"junk")), v).await;
        assert_eq!(r.responses[0].partition_responses[0].error_code, ResponseError::CorruptMessage.code());
    }
    for v in versions(ApiKey::Fetch) {
        let r = c.call(&fetch("data", id, v, 0), v).await;
        let p = &r.responses[0].partitions[0];
        assert_eq!((p.error_code, p.high_watermark), (0, end));
        let sets = RecordBatchDecoder::decode_all(&mut p.records.clone().unwrap()).unwrap();
        let got: Vec<_> =
            sets.iter().flat_map(|s| &s.records).map(|r| (r.offset, r.value.clone().unwrap())).collect();
        assert_eq!(got, (0..end).map(|i| (i, Bytes::from(format!("m{i}")))).collect::<Vec<_>>());
        let r = c.call(&fetch("data", id, v, end + 1), v).await;
        assert_eq!(r.responses[0].partitions[0].error_code, ResponseError::OffsetOutOfRange.code());
        let r = c.call(&fetch("nope", Uuid::from_u128(9), v, 0), v).await;
        assert_ne!(r.responses[0].partitions[0].error_code, 0);
    }
    for v in versions(ApiKey::ListOffsets) {
        let ask = |timestamp| {
            let p = ListOffsetsPartition::default().with_timestamp(timestamp);
            ListOffsetsRequest::default().with_replica_id(BrokerId(-1)).with_topics(vec![
                ListOffsetsTopic::default().with_name(name("data")).with_partitions(vec![p]),
            ])
        };
        for (timestamp, offset) in [(-1, end), (-2, 0), (-3, 0), (1000, 0), (1001, -1)] {
            let r = c.call(&ask(timestamp), v).await;
            let p = &r.topics[0].partitions[0];
            assert_eq!((p.error_code, p.offset), (0, offset), "v{v} time {timestamp}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn fetch_waits_for_data_or_timeout() {
    let server = start().await;
    let c = &mut Client::connect(&server).await;
    let id = create(c, "wait").await;

    let began = Instant::now();
    let r = c.call(&fetch("wait", id, 13, 0).with_max_wait_ms(200), 13).await;
    assert!(began.elapsed() >= Duration::from_millis(200));
    assert!(r.responses[0].partitions[0].records.as_ref().unwrap().is_empty());

    c.send(&fetch("wait", id, 13, 0).with_max_wait_ms(20_000), 13).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let began = Instant::now();
    Client::connect(&server).await.call(&produce("wait", id, 13, batch("now")), 13).await;
    let frame = c.frame().await.unwrap();
    assert!(began.elapsed() < Duration::from_secs(5));
    assert!(frame.windows(3).any(|w| w == b"now"));
}

#[tokio::test(flavor = "multi_thread")]
async fn acks_zero_gets_no_response() {
    let server = start().await;
    let c = &mut Client::connect(&server).await;
    let id = create(c, "quiet").await;
    c.send(&produce("quiet", id, 13, batch("x")).with_acks(0), 13).await;
    // The next response belongs to the next request; call() would fail otherwise.
    let r = c.call(&fetch("quiet", id, 13, 0), 13).await;
    assert_eq!(r.responses[0].partitions[0].high_watermark, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_input_only_costs_its_own_connection() {
    let server = start().await;
    let mut healthy = Client::connect(&server).await;
    let mut inputs: Vec<Vec<u8>> = vec![
        vec![0, 0, 0, 2, 1, 1],                             // too short for a header
        vec![0xff; 12],                                     // negative length
        [&[0, 0, 0, 8, 0x7f, 0x7f][..], &[0; 6]].concat(),  // unknown API
        [&[0, 0, 0, 8, 0, 0, 0, 99][..], &[0; 4]].concat(), // unknown produce version
    ];
    for &(key, _, max) in APIS {
        let mut junk = vec![0, 0, 0, 40];
        junk.put_i16(key as i16);
        junk.put_i16(max);
        junk.resize(44, 0x7f);
        inputs.push(junk);
    }
    for input in inputs {
        let mut c = Client::connect(&server).await;
        c.0.write_all(&input).await.unwrap();
        let closed = tokio::time::timeout(Duration::from_secs(5), c.frame()).await;
        assert!(closed.expect("connection left hanging").is_err(), "{input:?}");
    }
    healthy.call(&ApiVersionsRequest::default(), 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn newer_clients_can_step_down() {
    let server = start().await;
    let mut c = Client::connect(&server).await;
    // ApiVersions v99; only the first 8 bytes of the header matter.
    c.0.write_all(&[0, 0, 0, 8, 0, 18, 0, 99, 0, 0, 0, 42]).await.unwrap();
    let mut frame = c.frame().await.unwrap();
    ResponseHeader::decode(&mut frame, 0).unwrap();
    let r = ApiVersionsResponse::decode(&mut frame, 0).unwrap();
    assert_eq!((r.error_code, r.api_keys.len()), (ResponseError::UnsupportedVersion.code(), APIS.len()));
}

/// The newest version of an API that is no newer than `v`, or its oldest.
fn near(key: ApiKey, v: i16) -> i16 {
    let range = versions(key);
    v.clamp(*range.start(), *range.end())
}

fn joining(group: &str, member: &StrBytes) -> JoinGroupRequest {
    let protocol =
        JoinGroupRequestProtocol::default().with_name(s("range")).with_metadata(Bytes::from_static(b"m"));
    JoinGroupRequest::default()
        .with_group_id(GroupId(s(group)))
        .with_member_id(member.clone())
        .with_protocol_type(s("consumer"))
        .with_session_timeout_ms(10_000)
        .with_rebalance_timeout_ms(300)
        .with_protocols(vec![protocol])
}

/// Joins as a new member, which takes two requests from version 4 on.
async fn join(c: &mut Client, group: &str, v: i16) -> JoinGroupResponse {
    let first = c.call(&joining(group, &s("")), v).await;
    if v < 4 {
        return first;
    }
    assert_eq!(first.error_code, ResponseError::MemberIdRequired.code());
    c.call(&joining(group, &first.member_id), v).await
}

fn commit(group: &str, joined: &JoinGroupResponse, id: Uuid, v: i16, offset: i64) -> OffsetCommitRequest {
    let topic = OffsetCommitRequestTopic::default().with_partitions(
        [0, 7]
            .map(|p| {
                OffsetCommitRequestPartition::default()
                    .with_partition_index(p)
                    .with_committed_offset(offset)
                    .with_committed_metadata(Some(s("note")))
            })
            .into(),
    );
    let topic = if v >= 10 { topic.with_topic_id(id) } else { topic.with_name(name("data")) };
    OffsetCommitRequest::default()
        .with_group_id(GroupId(s(group)))
        .with_member_id(joined.member_id.clone())
        .with_generation_id_or_member_epoch(joined.generation_id)
        .with_topics(vec![topic])
}

/// The offsets of partitions 0 and 1 of the topic "data", or all there are.
async fn committed(c: &mut Client, group: &str, id: Uuid, v: i16, all: bool) -> Vec<(i32, i64)> {
    let group = GroupId(s(group));
    if v < 8 {
        let topic =
            OffsetFetchRequestTopic::default().with_name(name("data")).with_partition_indexes(vec![0, 1]);
        let request =
            OffsetFetchRequest::default().with_group_id(group).with_topics((!all).then(|| vec![topic]));
        let r = c.call(&request, v).await;
        let partitions = r.topics.iter().flat_map(|t| &t.partitions);
        return partitions.map(|p| (p.partition_index, p.committed_offset)).collect();
    }
    let topic = OffsetFetchRequestTopics::default().with_partition_indexes(vec![0, 1]);
    let topic = if v >= 10 { topic.with_topic_id(id) } else { topic.with_name(name("data")) };
    let wanted =
        OffsetFetchRequestGroup::default().with_group_id(group).with_topics((!all).then(|| vec![topic]));
    let r = c.call(&OffsetFetchRequest::default().with_groups(vec![wanted]), v).await;
    let partitions = r.groups[0].topics.iter().flat_map(|t| &t.partitions);
    partitions.map(|p| (p.partition_index, p.committed_offset)).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn group_apis_in_every_version() {
    let server = start().await;
    let c = &mut Client::connect(&server).await;
    let id = c.call(&creation("data", 2), 7).await.topics[0].topic_id;
    // The API with the most versions, OffsetCommit, ends at 10.
    for v in 0..=10 {
        let group = &format!("g{v}");
        let group_id = GroupId(s(group));

        let request = FindCoordinatorRequest::default();
        let request =
            if v >= 4 { request.with_coordinator_keys(vec![s(group)]) } else { request.with_key(s(group)) };
        let r = c.call(&request, near(ApiKey::FindCoordinator, v)).await;
        let port = if v >= 4 { r.coordinators[0].port } else { r.port };
        assert_eq!(port, i32::from(server.port));

        let joined = join(c, group, near(ApiKey::JoinGroup, v)).await;
        assert_eq!((joined.error_code, joined.generation_id, joined.members.len()), (0, 1, 1));
        assert_eq!(joined.leader, joined.member_id);

        let assignment = SyncGroupRequestAssignment::default()
            .with_member_id(joined.member_id.clone())
            .with_assignment(Bytes::from_static(b"a"));
        let sync = SyncGroupRequest::default()
            .with_group_id(group_id.clone())
            .with_generation_id(1)
            .with_member_id(joined.member_id.clone())
            .with_assignments(vec![assignment]);
        let sync = if v >= 5 {
            sync.with_protocol_type(Some(s("consumer"))).with_protocol_name(Some(s("range")))
        } else {
            sync
        };
        let r = c.call(&sync, near(ApiKey::SyncGroup, v)).await;
        assert_eq!((r.error_code, &r.assignment[..]), (0, &b"a"[..]));

        let beat = HeartbeatRequest::default()
            .with_group_id(group_id.clone())
            .with_member_id(joined.member_id.clone());
        for (generation, error) in [(1, 0), (0, ResponseError::IllegalGeneration.code())] {
            let r = c.call(&beat.clone().with_generation_id(generation), near(ApiKey::Heartbeat, v)).await;
            assert_eq!(r.error_code, error);
        }

        let version = near(ApiKey::OffsetCommit, v);
        let r = c.call(&commit(group, &joined, id, version, 5), version).await;
        let errors: Vec<_> = r.topics[0].partitions.iter().map(|p| p.error_code).collect();
        assert_eq!(errors, [0, ResponseError::UnknownTopicOrPartition.code()]);
        let stranger = JoinGroupResponse::default().with_generation_id(-1);
        let r = c.call(&commit(group, &stranger, id, version, 9), version).await;
        assert_eq!(r.topics[0].partitions[0].error_code, ResponseError::UnknownMemberId.code());
        let version = near(ApiKey::OffsetFetch, v);
        assert_eq!(committed(c, group, id, version, false).await, [(0, 5), (1, -1)]);
        if version >= 2 {
            assert_eq!(committed(c, group, id, version, true).await, [(0, 5)]);
        }

        let r = c.call(&ListGroupsRequest::default(), near(ApiKey::ListGroups, v)).await;
        assert_eq!(
            (r.groups[0].group_id.as_str(), r.groups[0].protocol_type.as_str()),
            (group.as_str(), "consumer")
        );
        let version = near(ApiKey::DescribeGroups, v);
        let describe =
            DescribeGroupsRequest::default().with_groups(vec![group_id.clone(), GroupId(s("nope"))]);
        let r = c.call(&describe, version).await;
        let found = &r.groups[0];
        assert_eq!((found.group_state.as_str(), found.protocol_data.as_str()), ("Stable", "range"));
        assert_eq!(found.members[0].client_host.as_str(), "/127.0.0.1");
        assert_eq!(found.members[0].member_assignment, "a");
        let missing = if version >= 6 { ResponseError::GroupIdNotFound.code() } else { 0 };
        assert_eq!((r.groups[1].group_state.as_str(), r.groups[1].error_code), ("Dead", missing));

        let version = near(ApiKey::DeleteGroups, v);
        let delete = DeleteGroupsRequest::default().with_groups_names(vec![group_id.clone()]);
        let r = c.call(&delete, version).await;
        assert_eq!(r.results[0].error_code, ResponseError::NonEmptyGroup.code());

        let version = near(ApiKey::LeaveGroup, v);
        let leave = LeaveGroupRequest::default().with_group_id(group_id.clone());
        let leave = if version >= 3 {
            leave.with_members(vec![MemberIdentity::default().with_member_id(joined.member_id.clone())])
        } else {
            leave.with_member_id(joined.member_id.clone())
        };
        for expected in [0, ResponseError::UnknownMemberId.code()] {
            let r = c.call(&leave, version).await;
            assert_eq!(if version >= 3 { r.members[0].error_code } else { r.error_code }, expected);
        }

        let partition = OffsetDeleteRequestPartition::default();
        let topic =
            OffsetDeleteRequestTopic::default().with_name(name("data")).with_partitions(vec![partition]);
        let request = OffsetDeleteRequest::default().with_group_id(group_id.clone()).with_topics(vec![topic]);
        assert_eq!(c.call(&request, 0).await.topics[0].partitions[0].error_code, 0);
        assert_eq!(committed(c, group, id, 9, false).await, [(0, -1), (1, -1)]);

        let version = near(ApiKey::DeleteGroups, v);
        for expected in [0, ResponseError::GroupIdNotFound.code()] {
            assert_eq!(c.call(&delete, version).await.results[0].error_code, expected);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rebalance_does_not_wait_forever() {
    let server = start().await;
    let (a, b) = (&mut Client::connect(&server).await, &mut Client::connect(&server).await);
    let first = join(a, "g", 9).await;
    // `a` never joins again, so only the timers can let `b` in.
    let began = Instant::now();
    let second = join(b, "g", 9).await;
    assert!(began.elapsed() >= Duration::from_millis(300) && began.elapsed() < Duration::from_secs(5));
    assert_eq!((second.generation_id, second.members.len()), (2, 1));
    let beat = HeartbeatRequest::default()
        .with_group_id(GroupId(s("g")))
        .with_member_id(first.member_id)
        .with_generation_id(2);
    assert_eq!(a.call(&beat, 4).await.error_code, ResponseError::UnknownMemberId.code());

    for (request, error) in [
        (joining("", &s("")), ResponseError::InvalidGroupId),
        (joining("g", &s("")).with_session_timeout_ms(1), ResponseError::InvalidSessionTimeout),
        (joining("other", &s("made-up")), ResponseError::UnknownMemberId),
    ] {
        assert_eq!(a.call(&request, 9).await.error_code, error.code());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recreated_topic_does_not_inherit_offsets() {
    let server = start().await;
    let c = &mut Client::connect(&server).await;
    let id = create(c, "data").await;
    let nobody = JoinGroupResponse::default().with_generation_id(-1);
    let r = c.call(&commit("g", &nobody, id, 9, 5), 9).await;
    assert_eq!(r.topics[0].partitions[0].error_code, 0);
    assert_eq!(committed(c, "g", id, 9, true).await, [(0, 5)]);
    c.call(&DeleteTopicsRequest::default().with_topic_names(vec![name("data")]), 5).await;
    let id = create(c, "data").await;
    assert_eq!(committed(c, "g", id, 9, false).await, [(0, -1), (1, -1)]);
}

/// Changes settings of topic "t" given as (operation, name, value); returns the error code.
async fn alter(c: &mut Client, v: i16, dry_run: bool, changes: &[(i8, &str, Option<&str>)]) -> i16 {
    let configs = changes.iter().map(|&(operation, name, value)| {
        AlterableConfig::default()
            .with_name(s(name))
            .with_config_operation(operation)
            .with_value(value.map(s))
    });
    let resource = AlterConfigsResource::default()
        .with_resource_type(2)
        .with_resource_name(s("t"))
        .with_configs(configs.collect());
    let request = IncrementalAlterConfigsRequest::default().with_resources(vec![resource]);
    c.call(&request.with_validate_only(dry_run), v).await.responses[0].error_code
}

/// Value and source of a setting of topic "t".
async fn setting(c: &mut Client, name: &str) -> (String, i8) {
    let resource = DescribeConfigsResource::default()
        .with_resource_type(2)
        .with_resource_name(s("t"))
        .with_configuration_keys(Some(vec![s(name)]));
    let request = DescribeConfigsRequest::default().with_resources(vec![resource]);
    let r = c.call(&request, 4).await;
    let config = &r.results[0].configs[0];
    (config.value.as_ref().unwrap().to_string(), config.config_source)
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_can_be_altered() {
    const SET: i8 = 0;
    const DELETE: i8 = 1;
    const APPEND: i8 = 2;
    const SUBTRACT: i8 = 3;
    let server = start().await;
    let c = &mut Client::connect(&server).await;
    let unknown = ResponseError::UnknownTopicOrPartition.code();
    let (invalid, bad_request) = (ResponseError::InvalidConfig.code(), ResponseError::InvalidRequest.code());
    for v in versions(ApiKey::IncrementalAlterConfigs) {
        assert_eq!(alter(c, v, false, &[(SET, "retention.ms", Some("5"))]).await, unknown);
        create(c, "t").await;
        let default = setting(c, "retention.ms").await;
        assert_eq!(default, ("604800000".into(), 5));
        assert_eq!(alter(c, v, true, &[(SET, "retention.ms", Some("5"))]).await, 0);
        assert_eq!(setting(c, "retention.ms").await, default);
        assert_eq!(alter(c, v, false, &[(SET, "retention.ms", Some("987654321"))]).await, 0);
        assert_eq!(setting(c, "retention.ms").await, ("987654321".into(), 1));
        assert_eq!(alter(c, v, false, &[(DELETE, "retention.ms", None)]).await, 0);
        assert_eq!(setting(c, "retention.ms").await, default);

        let policy = "cleanup.policy";
        assert_eq!(alter(c, v, false, &[(APPEND, policy, Some("compact"))]).await, 0);
        assert_eq!(setting(c, policy).await, ("delete,compact".into(), 1));
        assert_eq!(alter(c, v, false, &[(SUBTRACT, policy, Some("delete"))]).await, 0);
        assert_eq!(setting(c, policy).await, ("compact".into(), 1));

        for (changes, error) in [
            (&[(SET, "retention.ms", Some("x"))][..], invalid),
            (&[(SET, "retention.ms", None)], invalid),
            (&[(SET, "flush.ms", Some("1"))], invalid),
            (&[(SET, policy, Some("shred"))], invalid),
            (&[(APPEND, "retention.ms", Some("1"))], invalid),
            (&[(9, "retention.ms", Some("1"))], bad_request),
            (&[(SET, "retention.ms", Some("1")), (DELETE, "retention.ms", None)], bad_request),
            // All or nothing.
            (&[(SET, "retention.ms", Some("1")), (SET, "segment.ms", Some("-3"))], invalid),
        ] {
            assert_eq!(alter(c, v, false, changes).await, error, "{changes:?}");
            assert_eq!(setting(c, "retention.ms").await, default);
        }
        let request = DeleteTopicsRequest::default().with_topic_names(vec![name("t")]);
        assert_eq!(c.call(&request, 1).await.responses[0].error_code, 0);
    }
}

fn transactional_batch(value: &str, producer: (ProducerId, i16), sequence: i32) -> Bytes {
    let mut records = RecordBatchDecoder::decode(&mut batch(value)).unwrap().records;
    // Markers have the current time too. Far from it, segments would be finished by age.
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    for r in &mut records {
        r.timestamp = now.as_millis() as i64;
        (r.transactional, r.producer_id, r.producer_epoch, r.sequence) =
            (true, producer.0.0, producer.1, sequence);
    }
    let mut buf = BytesMut::new();
    let options = RecordEncodeOptions { version: 2, compression: Compression::None };
    RecordBatchEncoder::encode(&mut buf, &records, &options).unwrap();
    buf.freeze()
}

/// One transaction with every version of the requests involved, which are as many
/// as the newest protocol has or, if there are fewer, the closest.
#[tokio::test(flavor = "multi_thread")]
async fn transaction_apis_in_every_version() {
    let server = start().await;
    let c = &mut Client::connect(&server).await;
    let id = create(c, "data").await;
    let tid = || TransactionalId(s("tx"));
    let group = || GroupId(s("tx-group"));
    let mut end = 0;
    for v in 0..=6 {
        let find = near(ApiKey::FindCoordinator, v);
        let request = FindCoordinatorRequest::default().with_key_type(i8::from(find > 0));
        let request =
            if find >= 4 { request.with_coordinator_keys(vec![s("tx")]) } else { request.with_key(s("tx")) };
        let r = c.call(&request, find).await;
        let port = if find >= 4 { r.coordinators[0].port } else { r.port };
        assert_eq!(port, i32::from(server.port));

        let init = near(ApiKey::InitProducerId, v);
        let request = InitProducerIdRequest::default()
            .with_transactional_id(Some(tid()))
            .with_transaction_timeout_ms(60_000);
        let r = c.call(&request, init).await;
        assert_eq!(r.error_code, 0);
        let mut producer = (r.producer_id, r.producer_epoch);

        let newer = near(ApiKey::EndTxn, v) >= 5;
        for commit in [true, false] {
            if !newer {
                let add = near(ApiKey::AddPartitionsToTxn, v);
                let topic =
                    AddPartitionsToTxnTopic::default().with_name(name("data")).with_partitions(vec![0]);
                let request = if add >= 4 {
                    let one = AddPartitionsToTxnTransaction::default()
                        .with_transactional_id(tid())
                        .with_producer_id(producer.0)
                        .with_producer_epoch(producer.1)
                        .with_topics(vec![topic]);
                    AddPartitionsToTxnRequest::default().with_transactions(vec![one])
                } else {
                    AddPartitionsToTxnRequest::default()
                        .with_v3_and_below_transactional_id(tid())
                        .with_v3_and_below_producer_id(producer.0)
                        .with_v3_and_below_producer_epoch(producer.1)
                        .with_v3_and_below_topics(vec![topic])
                };
                let r = c.call(&request, add).await;
                let results = if add >= 4 {
                    r.results_by_transaction[0].topic_results.clone()
                } else {
                    r.results_by_topic_v3_and_below
                };
                assert_eq!(results[0].results_by_partition[0].partition_error_code, 0);
                let request = AddOffsetsToTxnRequest::default()
                    .with_transactional_id(tid())
                    .with_producer_id(producer.0)
                    .with_producer_epoch(producer.1)
                    .with_group_id(group());
                assert_eq!(c.call(&request, near(ApiKey::AddOffsetsToTxn, v)).await.error_code, 0);
            }
            let version = if newer { 12 } else { 11 };
            let sequence = i32::from(!commit && !newer);
            let value = if commit { "yes" } else { "no" };
            let request = produce("data", id, version, transactional_batch(value, producer, sequence))
                .with_transactional_id(Some(tid()));
            let r = c.call(&request, version).await;
            let p = &r.responses[0].partition_responses[0];
            assert_eq!((p.error_code, p.base_offset), (0, end));

            let offsets = if newer { near(ApiKey::TxnOffsetCommit, v) } else { v.min(4) };
            let partition = TxnOffsetCommitRequestPartition::default()
                .with_committed_offset(end)
                .with_committed_metadata(Some(s("note")));
            let topic = TxnOffsetCommitRequestTopic::default().with_partitions(vec![partition]);
            let topic = if offsets >= 6 { topic.with_topic_id(id) } else { topic.with_name(name("data")) };
            let request = TxnOffsetCommitRequest::default()
                .with_transactional_id(tid())
                .with_group_id(group())
                .with_producer_id(producer.0)
                .with_producer_epoch(producer.1)
                .with_generation_id_or_member_epoch(-1)
                .with_topics(vec![topic]);
            let r = c.call(&request, offsets).await;
            assert_eq!(r.topics[0].partitions[0].error_code, 0);

            for v in versions(ApiKey::Fetch).filter(|v| *v >= 4) {
                let r = c.call(&fetch("data", id, v, 0).with_isolation_level(1), v).await;
                assert_eq!(r.responses[0].partitions[0].last_stable_offset, end);
            }
            for v in versions(ApiKey::ListOffsets).filter(|v| *v >= 2) {
                let topic = ListOffsetsTopic::default()
                    .with_name(name("data"))
                    .with_partitions(vec![ListOffsetsPartition::default().with_timestamp(-1)]);
                let request = ListOffsetsRequest::default().with_isolation_level(1).with_topics(vec![topic]);
                assert_eq!(c.call(&request, v).await.topics[0].partitions[0].offset, end);
            }
            let r =
                c.call(&DescribeTransactionsRequest::default().with_transactional_ids(vec![tid()]), 0).await;
            let t = &r.transaction_states[0];
            assert_eq!((t.error_code, t.transaction_state.as_str()), (0, "Ongoing"));
            assert_eq!((t.topics[0].topic.as_str(), &t.topics[0].partitions[..]), ("data", &[0][..]));

            let request = EndTxnRequest::default()
                .with_transactional_id(tid())
                .with_producer_id(producer.0)
                .with_producer_epoch(producer.1)
                .with_committed(commit);
            let r = c.call(&request, near(ApiKey::EndTxn, v)).await;
            assert_eq!(r.error_code, 0);
            if newer {
                assert_eq!((r.producer_id, r.producer_epoch), (producer.0, producer.1 + 1));
                producer = (r.producer_id, r.producer_epoch);
            }
            let kept = if commit { end } else { end - 2 };
            assert_eq!(committed(c, "tx-group", id, 8, false).await[0], (0, kept));
            end += 2;
        }
        let r = c.call(&fetch("data", id, 12, 0).with_isolation_level(1), 12).await;
        let p = &r.responses[0].partitions[0];
        assert_eq!((p.last_stable_offset, p.high_watermark), (end, end));
        let aborted: Vec<_> = p.aborted_transactions.iter().flatten().map(|a| a.first_offset).collect();
        assert_eq!(aborted, (0..=i64::from(v)).map(|i| i * 4 + 2).collect::<Vec<_>>());
    }
    for v in versions(ApiKey::ListTransactions) {
        let request = ListTransactionsRequest::default()
            .with_state_filters(vec![s("CompleteAbort"), s("Nonsense")])
            .with_duration_filter(-1);
        let r = c.call(&request, v).await;
        assert_eq!((r.error_code, &r.unknown_state_filters), (0, &vec![s("Nonsense")]));
        assert_eq!(r.transaction_states[0].transactional_id, tid());
        if v >= 2 {
            let ask = |pattern| request.clone().with_transactional_id_pattern(Some(s(pattern)));
            assert_eq!(c.call(&ask("t.*"), v).await.transaction_states.len(), 1);
            assert_eq!(c.call(&ask("t"), v).await.transaction_states.len(), 0);
            let r = c.call(&ask("("), v).await;
            assert_eq!(r.error_code, ResponseError::InvalidRegularExpression.code());
        }
    }
    let topic = TopicRequest::default().with_name(name("data")).with_partition_indexes(vec![0, 5]);
    let r = c.call(&DescribeProducersRequest::default().with_topics(vec![topic]), 0).await;
    let partitions = &r.topics[0].partitions;
    assert_eq!(partitions[0].active_producers[0].current_txn_start_offset, -1);
    assert_eq!(partitions[1].error_code, ResponseError::UnknownTopicOrPartition.code());
}

//! A small client, and a broker to talk to.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{
    Decodable, HeaderVersion, Request, StrBytes, encode_request_header_into_buffer,
};
use kafka_protocol::records::{
    Compression, Record, RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use rusty_kafka::calls::Calls;
use rusty_kafka::catalog::{Catalog, Defaults};
use rusty_kafka::config::TopicSettings;
use rusty_kafka::groups::{Groups, Settings};
use rusty_kafka::handlers::Broker;
use rusty_kafka::transactions::Transactions;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use uuid::Uuid;

pub fn defaults() -> Defaults {
    Defaults { partitions: 1, replication: 1, settings: TopicSettings::default() }
}

pub fn broker(dir: &Path, catalog: Arc<Catalog>, calls: Arc<Calls>, node_id: i32, port: u16) -> Arc<Broker> {
    let settings =
        Settings { initial_rebalance_delay: Duration::ZERO, offsets_retention: Duration::from_secs(3600) };
    let groups = Groups::open(dir, settings, &catalog).unwrap();
    Arc::new(Broker {
        transactions: Transactions::open(dir, &catalog, &groups).unwrap(),
        groups,
        calls,
        catalog,
        node_id,
        advertised_host: "127.0.0.1".into(),
        advertised_port: port,
        auto_create_topics: true,
        // The records here have timestamps from 1970, which retention would act on.
        retention_check_interval: Duration::from_secs(3600),
        compaction_check_interval: Duration::from_millis(50),
        transaction_check_interval: Duration::from_millis(50),
    })
}

pub struct Client(pub TcpStream);

impl Client {
    pub async fn connect(port: u16) -> Self {
        let socket = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        // Otherwise every request waits some 40 ms for a delayed ACK.
        socket.set_nodelay(true).unwrap();
        Self(socket)
    }

    pub async fn try_send<R: Request>(&mut self, request: &R, version: i16) -> std::io::Result<()> {
        let mut buf = BytesMut::new();
        let header = RequestHeader::default()
            .with_request_api_key(R::KEY)
            .with_request_api_version(version)
            .with_correlation_id(42);
        encode_request_header_into_buffer(&mut buf, &header).unwrap();
        request.encode(&mut buf, version).unwrap();
        self.0.write_u32(buf.len() as u32).await?;
        self.0.write_all(&buf).await
    }

    pub async fn frame(&mut self) -> std::io::Result<Bytes> {
        let mut buf = vec![0; self.0.read_u32().await? as usize];
        self.0.read_exact(&mut buf).await?;
        Ok(buf.into())
    }

    /// Fails if the connection does.
    pub async fn try_call<R: Request>(&mut self, request: &R, version: i16) -> std::io::Result<R::Response> {
        self.try_send(request, version).await?;
        let mut frame = self.frame().await?;
        let header = ResponseHeader::decode(&mut frame, R::Response::header_version(version)).unwrap();
        assert_eq!(header.correlation_id, 42);
        let response = R::Response::decode(&mut frame, version).unwrap();
        assert!(frame.is_empty(), "API {} v{version}: trailing bytes", R::KEY);
        Ok(response)
    }

    pub async fn call<R: Request>(&mut self, request: &R, version: i16) -> R::Response {
        let result = self.try_call(request, version).await;
        result.unwrap_or_else(|e| panic!("API {} v{version}: {e}", R::KEY))
    }
}

pub fn s(text: &str) -> StrBytes {
    StrBytes::from_string(text.to_owned())
}

pub fn name(text: &str) -> TopicName {
    TopicName(s(text))
}

pub fn creation(topic: &str, partitions: i32) -> CreateTopicsRequest {
    CreateTopicsRequest::default().with_topics(vec![
        CreatableTopic::default()
            .with_name(name(topic))
            .with_num_partitions(partitions)
            .with_replication_factor(1),
    ])
}

pub fn batch(value: &str) -> Bytes {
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
pub fn produce(topic: &str, id: Uuid, version: i16, records: Bytes) -> ProduceRequest {
    let data = TopicProduceData::default()
        .with_partition_data(vec![PartitionProduceData::default().with_records(Some(records))]);
    let data = if version >= 13 { data.with_topic_id(id) } else { data.with_name(name(topic)) };
    ProduceRequest::default().with_acks(-1).with_timeout_ms(1000).with_topic_data(vec![data])
}

pub fn fetch(topic: &str, id: Uuid, version: i16, offset: i64) -> FetchRequest {
    let partition = FetchPartition::default().with_fetch_offset(offset).with_partition_max_bytes(1 << 20);
    let t = FetchTopic::default().with_partitions(vec![partition]);
    let t = if version >= 13 { t.with_topic_id(id) } else { t.with_topic(name(topic)) };
    FetchRequest::default().with_max_bytes(1 << 20).with_min_bytes(1).with_topics(vec![t])
}

pub fn transactional_batch(value: &str, producer: (ProducerId, i16), sequence: i32) -> Bytes {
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

pub fn joining(group: &str, member: &StrBytes) -> JoinGroupRequest {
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

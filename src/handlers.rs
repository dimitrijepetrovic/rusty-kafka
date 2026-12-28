//! One function per supported API: decoded request in, response out.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use kafka_protocol::ResponseError;
use kafka_protocol::messages::api_versions_response::{ApiVersion, FinalizedFeatureKey, SupportedFeatureKey};
use kafka_protocol::messages::create_partitions_response::CreatePartitionsTopicResult;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::create_topics_response::{CreatableTopicConfigs, CreatableTopicResult};
use kafka_protocol::messages::delete_topics_response::DeletableTopicResult;
use kafka_protocol::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResult,
};
use kafka_protocol::messages::fetch_response::{AbortedTransaction, FetchableTopicResponse, PartitionData};
use kafka_protocol::messages::incremental_alter_configs_request::AlterableConfig;
use kafka_protocol::messages::incremental_alter_configs_response::AlterConfigsResourceResponse;
use kafka_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
};
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use tokio::sync::Notify;
use tokio::task::block_in_place;
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

use crate::batch::{BatchHeader, validate, validate_keys};
use crate::calls::Calls;
use crate::catalog::{ApiError, ApiResult, Catalog, Topic, check_name};
use crate::config::{CLEANUP_POLICY, Kind, Overrides, SETTINGS, TopicSettings, list};
use crate::group::Client;
use crate::groups::Groups;
use crate::log::{Appended, Partition, Permit};
use crate::metadata::Address;
use crate::offsets::Key;
use crate::raft::NodeId;
use crate::shards::is_internal;
use crate::transactions::Transactions;

/// What clients may send. Anything else is refused at the connection.
pub const APIS: &[(ApiKey, i16, i16)] = &[
    (ApiKey::Produce, 3, 13),
    (ApiKey::Fetch, 4, 17),
    (ApiKey::ListOffsets, 1, 10),
    (ApiKey::Metadata, 0, 13),
    (ApiKey::OffsetCommit, 2, 10),
    (ApiKey::OffsetFetch, 1, 10),
    (ApiKey::FindCoordinator, 0, 6),
    (ApiKey::JoinGroup, 0, 9),
    (ApiKey::Heartbeat, 0, 4),
    (ApiKey::LeaveGroup, 0, 5),
    (ApiKey::SyncGroup, 0, 5),
    (ApiKey::DescribeGroups, 0, 6),
    (ApiKey::ListGroups, 0, 5),
    (ApiKey::ApiVersions, 0, 4),
    (ApiKey::CreateTopics, 2, 7),
    (ApiKey::DeleteTopics, 1, 6),
    (ApiKey::InitProducerId, 0, 5),
    (ApiKey::AddPartitionsToTxn, 0, 5),
    (ApiKey::AddOffsetsToTxn, 0, 4),
    (ApiKey::EndTxn, 0, 5),
    (ApiKey::TxnOffsetCommit, 0, 6),
    (ApiKey::DescribeConfigs, 1, 4),
    (ApiKey::CreatePartitions, 0, 3),
    (ApiKey::DeleteGroups, 0, 3),
    (ApiKey::ElectLeaders, 0, 2),
    (ApiKey::IncrementalAlterConfigs, 0, 1),
    (ApiKey::DescribeLogDirs, 1, 4),
    (ApiKey::AlterPartitionReassignments, 0, 1),
    (ApiKey::ListPartitionReassignments, 0, 0),
    (ApiKey::UnregisterBroker, 0, 0),
    (ApiKey::OffsetDelete, 0, 0),
    (ApiKey::DescribeProducers, 0, 0),
    (ApiKey::DescribeTransactions, 0, 0),
    (ApiKey::ListTransactions, 0, 2),
];

/// Tells clients that they may use the newer transaction protocol.
const TRANSACTION_FEATURE: (StrBytes, i16) = (StrBytes::from_static_str("transaction.version"), 2);

/// Upper bound on one fetch response, whatever the client asks for
/// (Kafka's `fetch.max.bytes`).
const FETCH_MAX_BYTES: usize = 55 * 1024 * 1024;
/// Isolation level of consumers that want only what has been committed.
const READ_COMMITTED: i8 = 1;
/// Resource type of topics in the APIs about settings.
const TOPIC_RESOURCE: i8 = 2;

pub struct Broker {
    pub catalog: Arc<Catalog>,
    pub groups: Groups,
    pub transactions: Transactions,
    /// How to reach the other nodes.
    pub calls: Arc<Calls>,
    pub node_id: i32,
    pub advertised_host: String,
    pub advertised_port: u16,
    pub auto_create_topics: bool,
    pub retention_check_interval: Duration,
    pub compaction_check_interval: Duration,
    pub transaction_check_interval: Duration,
}

pub(crate) fn code<T>(result: &Result<T, ResponseError>) -> i16 {
    result.as_ref().err().map_or(0, ResponseError::code)
}

pub(crate) fn string(s: impl Into<String>) -> StrBytes {
    StrBytes::from_string(s.into())
}

pub(crate) fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

pub fn api_versions(error_code: i16, version: i16) -> ApiVersionsResponse {
    let apis = APIS.iter().map(|&(key, min, max)| {
        ApiVersion::default().with_api_key(key as i16).with_min_version(min).with_max_version(max)
    });
    let (name, level) = TRANSACTION_FEATURE;
    let supported = SupportedFeatureKey::default().with_name(name.clone()).with_max_version(level);
    // Clients that use earlier versions fail if a feature can be off, which is level 0.
    let supported = if version >= 4 { vec![supported] } else { Vec::new() };
    let finalized = FinalizedFeatureKey::default()
        .with_name(name)
        .with_max_version_level(level)
        .with_min_version_level(level);
    ApiVersionsResponse::default()
        .with_error_code(error_code)
        .with_api_keys(apis.collect())
        .with_supported_features(supported)
        .with_finalized_features(vec![finalized])
        .with_finalized_features_epoch(0)
}

impl Broker {
    /// `None` means the client expects no response. Errors close the connection.
    pub async fn handle(
        &self,
        request: RequestKind,
        version: i16,
        client: &Client,
    ) -> anyhow::Result<Option<ResponseKind>> {
        Ok(Some(match request {
            RequestKind::ApiVersions(_) => ResponseKind::ApiVersions(api_versions(0, version)),
            RequestKind::Produce(r) => {
                let acks = r.acks;
                let deadline = Instant::now() + Duration::from_millis(r.timeout_ms.max(0) as u64);
                let (mut response, pending) = self.produce(r, version).await;
                confirm(&mut response, pending, deadline).await;
                if acks == 0 {
                    let failed = response.responses.iter().flat_map(|t| &t.partition_responses);
                    // Closing is the only way to tell this client about a failure.
                    anyhow::ensure!(
                        failed.into_iter().all(|p| p.error_code == 0),
                        "produce with acks=0 failed"
                    );
                    return Ok(None);
                }
                ResponseKind::Produce(response)
            }
            RequestKind::Fetch(r) => ResponseKind::Fetch(self.fetch(r, version).await),
            RequestKind::ListOffsets(r) => {
                ResponseKind::ListOffsets(block_in_place(|| self.list_offsets(r, version)))
            }
            RequestKind::Metadata(r) => ResponseKind::Metadata(block_in_place(|| self.metadata(r, version))),
            RequestKind::CreateTopics(r) => {
                ResponseKind::CreateTopics(block_in_place(|| self.create_topics(r)))
            }
            RequestKind::DeleteTopics(r) => {
                ResponseKind::DeleteTopics(block_in_place(|| self.delete_topics(r, version)))
            }
            RequestKind::CreatePartitions(r) => {
                ResponseKind::CreatePartitions(block_in_place(|| self.create_partitions(r)))
            }
            RequestKind::ElectLeaders(r) => {
                ResponseKind::ElectLeaders(block_in_place(|| self.elect_leaders(r)))
            }
            RequestKind::AlterPartitionReassignments(r) => {
                ResponseKind::AlterPartitionReassignments(self.alter_reassignments(r).await)
            }
            RequestKind::ListPartitionReassignments(r) => {
                ResponseKind::ListPartitionReassignments(self.list_reassignments(r))
            }
            RequestKind::UnregisterBroker(r) => ResponseKind::UnregisterBroker(self.unregister(r).await),
            RequestKind::DescribeLogDirs(r) => {
                ResponseKind::DescribeLogDirs(block_in_place(|| self.describe_log_dirs(r)))
            }
            RequestKind::InitProducerId(r) => {
                ResponseKind::InitProducerId(self.init_producer_id(r, version).await)
            }
            RequestKind::AddPartitionsToTxn(r) => {
                ResponseKind::AddPartitionsToTxn(self.add_partitions_to_txn(r, version).await)
            }
            RequestKind::AddOffsetsToTxn(r) => {
                ResponseKind::AddOffsetsToTxn(self.add_offsets_to_txn(r, version).await)
            }
            RequestKind::TxnOffsetCommit(r) => {
                ResponseKind::TxnOffsetCommit(self.txn_offset_commit(r, version).await)
            }
            RequestKind::EndTxn(r) => ResponseKind::EndTxn(self.end_txn(r, version).await),
            RequestKind::DescribeProducers(r) => ResponseKind::DescribeProducers(self.describe_producers(r)),
            RequestKind::DescribeTransactions(r) => {
                ResponseKind::DescribeTransactions(self.describe_transactions(r))
            }
            RequestKind::ListTransactions(r) => ResponseKind::ListTransactions(self.list_transactions(r)),
            RequestKind::DescribeConfigs(r) => ResponseKind::DescribeConfigs(self.describe_configs(r)),
            RequestKind::IncrementalAlterConfigs(r) => {
                ResponseKind::IncrementalAlterConfigs(block_in_place(|| self.alter_configs(r)))
            }
            RequestKind::FindCoordinator(r) => {
                ResponseKind::FindCoordinator(self.find_coordinator(r, version))
            }
            RequestKind::JoinGroup(r) => ResponseKind::JoinGroup(self.join_group(r, version, client).await),
            RequestKind::SyncGroup(r) => ResponseKind::SyncGroup(self.sync_group(r).await),
            RequestKind::Heartbeat(r) => ResponseKind::Heartbeat(self.heartbeat(r)),
            RequestKind::LeaveGroup(r) => ResponseKind::LeaveGroup(self.leave_group(r, version)),
            RequestKind::OffsetCommit(r) => ResponseKind::OffsetCommit(self.offset_commit(r, version).await),
            RequestKind::OffsetFetch(r) => ResponseKind::OffsetFetch(self.offset_fetch(r, version).await),
            RequestKind::ListGroups(r) => ResponseKind::ListGroups(self.list_groups(r)),
            RequestKind::DescribeGroups(r) => ResponseKind::DescribeGroups(self.describe_groups(r, version)),
            RequestKind::DeleteGroups(r) => ResponseKind::DeleteGroups(self.delete_groups(r).await),
            RequestKind::OffsetDelete(r) => ResponseKind::OffsetDelete(self.offset_delete(r).await),
            _ => anyhow::bail!("API is advertised but has no handler"),
        }))
    }

    /// Finds a topic by id in the versions that send ids, otherwise by name.
    pub(crate) fn lookup(&self, by_id: bool, name: &str, id: Uuid) -> Result<Arc<Topic>, ResponseError> {
        if by_id {
            self.catalog.by_id(id).ok_or(ResponseError::UnknownTopicId)
        } else {
            self.catalog.by_name(name).ok_or(ResponseError::UnknownTopicOrPartition)
        }
    }

    /// Also returns the batches that must reach other nodes before the answer is true.
    pub(crate) async fn produce(
        &self,
        request: ProduceRequest,
        version: i16,
    ) -> (ProduceResponse, Vec<Pending>) {
        let now = now_ms();
        let acks_valid = (-1..=1).contains(&request.acks);
        let topics: Vec<_> = request
            .topic_data
            .iter()
            // Version 13 replaced names with ids; the unused one stays at its default.
            .map(|t| self.lookup(t.name.is_empty(), &t.name, t.topic_id))
            .collect();
        // Transactional batches, valid or not: a client that gets an error aborts.
        let mut permits = HashMap::new();
        let mut unknown = Vec::new();
        for (t, topic) in request.topic_data.iter().zip(&topics) {
            let Ok(topic) = topic else { continue };
            for p in t.partition_data.iter().filter(|_| acks_valid) {
                let Ok(partition) = topic.partition(p.index) else { continue };
                let header = p.records.as_ref().and_then(|r| BatchHeader::parse(r));
                let Some(h) = header.filter(BatchHeader::is_transactional) else { continue };
                let (sender, key) = ((h.producer_id, h.producer_epoch), (topic.id, p.index));
                let log = partition.log();
                permits.insert(key, log.permit(h.producer_id));
                if !log.is_in_transaction(sender) {
                    unknown.push((sender, key));
                }
            }
        }
        if !unknown.is_empty() {
            let id = request.transactional_id.as_ref().map_or("", |id| id.as_str());
            let keys: Vec<_> = unknown.iter().map(|b| b.1).collect();
            // Older versions come after a request that adds the partitions.
            let results = self.request_enlisting(id, unknown, version >= 12).await;
            for (i, key) in keys.into_iter().enumerate() {
                let result = results.as_ref().map_or_else(|e| Err(*e), |results| results[i]);
                if let Err(e) = result {
                    permits.insert(key, Err(e));
                }
            }
        }
        block_in_place(|| self.append(request, &topics, &permits, now))
    }

    /// Writes the batches of a produce request. Those of transactions need a permit.
    fn append(
        &self,
        request: ProduceRequest,
        topics: &[Result<Arc<Topic>, ResponseError>],
        permits: &HashMap<Key, Result<Permit, ResponseError>>,
        now: i64,
    ) -> (ProduceResponse, Vec<Pending>) {
        let acks_valid = (-1..=1).contains(&request.acks);
        let mut pending = Vec::new();
        let responses = request
            .topic_data
            .into_iter()
            .zip(topics)
            .enumerate()
            .map(|(i, (t, topic))| {
                let partitions = t.partition_data.iter().enumerate().map(|(j, p)| {
                    let result = (|| {
                        if !acks_valid {
                            return Err(ResponseError::InvalidRequiredAcks);
                        }
                        let topic = topic.as_ref().map_err(|e| *e)?;
                        if is_internal(&self.catalog, &topic.name) {
                            return Err(ResponseError::InvalidTopicException);
                        }
                        let partition = topic.partition(p.index)?;
                        let records = p.records.clone().unwrap_or_default();
                        let header = validate(&records, topic.settings.max_message_bytes as usize, now)?;
                        if topic.settings.compact {
                            validate_keys(&header, &records)?;
                        }
                        let permit = if header.is_transactional() {
                            // Without one, this node was not yet the leader.
                            let permit = permits.get(&(topic.id, p.index)).copied();
                            Some(permit.unwrap_or(Err(ResponseError::NotLeaderOrFollower))?)
                        } else {
                            None
                        };
                        let min_isr = match topic.placement(p.index) {
                            // More than there can be would never work.
                            Some(p) if request.acks == -1 => {
                                p.replicas.len().min(topic.settings.min_insync_replicas as usize)
                            }
                            _ => 1,
                        };
                        let appended = partition.append_if(&records, &header, min_isr, permit)?;
                        if request.acks == -1 && partition.is_confirmed(&appended, min_isr) != Ok(true) {
                            let partition = Arc::clone(partition);
                            pending.push(Pending { place: (i, j), partition, appended, min_isr });
                        }
                        Ok(appended.base_offset)
                    })();
                    PartitionProduceResponse::default()
                        .with_index(p.index)
                        .with_error_code(code(&result))
                        .with_base_offset(result.unwrap_or(-1))
                });
                let partitions = partitions.collect();
                TopicProduceResponse::default()
                    .with_name(t.name)
                    .with_topic_id(t.topic_id)
                    .with_partition_responses(partitions)
            })
            .collect();
        (ProduceResponse::default().with_responses(responses), pending)
    }

    /// Answers once `min_bytes` are available, something failed, or time is up.
    ///
    /// Always replies with session id 0, which tells the client that incremental
    /// fetch sessions are not in use and every request must be complete.
    async fn fetch(&self, request: FetchRequest, version: i16) -> FetchResponse {
        if request.session_id != 0 {
            return FetchResponse::default().with_error_code(ResponseError::FetchSessionIdNotFound.code());
        }
        let deadline = Instant::now() + Duration::from_millis(request.max_wait_ms.max(0) as u64);
        let min_bytes = request.min_bytes.max(0) as usize;
        loop {
            // Another node may lead by the next time.
            let topics: Vec<_> =
                request.topics.iter().map(|t| self.lookup(version >= 13, &t.topic, t.topic_id)).collect();
            let waiter = Arc::new(Notify::new());
            // Registered before reading, so nothing in between is missed.
            if min_bytes > 0 {
                for (t, topic) in request.topics.iter().zip(&topics) {
                    let Ok(topic) = topic else { continue };
                    for partition in t.partitions.iter().filter_map(|p| topic.partition(p.partition).ok()) {
                        partition.notify_on_change(&waiter);
                    }
                }
            }
            let (response, bytes, failed) = block_in_place(|| fetch_once(&request, &topics));
            if bytes >= min_bytes || failed || timeout_at(deadline, waiter.notified()).await.is_err() {
                return response;
            }
        }
    }

    fn list_offsets(&self, request: ListOffsetsRequest, version: i16) -> ListOffsetsResponse {
        const LATEST: i64 = -1;
        const EARLIEST: i64 = -2;
        const MAX_TIMESTAMP: i64 = -3;
        const EARLIEST_LOCAL: i64 = -4;
        const LATEST_TIERED: i64 = -5;

        let committed = request.isolation_level == READ_COMMITTED;
        let topics = request.topics.into_iter().map(|t| {
            let topic = self.lookup(false, &t.name, Uuid::nil());
            let partitions = t.partitions.iter().map(|p| {
                let found = (|| {
                    let topic = topic.as_ref().map_err(|e| *e)?;
                    let partition = topic.partition(p.partition_index)?;
                    let epoch = check_epoch(partition, p.current_leader_epoch)?;
                    // Taken first: what is found later may be beyond it, but not hidden.
                    let (start, end, catching_up) = {
                        let log = partition.log();
                        let end = if committed { log.last_stable_offset() } else { log.high_watermark() };
                        (log.start_offset(), end, log.is_catching_up())
                    };
                    if catching_up && !matches!(p.timestamp, EARLIEST | EARLIEST_LOCAL) {
                        // Another leader may have told clients about a later end.
                        return Err(match version {
                            5.. => ResponseError::OffsetNotAvailable,
                            _ => ResponseError::LeaderNotAvailable,
                        });
                    }
                    let visible = |found: Option<(i64, i64)>| found.filter(|f| !committed || f.0 < end);
                    let found = match p.timestamp {
                        LATEST => return Ok(Some((end, -1, epoch))),
                        // Without tiered storage, all data is local.
                        EARLIEST | EARLIEST_LOCAL => Some((start, -1)),
                        LATEST_TIERED => None,
                        MAX_TIMESTAMP => visible(partition.offset_of_max_time()?),
                        t if t >= 0 => visible(partition.offset_for_time(t)?),
                        _ => return Err(ResponseError::UnsupportedVersion),
                    };
                    Ok(found.map(|(offset, time)| (offset, time, partition.log().epoch_at(offset))))
                })();
                let mut response = ListOffsetsPartitionResponse::default()
                    .with_partition_index(p.partition_index)
                    .with_error_code(code(&found));
                if let Ok(Some((offset, timestamp, epoch))) = found {
                    response.offset = offset;
                    response.timestamp = timestamp;
                    if version >= 4 {
                        response.leader_epoch = epoch;
                    }
                }
                response
            });
            let partitions = partitions.collect();
            ListOffsetsTopicResponse::default().with_name(t.name).with_partitions(partitions)
        });
        ListOffsetsResponse::default().with_topics(topics.collect())
    }

    fn metadata(&self, request: MetadataRequest, version: i16) -> MetadataResponse {
        let up = self.brokers();
        let topics = match request.topics {
            // Version 0 has no null, so an empty list means all topics.
            None => self.catalog.all().iter().map(|t| self.describe(t, &up)).collect(),
            Some(t) if version == 0 && t.is_empty() => {
                self.catalog.all().iter().map(|t| self.describe(t, &up)).collect()
            }
            Some(topics) => topics
                .into_iter()
                .map(|t| {
                    let found = match &t.name {
                        Some(name) => self.find_or_create(name, request.allow_auto_topic_creation),
                        None => self.lookup(true, "", t.topic_id),
                    };
                    match found {
                        Ok(topic) => self.describe(&topic, &up),
                        Err(e) => MetadataResponseTopic::default()
                            .with_error_code(e.code())
                            .with_name(t.name)
                            .with_topic_id(t.topic_id),
                    }
                })
                .collect(),
        };
        let brokers = up.into_iter().map(|(id, address)| {
            MetadataResponseBroker::default()
                .with_node_id(BrokerId(id))
                .with_host(string(address.host))
                .with_port(address.port.into())
        });
        // Any node will do as the controller, since they pass requests on.
        let controller = self.catalog.proposals().and_then(|p| p.leader()).unwrap_or(self.node_id);
        MetadataResponse::default()
            .with_brokers(brokers.collect())
            .with_cluster_id(Some(string(self.catalog.cluster_id())))
            .with_controller_id(BrokerId(controller))
            .with_topics(topics)
    }

    fn find_or_create(&self, name: &str, allowed: bool) -> Result<Arc<Topic>, ResponseError> {
        if let Some(topic) = self.catalog.by_name(name) {
            return Ok(topic);
        }
        check_name(name).map_err(|e| e.0)?;
        if !(allowed && self.auto_create_topics) || is_internal(&self.catalog, name) {
            return Err(ResponseError::UnknownTopicOrPartition);
        }
        let defaults = &self.catalog.defaults;
        let (partitions, replication) = (defaults.partitions, defaults.replication);
        match self.catalog.create(name, partitions, replication, vec![], Overrides::new(), false) {
            // Another connection may have created it just now.
            Ok(_) | Err(ApiError(ResponseError::TopicAlreadyExists, _)) => {
                self.catalog.by_name(name).ok_or(ResponseError::UnknownTopicOrPartition)
            }
            Err(e) => Err(e.0),
        }
    }

    fn describe(&self, topic: &Topic, up: &BTreeMap<NodeId, Address>) -> MetadataResponseTopic {
        let partitions = (0..topic.len())
            .map(|i| {
                let response = MetadataResponsePartition::default().with_partition_index(i);
                let Some(p) = topic.placement(i) else {
                    let me = BrokerId(self.node_id);
                    return response
                        .with_leader_id(me)
                        .with_leader_epoch(0)
                        .with_replica_nodes(vec![me])
                        .with_isr_nodes(vec![me]);
                };
                let ids = |nodes: &[NodeId]| nodes.iter().copied().map(BrokerId).collect();
                let offline: Vec<_> = p.replicas.iter().copied().filter(|n| !up.contains_key(n)).collect();
                let error = p.leader.map_or(ResponseError::LeaderNotAvailable.code(), |_| 0);
                response
                    .with_error_code(error)
                    .with_leader_id(BrokerId(p.leader.unwrap_or(-1)))
                    .with_leader_epoch(p.epoch)
                    .with_replica_nodes(ids(&p.replicas))
                    .with_isr_nodes(ids(&p.isr))
                    .with_offline_replicas(ids(&offline))
            })
            .collect();
        MetadataResponseTopic::default()
            .with_name(Some(TopicName(string(&topic.name))))
            .with_topic_id(topic.id)
            .with_is_internal(is_internal(&self.catalog, &topic.name))
            .with_partitions(partitions)
    }

    fn create_topics(&self, request: CreateTopicsRequest) -> CreateTopicsResponse {
        let topics = request.topics.into_iter().map(|t| {
            let result = self.create_topic(&t, request.validate_only);
            let response = CreatableTopicResult::default().with_name(t.name);
            match result {
                Ok((id, partitions, replication, overrides, settings)) => response
                    .with_topic_id(id)
                    .with_num_partitions(partitions)
                    .with_replication_factor(replication as i16)
                    .with_configs(Some(
                        config_entries(&overrides, &settings)
                            .map(|(name, _, value, source)| {
                                CreatableTopicConfigs::default()
                                    .with_name(StrBytes::from_static_str(name))
                                    .with_value(Some(string(value)))
                                    .with_config_source(source)
                            })
                            .collect(),
                    )),
                Err(ApiError(e, message)) => {
                    response.with_error_code(e.code()).with_error_message(Some(string(message)))
                }
            }
        });
        CreateTopicsResponse::default().with_topics(topics.collect())
    }

    /// Refuses changes to the topics in which the brokers keep what they must not forget.
    fn check_changeable(&self, topic: &str) -> ApiResult<()> {
        if !is_internal(&self.catalog, topic) {
            return Ok(());
        }
        let message = format!("Only the brokers themselves may create or change the topic '{topic}'.");
        Err(ApiError(ResponseError::InvalidTopicException, message))
    }

    fn create_topic(
        &self,
        t: &CreatableTopic,
        dry_run: bool,
    ) -> ApiResult<(Uuid, i32, usize, Overrides, TopicSettings)> {
        self.check_changeable(&t.name)?;
        let mut partitions = t.num_partitions;
        let mut replication = match t.replication_factor {
            -1 => self.catalog.defaults.replication,
            n => usize::try_from(n).unwrap_or(0),
        };
        let mut nodes = Vec::new();
        if !t.assignments.is_empty() {
            let mut assignments: Vec<_> = t.assignments.iter().collect();
            assignments.sort_unstable_by_key(|a| a.partition_index);
            partitions = assignments.len() as i32;
            if !assignments.iter().map(|a| a.partition_index).eq(0..partitions) {
                return Err(ApiError(
                    ResponseError::InvalidReplicaAssignment,
                    "Partitions must be numbered from 0 without gaps.".into(),
                ));
            }
            nodes = self.assignment(assignments.iter().map(|a| a.broker_ids.as_slice()))?;
            replication = nodes.first().map_or(1, Vec::len);
            if replication == 0 {
                return Err(ApiError(
                    ResponseError::InvalidReplicaAssignment,
                    "Every partition needs a broker.".into(),
                ));
            }
        }
        if partitions == -1 {
            partitions = self.catalog.defaults.partitions;
        }
        let mut overrides = Overrides::new();
        for c in &t.configs {
            overrides.insert(c.name.to_string(), required(&c.name, c.value.as_ref())?);
        }
        let settings = self.catalog.defaults.settings.with(&overrides)?;
        let id = self.catalog.create(&t.name, partitions, replication, nodes, overrides.clone(), dry_run)?;
        Ok((id, partitions, replication, overrides, settings))
    }

    /// Where clients reach the brokers.
    pub(crate) fn brokers(&self) -> BTreeMap<NodeId, Address> {
        let mut brokers = self.catalog.brokers();
        if brokers.is_empty() {
            let address = Address { host: self.advertised_host.clone(), port: self.advertised_port };
            brokers.insert(self.node_id, address);
        }
        brokers
    }

    /// The nodes asked for, or nothing if there is no choice.
    fn assignment<'a>(&self, replicas: impl Iterator<Item = &'a [BrokerId]>) -> ApiResult<Vec<Vec<NodeId>>> {
        let nodes: Vec<Vec<_>> = replicas.map(|r| r.iter().map(|node| node.0).collect()).collect();
        if self.catalog.is_member() {
            return Ok(nodes);
        }
        if nodes.iter().all(|r| *r == [self.node_id]) {
            return Ok(Vec::new());
        }
        Err(ApiError(
            ResponseError::InvalidReplicaAssignment,
            format!("Every partition must be assigned to broker {} only.", self.node_id),
        ))
    }

    fn delete_topics(&self, request: DeleteTopicsRequest, version: i16) -> DeleteTopicsResponse {
        // Before version 6 there was only a list of names.
        let mut wanted: Vec<_> = request.topics.into_iter().map(|t| (t.name, t.topic_id)).collect();
        wanted.extend(request.topic_names.into_iter().map(|n| (Some(n), Uuid::nil())));
        let responses = wanted.into_iter().map(|(name, id)| {
            let look = || self.lookup(name.is_none(), name.as_deref().map_or("", |n| n.as_str()), id);
            let result = self
                .catalog
                .find_blocking(|_| look().ok())
                .and_then(|found| found.map_or_else(look, Ok).map_err(|e| ApiError(e, e.to_string())))
                .and_then(|topic| {
                    self.check_changeable(&topic.name)?;
                    self.catalog.delete(&topic)?;
                    self.groups.forget_topics(&self.catalog);
                    Ok(topic)
                });
            match result {
                Ok(topic) => DeletableTopicResult::default()
                    .with_name(Some(TopicName(string(&topic.name))))
                    .with_topic_id(if version >= 6 { topic.id } else { Uuid::nil() }),
                Err(ApiError(e, message)) => DeletableTopicResult::default()
                    .with_name(name)
                    .with_topic_id(id)
                    .with_error_code(e.code())
                    .with_error_message((version >= 5).then(|| string(message))),
            }
        });
        DeleteTopicsResponse::default().with_responses(responses.collect())
    }

    fn create_partitions(&self, request: CreatePartitionsRequest) -> CreatePartitionsResponse {
        let results = request.topics.into_iter().map(|t| {
            let replicas = t.assignments.iter().flatten().map(|a| a.broker_ids.as_slice());
            let result = self
                .check_changeable(&t.name)
                .and_then(|()| self.assignment(replicas))
                .and_then(|nodes| self.catalog.grow(&t.name, t.count, nodes, request.validate_only));
            let response = CreatePartitionsTopicResult::default().with_name(t.name);
            match result {
                Ok(()) => response,
                Err(ApiError(e, message)) => {
                    response.with_error_code(e.code()).with_error_message(Some(string(message)))
                }
            }
        });
        CreatePartitionsResponse::default().with_results(results.collect())
    }

    fn alter_configs(&self, request: IncrementalAlterConfigsRequest) -> IncrementalAlterConfigsResponse {
        let responses = request.resources.into_iter().map(|r| {
            let result = if r.resource_type == TOPIC_RESOURCE {
                let change = |overrides: &mut Overrides, now: &_| {
                    let before = overrides.clone();
                    change_settings(&r.configs, overrides, now)?;
                    // Tools that move partitions remove settings that were never there.
                    if *overrides == before { Ok(()) } else { self.check_changeable(&r.resource_name) }
                };
                self.catalog.alter(&r.resource_name, change, request.validate_only)
            } else if r.resource_type == BROKER_RESOURCE
                && r.configs.iter().all(|c| c.config_operation == DELETE)
            {
                // Brokers have none, so there is nothing to do. Tools ask for this to clean up.
                Ok(())
            } else {
                Err(ApiError(ResponseError::InvalidRequest, "Only topic settings can be changed.".into()))
            };
            let response = AlterConfigsResourceResponse::default()
                .with_resource_type(r.resource_type)
                .with_resource_name(r.resource_name);
            match result {
                Ok(()) => response,
                Err(ApiError(e, message)) => {
                    response.with_error_code(e.code()).with_error_message(Some(string(message)))
                }
            }
        });
        IncrementalAlterConfigsResponse::default().with_responses(responses.collect())
    }

    fn describe_configs(&self, request: DescribeConfigsRequest) -> DescribeConfigsResponse {
        let results = request.resources.into_iter().map(|r| {
            let result = DescribeConfigsResult::default()
                .with_resource_type(r.resource_type)
                .with_resource_name(r.resource_name.clone());
            if r.resource_type != TOPIC_RESOURCE {
                return result.with_error_code(ResponseError::InvalidRequest.code()).with_error_message(
                    Some(StrBytes::from_static_str("Only topic settings can be described.")),
                );
            }
            let Some(topic) = self.catalog.by_name(&r.resource_name) else {
                return result.with_error_code(ResponseError::UnknownTopicOrPartition.code());
            };
            // Like Kafka, an empty list asks for everything, just as null does.
            let keys = r.configuration_keys.as_deref().unwrap_or_default();
            let wanted = |name: &str| keys.is_empty() || keys.iter().any(|k| k.as_str() == name);
            let configs = config_entries(&topic.overrides, &topic.settings).filter(|(name, ..)| wanted(name));
            result.with_configs(
                configs
                    .map(|(name, kind, value, source)| {
                        DescribeConfigsResourceResult::default()
                            .with_name(StrBytes::from_static_str(name))
                            .with_value(Some(string(value)))
                            .with_config_source(source)
                            .with_config_type(kind as i8)
                    })
                    .collect(),
            )
        });
        DescribeConfigsResponse::default().with_results(results.collect())
    }
}

/// Name, type, value and source of every topic setting.
fn config_entries(
    overrides: &Overrides,
    settings: &TopicSettings,
) -> impl Iterator<Item = (&'static str, Kind, String, i8)> {
    const TOPIC: i8 = 1;
    const DEFAULT: i8 = 5;
    SETTINGS.iter().map(|&(name, kind)| match overrides.get(name) {
        Some(value) => (name, kind, value.clone(), TOPIC),
        None => (name, kind, settings.get(name), DEFAULT),
    })
}

fn required(name: &str, value: Option<&StrBytes>) -> Result<String, ApiError> {
    value.map(|v| v.trim().to_owned()).ok_or_else(|| {
        ApiError(ResponseError::InvalidConfig, format!("Null value not supported for topic configs: {name}"))
    })
}

/// Type code of a broker in the APIs for settings.
const BROKER_RESOURCE: i8 = 4;
/// The operation that removes a setting.
const DELETE: i8 = 1;

/// Applies the operations of one IncrementalAlterConfigs resource.
fn change_settings(
    changes: &[AlterableConfig],
    overrides: &mut Overrides,
    now: &TopicSettings,
) -> Result<(), ApiError> {
    const SET: i8 = 0;
    const APPEND: i8 = 2;
    const SUBTRACT: i8 = 3;
    for (i, c) in changes.iter().enumerate() {
        let name = c.name.as_str();
        if changes[..i].iter().any(|earlier| earlier.name == c.name) {
            return Err(ApiError(ResponseError::InvalidRequest, format!("{name} is given more than once")));
        }
        match c.config_operation {
            SET => {
                overrides.insert(name.to_owned(), required(name, c.value.as_ref())?);
            }
            DELETE => {
                overrides.remove(name);
            }
            APPEND | SUBTRACT if name == CLEANUP_POLICY => {
                let operand = required(name, c.value.as_ref())?;
                let operand = list(&operand);
                let current = overrides.get(name).cloned().unwrap_or_else(|| now.get(name));
                let mut items = list(&current);
                items.retain(|item| !operand.contains(item));
                if c.config_operation == APPEND {
                    items.extend(operand);
                }
                overrides.insert(name.to_owned(), items.join(","));
            }
            APPEND | SUBTRACT => {
                return Err(ApiError(
                    ResponseError::InvalidConfig,
                    format!("Can't append to or subtract from {name}, as it is not a list."),
                ));
            }
            other => {
                return Err(ApiError(ResponseError::InvalidRequest, format!("Unknown operation {other}")));
            }
        }
    }
    Ok(())
}

/// Clients send the epoch they last saw, or -1. Returns the current one.
fn check_epoch(partition: &Partition, seen: i32) -> Result<i32, ResponseError> {
    let epoch = partition.log().leads_in().ok_or(ResponseError::NotLeaderOrFollower)?;
    match seen {
        _ if seen > epoch => Err(ResponseError::UnknownLeaderEpoch),
        0.. if seen < epoch => Err(ResponseError::FencedLeaderEpoch),
        _ => Ok(epoch),
    }
}

/// A batch that this node has stored, but maybe not everyone in sync.
pub(crate) struct Pending {
    /// Topic and partition in the response, by position.
    place: (usize, usize),
    partition: Arc<Partition>,
    appended: Appended,
    min_isr: usize,
}

/// Waits until everyone in sync has all batches, and changes the answers of those for
/// which that does not happen in time.
async fn confirm(response: &mut ProduceResponse, mut pending: Vec<Pending>, deadline: Instant) {
    let mut refuse = |(topic, partition): (usize, usize), e: ResponseError| {
        let answer = &mut response.responses[topic].partition_responses[partition];
        answer.error_code = e.code();
        answer.base_offset = -1;
    };
    loop {
        let waiter = Arc::new(Notify::new());
        pending.iter().for_each(|p| p.partition.notify_on_change(&waiter));
        pending.retain(|p| match p.partition.is_confirmed(&p.appended, p.min_isr) {
            Ok(confirmed) => !confirmed,
            Err(e) => {
                refuse(p.place, e);
                false
            }
        });
        if pending.is_empty() {
            return;
        }
        if timeout_at(deadline, waiter.notified()).await.is_err() {
            pending.iter().for_each(|p| refuse(p.place, ResponseError::RequestTimedOut));
            return;
        }
    }
}

/// Reads whatever is available now. Also returns its size and whether any partition failed.
fn fetch_once(
    request: &FetchRequest,
    topics: &[Result<Arc<Topic>, ResponseError>],
) -> (FetchResponse, usize, bool) {
    let limit = (request.max_bytes.max(0) as usize).min(FETCH_MAX_BYTES);
    let committed = request.isolation_level == READ_COMMITTED;
    let mut total = 0;
    let mut failed = false;
    let responses = request
        .topics
        .iter()
        .zip(topics)
        .map(|(t, topic)| {
            let partitions = t.partitions.iter().map(|p| {
                let result = (|| {
                    let topic = topic.as_ref().map_err(|e| *e)?;
                    let partition = topic.partition(p.partition)?;
                    check_epoch(partition, p.current_leader_epoch)?;
                    let room = (p.partition_max_bytes.max(0) as usize).min(limit.saturating_sub(total));
                    // One batch always gets through, or a consumer whose limits
                    // are smaller than the next batch would be stuck forever.
                    partition.fetch(p.fetch_offset, room, total == 0, committed)
                })();
                let response = PartitionData::default()
                    .with_partition_index(p.partition)
                    .with_error_code(code(&result))
                    .with_aborted_transactions(committed.then(Vec::new));
                match result {
                    Ok(f) => {
                        total += f.records.len();
                        let aborted = f.aborted.iter().map(|a| {
                            AbortedTransaction::default()
                                .with_producer_id(ProducerId(a.producer_id))
                                .with_first_offset(a.first_offset)
                        });
                        response
                            .with_aborted_transactions(committed.then(|| aborted.collect()))
                            .with_high_watermark(f.high_watermark)
                            .with_last_stable_offset(f.last_stable_offset)
                            .with_log_start_offset(f.start_offset)
                            .with_records(Some(f.records))
                    }
                    Err(_) => {
                        failed = true;
                        response.with_high_watermark(-1).with_records(Some(Bytes::new()))
                    }
                }
            });
            let partitions = partitions.collect();
            FetchableTopicResponse::default()
                .with_topic(t.topic.clone())
                .with_topic_id(t.topic_id)
                .with_partitions(partitions)
        })
        .collect();
    (FetchResponse::default().with_responses(responses), total, failed)
}

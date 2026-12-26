//! The group coordinator: all groups, their timers and offsets, and the APIs for them.
//!
//! Offsets survive a restart but memberships do not. Members are then told that
//! they are unknown, join again, and continue from the committed offsets.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use kafka_protocol::ResponseError;
use kafka_protocol::messages::delete_groups_response::DeletableGroupResult;
use kafka_protocol::messages::describe_groups_response::{DescribedGroup, DescribedGroupMember};
use kafka_protocol::messages::find_coordinator_response::Coordinator;
use kafka_protocol::messages::leave_group_response::MemberResponse;
use kafka_protocol::messages::list_groups_response::ListedGroup;
use kafka_protocol::messages::offset_commit_response::{
    OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use kafka_protocol::messages::offset_delete_response::{
    OffsetDeleteResponsePartition, OffsetDeleteResponseTopic,
};
use kafka_protocol::messages::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartition, OffsetFetchResponsePartitions,
    OffsetFetchResponseTopic, OffsetFetchResponseTopics,
};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use tokio::sync::Notify;
use tokio::task::block_in_place;
use tokio::time::{Instant, sleep_until};
use tracing::{error, info};
use uuid::Uuid;

use crate::catalog::{Catalog, Topic};
use crate::group::{Client, Group, State, join_error, sync_error};
use crate::handlers::{Broker, code, now_ms, string};
use crate::offsets::{Committed, Key, Offsets};

/// Kafka's `group.min.session.timeout.ms` and `group.max.session.timeout.ms`.
const SESSION_TIMEOUT_MS: std::ops::RangeInclusive<i32> = 6_000..=1_800_000;
/// Kafka's `offset.metadata.max.bytes`.
const MAX_METADATA: usize = 4096;
/// Kafka's `offsets.retention.check.interval.ms`.
const EXPIRY_INTERVAL: Duration = Duration::from_secs(600);
const CLASSIC: &str = "Classic";
const CONSUMER: &str = "consumer";

#[derive(Debug, Clone, Copy)]
pub struct Settings {
    /// How long the first member of a group waits for others.
    pub initial_rebalance_delay: Duration,
    /// How long offsets are kept once nobody uses them.
    pub offsets_retention: Duration,
}

pub struct Groups {
    settings: Settings,
    /// One lock for everything: a commit must not slip past a rebalance, and
    /// no operation takes long.
    inner: Mutex<Inner>,
    /// Signalled when `Inner::wake_at` becomes earlier.
    rescheduled: Notify,
}

struct Inner {
    /// Groups that have, or recently had, members.
    live: HashMap<String, Group>,
    offsets: Offsets,
    /// Offsets in open transactions: by group, then by transactional id.
    pending: HashMap<String, HashMap<String, BTreeSet<Key>>>,
    wake_at: Option<Instant>,
    opened: Instant,
}

impl Groups {
    pub fn open(dir: &Path, settings: Settings, catalog: &Catalog) -> anyhow::Result<Self> {
        let offsets = Offsets::open(dir, |id| catalog.by_id(id).is_some())?;
        info!("loaded the offsets of {} groups", offsets.groups().len());
        let inner = Inner {
            live: HashMap::new(),
            offsets,
            pending: HashMap::new(),
            wake_at: None,
            opened: Instant::now(),
        };
        Ok(Self { settings, inner: Mutex::new(inner), rescheduled: Notify::new() })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().expect("groups lock")
    }

    /// Runs `f` on a group and makes sure that its next deadline is not missed.
    /// `None` if there is no such group and `create` is false.
    fn with<T>(&self, id: &str, create: bool, f: impl FnOnce(&mut Group, Instant) -> T) -> Option<T> {
        let mut inner = self.lock();
        // Read under the lock, so that groups see time moving forward only.
        let now = Instant::now();
        if create && !inner.live.contains_key(id) {
            inner.live.insert(id.to_owned(), Group::new(self.settings.initial_rebalance_delay, now));
        }
        let group = inner.live.get_mut(id)?;
        let result = f(group, now);
        let next = group.next_deadline();
        if next.is_some_and(|t| inner.wake_at.is_none_or(|w| t < w)) {
            inner.wake_at = next;
            self.rescheduled.notify_one();
        }
        Some(result)
    }

    /// Whether the sender may commit offsets for the group in a transaction.
    pub(crate) fn check_transactional_commit(&self, r: &TxnOffsetCommitRequest) -> Result<(), ResponseError> {
        let generation = r.generation_id_or_member_epoch;
        match self.lock().live.get_mut(r.group_id.as_str()) {
            Some(g) => {
                let instance = r.group_instance_id.as_ref();
                g.check_transactional_commit(&r.member_id, instance, generation, Instant::now())
            }
            None if generation < 0 => Ok(()),
            None => Err(ResponseError::IllegalGeneration),
        }
    }

    /// Notes that a transaction will commit these offsets unless it is aborted.
    pub(crate) fn add_pending(&self, transaction: &str, group: &str, keys: impl Iterator<Item = Key>) {
        let mut inner = self.lock();
        let group = inner.pending.entry(group.to_owned()).or_default();
        group.entry(transaction.to_owned()).or_default().extend(keys);
    }

    /// Commits or drops a transaction's offsets. `done` runs before anyone can see
    /// the result, or change it.
    pub(crate) fn end_transaction(
        &self,
        transaction: &str,
        offsets: BTreeMap<String, Vec<(Key, Committed)>>,
        commit: bool,
        done: impl FnOnce() -> Result<(), ResponseError>,
    ) -> Result<(), ResponseError> {
        if offsets.is_empty() {
            return done();
        }
        let mut inner = self.lock();
        let groups: Vec<_> = offsets.keys().cloned().collect();
        for (group, mut offsets) in offsets.into_iter().filter(|_| commit) {
            // Somebody may have committed outside of the transaction since.
            let known = inner.offsets.groups().get(&group);
            offsets.retain(|(key, new)| known.and_then(|k| k.get(key)).is_none_or(|k| k.time <= new.time));
            inner.offsets.commit(&group, offsets).map_err(|e| {
                error!("storing offsets of group {group}: {e:#}");
                ResponseError::CoordinatorNotAvailable
            })?;
        }
        done()?;
        for group in groups {
            if let Some(pending) = inner.pending.get_mut(&group) {
                pending.remove(transaction);
                if pending.is_empty() {
                    inner.pending.remove(&group);
                }
            }
        }
        Ok(())
    }

    pub fn forget_topic(&self, id: Uuid) {
        self.lock().offsets.forget_topic(id);
    }

    pub fn sync(&self) {
        if let Err(e) = self.lock().offsets.sync() {
            error!("syncing the committed offsets: {e}");
        }
    }
}

impl Inner {
    fn tick(&mut self, now: Instant) {
        self.wake_at = None;
        for group in self.live.values_mut() {
            if group.next_deadline().is_some_and(|t| t <= now) {
                group.tick(now);
            }
            self.wake_at = self.wake_at.into_iter().chain(group.next_deadline()).min();
        }
    }

    fn state(&self, id: &str) -> Option<State> {
        let live = self.live.get(id).map(Group::state);
        live.or_else(|| self.offsets.groups().contains_key(id).then_some(State::Empty))
    }

    /// Drops offsets of deleted topics and those that nobody has used for `retention`, then unused groups.
    fn expire(&mut self, now: Instant, now_ms: i64, retention: Duration, catalog: &Catalog) {
        let mut dead = Vec::new();
        for (id, offsets) in self.offsets.groups() {
            let group = self.live.get(id);
            let has_members = group.is_some_and(|g| !g.members().is_empty());
            // After a restart it is unknown for how long there were no members.
            let idle = now.saturating_duration_since(group.map_or(self.opened, |g| g.empty_since));
            let expired = |topic: Uuid, c: &Committed| {
                let old = now_ms - c.time >= retention.as_millis() as i64;
                if has_members {
                    let subscribed = || {
                        let topic = catalog.by_id(topic);
                        topic.is_some_and(|t| group.is_some_and(|g| g.is_subscribed(&t.name)))
                    };
                    c.expires.map_or(old, |t| t <= now_ms) && !subscribed()
                } else {
                    c.expires.map_or(old && idle >= retention, |t| t <= now_ms)
                }
            };
            let keys: Vec<Key> = offsets
                .iter()
                .filter(|(k, c)| catalog.by_id(k.0).is_none() || expired(k.0, c))
                .map(|(k, _)| *k)
                .collect();
            if !keys.is_empty() {
                dead.push((id.clone(), keys));
            }
        }
        for (id, keys) in dead {
            info!("dropping {} expired offsets of group {id}", keys.len());
            if let Err(e) = self.offsets.delete(&id, keys) {
                error!("dropping expired offsets of group {id}: {e:#}");
            }
        }
        let offsets = &self.offsets;
        self.live.retain(|id, g| !g.unused() || offsets.groups().contains_key(id));
    }
}

/// What to store for one partition of a commit request.
pub(crate) fn offset_to_commit(
    topic: &Topic,
    partition: i32,
    offset: i64,
    leader_epoch: i32,
    metadata: Option<&StrBytes>,
    time: i64,
) -> Result<(Key, Committed), ResponseError> {
    if !topic.has(partition) {
        return Err(ResponseError::UnknownTopicOrPartition);
    }
    let metadata = metadata.map_or("", |m| m.as_str());
    if metadata.len() > MAX_METADATA {
        return Err(ResponseError::OffsetMetadataTooLarge);
    }
    let committed = Committed { offset, leader_epoch, metadata: metadata.to_owned(), time, expires: None };
    Ok(((topic.id, partition), committed))
}

impl Broker {
    /// Removes silent members, ends rebalances and expires offsets. Never returns.
    pub async fn run_group_timers(&self) {
        let groups = &self.groups;
        let mut expiry = Instant::now() + EXPIRY_INTERVAL;
        loop {
            let wake_at = groups.lock().wake_at.map_or(expiry, |t| t.min(expiry));
            tokio::select! {
                () = sleep_until(wake_at) => {}
                () = groups.rescheduled.notified() => continue,
            }
            let now = Instant::now();
            groups.lock().tick(now);
            if now >= expiry {
                let retention = groups.settings.offsets_retention;
                block_in_place(|| groups.lock().expire(now, now_ms(), retention, &self.catalog));
                expiry = now + EXPIRY_INTERVAL;
            }
        }
    }

    pub(crate) fn find_coordinator(
        &self,
        r: FindCoordinatorRequest,
        version: i16,
    ) -> FindCoordinatorResponse {
        const GROUP: i8 = 0;
        const TRANSACTION: i8 = 1;
        let brokers = self.brokers();
        let find = |key: &str| {
            let error = |code, message| Err((code, StrBytes::from_static_str(message)));
            let node = match r.key_type {
                GROUP => self.catalog.coordinator(key).unwrap_or(self.node_id),
                TRANSACTION if self.catalog.is_member() => {
                    let message = "Transactions do not work in a cluster yet.";
                    return error(ResponseError::UnsupportedVersion, message);
                }
                TRANSACTION => self.node_id,
                // Share groups are not planned.
                _ => {
                    let message = "Only group and transaction coordinators exist.";
                    return error(ResponseError::InvalidRequest, message);
                }
            };
            match brokers.get(&node) {
                Some(address) => Ok((BrokerId(node), string(&address.host), address.port.into())),
                None => error(ResponseError::CoordinatorNotAvailable, "The coordinator has not started yet."),
            }
        };
        let nowhere = (BrokerId(-1), StrBytes::default(), -1);
        if version < 4 {
            let result = find(&r.key);
            let ((node, host, port), error) = match result {
                Ok(found) => (found, None),
                Err(e) => (nowhere, Some(e)),
            };
            return FindCoordinatorResponse::default()
                .with_error_code(error.as_ref().map_or(0, |e| e.0.code()))
                .with_error_message(error.map(|e| e.1))
                .with_node_id(node)
                .with_host(host)
                .with_port(port);
        }
        let coordinators = r.coordinator_keys.into_iter().map(|key| {
            let ((node, host, port), error) = match find(&key) {
                Ok(found) => (found, None),
                Err(e) => (nowhere.clone(), Some(e)),
            };
            Coordinator::default()
                .with_key(key)
                .with_error_code(error.as_ref().map_or(0, |e| e.0.code()))
                .with_error_message(error.map(|e| e.1))
                .with_node_id(node)
                .with_host(host)
                .with_port(port)
        });
        FindCoordinatorResponse::default().with_coordinators(coordinators.collect())
    }

    /// Answers once the group has settled on its next generation.
    pub(crate) async fn join_group(
        &self,
        r: JoinGroupRequest,
        version: i16,
        client: &Client,
    ) -> JoinGroupResponse {
        let id = &r.member_id;
        let mut response = if r.group_id.is_empty() {
            join_error(ResponseError::InvalidGroupId, id.clone())
        } else if !SESSION_TIMEOUT_MS.contains(&r.session_timeout_ms) {
            join_error(ResponseError::InvalidSessionTimeout, id.clone())
        } else {
            let join = |g: &mut Group, now| g.join(&r, version, client, now);
            let answer = match self.groups.with(&r.group_id, id.is_empty(), join) {
                Some(receiver) => receiver.await.ok(),
                None => None,
            };
            answer.unwrap_or_else(|| join_error(ResponseError::UnknownMemberId, id.clone()))
        };
        if version < 7 {
            // Cannot be null in these versions.
            response.protocol_name.get_or_insert_default();
        }
        response
    }

    /// Answers once the leader has assigned the partitions.
    pub(crate) async fn sync_group(&self, r: SyncGroupRequest) -> SyncGroupResponse {
        let answer = match self.groups.with(&r.group_id, false, |g, now| g.sync(&r, now)) {
            Some(receiver) => receiver.await.ok(),
            None => None,
        };
        answer.unwrap_or_else(|| sync_error(ResponseError::UnknownMemberId))
    }

    pub(crate) fn heartbeat(&self, r: HeartbeatRequest) -> HeartbeatResponse {
        let beat = |g: &mut Group, now| {
            g.heartbeat(&r.member_id, r.group_instance_id.as_ref(), r.generation_id, now)
        };
        let result = self.groups.with(&r.group_id, false, beat);
        HeartbeatResponse::default()
            .with_error_code(code(&result.unwrap_or(Err(ResponseError::UnknownMemberId))))
    }

    pub(crate) fn leave_group(&self, r: LeaveGroupRequest, version: i16) -> LeaveGroupResponse {
        let leave = |id: &StrBytes, instance: Option<&StrBytes>| {
            let result = self.groups.with(&r.group_id, false, |g, now| g.leave(id, instance, now));
            code(&result.unwrap_or(Err(ResponseError::UnknownMemberId)))
        };
        if version < 3 {
            return LeaveGroupResponse::default().with_error_code(leave(&r.member_id, None));
        }
        let members = r.members.iter().map(|m| {
            MemberResponse::default()
                .with_member_id(m.member_id.clone())
                .with_group_instance_id(m.group_instance_id.clone())
                .with_error_code(leave(&m.member_id, m.group_instance_id.as_ref()))
        });
        LeaveGroupResponse::default().with_members(members.collect())
    }

    pub(crate) fn offset_commit(&self, r: OffsetCommitRequest, version: i16) -> OffsetCommitResponse {
        let mut inner = self.groups.lock();
        let generation = r.generation_id_or_member_epoch;
        let allowed = match inner.live.get_mut(r.group_id.as_str()) {
            Some(g) => g.check_commit(&r.member_id, r.group_instance_id.as_ref(), generation, Instant::now()),
            None if generation < 0 => Ok(()),
            None => Err(ResponseError::UnknownMemberId),
        };
        let time = now_ms();
        let expires = (r.retention_time_ms >= 0).then(|| time.saturating_add(r.retention_time_ms));
        let mut accepted = Vec::new();
        let mut topics: Vec<_> = r
            .topics
            .into_iter()
            .map(|t| {
                let topic = self.lookup(version >= 10, &t.name, t.topic_id);
                let partitions = t.partitions.into_iter().map(|p| {
                    let result = (|| {
                        allowed?;
                        let (key, committed) = offset_to_commit(
                            topic.as_ref().map_err(|e| *e)?,
                            p.partition_index,
                            p.committed_offset,
                            p.committed_leader_epoch,
                            p.committed_metadata.as_ref(),
                            time,
                        )?;
                        accepted.push((key, Committed { expires, ..committed }));
                        Ok(())
                    })();
                    OffsetCommitResponsePartition::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(code(&result))
                });
                let partitions = partitions.collect();
                OffsetCommitResponseTopic::default()
                    .with_name(t.name)
                    .with_topic_id(t.topic_id)
                    .with_partitions(partitions)
            })
            .collect();
        if let Err(e) = inner.offsets.commit(&r.group_id, accepted) {
            error!("storing offsets of group {}: {e:#}", r.group_id.as_str());
            for p in topics.iter_mut().flat_map(|t| &mut t.partitions).filter(|p| p.error_code == 0) {
                // Unlike a storage error, clients retry this one.
                p.error_code = ResponseError::CoordinatorNotAvailable.code();
            }
        }
        OffsetCommitResponse::default().with_topics(topics)
    }

    pub(crate) fn offset_fetch(&self, r: OffsetFetchRequest, version: i16) -> OffsetFetchResponse {
        if version >= 8 {
            let groups = r.groups.into_iter().map(|g| {
                let wanted = g.topics.map(|topics| {
                    topics.into_iter().map(|t| (t.name, t.topic_id, t.partition_indexes)).collect()
                });
                let topics = self.committed(&g.group_id, wanted, r.require_stable, version);
                OffsetFetchResponseGroup::default().with_group_id(g.group_id).with_topics(topics)
            });
            return OffsetFetchResponse::default().with_groups(groups.collect());
        }
        // Version 1 has no null. There, an empty list just means nothing.
        let wanted = r
            .topics
            .map(|topics| topics.into_iter().map(|t| (t.name, Uuid::nil(), t.partition_indexes)).collect());
        let topics = self.committed(&r.group_id, wanted, r.require_stable, version).into_iter().map(|t| {
            let partitions = t.partitions.into_iter().map(|p| {
                OffsetFetchResponsePartition::default()
                    .with_partition_index(p.partition_index)
                    .with_committed_offset(p.committed_offset)
                    .with_committed_leader_epoch(p.committed_leader_epoch)
                    .with_metadata(p.metadata)
                    .with_error_code(p.error_code)
            });
            OffsetFetchResponseTopic::default().with_name(t.name).with_partitions(partitions.collect())
        });
        OffsetFetchResponse::default().with_topics(topics.collect())
    }

    /// Looks up the offsets of some partitions, or of all that have any. With
    /// `stable`, refuses those that an open transaction may be about to change.
    fn committed(
        &self,
        group: &str,
        wanted: Option<Vec<(TopicName, Uuid, Vec<i32>)>>,
        stable: bool,
        version: i16,
    ) -> Vec<OffsetFetchResponseTopics> {
        let by_id = version >= 10;
        let inner = self.groups.lock();
        let offsets = inner.offsets.groups().get(group);
        let pending = inner.pending.get(group).filter(|_| stable);
        let is_pending = |key: &Key| pending.is_some_and(|p| p.values().any(|keys| keys.contains(key)));
        let wanted = wanted.unwrap_or_else(|| {
            let mut all: BTreeMap<Uuid, Vec<i32>> = BTreeMap::new();
            for (topic, partition) in offsets.into_iter().flat_map(BTreeMap::keys) {
                all.entry(*topic).or_default().push(*partition);
            }
            let named = all.into_iter().filter_map(|(id, partitions)| {
                let topic = self.catalog.by_id(id)?;
                Some((TopicName(string(&topic.name)), id, partitions))
            });
            named.collect()
        });
        let topics = wanted.into_iter().map(|(name, id, partitions)| {
            let topic = self.lookup(by_id, &name, id);
            let partitions = partitions.into_iter().map(|index| {
                let response = OffsetFetchResponsePartitions::default()
                    .with_partition_index(index)
                    .with_metadata(Some(StrBytes::default()));
                if topic.as_ref().is_ok_and(|t| is_pending(&(t.id, index))) {
                    return response
                        .with_committed_offset(-1)
                        .with_committed_leader_epoch(-1)
                        .with_error_code(ResponseError::UnstableOffsetCommit.code());
                }
                let found = topic.as_ref().ok().and_then(|t| offsets?.get(&(t.id, index)));
                match found {
                    Some(c) => response
                        .with_committed_offset(c.offset)
                        .with_committed_leader_epoch(c.leader_epoch)
                        .with_metadata(Some(string(&c.metadata))),
                    // An unknown name is no error here, only an unknown id is.
                    None => response
                        .with_committed_offset(-1)
                        .with_committed_leader_epoch(-1)
                        .with_error_code(if by_id { code(&topic) } else { 0 }),
                }
            });
            let response = OffsetFetchResponseTopics::default().with_partitions(partitions.collect());
            if by_id { response.with_topic_id(id) } else { response.with_name(name) }
        });
        topics.collect()
    }

    pub(crate) fn list_groups(&self, r: ListGroupsRequest) -> ListGroupsResponse {
        let matches = |filter: &[StrBytes], value: &str| {
            filter.is_empty() || filter.iter().any(|f| f.eq_ignore_ascii_case(value))
        };
        let inner = self.groups.lock();
        let ids: BTreeSet<&String> = inner.live.keys().chain(inner.offsets.groups().keys()).collect();
        let groups = ids.into_iter().filter_map(|id| {
            let state = inner.state(id)?.name();
            if !matches(&r.states_filter, state) || !matches(&r.types_filter, CLASSIC) {
                return None;
            }
            let protocol_type = inner.live.get(id).and_then(|g| g.protocol_type.clone());
            let group = ListedGroup::default()
                .with_group_id(GroupId(string(id)))
                .with_protocol_type(protocol_type.unwrap_or_default())
                .with_group_state(StrBytes::from_static_str(state))
                .with_group_type(StrBytes::from_static_str(CLASSIC));
            Some(group)
        });
        ListGroupsResponse::default().with_groups(groups.collect())
    }

    pub(crate) fn describe_groups(&self, r: DescribeGroupsRequest, version: i16) -> DescribeGroupsResponse {
        let inner = self.groups.lock();
        let groups = r.groups.into_iter().map(|id| {
            let Some(state) = inner.state(&id) else {
                let response = DescribedGroup::default().with_group_state(StrBytes::from_static_str("Dead"));
                let response = if version >= 6 {
                    response
                        .with_error_code(ResponseError::GroupIdNotFound.code())
                        .with_error_message(Some(string(format!("Group {} not found.", id.as_str()))))
                } else {
                    response
                };
                return response.with_group_id(id);
            };
            let response = DescribedGroup::default()
                .with_group_id(id.clone())
                .with_group_state(StrBytes::from_static_str(state.name()));
            let Some(group) = inner.live.get(id.as_str()) else { return response };
            // Assignments mean nothing until the group is stable.
            let protocol = group.protocol();
            let members = group.members().iter().map(|(id, m)| {
                let member = DescribedGroupMember::default()
                    .with_member_id(id.clone())
                    .with_group_instance_id(m.instance.clone().filter(|_| version >= 4))
                    .with_client_id(m.client.id.clone())
                    .with_client_host(string(&m.client.host));
                match protocol {
                    Some(p) => member
                        .with_member_metadata(m.metadata(p))
                        .with_member_assignment(m.assignment.clone()),
                    None => member,
                }
            });
            response
                .with_protocol_type(group.protocol_type.clone().unwrap_or_default())
                .with_protocol_data(protocol.cloned().unwrap_or_default())
                .with_members(members.collect())
        });
        DescribeGroupsResponse::default().with_groups(groups.collect())
    }

    pub(crate) fn delete_groups(&self, r: DeleteGroupsRequest) -> DeleteGroupsResponse {
        let mut inner = self.groups.lock();
        let results = r.groups_names.into_iter().map(|id| {
            let result = match inner.state(&id) {
                None => Err(ResponseError::GroupIdNotFound),
                Some(State::Empty) => {
                    let keys = inner.offsets.groups().get(id.as_str());
                    let keys = keys.map(|o| o.keys().copied().collect()).unwrap_or_default();
                    match inner.offsets.delete(&id, keys) {
                        Ok(()) => {
                            inner.live.remove(id.as_str());
                            Ok(())
                        }
                        Err(e) => {
                            error!("deleting group {}: {e:#}", id.as_str());
                            Err(ResponseError::CoordinatorNotAvailable)
                        }
                    }
                }
                Some(_) => Err(ResponseError::NonEmptyGroup),
            };
            DeletableGroupResult::default().with_group_id(id).with_error_code(code(&result))
        });
        let results = results.collect();
        DeleteGroupsResponse::default().with_results(results)
    }

    pub(crate) fn offset_delete(&self, r: OffsetDeleteRequest) -> OffsetDeleteResponse {
        let mut inner = self.groups.lock();
        let refuse = |e: ResponseError| OffsetDeleteResponse::default().with_error_code(e.code());
        if inner.state(&r.group_id).is_none() {
            return refuse(ResponseError::GroupIdNotFound);
        }
        let active = inner.live.get(r.group_id.as_str()).filter(|g| !g.members().is_empty());
        if active.is_some_and(|g| g.protocol_type.as_ref().is_none_or(|t| t.as_str() != CONSUMER)) {
            return refuse(ResponseError::NonEmptyGroup);
        }
        let mut keys = Vec::new();
        let topics: Vec<_> = r
            .topics
            .into_iter()
            .map(|t| {
                let topic = self.lookup(false, &t.name, Uuid::nil());
                let subscribed = active.is_some_and(|g| g.is_subscribed(&t.name));
                let partitions = t.partitions.iter().map(|p| {
                    let result = (|| {
                        let topic = topic.as_ref().map_err(|e| *e)?;
                        if !topic.has(p.partition_index) {
                            return Err(ResponseError::UnknownTopicOrPartition);
                        }
                        if subscribed {
                            return Err(ResponseError::GroupSubscribedToTopic);
                        }
                        keys.push((topic.id, p.partition_index));
                        Ok(())
                    })();
                    OffsetDeleteResponsePartition::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(code(&result))
                });
                let partitions = partitions.collect();
                OffsetDeleteResponseTopic::default().with_name(t.name).with_partitions(partitions)
            })
            .collect();
        if let Err(e) = inner.offsets.delete(&r.group_id, keys) {
            error!("deleting offsets of group {}: {e:#}", r.group_id.as_str());
            return refuse(ResponseError::CoordinatorNotAvailable);
        }
        OffsetDeleteResponse::default().with_topics(topics)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Defaults;
    use crate::config::{Overrides, TopicSettings};

    #[test]
    fn offsets_expire_only_when_old_and_unused() {
        const HOUR: Duration = Duration::from_secs(3600);
        const HOUR_MS: i64 = 3_600_000;
        let tmp = tempfile::tempdir().unwrap();
        let defaults = Defaults { partitions: 1, replication: 1, settings: TopicSettings::default() };
        let catalog = Catalog::open(tmp.path(), defaults).unwrap();
        let topic = catalog.create("t", 2, 1, vec![], Overrides::new(), false).unwrap();
        let settings = Settings { initial_rebalance_delay: Duration::ZERO, offsets_retention: HOUR };
        let groups = Groups::open(tmp.path(), settings, &catalog).unwrap();
        let mut inner = groups.lock();
        let at =
            |time, expires| Committed { offset: 1, leader_epoch: 0, metadata: String::new(), time, expires };
        inner.offsets.commit("g", vec![((topic, 0), at(0, None)), ((topic, 1), at(HOUR_MS, None))]).unwrap();
        inner.offsets.commit("short", vec![((topic, 0), at(0, Some(5)))]).unwrap();
        let opened = inner.opened;
        inner.live.insert("unused".into(), Group::new(Duration::ZERO, opened));

        // Old commits, but the group may have been active until the restart.
        inner.expire(opened + HOUR / 2, HOUR_MS, HOUR, &catalog);
        assert_eq!(inner.offsets.groups()["g"].len(), 2);
        assert!(!inner.offsets.groups().contains_key("short") && inner.live.is_empty());
        inner.expire(opened + HOUR, HOUR_MS, HOUR, &catalog);
        assert_eq!(inner.offsets.groups()["g"].keys().collect::<Vec<_>>(), [&(topic, 1)]);
        inner.expire(opened + HOUR, 2 * HOUR_MS, HOUR, &catalog);
        assert!(inner.offsets.groups().is_empty());
    }
}

//! The group coordinator: all groups, their timers and offsets, and the APIs for them.
//!
//! In a cluster, the node that leads a group's partition of an internal topic looks
//! after it. The next leader knows the members and their offsets from there, so that
//! they can go on as if nothing had happened.
//!
//! On a single node, offsets survive a restart but memberships do not. Members are
//! then told that they are unknown, join again, and continue from the committed offsets.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;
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
use tokio::sync::{Notify, oneshot};
use tokio::task::{JoinSet, block_in_place};
use tokio::time::{Instant, sleep_until};
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::calls::join_all;
use crate::catalog::{ApiError, Catalog, Topic};
use crate::config::CLEANUP_POLICY;
use crate::group::{Client, Group, Saved, State, join_error, sync_error};
use crate::handlers::{Broker, code, now_ms, string};
use crate::log::{Order, Orders};
use crate::offsets::{self, Committed, Key, Memory, Name, Value};
use crate::raft::NodeId;
use crate::shards::{
    Content, GROUPS_TOPIC, Guard, PARTITIONS, Shard, Shards, TRANSACTIONS_TOPIC, Takeover, node_for,
};
use crate::store::{Change, Store, Ticket};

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
    shards: Shards<Inner>,
    /// Signalled when some `Inner::wake_at` becomes earlier.
    rescheduled: Notify,
}

/// One lock for all of it: a commit must not slip past a rebalance, and no operation
/// takes long.
struct Inner {
    /// Groups that have, or recently had, members.
    live: HashMap<String, Group>,
    store: Store<Memory>,
    /// The version of each group in `live` that has been written down, if not 0.
    saved: HashMap<String, u64>,
    /// By group and transactional id.
    orders: Orders<(String, String)>,
    wake_at: Option<Instant>,
    opened: Instant,
}

impl Content for Inner {
    fn settle(&mut self) -> bool {
        self.store.settle()
    }
}

impl Groups {
    pub fn open(dir: &Path, settings: Settings, catalog: &Catalog) -> anyhow::Result<Self> {
        let mut single = None;
        if !catalog.is_member() {
            let mut inner = Inner::new(Store::open(dir, offsets::FILE)?, settings);
            inner.forget_topics(catalog);
            info!("loaded the offsets of {} groups", inner.store.table().offsets.len());
            single = Some(inner);
        }
        Ok(Self { settings, shards: Shards::new(GROUPS_TOPIC, single), rescheduled: Notify::new() })
    }

    /// Runs `f` on a group and makes sure that its next deadline is not missed.
    /// `None` if there is no such group and `create` is false.
    fn with<T>(
        &self,
        shard: &Shard<Inner>,
        id: &str,
        create: bool,
        f: impl FnOnce(&mut Group, Instant) -> T,
    ) -> Result<Option<T>, ResponseError> {
        let mut inner = shard.lock()?;
        // Read under the lock, so that groups see time moving forward only.
        let now = Instant::now();
        if create && !inner.live.contains_key(id) {
            inner.live.insert(id.to_owned(), Group::new(self.settings.initial_rebalance_delay, now));
        }
        let Some(group) = inner.live.get_mut(id) else { return Ok(None) };
        let result = f(group, now);
        let next = group.next_deadline();
        if next.is_some_and(|t| inner.wake_at.is_none_or(|w| t < w)) {
            inner.wake_at = next;
            self.rescheduled.notify_one();
        }
        inner.try_save(id);
        Ok(Some(result))
    }

    /// Takes over what an earlier version kept with the transaction.
    pub(crate) fn adopt(
        &self,
        transaction: &str,
        offsets: BTreeMap<String, Vec<(Key, Committed)>>,
    ) -> anyhow::Result<()> {
        for shard in self.shards.all() {
            let mut inner = shard.lock()?;
            for (group, offsets) in &offsets {
                inner.store.append(pending(group, transaction, offsets.clone()))?;
            }
            inner.store.sync()?;
        }
        Ok(())
    }

    /// Forgets the offsets of topics that were deleted.
    pub(crate) fn forget_topics(&self, catalog: &Catalog) {
        for shard in self.shards.all() {
            if let Ok(mut inner) = shard.lock() {
                inner.forget_topics(catalog);
            }
        }
    }

    /// Finds out what this node has to load now. See [`Groups::load`].
    pub(crate) fn refresh(&self, catalog: &Catalog) -> Vec<Takeover> {
        self.shards.refresh(catalog)
    }

    /// Goes on where another node has left off. `false` if that did not work.
    pub(crate) async fn load(&self, t: Takeover) -> bool {
        let store = Store::load(t.partition, t.epoch, t.min_isr).await;
        if let Err(e) = &store {
            warn!("loading partition {} of the consumer groups: {e:#}", t.index);
        }
        let inner = store.map(|store| Inner::new(store, self.settings)).ok();
        let done = inner.is_some();
        self.shards.loaded(t.index, t.epoch, inner);
        self.rescheduled.notify_one();
        done
    }

    pub fn sync(&self) {
        for shard in self.shards.all() {
            if let Ok(inner) = shard.lock()
                && let Err(e) = inner.store.sync()
            {
                error!("syncing the committed offsets: {e}");
            }
        }
    }
}

impl Inner {
    fn new(store: Store<Memory>, settings: Settings) -> Self {
        let now = Instant::now();
        let saved = store.table().members.iter();
        let restore = |saved: &Saved| Group::restore(saved.clone(), settings.initial_rebalance_delay, now);
        let live: HashMap<_, _> = saved.map(|(id, saved)| (id.clone(), restore(saved))).collect();
        let wake_at = live.values().filter_map(Group::next_deadline).min();
        Self { live, store, saved: HashMap::new(), orders: Orders::default(), wake_at, opened: now }
    }

    fn tick(&mut self, now: Instant) {
        self.wake_at = None;
        let mut changed = Vec::new();
        for (id, group) in &mut self.live {
            if group.next_deadline().is_some_and(|t| t <= now) {
                group.tick(now);
                changed.push(id.clone());
            }
            self.wake_at = self.wake_at.into_iter().chain(group.next_deadline()).min();
        }
        changed.iter().for_each(|id| self.try_save(id));
    }

    /// Writes down who is in a group, for the case that another node has to go on.
    /// `false` if there is something new that cannot be saved right now.
    fn save(&mut self, id: &str) -> Result<bool, ResponseError> {
        let Some(group) = self.live.get(id).filter(|_| self.store.is_replicated()) else { return Ok(true) };
        let version = group.version();
        if self.saved.get(id).copied().unwrap_or(0) == version {
            return Ok(true);
        }
        let Some(saved) = group.save() else { return Ok(false) };
        let change = vec![(Name::Members(id.to_owned()), Some(Value::Members(saved)))];
        block_in_place(|| self.store.append(change))?;
        self.saved.insert(id.to_owned(), version);
        Ok(true)
    }

    /// Like `save`, but leaves it to later if that is not possible. Members get to
    /// know a new generation only after it was saved; see [`confirmed`].
    fn try_save(&mut self, id: &str) {
        if let Err(e) = self.save(id) {
            warn!("saving the members of group {id}: {e}");
        }
    }

    fn state(&self, id: &str) -> Option<State> {
        let live = self.live.get(id).map(Group::state);
        live.or_else(|| self.store.table().offsets.contains_key(id).then_some(State::Empty))
    }

    /// The offsets of a group, those of open transactions excluded.
    fn offsets(&self, id: &str) -> Option<&BTreeMap<Key, Committed>> {
        self.store.table().offsets.get(id)
    }

    fn forget_topics(&mut self, catalog: &Catalog) {
        let change = self.store.table().outdated(|id| catalog.by_id(id).is_some());
        if let Err(e) = self.store.append(change) {
            warn!("dropping offsets of deleted topics: {e}");
        }
    }

    /// Whether the sender may commit offsets for the group in a transaction.
    fn check_transactional_commit(&mut self, r: &TxnOffsetCommitRequest) -> Result<(), ResponseError> {
        let generation = r.generation_id_or_member_epoch;
        match self.live.get_mut(r.group_id.as_str()) {
            Some(g) => {
                let instance = r.group_instance_id.as_ref();
                g.check_transactional_commit(&r.member_id, instance, generation, Instant::now())
            }
            None if generation < 0 => Ok(()),
            None => Err(ResponseError::IllegalGeneration),
        }
    }

    /// Drops offsets of deleted topics and those that nobody has used for `retention`, then unused groups.
    fn expire(&mut self, now: Instant, now_ms: i64, retention: Duration, catalog: &Catalog) {
        self.forget_topics(catalog);
        let mut dead = Vec::new();
        for (id, offsets) in &self.store.table().offsets {
            let group = self.live.get(id);
            let has_members = group.is_some_and(|g| !g.members().is_empty());
            // After a restart it is unknown for how long there were no members.
            let idle = now.saturating_duration_since(group.map_or(self.opened, |g| g.empty_since));
            let expired = |key: &Key, c: &Committed| {
                let old = now_ms - c.time >= retention.as_millis() as i64;
                if has_members {
                    let subscribed = || {
                        let topic = catalog.by_id(key.0);
                        topic.is_some_and(|t| group.is_some_and(|g| g.is_subscribed(&t.name)))
                    };
                    c.expires.map_or(old, |t| t <= now_ms) && !subscribed()
                } else {
                    c.expires.map_or(old && idle >= retention, |t| t <= now_ms)
                }
            };
            // Someone may be committing a new one just now.
            let renewed = |key: &Key| {
                let name = Name::Offset(id.clone(), *key);
                self.store.unconfirmed().any(|(changed, _)| *changed == name)
            };
            let keys = offsets.iter().filter(|(k, c)| expired(k, c) && !renewed(k)).map(|(k, _)| *k);
            let keys: Vec<Key> = keys.collect();
            if !keys.is_empty() {
                dead.push((id.clone(), keys));
            }
        }
        for (id, keys) in dead {
            info!("dropping {} expired offsets of group {id}", keys.len());
            if let Err(e) = self.store.append(offsets::delete(&id, keys)) {
                warn!("dropping expired offsets of group {id}: {e}");
            }
        }
        let known = &self.store.table().offsets;
        let unused = self.live.iter().filter(|(id, g)| g.unused() && !known.contains_key(*id));
        for id in unused.map(|(id, _)| id.clone()).collect::<Vec<_>>() {
            let change = self.forget_members(&id);
            match self.store.append(change) {
                Ok(_) => self.remove(&id),
                Err(e) => warn!("dropping the unused group {id}: {e}"),
            }
        }
    }

    fn forget_members(&self, id: &str) -> Change<Memory> {
        if self.store.is_replicated() { vec![(Name::Members(id.to_owned()), None)] } else { Vec::new() }
    }

    fn remove(&mut self, id: &str) {
        self.live.remove(id);
        self.saved.remove(id);
    }
}

/// Drops what no transaction can have, as their ids are not empty.
fn no_effect(group: &str) -> Change<Memory> {
    vec![(Name::Pending(group.to_owned(), String::new(), (Uuid::nil(), 0)), None)]
}

fn pending(group: &str, transaction: &str, offsets: Vec<(Key, Committed)>) -> Change<Memory> {
    let name = |key| Name::Pending(group.to_owned(), transaction.to_owned(), key);
    offsets.into_iter().map(|(key, c)| (name(key), Some(Value::Committed(c)))).collect()
}

/// Waits until another node could go on with the group as it is now. With `strict`,
/// this fails if the last generation was not saved.
async fn confirmed(shard: &Shard<Inner>, id: &str, strict: bool) -> Result<(), ResponseError> {
    let everything = {
        let mut inner = shard.lock()?;
        if !inner.save(id)? && strict {
            return Err(ResponseError::CoordinatorNotAvailable);
        }
        inner.store.last()
    };
    everything.confirmed().await
}

/// Waits for an answer that depends on other members.
async fn answer<T>(shard: &Shard<Inner>, receiver: Option<oneshot::Receiver<T>>) -> Result<T, ResponseError> {
    if let Some(receiver) = receiver
        && let Ok(answer) = receiver.await
    {
        return Ok(answer);
    }
    // The member is gone, or all groups are because another node looks after them.
    shard.lock().map(drop)?;
    Err(ResponseError::UnknownMemberId)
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
            let shards = groups.shards.all();
            let deadlines = shards.iter().filter_map(|s| s.lock().ok()?.wake_at);
            let wake_at = deadlines.fold(expiry, Instant::min);
            tokio::select! {
                () = sleep_until(wake_at) => {}
                () = groups.rescheduled.notified() => continue,
            }
            let now = Instant::now();
            for mut inner in shards.iter().filter_map(|s| s.lock().ok()) {
                inner.tick(now);
                if now >= expiry {
                    let retention = groups.settings.offsets_retention;
                    block_in_place(|| inner.expire(now, now_ms(), retention, &self.catalog));
                }
            }
            if now >= expiry {
                expiry = now + EXPIRY_INTERVAL;
            }
        }
    }

    /// Takes over groups and transactions whose partitions this node begins to lead, and
    /// drops the others. Never returns.
    pub(crate) async fn run_takeovers(self: &Arc<Self>) {
        const RETRY: Duration = Duration::from_secs(1);
        if !self.catalog.is_member() {
            return std::future::pending().await;
        }
        let mut changes = self.catalog.changes();
        let mut loading = JoinSet::new();
        let mut retry_at = None;
        loop {
            changes.borrow_and_update();
            for takeover in self.groups.refresh(&self.catalog) {
                let broker = Arc::clone(self);
                loading.spawn(async move { broker.groups.load(takeover).await });
            }
            for takeover in self.transactions.refresh(&self.catalog) {
                let broker = Arc::clone(self);
                loading.spawn(async move { broker.transactions.load(takeover).await });
            }
            block_in_place(|| self.groups.forget_topics(&self.catalog));
            loop {
                tokio::select! {
                    _ = changes.changed() => break,
                    () = sleep_until(retry_at.unwrap_or_else(Instant::now)), if retry_at.is_some() => {
                        retry_at = None;
                        break;
                    }
                    Some(result) = loading.join_next() => if !matches!(result, Ok(true)) {
                        retry_at = Some(Instant::now() + RETRY);
                    }
                }
            }
        }
    }

    fn shard(&self, group: &str) -> Result<Arc<Shard<Inner>>, ResponseError> {
        self.groups.shards.get(&self.catalog, group)
    }

    fn with_group<T>(
        &self,
        id: &str,
        f: impl FnOnce(&mut Group, Instant) -> Result<T, ResponseError>,
    ) -> Result<T, ResponseError> {
        self.groups.with(&*self.shard(id)?, id, false, f)?.unwrap_or(Err(ResponseError::UnknownMemberId))
    }

    /// Notes that a transaction will commit these offsets unless it is aborted. First
    /// has its coordinator confirm that it is open, with `enlist`.
    pub(crate) async fn add_pending_offsets<F: Future<Output = Result<(), ResponseError>>>(
        &self,
        r: &TxnOffsetCommitRequest,
        offsets: Vec<(Key, Committed)>,
        enlist: impl Fn() -> F,
    ) -> Result<(), ResponseError> {
        const ATTEMPTS: usize = 5;
        let (group, id) = (r.group_id.as_str(), r.transactional_id.as_str());
        let key = (group.to_owned(), id.to_owned());
        let shard = self.shard(group)?;
        for _ in 0..ATTEMPTS {
            let order = {
                let mut inner = shard.lock()?;
                inner.check_transactional_commit(r)?;
                inner.orders.last(&key)
            };
            enlist().await?;
            let ticket = {
                let mut inner = shard.lock()?;
                if inner.orders.last(&key) != order {
                    // A transaction has ended meanwhile, maybe the one just confirmed.
                    continue;
                }
                inner.check_transactional_commit(r)?;
                block_in_place(|| inner.store.append(pending(group, id, offsets)))?
            };
            return ticket.confirmed().await;
        }
        Err(ResponseError::CoordinatorLoadInProgress)
    }

    /// Commits or drops a transaction's offsets. Can be repeated.
    pub(crate) async fn end_transaction_in_group(
        &self,
        group: &str,
        id: &str,
        commit: bool,
        order: Order,
    ) -> Result<(), ResponseError> {
        let shard = self.shard(group)?;
        let key = (group.to_owned(), id.to_owned());
        let earlier = {
            let mut inner = shard.lock()?;
            if !inner.orders.admit(key.clone(), order) {
                return Err(ResponseError::TransactionCoordinatorFenced);
            }
            inner.store.last()
        };
        // From now on, no more offsets can get in. The last ones must be seen, though.
        earlier.confirmed().await?;
        let ticket = {
            let mut inner = shard.lock()?;
            if inner.orders.last(&key) != Some(order) {
                return Err(ResponseError::TransactionCoordinatorFenced);
            }
            let exists = |topic| self.catalog.by_id(topic).is_some();
            let mut change = inner.store.table().end(group, id, commit, exists);
            change.retain(|(name, value)| {
                let Some(Value::Committed(c)) = value else { return true };
                !inner.store.unconfirmed().any(|(other, newer)| {
                    other == name && matches!(newer, Some(Value::Committed(n)) if n.time > c.time)
                })
            });
            block_in_place(|| {
                if change.is_empty() {
                    inner.store.assure(no_effect(group))
                } else {
                    inner.store.append(change)
                }
            })?
        };
        ticket.confirmed().await
    }

    /// The node that looks after a group or a transactional id.
    pub(crate) fn node_for(&self, topic: &str, key: &str) -> Option<NodeId> {
        if self.catalog.is_member() { node_for(&self.catalog, topic, key) } else { Some(self.node_id) }
    }

    /// The same, but makes sure that there will be one.
    fn coordinator(&self, topic: &str, key: &str) -> Option<NodeId> {
        if self.catalog.is_member() && self.catalog.by_name(topic).is_none() {
            let nodes = self.catalog.nodes();
            let replication = nodes.min(3);
            if self.catalog.brokers().len() < replication {
                // Later ones would not get any copies.
                return None;
            }
            let settings = [
                (CLEANUP_POLICY, "compact"),
                ("segment.bytes", "16777216"),
                ("min.insync.replicas", if replication > 2 { "2" } else { "1" }),
            ];
            let settings = settings.map(|(name, value)| (name.to_owned(), value.to_owned())).into();
            let created = block_in_place(|| {
                self.catalog.create(topic, PARTITIONS, replication, vec![], settings, false)
            });
            match created {
                Ok(_) | Err(ApiError(ResponseError::TopicAlreadyExists, _)) => {}
                Err(ApiError(_, message)) => warn!("creating {topic}: {message}"),
            }
        }
        self.node_for(topic, key)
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
            let topic = match r.key_type {
                GROUP => GROUPS_TOPIC,
                TRANSACTION => TRANSACTIONS_TOPIC,
                // Share groups are not planned.
                _ => {
                    let message = "Only group and transaction coordinators exist.";
                    return error(ResponseError::InvalidRequest, message);
                }
            };
            let node = self.coordinator(topic, key);
            match node.and_then(|node| Some((node, brokers.get(&node)?))) {
                Some((node, address)) => Ok((BrokerId(node), string(&address.host), address.port.into())),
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
            let joined = async {
                let shard = self.shard(&r.group_id)?;
                let join = |g: &mut Group, now| g.join(&r, version, client, now);
                let receiver = self.groups.with(&shard, &r.group_id, id.is_empty(), join)?;
                let response = answer(&shard, receiver).await?;
                if response.error_code == 0 {
                    // It may have replaced a static member, which would be fenced if
                    // that got lost.
                    confirmed(&shard, &r.group_id, false).await?;
                }
                Ok(response)
            };
            joined.await.unwrap_or_else(|e| join_error(e, id.clone()))
        };
        if version < 7 {
            // Cannot be null in these versions.
            response.protocol_name.get_or_insert_default();
        }
        response
    }

    /// Answers once the leader has assigned the partitions.
    pub(crate) async fn sync_group(&self, r: SyncGroupRequest) -> SyncGroupResponse {
        let synced = async {
            let shard = self.shard(&r.group_id)?;
            let receiver = self.groups.with(&shard, &r.group_id, false, |g, now| g.sync(&r, now))?;
            let response = answer(&shard, receiver).await?;
            if response.error_code == 0 {
                confirmed(&shard, &r.group_id, true).await?;
            }
            Ok(response)
        };
        synced.await.unwrap_or_else(sync_error)
    }

    pub(crate) fn heartbeat(&self, r: HeartbeatRequest) -> HeartbeatResponse {
        let beat = |g: &mut Group, now| {
            g.heartbeat(&r.member_id, r.group_instance_id.as_ref(), r.generation_id, now)
        };
        HeartbeatResponse::default().with_error_code(code(&self.with_group(&r.group_id, beat)))
    }

    pub(crate) fn leave_group(&self, r: LeaveGroupRequest, version: i16) -> LeaveGroupResponse {
        let leave = |id: &StrBytes, instance: Option<&StrBytes>| {
            code(&self.with_group(&r.group_id, |g, now| g.leave(id, instance, now)))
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

    pub(crate) async fn offset_commit(&self, r: OffsetCommitRequest, version: i16) -> OffsetCommitResponse {
        let (mut topics, ticket) = self.start_offset_commit(r, version);
        let stored = match ticket {
            Ok(ticket) => ticket.confirmed().await,
            Err(e) => Err(e),
        };
        if let Err(e) = stored {
            for p in topics.iter_mut().flat_map(|t| &mut t.partitions).filter(|p| p.error_code == 0) {
                p.error_code = e.code();
            }
        }
        OffsetCommitResponse::default().with_topics(topics)
    }

    fn start_offset_commit(
        &self,
        r: OffsetCommitRequest,
        version: i16,
    ) -> (Vec<OffsetCommitResponseTopic>, Result<Ticket, ResponseError>) {
        let shard = self.shard(&r.group_id);
        let mut inner = shard.as_ref().map_err(|e| *e).and_then(|s| s.lock());
        let generation = r.generation_id_or_member_epoch;
        let allowed = match &mut inner {
            Err(e) => Err(*e),
            Ok(inner) => match inner.live.get_mut(r.group_id.as_str()) {
                Some(g) => {
                    let instance = r.group_instance_id.as_ref();
                    g.check_commit(&r.member_id, instance, generation, Instant::now())
                }
                None if generation < 0 => Ok(()),
                None => Err(ResponseError::UnknownMemberId),
            },
        };
        let time = now_ms();
        let expires = (r.retention_time_ms >= 0).then(|| time.saturating_add(r.retention_time_ms));
        let mut accepted = Vec::new();
        let topics: Vec<_> = r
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
        let change = offsets::commit(&r.group_id, accepted);
        let ticket = inner.and_then(|mut inner| block_in_place(|| inner.store.append(change)));
        (topics, ticket)
    }

    pub(crate) async fn offset_fetch(&self, r: OffsetFetchRequest, version: i16) -> OffsetFetchResponse {
        if version >= 8 {
            let groups = r.groups.into_iter().map(async |g| {
                let wanted = g.topics.map(|topics| {
                    topics.into_iter().map(|t| (t.name, t.topic_id, t.partition_indexes)).collect()
                });
                let topics = self.committed(&g.group_id, wanted, r.require_stable, version).await;
                OffsetFetchResponseGroup::default()
                    .with_group_id(g.group_id)
                    .with_error_code(code(&topics))
                    .with_topics(topics.unwrap_or_default())
            });
            return OffsetFetchResponse::default().with_groups(join_all(groups).await);
        }
        // Version 1 has no null. There, an empty list just means nothing.
        let wanted: Option<Vec<_>> = r
            .topics
            .map(|topics| topics.into_iter().map(|t| (t.name, Uuid::nil(), t.partition_indexes)).collect());
        let topics = match self.committed(&r.group_id, wanted.clone(), r.require_stable, version).await {
            Ok(topics) => topics,
            // Before version 2, only partitions could have errors.
            Err(e) if version < 2 => refused(wanted.unwrap_or_default(), e),
            Err(e) => return OffsetFetchResponse::default().with_error_code(e.code()),
        };
        let topics = topics.into_iter().map(|t| {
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
    /// `stable`, refuses those that an open transaction may be about to change, and
    /// makes sure that no other node knows of later ones.
    async fn committed(
        &self,
        group: &str,
        wanted: Option<Vec<(TopicName, Uuid, Vec<i32>)>>,
        stable: bool,
        version: i16,
    ) -> Result<Vec<OffsetFetchResponseTopics>, ResponseError> {
        let by_id = version >= 10;
        let shard = self.shard(group)?;
        if stable {
            let ticket = block_in_place(|| shard.lock()?.store.assure(no_effect(group)))?;
            ticket.confirmed().await?;
        }
        let inner = shard.lock()?;
        let offsets = inner.offsets(group);
        let pending = inner.store.table().pending.get(group).filter(|_| stable);
        let is_pending = |key: &Key| pending.is_some_and(|p| p.values().any(|keys| keys.contains_key(key)));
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
        Ok(topics.collect())
    }

    pub(crate) fn list_groups(&self, r: ListGroupsRequest) -> ListGroupsResponse {
        let matches = |filter: &[StrBytes], value: &str| {
            filter.is_empty() || filter.iter().any(|f| f.eq_ignore_ascii_case(value))
        };
        if self.groups.shards.is_loading() {
            let e = ResponseError::CoordinatorLoadInProgress;
            return ListGroupsResponse::default().with_error_code(e.code());
        }
        let list = |inner: Guard<Inner>| {
            let ids: BTreeSet<&String> =
                inner.live.keys().chain(inner.store.table().offsets.keys()).collect();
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
            groups.collect::<Vec<_>>()
        };
        let shards = self.groups.shards.all();
        let mut groups: Vec<_> = shards.iter().filter_map(|s| s.lock().ok()).flat_map(list).collect();
        groups.sort_unstable_by(|a, b| a.group_id.cmp(&b.group_id));
        ListGroupsResponse::default().with_groups(groups)
    }

    pub(crate) fn describe_groups(&self, r: DescribeGroupsRequest, version: i16) -> DescribeGroupsResponse {
        let groups = r.groups.into_iter().map(|id| {
            let shard = self.shard(&id);
            let inner = match shard.as_ref().map_err(|e| *e).and_then(|s| s.lock()) {
                Ok(inner) => inner,
                Err(e) => return DescribedGroup::default().with_group_id(id).with_error_code(e.code()),
            };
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

    pub(crate) async fn delete_groups(&self, r: DeleteGroupsRequest) -> DeleteGroupsResponse {
        let mut results = Vec::new();
        for id in r.groups_names {
            let result = self.delete_group(&id).await;
            results.push(DeletableGroupResult::default().with_group_id(id).with_error_code(code(&result)));
        }
        DeleteGroupsResponse::default().with_results(results)
    }

    async fn delete_group(&self, id: &str) -> Result<(), ResponseError> {
        let ticket = {
            let shard = self.shard(id)?;
            let mut inner = shard.lock()?;
            match inner.state(id) {
                None => return Err(ResponseError::GroupIdNotFound),
                Some(State::Empty) => {}
                Some(_) => return Err(ResponseError::NonEmptyGroup),
            }
            let keys = inner.offsets(id).into_iter().flat_map(BTreeMap::keys).copied();
            let mut change = offsets::delete(id, keys);
            change.extend(inner.forget_members(id));
            let ticket = block_in_place(|| inner.store.append(change))?;
            inner.remove(id);
            ticket
        };
        ticket.confirmed().await
    }

    pub(crate) async fn offset_delete(&self, r: OffsetDeleteRequest) -> OffsetDeleteResponse {
        let deleted = async {
            let (topics, ticket) = self.start_offset_delete(r)?;
            ticket.confirmed().await.map(|()| topics)
        };
        match deleted.await {
            Ok(topics) => OffsetDeleteResponse::default().with_topics(topics),
            Err(e) => OffsetDeleteResponse::default().with_error_code(e.code()),
        }
    }

    fn start_offset_delete(
        &self,
        r: OffsetDeleteRequest,
    ) -> Result<(Vec<OffsetDeleteResponseTopic>, Ticket), ResponseError> {
        let shard = self.shard(&r.group_id)?;
        let mut inner = shard.lock()?;
        if inner.state(&r.group_id).is_none() {
            return Err(ResponseError::GroupIdNotFound);
        }
        let active = inner.live.get(r.group_id.as_str()).filter(|g| !g.members().is_empty());
        if active.is_some_and(|g| g.protocol_type.as_ref().is_none_or(|t| t.as_str() != CONSUMER)) {
            return Err(ResponseError::NonEmptyGroup);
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
        let ticket = block_in_place(|| inner.store.append(offsets::delete(&r.group_id, keys)))?;
        Ok((topics, ticket))
    }
}

fn refused(wanted: Vec<(TopicName, Uuid, Vec<i32>)>, e: ResponseError) -> Vec<OffsetFetchResponseTopics> {
    let refuse = |index| {
        OffsetFetchResponsePartitions::default()
            .with_partition_index(index)
            .with_committed_offset(-1)
            .with_metadata(Some(StrBytes::default()))
            .with_error_code(e.code())
    };
    let topics = wanted.into_iter().map(|(name, _, partitions)| {
        let partitions = partitions.into_iter().map(refuse).collect();
        OffsetFetchResponseTopics::default().with_name(name).with_partitions(partitions)
    });
    topics.collect()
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
        let shard = groups.shards.get(&catalog, "").unwrap();
        let mut inner = shard.lock().unwrap();
        let at =
            |time, expires| Committed { offset: 1, leader_epoch: 0, metadata: String::new(), time, expires };
        inner
            .store
            .append(offsets::commit("g", vec![((topic, 0), at(0, None)), ((topic, 1), at(HOUR_MS, None))]))
            .unwrap();
        inner.store.append(offsets::commit("short", vec![((topic, 0), at(0, Some(5)))])).unwrap();
        let opened = inner.opened;
        inner.live.insert("unused".into(), Group::new(Duration::ZERO, opened));

        // Old commits, but the group may have been active until the restart.
        inner.expire(opened + HOUR / 2, HOUR_MS, HOUR, &catalog);
        assert_eq!(inner.store.table().offsets["g"].len(), 2);
        assert!(!inner.store.table().offsets.contains_key("short") && inner.live.is_empty());
        inner.expire(opened + HOUR, HOUR_MS, HOUR, &catalog);
        assert_eq!(inner.store.table().offsets["g"].keys().collect::<Vec<_>>(), [&(topic, 1)]);
        inner.expire(opened + HOUR, 2 * HOUR_MS, HOUR, &catalog);
        assert!(inner.store.table().offsets.is_empty());
    }
}

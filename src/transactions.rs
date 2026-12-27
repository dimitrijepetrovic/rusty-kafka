//! The transaction coordinator.
//!
//! A transaction covers records in several partitions and offsets of consumer
//! groups. What belongs to it is noted here before it is written. Ending it takes
//! three steps:
//!
//! 1. The decision is stored. It is final.
//! 2. Every partition gets a marker, and the groups' offsets take effect.
//! 3. It is stored that all is done.
//!
//! In a cluster, the coordinator of a transactional id is the node that leads its
//! partition of an internal topic, where the state is stored. It asks the others to do
//! the second step. If it stops or one of them cannot be reached, the last two steps
//! are repeated for every decision that was not completed, and until then nothing new
//! can begin.
//!
//! Before a partition or a group accepts something for a transaction, it asks the
//! coordinator, and makes sure that no transaction has ended there meanwhile.
//! Otherwise, a late request could begin one that nobody would ever end.
//!
//! A producer is known by its id and an epoch. Raising the epoch shuts out whoever
//! still uses the old one. There are two protocols. In the older one, clients
//! announce every partition and group before use, and the epoch changes only with
//! a new producer. In the newer one (`transaction.version` 2) the broker finds
//! that out for itself, and every transaction has its own epoch, so that no
//! request can arrive so late that it counts for the next one.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use kafka_protocol::ResponseError;
use kafka_protocol::messages::add_partitions_to_txn_request::AddPartitionsToTxnTopic;
use kafka_protocol::messages::add_partitions_to_txn_response::{
    AddPartitionsToTxnPartitionResult, AddPartitionsToTxnResult, AddPartitionsToTxnTopicResult,
};
use kafka_protocol::messages::describe_producers_response::{
    PartitionResponse, ProducerState, TopicResponse,
};
use kafka_protocol::messages::describe_transactions_response::{TopicData, TransactionState};
use kafka_protocol::messages::txn_offset_commit_response::{
    TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use regex::Regex;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard};
use tokio::task::block_in_place;
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tracing::{debug, error, info, warn};

use crate::calls::{Answer, Call, join_all};
use crate::catalog::Catalog;
use crate::groups::{Groups, offset_to_commit};
use crate::handlers::{Broker, code, now_ms, string};
use crate::log::{Ending, Order};
use crate::offsets::{Committed, Key};
use crate::raft::NodeId;
use crate::shards::{Content, GROUPS_TOPIC, Shard, Shards, TRANSACTIONS_TOPIC, Takeover};
use crate::store::{CONFIRMATION, Change, Store, Table, Ticket};

const FILE: &str = "transactions.log";
/// Kafka's `transaction.max.timeout.ms`.
const TIMEOUT_MS: std::ops::RangeInclusive<i32> = 1..=900_000;
/// Forget ids that nobody has used for this long (`transactional.id.expiration.ms`).
const EXPIRY_MS: i64 = 7 * 86_400_000;
/// The last epoch a client may get. Shutting it out still takes a higher one.
const LAST_EPOCH: i16 = i16::MAX - 1;

/// How long a request waits for a transaction to be completed.
const PATIENCE: Duration = Duration::from_secs(1);
/// How soon to try again to complete a transaction.
const RETRY: Duration = Duration::from_millis(100);
/// How many transactions to complete at the same time.
const AT_ONCE: usize = 64;

type Outcome<T> = Result<T, ResponseError>;
/// Producer id and epoch.
type Identity = (i64, i16);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum State {
    /// Nothing has happened since the producer started.
    Empty,
    Ongoing,
    PrepareCommit,
    PrepareAbort,
    CompleteCommit,
    CompleteAbort,
}

impl State {
    const ALL: [Self; 6] = [
        Self::Empty,
        Self::Ongoing,
        Self::PrepareCommit,
        Self::PrepareAbort,
        Self::CompleteCommit,
        Self::CompleteAbort,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Empty => "Empty",
            Self::Ongoing => "Ongoing",
            Self::PrepareCommit => "PrepareCommit",
            Self::PrepareAbort => "PrepareAbort",
            Self::CompleteCommit => "CompleteCommit",
            Self::CompleteAbort => "CompleteAbort",
        }
    }

    fn is_decided(self) -> bool {
        matches!(self, Self::PrepareCommit | Self::PrepareAbort)
    }
}

/// How ending a transaction changes the epoch.
enum Bump {
    /// Not at all: the older protocol.
    No,
    /// The producer is told the new one.
    Announced,
    /// The producer is shut out.
    Fence,
}

/// The current or last transaction of a transactional id.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Transaction {
    producer_id: i64,
    epoch: i16,
    /// What the producer still uses if it did not get the answer to the request
    /// that gave it its current identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    previous: Option<Identity>,
    timeout_ms: i32,
    state: State,
    /// The producer id that comes next, if the epochs of this one are used up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    successor: Option<i64>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    partitions: BTreeSet<Key>,
    /// Groups with offsets to commit. Their coordinators keep those.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    groups: BTreeSet<String>,
    /// Where earlier versions kept them.
    #[serde(default, skip_serializing)]
    offsets: BTreeMap<String, Vec<(Key, Committed)>>,
    /// -1 if there has been no transaction yet.
    started: i64,
    updated: i64,
}

impl Transaction {
    fn identity(&self) -> Identity {
        (self.producer_id, self.epoch)
    }

    /// What the producer has to use from now on.
    fn next_identity(&self) -> Identity {
        self.successor.map_or(self.identity(), |id| (id, 0))
    }

    fn check(&self, sender: Identity) -> Outcome<()> {
        if sender.0 != self.producer_id {
            return Err(ResponseError::InvalidProducerIdMapping);
        }
        if sender.1 != self.epoch { Err(ResponseError::ProducerFenced) } else { Ok(()) }
    }

    /// Makes sure that there is something to end.
    fn begin(&mut self, now_ms: i64) {
        if self.state != State::Ongoing {
            self.state = State::Ongoing;
            self.started = now_ms;
        }
        self.updated = now_ms;
    }
}

/// By transactional id.
#[derive(Default)]
struct Current(HashMap<String, Transaction>);

#[derive(Deserialize)]
enum Old {
    Set(String, Transaction),
    Delete(String),
}

impl Table for Current {
    type Key = String;
    type Value = Transaction;
    type Old = Old;

    fn set(&mut self, id: String, t: Option<Transaction>) {
        match t {
            Some(t) => drop(self.0.insert(id, t)),
            None => drop(self.0.remove(&id)),
        }
    }

    fn upgrade(old: Old) -> Change<Self> {
        match old {
            Old::Set(id, t) => vec![(id, Some(t))],
            Old::Delete(id) => vec![(id, None)],
        }
    }

    fn content(&self) -> impl Iterator<Item = Change<Self>> {
        self.0.iter().map(|(id, t)| vec![(id.clone(), Some(t.clone()))])
    }
}

/// Held for as long as anything is done for a transactional id. Contains the last
/// change to it, whose outcome may still be open.
type Slot = Arc<AsyncMutex<Ticket>>;

struct Inner {
    slots: HashMap<String, Slot>,
    store: Store<Current>,
    /// How many orders were given to partitions and groups.
    orders: u64,
}

impl Content for Inner {
    fn settle(&mut self) -> bool {
        self.store.settle()
    }
}

impl Inner {
    fn new(store: Store<Current>) -> Self {
        Self { slots: HashMap::new(), store, orders: 0 }
    }

    /// Drops ids that have not been used for long.
    fn expire(&mut self, now_ms: i64) {
        // Handlers get their reference under the lock held here, so if there is no
        // other one now, there will be none.
        self.slots.retain(|_, slot| Arc::strong_count(slot) > 1);
        let unused = self.store.table().0.iter().filter(|(id, t)| {
            let busy = t.state == State::Ongoing || t.state.is_decided() || self.slots.contains_key(*id);
            !busy && now_ms - t.updated >= EXPIRY_MS && self.store.unconfirmed().all(|(k, _)| k != *id)
        });
        for id in unused.map(|(id, _)| id.clone()).collect::<Vec<_>>() {
            info!("dropping transactional id {id}, which has not been used lately");
            if let Err(e) = self.store.append(vec![(id.clone(), None)]) {
                warn!("dropping transactional id {id}: {e}");
            }
        }
    }
}

pub struct Transactions {
    shards: Shards<Inner>,
    /// Signalled when a decision could not be carried out at once.
    unfinished: Notify,
}

impl Transactions {
    pub fn open(dir: &Path, catalog: &Catalog, groups: &Groups) -> anyhow::Result<Self> {
        let mut single = None;
        if !catalog.is_member() {
            let upgrade = |current: &mut Current| {
                for (id, t) in &mut current.0 {
                    let offsets = std::mem::take(&mut t.offsets);
                    t.groups.extend(offsets.keys().cloned());
                    if !offsets.is_empty() {
                        groups.adopt(id, offsets)?;
                    }
                }
                Ok(())
            };
            let store = Store::open_with(dir, FILE, upgrade)?;
            info!("loaded {} transactional ids", store.table().0.len());
            single = Some(Inner::new(store));
        }
        Ok(Self { shards: Shards::new(TRANSACTIONS_TOPIC, single), unfinished: Notify::new() })
    }

    /// A snapshot, in order.
    fn all(&self) -> BTreeMap<String, Transaction> {
        let mut all = BTreeMap::new();
        for shard in self.shards.all() {
            if let Ok(inner) = shard.lock() {
                all.extend(inner.store.table().0.iter().map(|(id, t)| (id.clone(), t.clone())));
            }
        }
        all
    }

    /// Finds out what this node has to load now. See [`Transactions::load`].
    pub(crate) fn refresh(&self, catalog: &Catalog) -> Vec<Takeover> {
        self.shards.refresh(catalog)
    }

    /// Goes on where another node has left off. `false` if that did not work.
    pub(crate) async fn load(&self, t: Takeover) -> bool {
        let store = Store::load(t.partition, t.epoch, t.min_isr).await;
        if let Err(e) = &store {
            warn!("loading partition {} of the transactions: {e:#}", t.index);
        }
        let inner = store.map(Inner::new).ok();
        let done = inner.is_some();
        self.shards.loaded(t.index, t.epoch, inner);
        // Some may have been decided already.
        self.unfinished.notify_one();
        done
    }

    pub fn sync(&self) {
        for shard in self.shards.all() {
            if let Ok(inner) = shard.lock()
                && let Err(e) = inner.store.sync()
            {
                error!("syncing the transaction table: {e}");
            }
        }
    }
}

/// Exclusive access to a transactional id.
struct Session {
    id: String,
    shard: Arc<Shard<Inner>>,
    last: OwnedMutexGuard<Ticket>,
    /// `None` until the id has been initialized.
    current: Option<Transaction>,
}

impl Session {
    fn transaction(&self) -> Outcome<&Transaction> {
        self.current.as_ref().ok_or(ResponseError::InvalidProducerIdMapping)
    }

    /// Makes `new` the state of the id. After an error, that may still happen, but
    /// nobody will act before it is clear.
    async fn store(&mut self, new: Transaction) -> Outcome<()> {
        let change = vec![(self.id.clone(), Some(new.clone()))];
        *self.last = {
            let mut inner = self.shard.lock()?;
            block_in_place(|| inner.store.append(change))?
        };
        self.last.confirmed().await?;
        self.current = Some(new);
        Ok(())
    }

    /// Makes sure that a refusal is right. Another node may have taken over without this
    /// one knowing, and what it does not know either would seem wrong here. A producer
    /// that is refused gives up, so ask those who would know: they do not take anything
    /// from a node that is not in charge any more.
    async fn reconsider<T>(&mut self, result: Outcome<T>) -> Outcome<T> {
        use ResponseError::{
            InvalidProducerEpoch, InvalidProducerIdMapping, InvalidTxnState, ProducerFenced,
        };
        let refused = matches!(
            result,
            Err(ProducerFenced | InvalidProducerEpoch | InvalidProducerIdMapping | InvalidTxnState)
        );
        if refused {
            *self.last = {
                let mut inner = self.shard.lock()?;
                if !inner.store.is_replicated() {
                    return result;
                }
                let change = vec![(self.id.clone(), self.current.clone())];
                block_in_place(|| inner.store.append(change))?
            };
            self.last.confirmed().await?;
        }
        result
    }

    /// Later ones count more, wherever and whenever they arrive.
    fn next_order(&self) -> Outcome<Order> {
        let mut inner = self.shard.lock()?;
        inner.orders += 1;
        Ok((self.shard.epoch, inner.orders))
    }

    /// Notes what the transaction covers, before anything is written there.
    async fn include(&mut self, partitions: &BTreeSet<Key>, group: Option<&str>) -> Outcome<()> {
        let t = self.transaction()?;
        let known = partitions.is_subset(&t.partitions) && group.is_none_or(|g| t.groups.contains(g));
        if t.state == State::Ongoing && known {
            return Ok(());
        }
        let mut next = t.clone();
        next.begin(now_ms());
        next.partitions.extend(partitions);
        next.groups.extend(group.map(str::to_owned));
        self.store(next).await
    }
}

/// Older clients do not know `ProducerFenced` yet.
fn for_version<T>(result: Outcome<T>, knows_fenced: bool) -> Outcome<T> {
    result.map_err(|e| match e {
        ResponseError::ProducerFenced if !knows_fenced => ResponseError::InvalidProducerEpoch,
        e => e,
    })
}

/// What producers are told if the coordinator cannot be asked. They try again.
fn for_producer(e: ResponseError) -> ResponseError {
    match e {
        ResponseError::NetworkException
        | ResponseError::NotCoordinator
        | ResponseError::CoordinatorNotAvailable
        | ResponseError::CoordinatorLoadInProgress
        | ResponseError::ConcurrentTransactions => ResponseError::NotEnoughReplicas,
        e => e,
    }
}

// Ending transactions.
impl Broker {
    async fn session(&self, id: &str, create: bool) -> Outcome<Session> {
        let shard = self.transactions.shards.get(&self.catalog, id)?;
        let slot = {
            let mut inner = shard.lock()?;
            if !create
                && !inner.store.is_replicated()
                && !inner.slots.contains_key(id)
                && !inner.store.table().0.contains_key(id)
            {
                return Err(ResponseError::InvalidProducerIdMapping);
            }
            Arc::clone(inner.slots.entry(id.to_owned()).or_default())
        };
        let last = slot.lock_owned().await;
        last.confirmed().await?;
        let current = shard.lock()?.store.table().0.get(id).cloned();
        Ok(Session { id: id.to_owned(), shard, last, current })
    }

    /// Access to an id whose last transaction is not half ended.
    async fn settled(&self, id: &str) -> Outcome<Session> {
        let mut s = self.session(id, false).await?;
        if s.current.is_none() {
            s.reconsider(Err(ResponseError::InvalidProducerIdMapping)).await?;
        }
        self.settle(&mut s).await?;
        Ok(s)
    }

    async fn settle(&self, s: &mut Session) -> Outcome<()> {
        if s.current.as_ref().is_some_and(|t| t.state.is_decided()) {
            self.carry_out(s, true).await.map_err(|_| ResponseError::ConcurrentTransactions)?;
        }
        Ok(())
    }

    /// Decides how a transaction ends. After that, there is no way back.
    async fn decide(&self, s: &mut Session, commit: bool, bump: &Bump) -> Outcome<()> {
        let t = s.transaction()?;
        let mut next = t.clone();
        // Aborting is allowed even if nothing has arrived here.
        next.begin(now_ms());
        next.state = if commit { State::PrepareCommit } else { State::PrepareAbort };
        match bump {
            Bump::No => {}
            Bump::Announced => next.previous = Some(t.identity()),
            Bump::Fence => next.previous = None,
        }
        if !matches!(bump, Bump::No) {
            next.epoch += 1;
        }
        if next.epoch > LAST_EPOCH {
            next.successor = Some(self.new_producer_id()?);
        }
        s.store(next).await
    }

    fn new_producer_id(&self) -> Outcome<i64> {
        block_in_place(|| self.catalog.new_producer_id()).map_err(|e| e.0)
    }

    /// Carries out what has been decided, unless that takes too long. Then it goes on
    /// in the background. `again` if some of it may have been done.
    async fn carry_out(&self, s: &mut Session, again: bool) -> Outcome<()> {
        let result = timeout(PATIENCE, self.complete(s, again)).await;
        let result = result.unwrap_or(Err(ResponseError::RequestTimedOut));
        if let Err(e) = result {
            debug!("ending the transaction of {} later: {e}", s.id);
            self.transactions.unfinished.notify_one();
        }
        result
    }

    async fn complete(&self, s: &mut Session, again: bool) -> Outcome<()> {
        let order = s.next_order()?;
        let t = s.transaction()?;
        let commit = t.state == State::PrepareCommit;
        let mut calls = Vec::new();
        let mut leaders: BTreeMap<NodeId, Vec<(Key, i32)>> = BTreeMap::new();
        for &(id, index) in &t.partitions {
            // Topics may have been deleted in the meantime.
            let Some(topic) = self.catalog.by_id(id) else { continue };
            let (leader, epoch) = match topic.placement(index) {
                Some(p) => (p.leader.ok_or(ResponseError::LeaderNotAvailable)?, p.epoch),
                None => (self.node_id, 0),
            };
            leaders.entry(leader).or_default().push(((id, index), epoch));
        }
        for (leader, partitions) in leaders {
            let ending = Ending { producer: t.identity(), commit, again, order };
            calls.push((leader, Call::EndInPartitions { ending, partitions }));
        }
        for group in &t.groups {
            let node = self.node_for(GROUPS_TOPIC, group).ok_or(ResponseError::CoordinatorNotAvailable)?;
            let (group, id) = (group.clone(), s.id.clone());
            calls.push((node, Call::EndInGroup { group, id, commit, order }));
        }
        for result in join_all(calls.into_iter().map(|(node, call)| self.ask(node, call))).await {
            result?;
        }
        let mut next = t.clone();
        next.partitions.clear();
        next.groups.clear();
        next.state = if commit { State::CompleteCommit } else { State::CompleteAbort };
        next.updated = now_ms();
        if next.epoch > LAST_EPOCH {
            next.producer_id = match next.successor.take() {
                Some(id) => id,
                // Decided by an earlier version.
                None => self.new_producer_id()?,
            };
            next.epoch = 0;
        }
        s.store(next).await
    }

    /// Writes markers to partitions that this node leads in the given epochs.
    pub(crate) async fn end_transaction_in_partitions(
        &self,
        ending: &Ending,
        partitions: &[(Key, i32)],
    ) -> Outcome<()> {
        let deadline = std::time::Instant::now() + CONFIRMATION;
        let mut waiting = Vec::new();
        let mut result = Ok(());
        for &((id, index), epoch) in partitions {
            let Some(topic) = self.catalog.by_id(id) else { continue };
            let ended = topic.partition(index).and_then(|partition| {
                let appended = block_in_place(|| partition.end_transaction(epoch, ending, now_ms()))?;
                waiting.push((Arc::clone(partition), appended));
                Ok(())
            });
            result = result.and(ended);
        }
        for (partition, appended) in waiting {
            result = result.and(partition.confirmed(&appended, deadline).await);
        }
        result
    }

    /// Picks up where a crash left off. To be called before accepting requests.
    pub(crate) async fn resume_transactions(&self) {
        if self.catalog.is_member() {
            // Nothing can be missing from a replicated log.
            return;
        }
        self.complete_decided().await;
        let mut open = HashSet::new();
        for t in self.transactions.all().into_values() {
            if t.state == State::Ongoing || t.state.is_decided() {
                open.extend(t.partitions.iter().map(|key| (t.producer_id, *key)));
            }
        }
        // A power cut can take the end of the journal but leave the records. Nobody
        // else would ever end such a transaction.
        for topic in self.catalog.all() {
            for (index, partition) in topic.local() {
                if partition.log().leads_in().is_none() {
                    continue;
                }
                let producers = partition.log().producers();
                for p in producers.iter().filter(|p| p.open_from.is_some()) {
                    if open.contains(&(p.id, (topic.id, index))) {
                        continue;
                    }
                    warn!("{}-{index}: aborting a transaction of unknown producer {}", topic.name, p.id);
                    if let Err(e) = partition.append_marker(p.id, p.epoch, false, now_ms()) {
                        error!("{}-{index}: aborting a transaction: {e}", topic.name);
                    }
                }
            }
        }
    }

    async fn complete_decided(&self) {
        let all = self.transactions.all().into_iter();
        let decided: Vec<_> = all.filter(|(_, t)| t.state.is_decided()).map(|(id, _)| id).collect();
        for ids in decided.chunks(AT_ONCE) {
            let sessions = ids.iter().map(async |id| (id, self.settled(id).await));
            for (id, result) in join_all(sessions).await {
                if let Err(e) = result {
                    debug!("transactional id {id} is not usable yet: {e}");
                }
            }
        }
    }

    /// Aborts transactions that take too long, and completes those that could not be
    /// completed at once. Never returns.
    pub(crate) async fn run_transaction_timeouts(&self) {
        let mut next = Instant::now() + self.transaction_check_interval;
        loop {
            tokio::select! {
                () = sleep_until(next) => {
                    self.check_transactions(now_ms()).await;
                    next = Instant::now() + self.transaction_check_interval;
                }
                () = self.transactions.unfinished.notified() => {
                    // Whatever is in the way takes a moment to go away.
                    sleep(RETRY).await;
                    self.complete_decided().await;
                }
            }
        }
    }

    async fn check_transactions(&self, now_ms: i64) {
        let overdue =
            |t: &Transaction| t.state == State::Ongoing && now_ms - t.started > i64::from(t.timeout_ms);
        self.complete_decided().await;
        let all = self.transactions.all().into_iter();
        let suspects: Vec<_> = all.filter(|(_, t)| overdue(t)).map(|(id, _)| id).collect();
        let abort = async |id: &String| {
            let mut s = self.settled(id).await?;
            // Much may have changed by now.
            let t = s.transaction()?;
            if !overdue(t) {
                return Ok(());
            }
            info!("aborting the transaction of {id} after its {} ms", t.timeout_ms);
            self.decide(&mut s, false, &Bump::Fence).await?;
            self.carry_out(&mut s, false).await
        };
        for ids in suspects.chunks(AT_ONCE) {
            for (id, result) in ids.iter().zip(join_all(ids.iter().map(abort)).await) {
                if let Err(e) = result {
                    warn!("ending the transaction of {id}: {e}");
                }
            }
        }
        for shard in self.transactions.shards.all() {
            if let Ok(mut inner) = shard.lock() {
                block_in_place(|| inner.expire(now_ms));
            }
        }
    }
}

// What producers ask for.
impl Broker {
    pub(crate) async fn init_producer_id(
        &self,
        r: InitProducerIdRequest,
        version: i16,
    ) -> InitProducerIdResponse {
        let result = match &r.transactional_id {
            None => self.new_producer_id().map(|id| (id, 0)).map_err(|e| match e {
                // The answer with which clients try again.
                ResponseError::RequestTimedOut => ResponseError::CoordinatorLoadInProgress,
                e => e,
            }),
            Some(id) => {
                let expected = (r.producer_id.0 >= 0).then_some((r.producer_id.0, r.producer_epoch));
                self.init_transactions(id, r.transaction_timeout_ms, expected).await
            }
        };
        let result = for_version(result, version >= 4);
        let (id, epoch) = *result.as_ref().unwrap_or(&(-1, -1));
        InitProducerIdResponse::default()
            .with_error_code(code(&result))
            .with_producer_id(ProducerId(id))
            .with_producer_epoch(epoch)
    }

    /// Gives a producer its identity, aborting whatever its predecessor left open.
    async fn init_transactions(
        &self,
        id: &str,
        timeout_ms: i32,
        expected: Option<Identity>,
    ) -> Outcome<Identity> {
        if id.is_empty() {
            return Err(ResponseError::InvalidRequest);
        }
        if !TIMEOUT_MS.contains(&timeout_ms) {
            return Err(ResponseError::InvalidTransactionTimeout);
        }
        let mut s = self.session(id, true).await?;
        self.settle(&mut s).await?;
        let mut next = Transaction {
            producer_id: -1,
            epoch: 0,
            previous: None,
            timeout_ms,
            state: State::Empty,
            successor: None,
            partitions: BTreeSet::new(),
            groups: BTreeSet::new(),
            offsets: BTreeMap::new(),
            started: -1,
            updated: now_ms(),
        };
        let Some(mut t) = s.current.clone() else {
            next.producer_id = self.new_producer_id()?;
            let identity = next.identity();
            return s.store(next).await.map(|()| identity);
        };
        // A producer that wants to go on after an error says who it is.
        let repeated = expected.is_some() && expected == t.previous && t.state != State::Ongoing;
        if expected.is_some_and(|e| e != t.identity() && Some(e) != t.previous) {
            return s.reconsider(Err(ResponseError::ProducerFenced)).await;
        }
        if t.state == State::Ongoing {
            self.decide(&mut s, false, &Bump::Fence).await?;
            self.carry_out(&mut s, false).await.map_err(|_| ResponseError::ConcurrentTransactions)?;
            t = s.transaction()?.clone();
        }
        (next.producer_id, next.epoch, next.previous) = (t.producer_id, t.epoch, expected);
        if !repeated {
            if t.epoch >= LAST_EPOCH {
                next.producer_id = self.new_producer_id()?;
                next.epoch = 0;
            } else {
                next.epoch += 1;
            }
        }
        let identity = next.identity();
        s.store(next).await.map(|()| identity)
    }

    /// Checks batches that producers want to write as part of a transaction. With
    /// `implicitly`, adds their partitions to it. Otherwise, they must have been added.
    pub(crate) async fn enlist_partitions(
        &self,
        id: &str,
        batches: &[(Identity, Key)],
        implicitly: bool,
    ) -> Answer {
        if batches.iter().any(|(_, key)| self.catalog.by_id(key.0).is_none()) {
            // Created only now. Without knowing it, no marker would be written.
            return Err(ResponseError::CoordinatorLoadInProgress);
        }
        let mut s = self.settled(id).await?;
        if implicitly {
            for (sender, _) in batches {
                let result = for_version(s.transaction()?.check(*sender), false);
                s.reconsider(result).await?;
            }
            s.include(&batches.iter().map(|b| b.1).collect(), None).await?;
        }
        let t = s.transaction()?;
        let check = |(sender, key): &(Identity, Key)| {
            for_version(t.check(*sender), false)?;
            let included = t.state == State::Ongoing && t.partitions.contains(key);
            if included { Ok(()) } else { Err(ResponseError::InvalidTxnState) }
        };
        let results: Vec<_> = batches.iter().map(check).collect();
        if let Some(refusal) = results.iter().copied().find(Result::is_err) {
            let sure = s.reconsider(refusal).await;
            if sure != refusal {
                sure?;
            }
        }
        Ok(results)
    }

    /// The same for offsets of a group.
    pub(crate) async fn enlist_group(
        &self,
        id: &str,
        sender: Identity,
        group: &str,
        implicitly: bool,
    ) -> Outcome<()> {
        let mut s = self.settled(id).await?;
        let result = s.transaction()?.check(sender);
        s.reconsider(result).await?;
        if implicitly {
            return s.include(&BTreeSet::new(), Some(group)).await;
        }
        let t = s.transaction()?;
        let included = t.state == State::Ongoing && t.groups.contains(group);
        let result = if included { Ok(()) } else { Err(ResponseError::InvalidTxnState) };
        s.reconsider(result).await
    }

    /// Asks the coordinator about batches for partitions of this node.
    pub(crate) async fn request_enlisting(
        &self,
        id: &str,
        batches: Vec<(Identity, Key)>,
        implicitly: bool,
    ) -> Answer {
        if id.is_empty() {
            return Err(ResponseError::TransactionalIdAuthorizationFailed);
        }
        let expected = batches.len();
        let node = self.node_for(TRANSACTIONS_TOPIC, id).ok_or(ResponseError::NotEnoughReplicas)?;
        let call = Call::EnlistPartitions { id: id.to_owned(), batches, implicitly };
        let results = self.ask(node, call).await.map_err(for_producer)?;
        if results.len() == expected { Ok(results) } else { Err(ResponseError::UnknownServerError) }
    }

    pub(crate) async fn add_partitions_to_txn(
        &self,
        r: AddPartitionsToTxnRequest,
        version: i16,
    ) -> AddPartitionsToTxnResponse {
        if version < 4 {
            let sender = (r.v3_and_below_producer_id.0, r.v3_and_below_producer_epoch);
            let id = r.v3_and_below_transactional_id;
            let results = self.add_partitions(&id, sender, r.v3_and_below_topics, false, version).await;
            return AddPartitionsToTxnResponse::default().with_results_by_topic_v3_and_below(results);
        }
        let mut results = Vec::new();
        for t in r.transactions {
            let sender = (t.producer_id.0, t.producer_epoch);
            let topics = self.add_partitions(&t.transactional_id, sender, t.topics, t.verify_only, version);
            let result = AddPartitionsToTxnResult::default().with_topic_results(topics.await);
            results.push(result.with_transactional_id(t.transactional_id));
        }
        AddPartitionsToTxnResponse::default().with_results_by_transaction(results)
    }

    /// Adds all partitions or, if any of them does not exist, none.
    async fn add_partitions(
        &self,
        id: &str,
        sender: Identity,
        topics: Vec<AddPartitionsToTxnTopic>,
        verify_only: bool,
        version: i16,
    ) -> Vec<AddPartitionsToTxnTopicResult> {
        let find = |name: &TopicName, index| {
            let topic = self.catalog.by_name(name)?;
            topic.has(index).then_some((topic.id, index))
        };
        let partitions = topics.iter().flat_map(|t| t.partitions.iter().map(|p| find(&t.name, *p)));
        let known: Option<BTreeSet<Key>> = partitions.collect();
        let mut included = None;
        let added = async {
            let mut s = self.settled(id).await?;
            let result = s.transaction()?.check(sender);
            s.reconsider(result).await?;
            if verify_only {
                let t = s.transaction()?;
                let ongoing = t.state == State::Ongoing;
                included = Some(if ongoing { t.partitions.clone() } else { BTreeSet::new() });
                return Ok(());
            }
            let Some(known) = &known else { return Err(ResponseError::OperationNotAttempted) };
            s.include(known, None).await
        };
        let result = added.await;
        let result = for_version(result, version >= 2);
        let missing =
            if version >= 5 { ResponseError::TransactionAbortable } else { ResponseError::InvalidTxnState };
        let results = topics.into_iter().map(|t| {
            let partitions = t.partitions.iter().map(|&index| {
                let key = find(&t.name, index);
                let result = match (&result, key, &included) {
                    (Ok(()), Some(key), Some(included)) if !included.contains(&key) => Err(missing),
                    (Ok(()) | Err(ResponseError::OperationNotAttempted), None, _) => {
                        Err(ResponseError::UnknownTopicOrPartition)
                    }
                    (result, ..) => *result,
                };
                AddPartitionsToTxnPartitionResult::default()
                    .with_partition_index(index)
                    .with_partition_error_code(code(&result))
            });
            let partitions = partitions.collect();
            AddPartitionsToTxnTopicResult::default().with_name(t.name).with_results_by_partition(partitions)
        });
        results.collect()
    }

    pub(crate) async fn add_offsets_to_txn(
        &self,
        r: AddOffsetsToTxnRequest,
        version: i16,
    ) -> AddOffsetsToTxnResponse {
        let result = if r.group_id.is_empty() {
            Err(ResponseError::InvalidGroupId)
        } else {
            let sender = (r.producer_id.0, r.producer_epoch);
            self.enlist_group(&r.transactional_id, sender, &r.group_id, true).await
        };
        AddOffsetsToTxnResponse::default().with_error_code(code(&for_version(result, version >= 2)))
    }

    pub(crate) async fn txn_offset_commit(
        &self,
        r: TxnOffsetCommitRequest,
        version: i16,
    ) -> TxnOffsetCommitResponse {
        let time = now_ms();
        let mut accepted: Vec<(Key, Committed)> = Vec::new();
        let mut topics: Vec<_> = r
            .topics
            .iter()
            .map(|t| {
                let topic = self.lookup(version >= 6, &t.name, t.topic_id);
                let partitions = t.partitions.iter().map(|p| {
                    let result = topic.as_ref().map_err(|e| *e).and_then(|topic| {
                        offset_to_commit(
                            topic,
                            p.partition_index,
                            p.committed_offset,
                            p.committed_leader_epoch,
                            p.committed_metadata.as_ref(),
                            time,
                        )
                    });
                    let error_code = code(&result);
                    accepted.extend(result);
                    TxnOffsetCommitResponsePartition::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(error_code)
                });
                let partitions = partitions.collect();
                TxnOffsetCommitResponseTopic::default()
                    .with_name(t.name.clone())
                    .with_topic_id(t.topic_id)
                    .with_partitions(partitions)
            })
            .collect();
        let enlist = async || {
            let id = r.transactional_id.to_string();
            let unreachable = ResponseError::CoordinatorLoadInProgress;
            let node = self.node_for(TRANSACTIONS_TOPIC, &id).ok_or(unreachable)?;
            let (sender, group) = ((r.producer_id.0, r.producer_epoch), r.group_id.to_string());
            let call = Call::EnlistGroup { id, sender, group, implicitly: version >= 5 };
            // `NotCoordinator` would be taken to mean the group's.
            self.ask(node, call).await.map(drop).map_err(|e| match for_producer(e) {
                ResponseError::NotEnoughReplicas => unreachable,
                e => e,
            })
        };
        let result = self.add_pending_offsets(&r, accepted, enlist).await;
        if result.is_err() {
            let error_code = code(&for_version(result, false));
            for p in topics.iter_mut().flat_map(|t| &mut t.partitions) {
                p.error_code = error_code;
            }
        }
        TxnOffsetCommitResponse::default().with_topics(topics)
    }

    pub(crate) async fn end_txn(&self, r: EndTxnRequest, version: i16) -> EndTxnResponse {
        let id = r.transactional_id.as_str();
        let sender = (r.producer_id.0, r.producer_epoch);
        let newer = version >= 5;
        let ended = async {
            let mut s = self.settled(id).await?;
            let done = if r.committed { State::CompleteCommit } else { State::CompleteAbort };
            let result = check_end(s.transaction()?, sender, done, newer);
            if let Some(identity) = s.reconsider(result).await? {
                return Ok(identity);
            }
            self.decide(&mut s, r.committed, if newer { &Bump::Announced } else { &Bump::No }).await?;
            let next = s.transaction()?.next_identity();
            // The outcome is certain, even if some have to wait for it.
            let _ = self.carry_out(&mut s, false).await;
            Ok(next)
        };
        let result = for_version(ended.await, version >= 2);
        let (producer_id, epoch) = *result.as_ref().unwrap_or(&(-1, -1));
        EndTxnResponse::default()
            .with_error_code(code(&result))
            .with_producer_id(ProducerId(producer_id))
            .with_producer_epoch(epoch)
    }
}

/// Whether a producer may end its transaction so that it is `done`. If that has happened
/// already, returns what the producer was told, or should have been.
fn check_end(t: &Transaction, sender: Identity, done: State, newer: bool) -> Outcome<Option<Identity>> {
    if newer && t.previous == Some(sender) {
        // The answer got lost, or this is from long ago.
        return match t.state {
            State::Ongoing => Err(ResponseError::ProducerFenced),
            state if state == done => Ok(Some(t.identity())),
            _ => Err(ResponseError::InvalidTxnState),
        };
    }
    t.check(sender)?;
    if !newer && t.state == done {
        return Ok(Some(t.identity()));
    }
    // An abort may follow a request that failed before it began anything.
    if t.state != State::Ongoing && !(newer && done == State::CompleteAbort) {
        return Err(ResponseError::InvalidTxnState);
    }
    Ok(None)
}

// What administrators ask for.
impl Broker {
    pub(crate) fn describe_transactions(
        &self,
        r: DescribeTransactionsRequest,
    ) -> DescribeTransactionsResponse {
        let states = r.transactional_ids.into_iter().map(|id| {
            let shard = self.transactions.shards.get(&self.catalog, &id);
            let found = shard.and_then(|shard| {
                let found = shard.lock()?.store.table().0.get(id.as_str()).cloned();
                found.ok_or(ResponseError::TransactionalIdNotFound)
            });
            let t = match found {
                Ok(t) => t,
                Err(e) => {
                    return TransactionState::default().with_transactional_id(id).with_error_code(e.code());
                }
            };
            let mut topics: BTreeMap<String, Vec<i32>> = BTreeMap::new();
            for (topic, index) in &t.partitions {
                if let Some(topic) = self.catalog.by_id(*topic) {
                    topics.entry(topic.name.clone()).or_default().push(*index);
                }
            }
            let topics = topics.into_iter().map(|(name, partitions)| {
                TopicData::default().with_topic(TopicName(string(name))).with_partitions(partitions)
            });
            TransactionState::default()
                .with_transactional_id(id)
                .with_transaction_state(StrBytes::from_static_str(t.state.name()))
                .with_transaction_timeout_ms(t.timeout_ms)
                .with_transaction_start_time_ms(t.started)
                .with_producer_id(ProducerId(t.producer_id))
                .with_producer_epoch(t.epoch)
                .with_topics(topics.collect())
        });
        DescribeTransactionsResponse::default().with_transaction_states(states.collect())
    }

    pub(crate) fn list_transactions(&self, r: ListTransactionsRequest) -> ListTransactionsResponse {
        if self.transactions.shards.is_loading() {
            let e = ResponseError::CoordinatorLoadInProgress;
            return ListTransactionsResponse::default().with_error_code(e.code());
        }
        let now = now_ms();
        let pattern = r.transactional_id_pattern.as_ref().filter(|p| !p.is_empty());
        let pattern = match pattern.map(|p| Regex::new(&format!("^(?:{})$", p.as_str()))).transpose() {
            Ok(pattern) => pattern,
            Err(_) => {
                return ListTransactionsResponse::default()
                    .with_error_code(ResponseError::InvalidRegularExpression.code());
            }
        };
        let is_state = |name: &StrBytes| State::ALL.iter().any(|s| s.name() == name.as_str());
        let unknown = r.state_filters.iter().filter(|name| !is_state(name)).cloned().collect();
        let matches = |id: &str, t: &Transaction| {
            let producers = &r.producer_id_filters;
            (r.state_filters.is_empty() || r.state_filters.iter().any(|s| s.as_str() == t.state.name()))
                && (producers.is_empty() || producers.iter().any(|p| p.0 == t.producer_id))
                && (r.duration_filter < 0 || (t.started >= 0 && now - t.started > r.duration_filter))
                && pattern.as_ref().is_none_or(|p| p.is_match(id))
        };
        let all = self.transactions.all();
        let states = all.iter().filter(|(id, t)| matches(id, t)).map(|(id, t)| {
            list_transactions_response::TransactionState::default()
                .with_transactional_id(TransactionalId(string(id)))
                .with_producer_id(ProducerId(t.producer_id))
                .with_transaction_state(StrBytes::from_static_str(t.state.name()))
        });
        ListTransactionsResponse::default()
            .with_unknown_state_filters(unknown)
            .with_transaction_states(states.collect())
    }

    pub(crate) fn describe_producers(&self, r: DescribeProducersRequest) -> DescribeProducersResponse {
        let topics = r.topics.into_iter().map(|t| {
            let topic = self.catalog.by_name(&t.name);
            let partitions = t.partition_indexes.iter().map(|&index| {
                let response = PartitionResponse::default().with_partition_index(index);
                let partition = topic.as_ref().ok_or(ResponseError::UnknownTopicOrPartition);
                // Tools look for hanging transactions on every node.
                let partition = match partition.and_then(|t| t.replica(index)) {
                    Ok(partition) => partition,
                    Err(e) => return response.with_error_code(e.code()),
                };
                let producers = partition.log().producers().into_iter().map(|p| {
                    ProducerState::default()
                        .with_producer_id(ProducerId(p.id))
                        .with_producer_epoch(p.epoch.into())
                        .with_last_sequence(p.last_sequence)
                        .with_last_timestamp(p.last_timestamp)
                        // Of the last marker. Not kept, as nothing depends on it.
                        .with_coordinator_epoch(if p.has_ended { 0 } else { -1 })
                        .with_current_txn_start_offset(p.open_from.unwrap_or(-1))
                });
                response.with_active_producers(producers.collect())
            });
            let partitions = partitions.collect();
            TopicResponse::default().with_name(t.name).with_partitions(partitions)
        });
        DescribeProducersResponse::default().with_topics(topics.collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::catalog::Defaults;
    use crate::config::{Overrides, TopicSettings};
    use crate::groups::Settings;
    use bytes::{Bytes, BytesMut};
    use kafka_protocol::indexmap::IndexMap;
    use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
    use kafka_protocol::messages::txn_offset_commit_request::{
        TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
    };
    use kafka_protocol::records::{
        Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
    };
    use uuid::Uuid;

    const NEW: i16 = 5;
    const OLD: i16 = 4;

    async fn broker(dir: &Path) -> Broker {
        let catalog = Catalog::open(
            dir,
            Defaults { partitions: 1, replication: 1, settings: TopicSettings::default() },
        )
        .unwrap();
        let settings = Settings {
            initial_rebalance_delay: Duration::ZERO,
            offsets_retention: Duration::from_secs(3600),
        };
        let groups = Groups::open(dir, settings, &catalog).unwrap();
        let broker = Broker {
            transactions: Transactions::open(dir, &catalog, &groups).unwrap(),
            groups,
            calls: Arc::default(),
            catalog: Arc::new(catalog),
            node_id: 1,
            advertised_host: "localhost".into(),
            advertised_port: 1,
            auto_create_topics: false,
            retention_check_interval: Duration::MAX,
            compaction_check_interval: Duration::MAX,
            transaction_check_interval: Duration::MAX,
        };
        if broker.catalog.by_name("t").is_none() {
            broker.catalog.create("t", 2, 1, vec![], Overrides::default(), false).unwrap();
        }
        broker.resume_transactions().await;
        broker
    }

    impl Broker {
        async fn init(&self, version: i16, expected: Option<Identity>) -> Outcome<Identity> {
            let (id, epoch) = expected.unwrap_or((-1, -1));
            let r = InitProducerIdRequest::default()
                .with_transactional_id(Some(TransactionalId(string("x"))))
                .with_transaction_timeout_ms(1000)
                .with_producer_id(ProducerId(id))
                .with_producer_epoch(epoch);
            let r = self.init_producer_id(r, version).await;
            result(r.error_code).map(|()| (r.producer_id.0, r.producer_epoch))
        }

        async fn send(&self, p: Identity, partition: i32, sequence: i32, version: i16) -> Outcome<()> {
            let record = Record {
                transactional: true,
                control: false,
                delete_horizon: false,
                partition_leader_epoch: -1,
                producer_id: p.0,
                producer_epoch: p.1,
                timestamp_type: TimestampType::Creation,
                offset: 0,
                sequence,
                timestamp: now_ms(),
                key: None,
                value: Some(Bytes::from_static(b"v")),
                headers: IndexMap::new(),
            };
            let mut records = BytesMut::new();
            let options = RecordEncodeOptions { version: 2, compression: Compression::None };
            RecordBatchEncoder::encode(&mut records, [&record], &options).unwrap();
            let data =
                PartitionProduceData::default().with_index(partition).with_records(Some(records.freeze()));
            let topic =
                TopicProduceData::default().with_name(TopicName(string("t"))).with_partition_data(vec![data]);
            let r = ProduceRequest::default()
                .with_acks(-1)
                .with_transactional_id(Some(TransactionalId(string("x"))))
                .with_topic_data(vec![topic]);
            result(self.produce(r, version).await.0.responses[0].partition_responses[0].error_code)
        }

        async fn offset(&self, p: Identity, offset: i64) -> Outcome<()> {
            let partition = TxnOffsetCommitRequestPartition::default()
                .with_partition_index(0)
                .with_committed_offset(offset);
            let topic = TxnOffsetCommitRequestTopic::default()
                .with_name(TopicName(string("t")))
                .with_partitions(vec![partition]);
            let r = TxnOffsetCommitRequest::default()
                .with_transactional_id(TransactionalId(string("x")))
                .with_group_id(GroupId(string("g")))
                .with_generation_id_or_member_epoch(-1)
                .with_producer_id(ProducerId(p.0))
                .with_producer_epoch(p.1)
                .with_topics(vec![topic]);
            result(self.txn_offset_commit(r, 5).await.topics[0].partitions[0].error_code)
        }

        async fn finish(&self, p: Identity, commit: bool, version: i16) -> Outcome<Identity> {
            let r = EndTxnRequest::default()
                .with_transactional_id(TransactionalId(string("x")))
                .with_producer_id(ProducerId(p.0))
                .with_producer_epoch(p.1)
                .with_committed(commit);
            let r = self.end_txn(r, version).await;
            result(r.error_code).map(|()| (r.producer_id.0, r.producer_epoch))
        }

        /// Last stable offset and end.
        fn ends(&self, partition: i32) -> (i64, i64) {
            let topic = self.catalog.by_name("t").unwrap();
            let log = topic.partition(partition).unwrap().log();
            (log.last_stable_offset(), log.end_offset())
        }

        fn aborted(&self, partition: i32) -> usize {
            let topic = self.catalog.by_name("t").unwrap();
            topic.partition(partition).unwrap().fetch(0, 1 << 20, true, true).unwrap().aborted.len()
        }

        async fn group_offset(&self) -> Outcome<i64> {
            let topic = kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestTopic::default()
                .with_name(TopicName(string("t")))
                .with_partition_indexes(vec![0]);
            let r = OffsetFetchRequest::default()
                .with_group_id(GroupId(string("g")))
                .with_topics(Some(vec![topic]))
                .with_require_stable(true);
            let r = self.offset_fetch(r, 7).await;
            let p = &r.topics[0].partitions[0];
            result(p.error_code).map(|()| p.committed_offset)
        }

        fn current(&self) -> Transaction {
            self.transactions.all()["x"].clone()
        }

        /// Puts something into the journal, as if the broker had stopped right after.
        fn plant(&self, change: impl FnOnce(&mut Transaction)) {
            let mut t = self.current();
            change(&mut t);
            let shard = self.transactions.shards.get(&self.catalog, "x").unwrap();
            shard.lock().unwrap().store.append(vec![("x".into(), Some(t))]).unwrap();
        }
    }

    fn result(error_code: i16) -> Outcome<()> {
        ResponseError::try_from_code(error_code).map_or(Ok(()), Err)
    }

    use ResponseError::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn lost_answers_can_be_asked_for_again() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path()).await;
        let first = b.init(NEW, None).await.unwrap();
        assert_eq!(b.finish(first, true, NEW).await, Err(InvalidTxnState), "nothing to commit");
        b.send(first, 0, 0, 12).await.unwrap();
        let second = b.finish(first, true, NEW).await.unwrap();
        assert_eq!(second, (first.0, first.1 + 1));
        assert_eq!(b.finish(first, true, NEW).await, Ok(second));
        assert_eq!(b.finish(first, false, NEW).await, Err(InvalidTxnState));
        assert_eq!(b.ends(0), (2, 2), "one marker");
        b.send(second, 0, 0, 12).await.unwrap();
        assert_eq!(b.finish(first, true, NEW).await, Err(ProducerFenced), "far too late");
        assert_eq!(b.send(first, 0, 1, 12).await, Err(InvalidProducerEpoch));

        // Going on after an error, with the answer to that lost too.
        let third = b.init(NEW, Some(second)).await.unwrap();
        assert_eq!(third, (first.0, second.1 + 2), "one to abort, one to go on");
        assert_eq!(b.init(NEW, Some(second)).await, Ok(third));
        assert_eq!(b.init(NEW, Some(first)).await, Err(ProducerFenced));
        assert_eq!((b.ends(0), b.aborted(0)), ((4, 4), 1));
        // Aborting is fine even if no record made it here.
        assert_eq!(b.finish(third, false, NEW).await, Ok((third.0, third.1 + 1)));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_older_protocol_announces_partitions_and_keeps_the_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path()).await;
        let p = b.init(3, None).await.unwrap();
        assert_eq!(b.send(p, 0, 0, 11).await, Err(InvalidTxnState));
        let add = async |partitions: Vec<i32>, version| {
            let topic = AddPartitionsToTxnTopic::default()
                .with_name(TopicName(string("t")))
                .with_partitions(partitions);
            let r = AddPartitionsToTxnRequest::default()
                .with_v3_and_below_transactional_id(TransactionalId(string("x")))
                .with_v3_and_below_producer_id(ProducerId(p.0))
                .with_v3_and_below_producer_epoch(p.1)
                .with_v3_and_below_topics(vec![topic]);
            let r = b.add_partitions_to_txn(r, version).await;
            let results = r.results_by_topic_v3_and_below[0].results_by_partition.clone();
            results.into_iter().map(|p| result(p.partition_error_code)).collect::<Vec<_>>()
        };
        assert_eq!(add(vec![0, 9], 3).await, [Err(OperationNotAttempted), Err(UnknownTopicOrPartition)]);
        assert_eq!(b.send(p, 0, 0, 11).await, Err(InvalidTxnState));
        assert_eq!(add(vec![0], 3).await, [Ok(())]);
        b.send(p, 0, 0, 11).await.unwrap();
        assert_eq!(b.send(p, 1, 0, 11).await, Err(InvalidTxnState));
        assert_eq!(b.finish(p, true, OLD).await, Ok(p));
        assert_eq!(b.finish(p, true, OLD).await, Ok(p), "repeated");
        assert_eq!(b.finish(p, false, OLD).await, Err(InvalidTxnState));
        assert_eq!(b.send(p, 0, 1, 11).await, Err(InvalidTxnState), "not announced for the next one");
        assert_eq!(b.ends(0), (2, 2));
        let next = b.init(3, None).await.unwrap();
        assert_eq!(next, (p.0, p.1 + 1));
        assert_eq!(add(vec![0], 1).await, [Err(InvalidProducerEpoch)]);
        assert_eq!(add(vec![0], 3).await, [Err(ProducerFenced)]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn epochs_run_out() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path()).await;
        let p = b.init(NEW, None).await.unwrap();
        drop(b);
        let start = async |epoch| {
            // Reopened, as the state in memory would not notice.
            broker(dir.path()).await.plant(|t| {
                t.producer_id = p.0;
                t.epoch = epoch;
                t.state = State::Empty;
                t.previous = None;
            });
            broker(dir.path()).await
        };
        let last = (p.0, LAST_EPOCH);
        let b = start(LAST_EPOCH - 1).await;
        assert_eq!(b.init(NEW, None).await, Ok(last));
        b.send(last, 0, 0, 12).await.unwrap();
        let next = b.finish(last, true, NEW).await.unwrap();
        assert!(next.0 != p.0 && next.1 == 0);
        assert_eq!(b.finish(last, true, NEW).await, Ok(next), "asked again");
        b.send(next, 0, 0, 12).await.unwrap();
        assert!(b.finish(next, true, NEW).await.is_ok());
        drop(b);
        // The same, but taken over while its transaction is open.
        let b = start(LAST_EPOCH).await;
        b.send(last, 1, 0, 12).await.unwrap();
        let next = b.init(NEW, None).await.unwrap();
        assert!(next.0 != p.0);
        assert_eq!((b.ends(1), b.aborted(1)), ((2, 2), 1));
        assert_eq!(b.send(last, 1, 1, 12).await, Err(InvalidProducerIdMapping));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_decision_is_carried_out_after_a_crash() {
        for (commit, marked) in [(true, false), (true, true), (false, false), (false, true)] {
            let dir = tempfile::tempdir().unwrap();
            let b = broker(dir.path()).await;
            let p = b.init(NEW, None).await.unwrap();
            b.send(p, 0, 0, 12).await.unwrap();
            b.send(p, 1, 0, 12).await.unwrap();
            b.offset(p, 7).await.unwrap();
            assert_eq!(b.group_offset().await, Err(UnstableOffsetCommit));
            // It stops after the decision, or after the first of two markers.
            b.plant(|t| {
                t.state = if commit { State::PrepareCommit } else { State::PrepareAbort };
                t.previous = Some(p);
                t.epoch += 1;
            });
            if marked {
                let topic = b.catalog.by_name("t").unwrap();
                topic.partition(0).unwrap().append_marker(p.0, p.1 + 1, commit, now_ms()).unwrap();
            }
            drop(b);
            for _ in 0..2 {
                let b = broker(dir.path()).await;
                assert_eq!((b.ends(0), b.ends(1)), ((2, 2), (2, 2)), "one marker each");
                assert_eq!(b.aborted(0) + b.aborted(1), if commit { 0 } else { 2 });
                assert_eq!(b.group_offset().await, Ok(if commit { 7 } else { -1 }));
                assert_eq!(b.finish(p, commit, NEW).await, Ok((p.0, p.1 + 1)));
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_open_transaction_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path()).await;
        let p = b.init(NEW, None).await.unwrap();
        b.send(p, 0, 0, 12).await.unwrap();
        b.offset(p, 7).await.unwrap();
        drop(b);
        let b = broker(dir.path()).await;
        assert_eq!((b.ends(0), b.group_offset().await), ((0, 1), Err(UnstableOffsetCommit)));
        b.send(p, 0, 1, 12).await.unwrap();
        b.finish(p, true, NEW).await.unwrap();
        assert_eq!((b.ends(0), b.group_offset().await), ((3, 3), Ok(7)));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn records_whose_transaction_was_forgotten_are_aborted() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path()).await;
        let p = b.init(NEW, None).await.unwrap();
        let before = std::fs::read(dir.path().join(FILE)).unwrap();
        b.send(p, 0, 0, 12).await.unwrap();
        b.send(p, 1, 0, 12).await.unwrap();
        drop(b);
        // A power cut: the records are there, but the note about them is not.
        std::fs::write(dir.path().join(FILE), before).unwrap();
        let b = broker(dir.path()).await;
        assert_eq!((b.ends(0), b.ends(1)), ((2, 2), (2, 2)));
        assert_eq!((b.aborted(0), b.aborted(1)), (1, 1));
        // The producer can go on, if only by starting over.
        let next = b.init(NEW, None).await.unwrap();
        b.send(next, 0, 0, 12).await.unwrap();
        b.finish(next, true, NEW).await.unwrap();
        assert_eq!(b.ends(0), (4, 4));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn slow_transactions_are_aborted_and_unused_ids_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path()).await;
        let p = b.init(NEW, None).await.unwrap();
        b.send(p, 0, 0, 12).await.unwrap();
        b.offset(p, 7).await.unwrap();
        let started = b.current().started;
        b.check_transactions(started + 1000).await;
        assert_eq!(b.ends(0), (0, 1), "not yet");
        b.check_transactions(started + 1001).await;
        assert_eq!((b.ends(0), b.aborted(0), b.group_offset().await), ((2, 2), 1, Ok(-1)));
        assert_eq!(b.finish(p, true, NEW).await, Err(ProducerFenced));
        assert_eq!(b.send(p, 0, 1, 12).await, Err(InvalidProducerEpoch));
        // Recovering from that is allowed only to the one who has the newest epoch.
        assert_eq!(b.init(NEW, Some(p)).await, Err(ProducerFenced));

        let updated = b.current().updated;
        b.check_transactions(updated + EXPIRY_MS - 1).await;
        assert_eq!(b.current().state, State::CompleteAbort);
        b.check_transactions(updated + EXPIRY_MS).await;
        assert!(
            b.transactions.all().is_empty()
                && b.transactions.shards.all()[0].lock().unwrap().slots.is_empty()
        );
        drop(b);
        let b = broker(dir.path()).await;
        assert!(b.transactions.all().is_empty());
        assert_eq!(b.finish(p, true, NEW).await, Err(InvalidProducerIdMapping));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_topic_can_be_deleted_during_a_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path()).await;
        let p = b.init(NEW, None).await.unwrap();
        b.send(p, 0, 0, 12).await.unwrap();
        b.offset(p, 7).await.unwrap();
        let topic = b.catalog.by_name("t").unwrap();
        b.catalog.delete(&topic).unwrap();
        b.catalog.create("t", 2, 1, vec![], Overrides::default(), false).unwrap();
        assert_ne!(b.catalog.by_name("t").unwrap().id, topic.id);
        assert!(b.finish(p, true, NEW).await.is_ok());
        assert_eq!((b.ends(0), b.group_offset().await), ((0, 0), Ok(-1)));
        assert_ne!(topic.id, Uuid::nil());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn transactions_of_earlier_versions_can_be_ended() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path()).await;
        let p = b.init(NEW, None).await.unwrap();
        b.send(p, 0, 0, 12).await.unwrap();
        let t = b.transactions.all()["x"].clone();
        let topic = b.catalog.by_name("t").unwrap().id;
        drop(b);
        // They kept the offsets with the transaction.
        let mut old = serde_json::to_value(&t).unwrap();
        let offset =
            Committed { offset: 42, leader_epoch: 0, metadata: String::new(), time: 1, expires: None };
        old["offsets"] = serde_json::json!({ "g": [((topic, 0), offset)] });
        let mut journal = crate::journal::Journal::create(dir.path(), FILE, [0; 0].iter()).unwrap();
        journal.append(&serde_json::json!({ "Set": ["y", old] })).unwrap();
        journal.append(&serde_json::json!({ "Set": ["x", old] })).unwrap();
        journal.append(&serde_json::json!({ "Delete": "y" })).unwrap();
        drop(journal);

        // Even if it stops again at once.
        drop(broker(dir.path()).await);
        let b = broker(dir.path()).await;
        assert_eq!(b.transactions.all().len(), 1);
        assert_eq!(b.group_offset().await, Err(ResponseError::UnstableOffsetCommit), "still pending");
        b.finish(p, true, NEW).await.unwrap();
        assert_eq!(b.group_offset().await, Ok(42));
    }

    /// A transaction only counts as over once its markers are safe.
    #[tokio::test(flavor = "multi_thread")]
    async fn markers_are_not_given_up() {
        use crate::log::tests::{catch_up, led_by, limits};
        use crate::log::{Log, Partition};
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path()).await;
        let topic = b.catalog.by_name("t").unwrap();
        let partition = topic.partition(0).unwrap();
        let lead = |leader, epoch| {
            partition.assign(1, &led_by(leader, epoch), std::time::Instant::now());
        };
        let p = b.init(NEW, None).await.unwrap();
        b.send(p, 0, 0, 12).await.unwrap();
        // From now on it has a follower, which does not answer.
        lead(1, 0);
        b.finish(p, true, NEW).await.unwrap();
        assert_eq!(b.current().state, State::PrepareCommit);
        assert!(!partition.log().is_in_transaction(p), "the marker is there, but not confirmed");
        // Or the leader has changed, and the marker cannot be written.
        lead(2, 1);
        b.complete_decided().await;
        assert_eq!(b.current().state, State::PrepareCommit);
        lead(1, 0);
        let other = Partition::new(Log::create(&dir.path().join("other"), limits(1 << 20)).unwrap());
        other.assign(2, &led_by(1, 0), std::time::Instant::now());
        // The follower has to confirm the repetition too, so it keeps copying.
        let copy = async {
            loop {
                catch_up(partition, &other, 0);
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        };
        tokio::select! {
            () = b.complete_decided() => {}
            () = copy => {}
        }
        assert_eq!(b.current().state, State::CompleteCommit);
    }
}

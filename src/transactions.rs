//! The transaction coordinator.
//!
//! A transaction covers records in several partitions and offsets of consumer
//! groups. What belongs to it is noted in a journal before it is written. Ending
//! it takes three steps:
//!
//! 1. The decision goes into the journal. It is final.
//! 2. Every partition gets a marker.
//! 3. The offsets take effect, and the journal says that all is done.
//!
//! After a crash the last two are repeated for every decision that was not
//! completed. All of it happens before the client gets its answer, so there is
//! never a transaction that others find half ended.
//!
//! A producer is known by its id and an epoch. Raising the epoch shuts out whoever
//! still uses the old one. There are two protocols. In the older one, clients
//! announce every partition and group before use, and the epoch changes only with
//! a new producer. In the newer one (`transaction.version` 2) the broker finds
//! that out for itself, and every transaction has its own epoch, so that no
//! request can arrive so late that it counts for the next one.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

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
use tokio::task::spawn_blocking;
use tokio::time::sleep;
use tracing::{error, info, warn};

use crate::groups::offset_to_commit;
use crate::handlers::{Broker, code, now_ms, string};
use crate::journal::Journal;
use crate::offsets::{Committed, Key};

const FILE: &str = "transactions.log";
/// Kafka's `transaction.max.timeout.ms`.
const TIMEOUT_MS: std::ops::RangeInclusive<i32> = 1..=900_000;
/// Forget ids that nobody has used for this long (`transactional.id.expiration.ms`).
const EXPIRY_MS: i64 = 7 * 86_400_000;
/// The last epoch a client may get. Shutting it out still takes a higher one.
const LAST_EPOCH: i16 = i16::MAX - 1;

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
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    partitions: BTreeSet<Key>,
    /// Offsets to commit, by group.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    offsets: BTreeMap<String, Vec<(Key, Committed)>>,
    /// -1 if there has been no transaction yet.
    started: i64,
    updated: i64,
}

impl Transaction {
    fn identity(&self) -> Identity {
        (self.producer_id, self.epoch)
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

#[derive(Serialize, Deserialize)]
enum Entry {
    Set(String, Transaction),
    Delete(String),
}

struct Table {
    journal: Journal,
    /// What the journal amounts to.
    current: HashMap<String, Transaction>,
}

/// `None` until the id has been initialized.
pub(crate) type Slot = Arc<Mutex<Option<Transaction>>>;

/// Locks are taken in this order: a slot, then a log or the groups, then the table.
/// A slot stays locked for as long as anything is done for its id. In particular,
/// no record can slip in after the marker.
pub struct Transactions {
    slots: Mutex<HashMap<String, Slot>>,
    table: Mutex<Table>,
}

impl Transactions {
    pub fn open(dir: &Path) -> anyhow::Result<Self> {
        let mut current = HashMap::new();
        Journal::read(dir, FILE, |entry| match entry {
            Entry::Set(id, t) => {
                current.insert(id, t);
            }
            Entry::Delete(id) => {
                current.remove(&id);
            }
        })?;
        info!("loaded {} transactional ids", current.len());
        let slots = current.iter().map(|(id, t)| (id.clone(), Arc::new(Mutex::new(Some(t.clone())))));
        let slots = Mutex::new(slots.collect());
        let journal = Journal::create(dir, FILE, entries(&current))?;
        Ok(Self { slots, table: Mutex::new(Table { journal, current }) })
    }

    fn slots(&self) -> MutexGuard<'_, HashMap<String, Slot>> {
        self.slots.lock().expect("transactions lock")
    }

    fn table(&self) -> MutexGuard<'_, Table> {
        self.table.lock().expect("transaction table lock")
    }

    fn slot(&self, id: &str) -> Outcome<Slot> {
        self.slots().get(id).cloned().ok_or(ResponseError::InvalidProducerIdMapping)
    }

    /// A snapshot, in order.
    fn all(&self) -> BTreeMap<String, Transaction> {
        self.table().current.iter().map(|(id, t)| (id.clone(), t.clone())).collect()
    }

    /// Makes `new` the state of the id, in the journal first.
    fn store(&self, id: &str, now: &mut Transaction, new: Transaction) -> Outcome<()> {
        let mut table = self.table();
        table.journal.append(&Entry::Set(id.to_owned(), new.clone())).map_err(|e| {
            error!("storing the state of transactional id {id}: {e:#}");
            ResponseError::CoordinatorNotAvailable
        })?;
        table.current.insert(id.to_owned(), new.clone());
        *now = new;
        table.tidy();
        Ok(())
    }

    /// Drops ids that have not been used for long.
    fn expire(&self, now_ms: i64) {
        let mut slots = self.slots();
        let mut table = self.table();
        slots.retain(|id, slot| {
            // Handlers get their reference under the lock held here, so if there is
            // no other one now, there will be none.
            let Some(slot) = Arc::get_mut(slot) else { return true };
            let Some(t) = slot.get_mut().expect("transaction lock") else { return false };
            if t.state == State::Ongoing || t.state.is_decided() || now_ms - t.updated < EXPIRY_MS {
                return true;
            }
            info!("dropping transactional id {id}, which has not been used lately");
            match table.journal.append(&Entry::Delete(id.clone())) {
                Ok(()) => {
                    table.current.remove(id);
                    false
                }
                Err(e) => {
                    error!("dropping transactional id {id}: {e:#}");
                    true
                }
            }
        });
        table.tidy();
    }

    pub fn sync(&self) {
        if let Err(e) = self.table().journal.sync() {
            error!("syncing the transaction table: {e}");
        }
    }
}

impl Table {
    fn tidy(&mut self) {
        if self.journal.has_grown() {
            self.journal.rewrite(entries(&self.current));
        }
    }
}

fn entries(current: &HashMap<String, Transaction>) -> impl Iterator<Item = Entry> {
    current.iter().map(|(id, t)| Entry::Set(id.clone(), t.clone()))
}

fn lock(slot: &Slot) -> MutexGuard<'_, Option<Transaction>> {
    slot.lock().expect("a thread panicked during a transaction")
}

/// Older clients do not know `ProducerFenced` yet.
fn for_version<T>(result: Outcome<T>, knows_fenced: bool) -> Outcome<T> {
    result.map_err(|e| match e {
        ResponseError::ProducerFenced if !knows_fenced => ResponseError::InvalidProducerEpoch,
        e => e,
    })
}

/// Permission to append to the partitions of a transaction, which cannot end
/// while this exists.
pub(crate) struct Enlisted<'a>(MutexGuard<'a, Option<Transaction>>);

impl Enlisted<'_> {
    pub fn check(&self, sender: Identity, key: Key) -> Outcome<()> {
        let t = self.0.as_ref().ok_or(ResponseError::InvalidProducerIdMapping)?;
        for_version(t.check(sender), false)?;
        let included = t.state == State::Ongoing && t.partitions.contains(&key);
        if included { Ok(()) } else { Err(ResponseError::InvalidTxnState) }
    }
}

// Ending transactions.
impl Broker {
    /// Runs `f` on a transaction, after completing one that was left half ended
    /// because of an I/O error.
    fn with_transaction<T>(&self, id: &str, f: impl FnOnce(&mut Transaction) -> Outcome<T>) -> Outcome<T> {
        let slot = self.transactions.slot(id)?;
        let mut guard = lock(&slot);
        let t = guard.as_mut().ok_or(ResponseError::InvalidProducerIdMapping)?;
        self.settle(id, t)?;
        f(t)
    }

    fn settle(&self, id: &str, t: &mut Transaction) -> Outcome<()> {
        if t.state.is_decided() {
            self.complete(id, t, true).map_err(|_| ResponseError::ConcurrentTransactions)?;
        }
        Ok(())
    }

    fn end(&self, id: &str, t: &mut Transaction, commit: bool, bump: &Bump) -> Outcome<()> {
        let now = now_ms();
        let mut next = t.clone();
        // Aborting is allowed even if nothing has arrived here.
        next.begin(now);
        next.state = if commit { State::PrepareCommit } else { State::PrepareAbort };
        match bump {
            Bump::No => {}
            Bump::Announced => next.previous = Some(t.identity()),
            Bump::Fence => next.previous = None,
        }
        if !matches!(bump, Bump::No) {
            next.epoch += 1;
        }
        self.transactions.store(id, t, next)?;
        self.complete(id, t, false)
    }

    /// Carries out what has been decided. `again` if some of it may have been done.
    fn complete(&self, id: &str, t: &mut Transaction, again: bool) -> Outcome<()> {
        let commit = t.state == State::PrepareCommit;
        let now = now_ms();
        for &(topic, index) in &t.partitions {
            // Topics may have been deleted in the meantime.
            let Some(topic) = self.catalog.by_id(topic) else { continue };
            let Ok(partition) = topic.partition(index) else { continue };
            if again && !partition.log().has_open_transaction(t.producer_id) {
                continue;
            }
            partition.append_marker(t.producer_id, t.epoch, commit, now)?;
        }
        let mut next = t.clone();
        next.partitions.clear();
        next.state = if commit { State::CompleteCommit } else { State::CompleteAbort };
        next.updated = now;
        if next.epoch > LAST_EPOCH {
            next.producer_id = self.catalog.new_producer_id().map_err(|e| e.0)?;
            next.epoch = 0;
        }
        let mut offsets = std::mem::take(&mut next.offsets);
        for offsets in offsets.values_mut() {
            offsets.retain(|((topic, _), _)| self.catalog.by_id(*topic).is_some());
        }
        self.groups.end_transaction(id, offsets, commit, || self.transactions.store(id, t, next))
    }

    /// Picks up where a crash left off. To be called before accepting requests.
    pub(crate) fn resume_transactions(&self) {
        let mut open = HashSet::new();
        for id in self.transactions.all().into_keys() {
            let result = self.with_pending_transaction(&id, |t| {
                for (group, offsets) in &t.offsets {
                    self.groups.add_pending(&id, group, offsets.iter().map(|o| o.0));
                }
                let result = self.settle(&id, t);
                if t.state != State::Ongoing && !t.state.is_decided() {
                    return result;
                }
                open.extend(t.partitions.iter().map(|key| (t.producer_id, *key)));
                result
            });
            if let Err(e) = result {
                warn!("transactional id {id} is not usable yet: {e}");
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

    /// As `with_transaction`, but leaves settling to `f`.
    fn with_pending_transaction<T>(
        &self,
        id: &str,
        f: impl FnOnce(&mut Transaction) -> Outcome<T>,
    ) -> Outcome<T> {
        let slot = self.transactions.slot(id)?;
        let mut guard = lock(&slot);
        f(guard.as_mut().ok_or(ResponseError::InvalidProducerIdMapping)?)
    }

    /// Aborts transactions that take too long. Never returns.
    pub(crate) async fn run_transaction_timeouts(self: &Arc<Self>) {
        loop {
            sleep(self.transaction_check_interval).await;
            let broker = Arc::clone(self);
            if let Err(e) = spawn_blocking(move || broker.check_transactions(now_ms())).await {
                error!("checking transactions: {e}");
            }
        }
    }

    fn check_transactions(&self, now_ms: i64) {
        let overdue =
            |t: &Transaction| t.state == State::Ongoing && now_ms - t.started > i64::from(t.timeout_ms);
        let suspects: Vec<_> = {
            let table = self.transactions.table();
            let suspects = table.current.iter().filter(|(_, t)| overdue(t) || t.state.is_decided());
            suspects.map(|(id, _)| id.clone()).collect()
        };
        for id in suspects {
            // Settles what is already decided, and much may have changed by now.
            let result = self.with_transaction(&id, |t| {
                if !overdue(t) {
                    return Ok(());
                }
                info!("aborting the transaction of {id} after its {} ms", t.timeout_ms);
                self.end(&id, t, false, &Bump::Fence)
            });
            if let Err(e) = result {
                error!("ending the transaction of {id}: {e}");
            }
        }
        self.transactions.expire(now_ms);
    }
}

// What producers ask for.
impl Broker {
    pub(crate) fn init_producer_id(&self, r: InitProducerIdRequest, version: i16) -> InitProducerIdResponse {
        let result = match &r.transactional_id {
            None => self.catalog.new_producer_id().map(|id| (id, 0)).map_err(|e| match e.0 {
                // The answer with which clients try again.
                ResponseError::RequestTimedOut => ResponseError::CoordinatorLoadInProgress,
                e => e,
            }),
            // It would need a coordinator that reaches partitions on other nodes.
            Some(_) if self.catalog.is_member() => Err(ResponseError::UnsupportedVersion),
            Some(id) => {
                let expected = (r.producer_id.0 >= 0).then_some((r.producer_id.0, r.producer_epoch));
                self.init_transactions(id, r.transaction_timeout_ms, expected)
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
    fn init_transactions(&self, id: &str, timeout_ms: i32, expected: Option<Identity>) -> Outcome<Identity> {
        if id.is_empty() {
            return Err(ResponseError::InvalidRequest);
        }
        if !TIMEOUT_MS.contains(&timeout_ms) {
            return Err(ResponseError::InvalidTransactionTimeout);
        }
        let slot = Arc::clone(self.transactions.slots().entry(id.to_owned()).or_default());
        let mut guard = lock(&slot);
        let mut next = Transaction {
            producer_id: -1,
            epoch: 0,
            previous: None,
            timeout_ms,
            state: State::Empty,
            partitions: BTreeSet::new(),
            offsets: BTreeMap::new(),
            started: -1,
            updated: now_ms(),
        };
        let Some(t) = guard.as_mut() else {
            next.producer_id = self.catalog.new_producer_id().map_err(|e| e.0)?;
            let mut t = next.clone();
            self.transactions.store(id, &mut t, next)?;
            return Ok(guard.insert(t).identity());
        };
        self.settle(id, t)?;
        // A producer that wants to go on after an error says who it is.
        let repeated = expected.is_some() && expected == t.previous && t.state != State::Ongoing;
        if expected.is_some_and(|e| e != t.identity() && Some(e) != t.previous) {
            return Err(ResponseError::ProducerFenced);
        }
        if t.state == State::Ongoing {
            self.end(id, t, false, &Bump::Fence)?;
        }
        (next.producer_id, next.epoch, next.previous) = (t.producer_id, t.epoch, expected);
        if !repeated {
            if t.epoch >= LAST_EPOCH {
                next.producer_id = self.catalog.new_producer_id().map_err(|e| e.0)?;
                next.epoch = 0;
            } else {
                next.epoch += 1;
            }
        }
        self.transactions.store(id, t, next)?;
        Ok(t.identity())
    }

    /// Finds the transaction that the batches of a produce request belong to.
    /// With `implicitly`, adds their partitions to it.
    pub(crate) fn enlist<'a>(
        &self,
        id: &str,
        slot: &'a Slot,
        batches: &[(Identity, Key)],
        implicitly: bool,
    ) -> Outcome<Enlisted<'a>> {
        let mut guard = lock(slot);
        let t = guard.as_mut().ok_or(ResponseError::InvalidProducerIdMapping)?;
        self.settle(id, t)?;
        if implicitly {
            for (sender, _) in batches {
                for_version(t.check(*sender), false)?;
            }
            if t.state != State::Ongoing || batches.iter().any(|(_, key)| !t.partitions.contains(key)) {
                let mut next = t.clone();
                next.begin(now_ms());
                next.partitions.extend(batches.iter().map(|b| b.1));
                self.transactions.store(id, t, next)?;
            }
        }
        Ok(Enlisted(guard))
    }

    pub(crate) fn transaction_slot(&self, id: &str) -> Outcome<Slot> {
        self.transactions.slot(id)
    }

    pub(crate) fn add_partitions_to_txn(
        &self,
        r: AddPartitionsToTxnRequest,
        version: i16,
    ) -> AddPartitionsToTxnResponse {
        if version < 4 {
            let sender = (r.v3_and_below_producer_id.0, r.v3_and_below_producer_epoch);
            let id = r.v3_and_below_transactional_id;
            let results = self.add_partitions(&id, sender, r.v3_and_below_topics, false, version);
            return AddPartitionsToTxnResponse::default().with_results_by_topic_v3_and_below(results);
        }
        let results = r.transactions.into_iter().map(|t| {
            let sender = (t.producer_id.0, t.producer_epoch);
            let topics = self.add_partitions(&t.transactional_id, sender, t.topics, t.verify_only, version);
            AddPartitionsToTxnResult::default()
                .with_transactional_id(t.transactional_id)
                .with_topic_results(topics)
        });
        AddPartitionsToTxnResponse::default().with_results_by_transaction(results.collect())
    }

    /// Adds all partitions or, if any of them does not exist, none.
    fn add_partitions(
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
        let result = self.with_transaction(id, |t| {
            t.check(sender)?;
            if verify_only {
                included =
                    Some(if t.state == State::Ongoing { t.partitions.clone() } else { BTreeSet::new() });
                return Ok(());
            }
            let Some(known) = &known else { return Err(ResponseError::OperationNotAttempted) };
            if t.state != State::Ongoing || !known.is_subset(&t.partitions) {
                let mut next = t.clone();
                next.begin(now_ms());
                next.partitions.extend(known);
                self.transactions.store(id, t, next)?;
            }
            Ok(())
        });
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

    pub(crate) fn add_offsets_to_txn(
        &self,
        r: AddOffsetsToTxnRequest,
        version: i16,
    ) -> AddOffsetsToTxnResponse {
        let result = if r.group_id.is_empty() {
            Err(ResponseError::InvalidGroupId)
        } else {
            self.with_transaction(&r.transactional_id, |t| {
                t.check((r.producer_id.0, r.producer_epoch))?;
                self.add_group(&r.transactional_id, t, &r.group_id)
            })
        };
        AddOffsetsToTxnResponse::default().with_error_code(code(&for_version(result, version >= 2)))
    }

    fn add_group(&self, id: &str, t: &mut Transaction, group: &str) -> Outcome<()> {
        if t.state == State::Ongoing && t.offsets.contains_key(group) {
            return Ok(());
        }
        let mut next = t.clone();
        next.begin(now_ms());
        next.offsets.entry(group.to_owned()).or_default();
        self.transactions.store(id, t, next)
    }

    pub(crate) fn txn_offset_commit(
        &self,
        r: TxnOffsetCommitRequest,
        version: i16,
    ) -> TxnOffsetCommitResponse {
        let id = r.transactional_id.as_str();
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
        let result = self.with_transaction(id, |t| {
            t.check((r.producer_id.0, r.producer_epoch))?;
            if version >= 5 {
                self.add_group(id, t, &r.group_id)?;
            } else if t.state != State::Ongoing || !t.offsets.contains_key(r.group_id.as_str()) {
                return Err(ResponseError::InvalidTxnState);
            }
            self.groups.check_transactional_commit(&r)?;
            if accepted.is_empty() {
                return Ok(());
            }
            let mut next = t.clone();
            next.begin(time);
            let offsets = next.offsets.entry(r.group_id.to_string()).or_default();
            offsets.retain(|(key, _)| accepted.iter().all(|a| a.0 != *key));
            let keys: Vec<Key> = accepted.iter().map(|a| a.0).collect();
            offsets.append(&mut accepted);
            self.transactions.store(id, t, next)?;
            self.groups.add_pending(id, &r.group_id, keys.into_iter());
            Ok(())
        });
        if result.is_err() {
            let error_code = code(&for_version(result, false));
            for p in topics.iter_mut().flat_map(|t| &mut t.partitions) {
                p.error_code = error_code;
            }
        }
        TxnOffsetCommitResponse::default().with_topics(topics)
    }

    pub(crate) fn end_txn(&self, r: EndTxnRequest, version: i16) -> EndTxnResponse {
        let id = r.transactional_id.as_str();
        let sender = (r.producer_id.0, r.producer_epoch);
        let newer = version >= 5;
        let result = self.with_transaction(id, |t| {
            let done = if r.committed { State::CompleteCommit } else { State::CompleteAbort };
            if newer && t.previous == Some(sender) {
                // The answer got lost, or this is from long ago.
                return match t.state {
                    State::Ongoing => Err(ResponseError::ProducerFenced),
                    state if state == done => Ok(t.identity()),
                    _ => Err(ResponseError::InvalidTxnState),
                };
            }
            t.check(sender)?;
            if !newer && t.state == done {
                return Ok(t.identity());
            }
            // An abort may follow a request that failed before it began anything.
            if t.state != State::Ongoing && !(newer && !r.committed) {
                return Err(ResponseError::InvalidTxnState);
            }
            self.end(id, t, r.committed, if newer { &Bump::Announced } else { &Bump::No })?;
            Ok(t.identity())
        });
        let result = for_version(result, version >= 2);
        let (producer_id, epoch) = *result.as_ref().unwrap_or(&(-1, -1));
        EndTxnResponse::default()
            .with_error_code(code(&result))
            .with_producer_id(ProducerId(producer_id))
            .with_producer_epoch(epoch)
    }
}

// What administrators ask for.
impl Broker {
    pub(crate) fn describe_transactions(
        &self,
        r: DescribeTransactionsRequest,
    ) -> DescribeTransactionsResponse {
        let states = r.transactional_ids.into_iter().map(|id| {
            let found = self.transactions.table().current.get(id.as_str()).cloned();
            let Some(t) = found else {
                return TransactionState::default()
                    .with_transactional_id(id)
                    .with_error_code(ResponseError::TransactionalIdNotFound.code());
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
                let partition = match partition.and_then(|t| t.partition(index)) {
                    Ok(partition) => partition,
                    Err(e) => return response.with_error_code(e.code()),
                };
                let producers = partition.log().producers().into_iter().map(|p| {
                    ProducerState::default()
                        .with_producer_id(ProducerId(p.id))
                        .with_producer_epoch(p.epoch.into())
                        .with_last_sequence(p.last_sequence)
                        .with_last_timestamp(p.last_timestamp)
                        // Of the last marker. It stays 0 as there is one coordinator.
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
    use std::time::Duration;

    use crate::catalog::{Catalog, Defaults};
    use crate::config::{Overrides, TopicSettings};
    use crate::groups::{Groups, Settings};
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

    fn broker(dir: &Path) -> Broker {
        let catalog = Catalog::open(
            dir,
            Defaults { partitions: 1, replication: 1, settings: TopicSettings::default() },
        )
        .unwrap();
        let settings = Settings {
            initial_rebalance_delay: Duration::ZERO,
            offsets_retention: Duration::from_secs(3600),
        };
        let broker = Broker {
            groups: Groups::open(dir, settings, &catalog).unwrap(),
            transactions: Transactions::open(dir).unwrap(),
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
        broker.resume_transactions();
        broker
    }

    impl Broker {
        fn init(&self, version: i16, expected: Option<Identity>) -> Outcome<Identity> {
            let (id, epoch) = expected.unwrap_or((-1, -1));
            let r = InitProducerIdRequest::default()
                .with_transactional_id(Some(TransactionalId(string("x"))))
                .with_transaction_timeout_ms(1000)
                .with_producer_id(ProducerId(id))
                .with_producer_epoch(epoch);
            let r = self.init_producer_id(r, version);
            result(r.error_code).map(|()| (r.producer_id.0, r.producer_epoch))
        }

        fn send(&self, p: Identity, partition: i32, sequence: i32, version: i16) -> Outcome<()> {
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
            result(self.produce(r, version).0.responses[0].partition_responses[0].error_code)
        }

        fn offset(&self, p: Identity, offset: i64) -> Outcome<()> {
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
            result(self.txn_offset_commit(r, 5).topics[0].partitions[0].error_code)
        }

        fn finish(&self, p: Identity, commit: bool, version: i16) -> Outcome<Identity> {
            let r = EndTxnRequest::default()
                .with_transactional_id(TransactionalId(string("x")))
                .with_producer_id(ProducerId(p.0))
                .with_producer_epoch(p.1)
                .with_committed(commit);
            let r = self.end_txn(r, version);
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

        fn group_offset(&self) -> Outcome<i64> {
            let topic = kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestTopic::default()
                .with_name(TopicName(string("t")))
                .with_partition_indexes(vec![0]);
            let r = OffsetFetchRequest::default()
                .with_group_id(GroupId(string("g")))
                .with_topics(Some(vec![topic]))
                .with_require_stable(true);
            let r = self.offset_fetch(r, 7);
            let p = &r.topics[0].partitions[0];
            result(p.error_code).map(|()| p.committed_offset)
        }

        fn current(&self) -> Transaction {
            self.transactions.table().current["x"].clone()
        }

        /// Puts something into the journal, as if the broker had stopped right after.
        fn plant(&self, change: impl FnOnce(&mut Transaction)) {
            let mut t = self.current();
            change(&mut t);
            let mut old = t.clone();
            self.transactions.store("x", &mut old, t).unwrap();
        }
    }

    fn result(error_code: i16) -> Outcome<()> {
        ResponseError::try_from_code(error_code).map_or(Ok(()), Err)
    }

    use ResponseError::*;

    #[test]
    fn lost_answers_can_be_asked_for_again() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path());
        let first = b.init(NEW, None).unwrap();
        assert_eq!(b.finish(first, true, NEW), Err(InvalidTxnState), "nothing to commit");
        b.send(first, 0, 0, 12).unwrap();
        let second = b.finish(first, true, NEW).unwrap();
        assert_eq!(second, (first.0, first.1 + 1));
        assert_eq!(b.finish(first, true, NEW), Ok(second));
        assert_eq!(b.finish(first, false, NEW), Err(InvalidTxnState));
        assert_eq!(b.ends(0), (2, 2), "one marker");
        b.send(second, 0, 0, 12).unwrap();
        assert_eq!(b.finish(first, true, NEW), Err(ProducerFenced), "far too late");
        assert_eq!(b.send(first, 0, 1, 12), Err(InvalidProducerEpoch));

        // Going on after an error, with the answer to that lost too.
        let third = b.init(NEW, Some(second)).unwrap();
        assert_eq!(third, (first.0, second.1 + 2), "one to abort, one to go on");
        assert_eq!(b.init(NEW, Some(second)), Ok(third));
        assert_eq!(b.init(NEW, Some(first)), Err(ProducerFenced));
        assert_eq!((b.ends(0), b.aborted(0)), ((4, 4), 1));
        // Aborting is fine even if no record made it here.
        assert_eq!(b.finish(third, false, NEW), Ok((third.0, third.1 + 1)));
    }

    #[test]
    fn the_older_protocol_announces_partitions_and_keeps_the_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path());
        let p = b.init(3, None).unwrap();
        assert_eq!(b.send(p, 0, 0, 11), Err(InvalidTxnState));
        let add = |partitions: Vec<i32>, version| {
            let topic = AddPartitionsToTxnTopic::default()
                .with_name(TopicName(string("t")))
                .with_partitions(partitions);
            let r = AddPartitionsToTxnRequest::default()
                .with_v3_and_below_transactional_id(TransactionalId(string("x")))
                .with_v3_and_below_producer_id(ProducerId(p.0))
                .with_v3_and_below_producer_epoch(p.1)
                .with_v3_and_below_topics(vec![topic]);
            let r = b.add_partitions_to_txn(r, version);
            let results = r.results_by_topic_v3_and_below[0].results_by_partition.clone();
            results.into_iter().map(|p| result(p.partition_error_code)).collect::<Vec<_>>()
        };
        assert_eq!(add(vec![0, 9], 3), [Err(OperationNotAttempted), Err(UnknownTopicOrPartition)]);
        assert_eq!(b.send(p, 0, 0, 11), Err(InvalidTxnState));
        assert_eq!(add(vec![0], 3), [Ok(())]);
        b.send(p, 0, 0, 11).unwrap();
        assert_eq!(b.send(p, 1, 0, 11), Err(InvalidTxnState));
        assert_eq!(b.finish(p, true, OLD), Ok(p));
        assert_eq!(b.finish(p, true, OLD), Ok(p), "repeated");
        assert_eq!(b.finish(p, false, OLD), Err(InvalidTxnState));
        assert_eq!(b.send(p, 0, 1, 11), Err(InvalidTxnState), "not announced for the next one");
        assert_eq!(b.ends(0), (2, 2));
        let next = b.init(3, None).unwrap();
        assert_eq!(next, (p.0, p.1 + 1));
        assert_eq!(add(vec![0], 1), [Err(InvalidProducerEpoch)]);
        assert_eq!(add(vec![0], 3), [Err(ProducerFenced)]);
    }

    #[test]
    fn epochs_run_out() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path());
        let p = b.init(NEW, None).unwrap();
        drop(b);
        let start = |epoch| {
            // Reopened, as the state in memory would not notice.
            broker(dir.path()).plant(|t| {
                t.producer_id = p.0;
                t.epoch = epoch;
                t.state = State::Empty;
                t.previous = None;
            });
            broker(dir.path())
        };
        let last = (p.0, LAST_EPOCH);
        let b = start(LAST_EPOCH - 1);
        assert_eq!(b.init(NEW, None), Ok(last));
        b.send(last, 0, 0, 12).unwrap();
        let next = b.finish(last, true, NEW).unwrap();
        assert!(next.0 != p.0 && next.1 == 0);
        assert_eq!(b.finish(last, true, NEW), Ok(next), "asked again");
        b.send(next, 0, 0, 12).unwrap();
        assert!(b.finish(next, true, NEW).is_ok());
        drop(b);
        // The same, but taken over while its transaction is open.
        let b = start(LAST_EPOCH);
        b.send(last, 1, 0, 12).unwrap();
        let next = b.init(NEW, None).unwrap();
        assert!(next.0 != p.0);
        assert_eq!((b.ends(1), b.aborted(1)), ((2, 2), 1));
        assert_eq!(b.send(last, 1, 1, 12), Err(InvalidProducerIdMapping));
    }

    #[test]
    fn a_decision_is_carried_out_after_a_crash() {
        for (commit, marked) in [(true, false), (true, true), (false, false), (false, true)] {
            let dir = tempfile::tempdir().unwrap();
            let b = broker(dir.path());
            let p = b.init(NEW, None).unwrap();
            b.send(p, 0, 0, 12).unwrap();
            b.send(p, 1, 0, 12).unwrap();
            b.offset(p, 7).unwrap();
            assert_eq!(b.group_offset(), Err(UnstableOffsetCommit));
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
                let b = broker(dir.path());
                assert_eq!((b.ends(0), b.ends(1)), ((2, 2), (2, 2)), "one marker each");
                assert_eq!(b.aborted(0) + b.aborted(1), if commit { 0 } else { 2 });
                assert_eq!(b.group_offset(), Ok(if commit { 7 } else { -1 }));
                assert_eq!(b.finish(p, commit, NEW), Ok((p.0, p.1 + 1)));
            }
        }
    }

    #[test]
    fn an_open_transaction_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path());
        let p = b.init(NEW, None).unwrap();
        b.send(p, 0, 0, 12).unwrap();
        b.offset(p, 7).unwrap();
        drop(b);
        let b = broker(dir.path());
        assert_eq!((b.ends(0), b.group_offset()), ((0, 1), Err(UnstableOffsetCommit)));
        b.send(p, 0, 1, 12).unwrap();
        b.finish(p, true, NEW).unwrap();
        assert_eq!((b.ends(0), b.group_offset()), ((3, 3), Ok(7)));
    }

    #[test]
    fn records_whose_transaction_was_forgotten_are_aborted() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path());
        let p = b.init(NEW, None).unwrap();
        let before = std::fs::read(dir.path().join(FILE)).unwrap();
        b.send(p, 0, 0, 12).unwrap();
        b.send(p, 1, 0, 12).unwrap();
        drop(b);
        // A power cut: the records are there, but the note about them is not.
        std::fs::write(dir.path().join(FILE), before).unwrap();
        let b = broker(dir.path());
        assert_eq!((b.ends(0), b.ends(1)), ((2, 2), (2, 2)));
        assert_eq!((b.aborted(0), b.aborted(1)), (1, 1));
        // The producer can go on, if only by starting over.
        let next = b.init(NEW, None).unwrap();
        b.send(next, 0, 0, 12).unwrap();
        b.finish(next, true, NEW).unwrap();
        assert_eq!(b.ends(0), (4, 4));
    }

    #[test]
    fn slow_transactions_are_aborted_and_unused_ids_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path());
        let p = b.init(NEW, None).unwrap();
        b.send(p, 0, 0, 12).unwrap();
        b.offset(p, 7).unwrap();
        let started = b.current().started;
        b.check_transactions(started + 1000);
        assert_eq!(b.ends(0), (0, 1), "not yet");
        b.check_transactions(started + 1001);
        assert_eq!((b.ends(0), b.aborted(0), b.group_offset()), ((2, 2), 1, Ok(-1)));
        assert_eq!(b.finish(p, true, NEW), Err(ProducerFenced));
        assert_eq!(b.send(p, 0, 1, 12), Err(InvalidProducerEpoch));
        // Recovering from that is allowed only to the one who has the newest epoch.
        assert_eq!(b.init(NEW, Some(p)), Err(ProducerFenced));

        let updated = b.current().updated;
        b.check_transactions(updated + EXPIRY_MS - 1);
        assert_eq!(b.current().state, State::CompleteAbort);
        b.check_transactions(updated + EXPIRY_MS);
        assert!(b.transactions.all().is_empty() && b.transactions.slots().is_empty());
        drop(b);
        let b = broker(dir.path());
        assert!(b.transactions.all().is_empty());
        assert_eq!(b.finish(p, true, NEW), Err(InvalidProducerIdMapping));
    }

    #[test]
    fn a_topic_can_be_deleted_during_a_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let b = broker(dir.path());
        let p = b.init(NEW, None).unwrap();
        b.send(p, 0, 0, 12).unwrap();
        b.offset(p, 7).unwrap();
        let topic = b.catalog.by_name("t").unwrap();
        b.catalog.delete(&topic).unwrap();
        b.catalog.create("t", 2, 1, vec![], Overrides::default(), false).unwrap();
        assert_ne!(b.catalog.by_name("t").unwrap().id, topic.id);
        assert!(b.finish(p, true, NEW).is_ok());
        assert_eq!((b.ends(0), b.group_offset()), ((0, 0), Ok(-1)));
        assert_ne!(topic.id, Uuid::nil());
    }
}

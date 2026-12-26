//! Splits the work of a coordinator between the nodes of a cluster.
//!
//! Every group and every transactional id belongs to one partition of an internal
//! topic, by its hash. The node that leads the partition is in charge of it. Taking
//! over means reading the partition first; until that is done, clients have to wait.
//! A single node has just one shard, which is always there.

use std::collections::HashMap;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, MutexGuard};

use kafka_protocol::ResponseError;

use crate::catalog::Catalog;
use crate::log::Partition;
use crate::raft::NodeId;

pub(crate) const GROUPS_TOPIC: &str = "__consumer_offsets";
pub(crate) const TRANSACTIONS_TOPIC: &str = "__transaction_state";
/// More than there are nodes, so that they get about the same share.
pub(crate) const PARTITIONS: i32 = 12;

/// Whether only the brokers themselves may write to a topic.
pub(crate) fn is_internal(catalog: &Catalog, topic: &str) -> bool {
    catalog.is_member() && [GROUPS_TOPIC, TRANSACTIONS_TOPIC].contains(&topic)
}

fn partition_of(key: &str, partitions: i32) -> i32 {
    (crc32c::crc32c(key.as_bytes()) % partitions.max(1) as u32) as i32
}

/// The node in charge of `key`, if there is one now.
pub(crate) fn node_for(catalog: &Catalog, topic: &str, key: &str) -> Option<NodeId> {
    let topic = catalog.by_name(topic)?;
    topic.placement(partition_of(key, topic.len()))?.leader
}

pub(crate) trait Content {
    /// Brings it up to date. `false` if this node is not in charge any more.
    fn settle(&mut self) -> bool;
}

pub(crate) struct Shard<C> {
    /// The leader's epoch, which grows whenever a node takes over.
    pub epoch: i32,
    /// `None` once somebody else is in charge.
    content: Mutex<Option<C>>,
}

pub(crate) struct Guard<'a, C>(MutexGuard<'a, Option<C>>);

impl<C> Deref for Guard<'_, C> {
    type Target = C;
    fn deref(&self) -> &C {
        self.0.as_ref().expect("checked when locking")
    }
}

impl<C> DerefMut for Guard<'_, C> {
    fn deref_mut(&mut self) -> &mut C {
        self.0.as_mut().expect("checked when locking")
    }
}

impl<C: Content> Shard<C> {
    pub fn lock(&self) -> Result<Guard<'_, C>, ResponseError> {
        let mut content = self.content.lock().expect("shard lock");
        if !content.as_mut().is_some_and(C::settle) {
            // Drops whatever others are waiting for.
            *content = None;
            return Err(ResponseError::NotCoordinator);
        }
        Ok(Guard(content))
    }
}

/// `None` while it is being loaded.
type Slot<C> = (i32, Option<Arc<Shard<C>>>);

pub(crate) struct Shards<C> {
    topic: &'static str,
    slots: Mutex<HashMap<i32, Slot<C>>>,
}

/// A partition that this node has begun to lead.
pub(crate) struct Takeover {
    pub index: i32,
    pub epoch: i32,
    pub partition: Arc<Partition>,
    pub min_isr: usize,
}

impl<C: Content> Shards<C> {
    /// `single` is all there is, unless this node belongs to a cluster.
    pub fn new(topic: &'static str, single: Option<C>) -> Self {
        let shard = |content| (0, Some(Arc::new(Shard { epoch: 0, content: Mutex::new(Some(content)) })));
        let slots = single.map(|content| (0, shard(content))).into_iter().collect();
        Self { topic, slots: Mutex::new(slots) }
    }

    fn slots(&self) -> MutexGuard<'_, HashMap<i32, Slot<C>>> {
        self.slots.lock().expect("shards lock")
    }

    pub fn get(&self, catalog: &Catalog, key: &str) -> Result<Arc<Shard<C>>, ResponseError> {
        let mut index = 0;
        if catalog.is_member() {
            let topic = catalog.by_name(self.topic).ok_or(ResponseError::NotCoordinator)?;
            index = partition_of(key, topic.len());
            topic.partition(index).map_err(|_| ResponseError::NotCoordinator)?;
        }
        match self.slots().get(&index) {
            Some((_, Some(shard))) => Ok(Arc::clone(shard)),
            _ => Err(ResponseError::CoordinatorLoadInProgress),
        }
    }

    /// Those that this node is in charge of now.
    pub fn all(&self) -> Vec<Arc<Shard<C>>> {
        self.slots().values().filter_map(|s| s.1.clone()).collect()
    }

    pub fn is_loading(&self) -> bool {
        self.slots().values().any(|s| s.1.is_none())
    }

    /// Drops what this node does not lead any more, and says what has to be loaded.
    pub fn refresh(&self, catalog: &Catalog) -> Vec<Takeover> {
        let topic = catalog.by_name(self.topic);
        let mut led = HashMap::new();
        for (index, partition) in topic.iter().flat_map(|t| t.local()) {
            if let Some(epoch) = partition.log().leads_in() {
                led.insert(index, (epoch, partition));
            }
        }
        let mut lost = Vec::new();
        let mut new = Vec::new();
        let mut slots = self.slots();
        slots.retain(|index, (epoch, shard)| {
            let keep = led.get(index).is_some_and(|l| l.0 == *epoch);
            if !keep {
                lost.extend(shard.take());
            }
            keep
        });
        for (index, (epoch, partition)) in led {
            slots.entry(index).or_insert_with(|| {
                let min_isr = topic.as_ref().map_or(1, |t| t.settings.min_insync_replicas as usize);
                new.push(Takeover { index, epoch, partition: Arc::clone(partition), min_isr });
                (epoch, None)
            });
        }
        drop(slots);
        // Whoever waits for one of these is told.
        lost.iter().for_each(|shard| drop(shard.lock()));
        new
    }

    /// Ends loading. If it has failed, `refresh` will ask for it again.
    pub fn loaded(&self, index: i32, epoch: i32, content: Option<C>) {
        let mut slots = self.slots();
        if slots.get(&index).is_some_and(|s| s.0 == epoch && s.1.is_none()) {
            match content {
                Some(c) => {
                    let shard = Shard { epoch, content: Mutex::new(Some(c)) };
                    slots.insert(index, (epoch, Some(Arc::new(shard))));
                }
                None => drop(slots.remove(&index)),
            }
        }
    }
}

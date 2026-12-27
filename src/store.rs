//! What a coordinator must not forget: a table of keys and values, kept in memory and
//! in a log of its changes.
//!
//! On a single node the log is a [`Journal`]. In a cluster it is a partition of an
//! internal topic, so that whoever leads it next can build the same table. A change
//! then counts only once it is confirmed: until everyone in sync has it, nobody gets
//! to see it, as it may be lost with this node.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use kafka_protocol::ResponseError;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tracing::{error, warn};

use crate::batch::{self, BatchHeader};
use crate::handlers::now_ms;
use crate::journal::Journal;
use crate::log::{Appended, Partition, Permit};

/// How long to wait until the others in sync have a change. By then, those that do not
/// answer are not in sync any more.
pub(crate) const CONFIRMATION: Duration = Duration::from_secs(8);

/// Values to set and, with `None`, keys to remove. Happens as a whole or not at all.
pub(crate) type Change<T> = Vec<(<T as Table>::Key, Option<<T as Table>::Value>)>;

pub(crate) trait Table: Default {
    type Key: Serialize + DeserializeOwned;
    type Value: Serialize + DeserializeOwned;
    /// How earlier versions wrote changes to the journal.
    type Old: DeserializeOwned;

    fn set(&mut self, key: Self::Key, value: Option<Self::Value>);
    fn upgrade(old: Self::Old) -> Change<Self>;
    /// Changes that lead from an empty table to this one.
    fn content(&self) -> impl Iterator<Item = Change<Self>>;

    fn apply(&mut self, change: Change<Self>) {
        for (key, value) in change {
            self.set(key, value);
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Entry<K, V, O> {
    Change(Vec<(K, Option<V>)>),
    Old(O),
}

pub(crate) struct Store<T: Table> {
    /// Without what is not confirmed yet.
    table: T,
    place: Place<T>,
}

enum Place<T: Table> {
    File(Journal),
    Log { partition: Arc<Partition>, epoch: i32, min_isr: usize, waiting: VecDeque<(Appended, Change<T>)> },
}

/// Stands for a change that may not be confirmed yet.
#[derive(Clone, Default)]
pub(crate) struct Ticket(Option<(Arc<Partition>, Appended)>);

impl Ticket {
    /// Waits until the change is confirmed. After an error, it may or may not count.
    pub async fn confirmed(&self) -> Result<(), ResponseError> {
        let Some((partition, appended)) = &self.0 else { return Ok(()) };
        partition.confirmed(appended, Instant::now() + CONFIRMATION).await.map_err(refusal)
    }
}

/// What clients of a coordinator are told. They look for it again, or just try again.
fn refusal(e: ResponseError) -> ResponseError {
    match e {
        ResponseError::NotLeaderOrFollower => ResponseError::NotCoordinator,
        _ => ResponseError::CoordinatorNotAvailable,
    }
}

impl<T: Table> Store<T> {
    pub fn open(dir: &Path, file: &'static str) -> anyhow::Result<Self> {
        Self::open_with(dir, file, |_| Ok(()))
    }

    /// `upgrade` can change what was read, before earlier entries are dropped.
    pub fn open_with(
        dir: &Path,
        file: &'static str,
        upgrade: impl FnOnce(&mut T) -> anyhow::Result<()>,
    ) -> anyhow::Result<Self> {
        let mut table = T::default();
        Journal::read(dir, file, |entry| match entry {
            Entry::Change(change) => table.apply(change),
            Entry::Old(old) => table.apply(T::upgrade(old)),
        })?;
        upgrade(&mut table)?;
        let journal = Journal::create(dir, file, table.content())?;
        Ok(Self { table, place: Place::File(journal) })
    }

    /// Builds the table from a log that this node has begun to lead in `epoch`.
    pub async fn load(partition: Arc<Partition>, epoch: i32, min_isr: usize) -> anyhow::Result<Self> {
        let mut table = T::default();
        let read = |header: &BatchHeader, batch: &Bytes| {
            let payload = header.payload(batch)?;
            for record in header.records(&payload)? {
                let key = serde_json::from_slice(record.key.unwrap_or_default())?;
                table.set(key, record.value.map(serde_json::from_slice).transpose()?);
            }
            Ok(())
        };
        partition.replay(epoch, read).await?;
        Ok(Self { table, place: Place::Log { partition, epoch, min_isr, waiting: VecDeque::new() } })
    }

    pub fn table(&self) -> &T {
        &self.table
    }

    pub fn is_replicated(&self) -> bool {
        matches!(self.place, Place::Log { .. })
    }

    /// Lets changes count that were confirmed in the meantime. `false` if this node
    /// does not lead the log any more, which makes this table worthless.
    pub fn settle(&mut self) -> bool {
        let Place::Log { partition, epoch, waiting, .. } = &mut self.place else { return true };
        while let Some((appended, _)) = waiting.front() {
            match partition.is_confirmed(appended, 1) {
                Ok(true) => self.table.apply(waiting.pop_front().expect("just seen").1),
                Ok(false) => break,
                Err(_) => return false,
            }
        }
        partition.log().leads_in() == Some(*epoch)
    }

    /// Writes down a change. If this fails, nothing has happened.
    pub fn append(&mut self, change: Change<T>) -> Result<Ticket, ResponseError> {
        if change.is_empty() {
            return Ok(Ticket::default());
        }
        match &mut self.place {
            Place::File(journal) => {
                journal.append(&change).map_err(|e| {
                    error!("storing a change: {e:#}");
                    ResponseError::CoordinatorNotAvailable
                })?;
                self.table.apply(change);
                if journal.has_grown() {
                    journal.rewrite(self.table.content());
                }
                Ok(Ticket::default())
            }
            Place::Log { partition, epoch, min_isr, waiting } => {
                let (header, batch) = encode::<T>(&change).map_err(|e| {
                    error!("encoding a change: {e:#}");
                    ResponseError::UnknownServerError
                })?;
                let permit = Permit::in_epoch(*epoch);
                let appended = partition.append_if(&batch, &header, *min_isr, Some(permit)).map_err(|e| {
                    warn!("storing a change: {e}");
                    refusal(e)
                })?;
                let ticket = Ticket(Some((Arc::clone(partition), appended)));
                waiting.push_back((appended, change));
                self.settle();
                Ok(ticket)
            }
        }
    }

    /// Has the other nodes confirm that this one is still in charge, for which it needs
    /// a change that has no effect. Whoever does nothing because of what it knows, or
    /// just tells it, may have been replaced by a node that knows more.
    pub fn assure(&mut self, no_effect: Change<T>) -> Result<Ticket, ResponseError> {
        if self.is_replicated() { self.append(no_effect) } else { Ok(Ticket::default()) }
    }

    /// What is about to happen, but may still get lost.
    pub fn unconfirmed(&self) -> impl Iterator<Item = &(T::Key, Option<T::Value>)> {
        let waiting = match &self.place {
            Place::Log { waiting, .. } => Some(waiting),
            Place::File(_) => None,
        };
        waiting.into_iter().flatten().flat_map(|(_, change)| change)
    }

    /// Stands for everything so far.
    pub fn last(&self) -> Ticket {
        match &self.place {
            Place::Log { partition, waiting, .. } => {
                Ticket(waiting.back().map(|(appended, _)| (Arc::clone(partition), *appended)))
            }
            Place::File(_) => Ticket::default(),
        }
    }

    /// Forces a file to disk. A log is safe with the other nodes.
    pub fn sync(&self) -> std::io::Result<()> {
        match &self.place {
            Place::File(journal) => journal.sync(),
            Place::Log { .. } => Ok(()),
        }
    }

    #[cfg(test)]
    pub fn journal(&mut self) -> &mut Journal {
        match &mut self.place {
            Place::File(journal) => journal,
            Place::Log { .. } => panic!("not in a file"),
        }
    }
}

fn encode<T: Table>(change: &Change<T>) -> anyhow::Result<(BatchHeader, Bytes)> {
    let records = change.iter().map(|(key, value)| {
        let value = value.as_ref().map(serde_json::to_vec).transpose()?;
        Ok((serde_json::to_vec(key)?, value))
    });
    batch::keyed(&records.collect::<serde_json::Result<Vec<_>>>()?, now_ms())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::log::Log;
    use crate::log::tests::{catch_up, led_by, limits};

    type Values = BTreeMap<String, i32>;

    impl Table for Values {
        type Key = String;
        type Value = i32;
        type Old = ();

        fn set(&mut self, key: String, value: Option<i32>) {
            match value {
                Some(value) => self.insert(key, value),
                None => self.remove(&key),
            };
        }

        fn upgrade((): ()) -> Change<Self> {
            Vec::new()
        }

        fn content(&self) -> impl Iterator<Item = Change<Self>> {
            self.iter().map(|(k, v)| vec![(k.clone(), Some(*v))])
        }
    }

    fn change(of: &[(&str, Option<i32>)]) -> Change<Values> {
        of.iter().map(|(k, v)| (k.to_string(), *v)).collect()
    }

    fn values(of: &[(&str, i32)]) -> Values {
        of.iter().map(|(k, v)| (k.to_string(), *v)).collect()
    }

    fn lead(p: &Partition, me: i32, leader: i32, epoch: i32) {
        p.assign(me, &led_by(leader, epoch), Instant::now());
    }

    #[tokio::test]
    async fn a_change_counts_once_the_others_have_it() {
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let open =
            |dir: &Path| Arc::new(Partition::new(Log::create(&dir.join("t"), limits(1 << 20)).unwrap()));
        let (one, two) = (open(a.path()), open(b.path()));
        lead(&one, 1, 1, 0);
        lead(&two, 2, 1, 0);
        let mut store = Store::<Values>::load(Arc::clone(&one), 0, 2).await.unwrap();
        let first = store.append(change(&[("a", Some(1)), ("b", Some(2))])).unwrap();
        let second = store.append(change(&[("a", None), ("c", Some(3))])).unwrap();
        assert!(store.settle());
        assert_eq!(store.table(), &values(&[]), "nobody else has it");
        assert_eq!(store.unconfirmed().cloned().collect::<Vec<_>>().len(), 4);
        for ticket in [&first, &second, &store.last()] {
            let waited = tokio::time::timeout(Duration::from_millis(20), ticket.confirmed()).await;
            assert!(waited.is_err());
        }

        catch_up(&one, &two, 0);
        first.confirmed().await.unwrap();
        second.confirmed().await.unwrap();
        assert!(store.settle());
        let expected = values(&[("b", 2), ("c", 3)]);
        assert_eq!(store.table(), &expected);
        assert_eq!(store.unconfirmed().count(), 0);

        // The next leader knows the same, but not what only the last one had.
        let lost = store.append(change(&[("b", Some(9))])).unwrap();
        lead(&two, 2, 2, 1);
        lead(&one, 1, 2, 1);
        assert!(!store.settle());
        assert_eq!(store.table(), &expected);
        assert_eq!(lost.confirmed().await, Err(ResponseError::NotCoordinator));
        let refused = store.append(change(&[("d", Some(4))])).map(|_| ());
        assert_eq!(refused, Err(ResponseError::NotCoordinator));
        catch_up(&two, &one, 1);
        let mut next = Store::<Values>::load(Arc::clone(&two), 1, 2).await.unwrap();
        assert_eq!(next.table(), &expected);
        assert!(next.settle());
        for leader in [1, 2] {
            lead(&two, 2, leader, 1 + leader);
            assert!(!next.settle(), "even if nothing was waiting");
        }

        // Leading again does not bring an old table back to life.
        lead(&one, 1, 1, 2);
        assert!(!store.settle());
        assert!(store.append(change(&[("d", Some(4))])).is_err());
    }
}

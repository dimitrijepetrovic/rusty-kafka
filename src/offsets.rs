//! What is remembered of consumer groups: their offsets, those that transactions are
//! about to commit and, in a cluster, their members.
//!
//! One commit request is one change, so it survives a crash as a whole or not at all.
//! Topics are recorded by id, so a recreated topic does not inherit offsets.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::group::Saved;
use crate::store::{Change, Table};

pub(crate) const FILE: &str = "offsets.log";

/// Topic id and partition.
pub type Key = (Uuid, i32);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Committed {
    pub offset: i64,
    pub leader_epoch: i32,
    pub metadata: String,
    /// When it was committed, in milliseconds since 1970.
    pub time: i64,
    /// Set if the client asked for a particular lifetime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires: Option<i64>,
}

type Offsets = BTreeMap<Key, Committed>;

/// Everything begins with the group.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum Name {
    Offset(String, Key),
    /// The second is the transactional id.
    Pending(String, String, Key),
    Members(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum Value {
    Committed(Committed),
    Members(Saved),
}

#[derive(Deserialize)]
pub(crate) enum Old {
    Commit { group: String, offsets: Vec<(Key, Committed)> },
    Delete { group: String, keys: Vec<Key> },
}

/// Contains no groups without anything.
#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct Memory {
    pub offsets: HashMap<String, Offsets>,
    /// Offsets in open transactions: by group, then by transactional id.
    pub pending: HashMap<String, HashMap<String, Offsets>>,
    pub members: HashMap<String, Saved>,
}

pub(crate) fn commit(group: &str, offsets: Vec<(Key, Committed)>) -> Change<Memory> {
    let set = |(key, c)| (Name::Offset(group.to_owned(), key), Some(Value::Committed(c)));
    offsets.into_iter().map(set).collect()
}

pub(crate) fn delete(group: &str, keys: impl IntoIterator<Item = Key>) -> Change<Memory> {
    keys.into_iter().map(|key| (Name::Offset(group.to_owned(), key), None)).collect()
}

impl Memory {
    /// Removes what belongs to topics that do not exist any more.
    pub fn outdated(&self, exists: impl Fn(Uuid) -> bool) -> Change<Self> {
        let mut change = Vec::new();
        for (group, offsets) in &self.offsets {
            change.extend(delete(group, offsets.keys().filter(|k| !exists(k.0)).copied()));
        }
        for (group, transactions) in &self.pending {
            for (id, offsets) in transactions {
                let gone = offsets.keys().filter(|k| !exists(k.0));
                change.extend(gone.map(|k| (Name::Pending(group.clone(), id.clone(), *k), None)));
            }
        }
        change
    }

    /// Commits or drops what a transaction has pending in a group.
    pub fn end(&self, group: &str, id: &str, commit: bool, exists: impl Fn(Uuid) -> bool) -> Change<Self> {
        let Some(pending) = self.pending.get(group).and_then(|p| p.get(id)) else { return Vec::new() };
        let known = self.offsets.get(group);
        // Somebody may have committed outside of the transaction since.
        let newest = |key, c: &Committed| known.and_then(|k| k.get(key)).is_none_or(|k| k.time <= c.time);
        let wanted = pending.iter().filter(|(key, c)| commit && exists(key.0) && newest(key, c));
        let mut change = self::commit(group, wanted.map(|(k, c)| (*k, c.clone())).collect());
        change.extend(pending.keys().map(|k| (Name::Pending(group.to_owned(), id.to_owned(), *k), None)));
        change
    }
}

impl Table for Memory {
    type Key = Name;
    type Value = Value;
    type Old = Old;

    fn set(&mut self, name: Name, value: Option<Value>) {
        match (name, value) {
            (Name::Offset(group, key), Some(Value::Committed(c))) => {
                self.offsets.entry(group).or_default().insert(key, c);
            }
            (Name::Offset(group, key), _) => {
                let Some(offsets) = self.offsets.get_mut(&group) else { return };
                offsets.remove(&key);
                if offsets.is_empty() {
                    self.offsets.remove(&group);
                }
            }
            (Name::Pending(group, id, key), Some(Value::Committed(c))) => {
                self.pending.entry(group).or_default().entry(id).or_default().insert(key, c);
            }
            (Name::Pending(group, id, key), _) => {
                let Some(transactions) = self.pending.get_mut(&group) else { return };
                if let Some(offsets) = transactions.get_mut(&id) {
                    offsets.remove(&key);
                    if offsets.is_empty() {
                        transactions.remove(&id);
                    }
                }
                if transactions.is_empty() {
                    self.pending.remove(&group);
                }
            }
            (Name::Members(group), Some(Value::Members(saved))) => {
                self.members.insert(group, saved);
            }
            (Name::Members(group), _) => {
                self.members.remove(&group);
            }
        }
    }

    fn upgrade(old: Old) -> Change<Self> {
        match old {
            Old::Commit { group, offsets } => commit(&group, offsets),
            Old::Delete { group, keys } => delete(&group, keys),
        }
    }

    fn content(&self) -> impl Iterator<Item = Change<Self>> {
        let all = |offsets: &Offsets| offsets.iter().map(|(k, c)| (*k, c.clone())).collect::<Vec<_>>();
        let offsets = self.offsets.iter().map(move |(group, offsets)| commit(group, all(offsets)));
        let pending = self.pending.iter().flat_map(|(group, transactions)| {
            transactions.iter().map(move |(id, offsets)| {
                let name = |key: &Key| Name::Pending(group.clone(), id.clone(), *key);
                offsets.iter().map(|(k, c)| (name(k), Some(Value::Committed(c.clone())))).collect()
            })
        });
        let members = self.members.iter();
        let members = members.map(|(g, s)| vec![(Name::Members(g.clone()), Some(Value::Members(s.clone())))]);
        offsets.chain(pending).chain(members)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Store;
    use std::fs;
    use std::path::Path;

    const A: Uuid = Uuid::from_u128(1);
    const B: Uuid = Uuid::from_u128(2);

    fn at(offset: i64) -> Committed {
        Committed { offset, leader_epoch: 0, metadata: "žćš".into(), time: 5, expires: None }
    }

    fn open(dir: &Path) -> Store<Memory> {
        Store::open(dir, FILE).unwrap()
    }

    #[test]
    fn offsets_survive_reopening_unless_the_topic_is_gone() {
        let tmp = tempfile::tempdir().unwrap();
        let mut o = open(tmp.path());
        o.append(commit("g", vec![((A, 0), at(1)), ((A, 1), at(2)), ((B, 0), at(3))])).unwrap();
        o.append(commit("g", vec![((A, 0), at(10))])).unwrap();
        o.append(commit("h", vec![((B, 0), at(4))])).unwrap();
        o.append(delete("g", vec![(A, 1)])).unwrap();
        let pending = |key| Name::Pending("g".into(), "x".into(), key);
        let set = |key| (pending(key), Some(Value::Committed(at(9))));
        o.append(vec![set((A, 0)), set((B, 0))]).unwrap();
        let expected = o.table().clone();
        drop(o);
        let mut o = open(tmp.path());
        assert_eq!(*o.table(), expected);

        o.append(o.table().outdated(|id| id == A)).unwrap();
        drop(o);
        let only = BTreeMap::from([((A, 0), at(10))]);
        let o = open(tmp.path());
        assert_eq!(o.table().offsets, HashMap::from([("g".into(), only)]));
        assert_eq!(o.table().pending["g"]["x"], BTreeMap::from([((A, 0), at(9))]));
    }

    #[test]
    fn files_of_earlier_versions_can_be_read() {
        let tmp = tempfile::tempdir().unwrap();
        let mut journal = crate::journal::Journal::create(tmp.path(), FILE, [0; 0].iter()).unwrap();
        let offsets = serde_json::to_value([((A, 0), at(1)), ((A, 1), at(2))]).unwrap();
        journal.append(&serde_json::json!({"Commit": {"group": "g", "offsets": offsets}})).unwrap();
        journal.append(&serde_json::json!({"Delete": {"group": "g", "keys": [(A, 0)]}})).unwrap();
        drop(journal);
        assert_eq!(open(tmp.path()).table().offsets["g"], BTreeMap::from([((A, 1), at(2))]));
    }

    #[test]
    fn a_transaction_does_not_undo_later_commits() {
        let tmp = tempfile::tempdir().unwrap();
        let mut o = open(tmp.path());
        let pending = |i| (Name::Pending("g".into(), "x".into(), (A, i)), Some(Value::Committed(at(7))));
        o.append(vec![pending(0), pending(1)]).unwrap();
        let later = Committed { time: 6, ..at(8) };
        o.append(commit("g", vec![((A, 0), later.clone())])).unwrap();
        assert!(o.table().end("g", "y", true, |_| true).is_empty());
        let mut aborted = o.table().clone();
        aborted.apply(o.table().end("g", "x", false, |_| true));
        assert_eq!(aborted.offsets["g"], BTreeMap::from([((A, 0), later.clone())]));
        o.append(o.table().end("g", "x", true, |_| true)).unwrap();
        assert_eq!(o.table().offsets["g"], BTreeMap::from([((A, 0), later), ((A, 1), at(7))]));
        assert!(o.table().pending.is_empty() && aborted.pending.is_empty());
    }

    #[test]
    fn a_torn_entry_is_dropped_as_a_whole_at_any_length() {
        let tmp = tempfile::tempdir().unwrap();
        let mut o = open(tmp.path());
        o.append(commit("g", vec![((A, 0), at(1))])).unwrap();
        let first = o.journal().len as usize;
        o.append(commit("g", vec![((A, 0), at(2)), ((A, 1), at(2))])).unwrap();
        drop(o);
        let path = tmp.path().join(FILE);
        let data = fs::read(&path).unwrap();
        for cut in first..data.len() {
            fs::write(&path, &data[..cut]).unwrap();
            assert_eq!(open(tmp.path()).table().offsets["g"], BTreeMap::from([((A, 0), at(1))]));
            // A power cut can also leave zeros where data should be.
            let mut zeros = data[..cut].to_vec();
            zeros.resize(data.len() + 50, 0);
            fs::write(&path, &zeros).unwrap();
            assert_eq!(open(tmp.path()).table().offsets["g"], BTreeMap::from([((A, 0), at(1))]));
        }
    }

    #[test]
    fn the_file_stays_small_when_the_same_offsets_are_committed_repeatedly() {
        let tmp = tempfile::tempdir().unwrap();
        let mut o = open(tmp.path());
        o.journal().rewrite_at = 1000;
        let mut largest = 0;
        for i in 0..100 {
            o.append(commit("g", vec![((A, 0), at(i))])).unwrap();
            largest = largest.max(o.journal().len);
            o.journal().rewrite_at = o.journal().rewrite_at.min(1000);
            o.journal().wait_for_replacement();
        }
        // The shorter file only takes over with the next commit.
        assert!(largest < 1300, "{largest}");
        assert_eq!(o.journal().len, fs::metadata(tmp.path().join(FILE)).unwrap().len());
        drop(o);
        assert_eq!(open(tmp.path()).table().offsets["g"][&(A, 0)], at(99));
    }
}

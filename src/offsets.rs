//! Committed consumer offsets, kept in memory and in a journal.
//!
//! One commit request is one journal entry, so it survives a crash as a whole or
//! not at all. Topics are recorded by id, so a recreated topic does not inherit
//! offsets.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::journal::Journal;

const FILE: &str = "offsets.log";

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

#[derive(Serialize, Deserialize)]
enum Entry {
    Commit { group: String, offsets: Vec<(Key, Committed)> },
    Delete { group: String, keys: Vec<Key> },
}

type Groups = HashMap<String, BTreeMap<Key, Committed>>;

pub struct Offsets {
    journal: Journal,
    /// Contains no groups without offsets.
    groups: Groups,
}

impl Offsets {
    /// Drops the offsets of topics that do not exist any more.
    pub fn open(dir: &Path, exists: impl Fn(Uuid) -> bool) -> anyhow::Result<Self> {
        let mut groups = Groups::new();
        Journal::read(dir, FILE, |entry| apply(&mut groups, entry))?;
        groups.retain(|_, offsets| {
            offsets.retain(|key, _| exists(key.0));
            !offsets.is_empty()
        });
        Ok(Self { journal: Journal::create(dir, FILE, entries(&groups))?, groups })
    }

    pub fn groups(&self) -> &Groups {
        &self.groups
    }

    pub fn commit(&mut self, group: &str, offsets: Vec<(Key, Committed)>) -> anyhow::Result<()> {
        if offsets.is_empty() {
            return Ok(());
        }
        self.append(Entry::Commit { group: group.to_owned(), offsets })
    }

    pub fn delete(&mut self, group: &str, keys: Vec<Key>) -> anyhow::Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        self.append(Entry::Delete { group: group.to_owned(), keys })
    }

    /// For a topic that was deleted. Needs no entry in the file, because `open`
    /// checks which topics exist.
    pub fn forget_topic(&mut self, id: Uuid) {
        self.groups.retain(|_, offsets| {
            offsets.retain(|key, _| key.0 != id);
            !offsets.is_empty()
        });
    }

    pub fn sync(&self) -> std::io::Result<()> {
        self.journal.sync()
    }

    fn append(&mut self, entry: Entry) -> anyhow::Result<()> {
        self.journal.append(&entry)?;
        apply(&mut self.groups, entry);
        if self.journal.has_grown() {
            self.journal.rewrite(entries(&self.groups));
        }
        Ok(())
    }
}

/// One for every group: all its offsets.
fn entries(groups: &Groups) -> impl Iterator<Item = Entry> {
    groups.iter().map(|(group, offsets)| Entry::Commit {
        group: group.clone(),
        offsets: offsets.iter().map(|(k, c)| (*k, c.clone())).collect(),
    })
}

fn apply(groups: &mut Groups, entry: Entry) {
    match entry {
        Entry::Commit { group, offsets } => groups.entry(group).or_default().extend(offsets),
        Entry::Delete { group, keys } => {
            let Some(offsets) = groups.get_mut(&group) else { return };
            for key in keys {
                offsets.remove(&key);
            }
            if offsets.is_empty() {
                groups.remove(&group);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    const A: Uuid = Uuid::from_u128(1);
    const B: Uuid = Uuid::from_u128(2);

    fn at(offset: i64) -> Committed {
        Committed { offset, leader_epoch: 0, metadata: "žćš".into(), time: 5, expires: None }
    }

    fn open(dir: &Path) -> Offsets {
        Offsets::open(dir, |_| true).unwrap()
    }

    #[test]
    fn offsets_survive_reopening_unless_the_topic_is_gone() {
        let tmp = tempfile::tempdir().unwrap();
        let mut o = open(tmp.path());
        o.commit("g", vec![((A, 0), at(1)), ((A, 1), at(2)), ((B, 0), at(3))]).unwrap();
        o.commit("g", vec![((A, 0), at(10))]).unwrap();
        o.commit("h", vec![((B, 0), at(4))]).unwrap();
        o.delete("g", vec![(A, 1)]).unwrap();
        let expected = o.groups.clone();
        drop(o);
        assert_eq!(open(tmp.path()).groups, expected);

        let o = Offsets::open(tmp.path(), |id| id == A).unwrap();
        assert_eq!(o.groups, HashMap::from([("g".into(), BTreeMap::from([((A, 0), at(10))]))]));
    }

    #[test]
    fn a_torn_entry_is_dropped_as_a_whole_at_any_length() {
        let tmp = tempfile::tempdir().unwrap();
        let mut o = open(tmp.path());
        o.commit("g", vec![((A, 0), at(1))]).unwrap();
        let first = o.journal.len as usize;
        o.commit("g", vec![((A, 0), at(2)), ((A, 1), at(2))]).unwrap();
        drop(o);
        let path = tmp.path().join(FILE);
        let data = fs::read(&path).unwrap();
        for cut in first..data.len() {
            fs::write(&path, &data[..cut]).unwrap();
            assert_eq!(open(tmp.path()).groups["g"], BTreeMap::from([((A, 0), at(1))]));
            // A power cut can also leave zeros where data should be.
            let mut zeros = data[..cut].to_vec();
            zeros.resize(data.len() + 50, 0);
            fs::write(&path, &zeros).unwrap();
            assert_eq!(open(tmp.path()).groups["g"], BTreeMap::from([((A, 0), at(1))]));
        }
    }

    #[test]
    fn the_file_stays_small_when_the_same_offsets_are_committed_repeatedly() {
        let tmp = tempfile::tempdir().unwrap();
        let mut o = open(tmp.path());
        o.journal.rewrite_at = 1000;
        let mut largest = 0;
        for i in 0..100 {
            o.commit("g", vec![((A, 0), at(i))]).unwrap();
            largest = largest.max(o.journal.len);
            o.journal.rewrite_at = o.journal.rewrite_at.min(1000);
        }
        assert!(largest < 1000, "{largest}");
        assert_eq!(o.journal.len, fs::metadata(tmp.path().join(FILE)).unwrap().len());
        drop(o);
        assert_eq!(open(tmp.path()).groups["g"][&(A, 0)], at(99));
    }
}

//! Committed consumer offsets, kept in memory and in an append-only file.
//!
//! `offsets.log` is a sequence of entries: payload length and CRC-32C (both
//! big-endian u32), then the payload as JSON. One commit request is one entry,
//! so it survives a crash as a whole or not at all. The file is rewritten
//! without outdated entries at startup and whenever it has grown severalfold.
//!
//! Topics are recorded by id, so a recreated topic does not inherit offsets.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use tracing::{error, warn};
use uuid::Uuid;

use crate::catalog::replace_file;

const FILE: &str = "offsets.log";
/// Below this size the file is not worth rewriting.
const REWRITE_MIN: u64 = 4 << 20;
const REWRITE_GROWTH: u64 = 4;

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

pub struct Offsets {
    dir: PathBuf,
    file: File,
    len: u64,
    rewrite_at: u64,
    /// Contains no groups without offsets.
    groups: HashMap<String, BTreeMap<Key, Committed>>,
}

impl Offsets {
    /// Drops the offsets of topics that do not exist any more.
    pub fn open(dir: &Path, exists: impl Fn(Uuid) -> bool) -> anyhow::Result<Self> {
        let path = dir.join(FILE);
        let data = if path.exists() { fs::read(&path)? } else { Vec::new() };
        let mut groups = HashMap::new();
        let mut rest = &data[..];
        while let Some((payload, after)) = split_entry(rest) {
            let entry = serde_json::from_slice(payload)
                .with_context(|| format!("{} was written by another version", path.display()))?;
            apply(&mut groups, entry);
            rest = after;
        }
        if !rest.is_empty() {
            warn!("dropping {} damaged bytes at the end of {}", rest.len(), path.display());
        }
        groups.retain(|_, offsets: &mut BTreeMap<Key, _>| {
            offsets.retain(|key, _| exists(key.0));
            !offsets.is_empty()
        });
        let (file, len) = write_all(dir, &groups)?;
        Ok(Self { dir: dir.to_owned(), file, len, rewrite_at: next_rewrite(len), groups })
    }

    pub fn groups(&self) -> &HashMap<String, BTreeMap<Key, Committed>> {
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
        self.file.sync_all()
    }

    fn append(&mut self, entry: Entry) -> anyhow::Result<()> {
        let mut buf = Vec::new();
        encode(&mut buf, &entry)?;
        // After a failure `len` is unchanged, so the next entry overwrites
        // whatever part of this one was written.
        self.file.write_all_at(&buf, self.len)?;
        self.len += buf.len() as u64;
        apply(&mut self.groups, entry);
        if self.len >= self.rewrite_at {
            match write_all(&self.dir, &self.groups) {
                Ok((file, len)) => (self.file, self.len) = (file, len),
                // The existing file is still complete, only large.
                Err(e) => error!("rewriting {FILE}: {e:#}"),
            }
            self.rewrite_at = next_rewrite(self.len);
        }
        Ok(())
    }
}

fn next_rewrite(len: u64) -> u64 {
    (len * REWRITE_GROWTH).max(REWRITE_MIN)
}

fn apply(groups: &mut HashMap<String, BTreeMap<Key, Committed>>, entry: Entry) {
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

fn encode(buf: &mut Vec<u8>, entry: &Entry) -> anyhow::Result<()> {
    let payload = serde_json::to_vec(entry)?;
    buf.extend(u32::try_from(payload.len())?.to_be_bytes());
    buf.extend(crc32c::crc32c(&payload).to_be_bytes());
    buf.extend(payload);
    Ok(())
}

/// The first payload and what follows it, unless it is damaged or incomplete.
fn split_entry(data: &[u8]) -> Option<(&[u8], &[u8])> {
    let (len, rest) = data.split_first_chunk()?;
    let (crc, rest) = rest.split_first_chunk()?;
    let (payload, rest) = rest.split_at_checked(u32::from_be_bytes(*len) as usize)?;
    // A run of zeros would otherwise pass for empty entries.
    let valid = !payload.is_empty() && crc32c::crc32c(payload) == u32::from_be_bytes(*crc);
    valid.then_some((payload, rest))
}

/// Replaces the file with one that holds just the current offsets.
fn write_all(dir: &Path, groups: &HashMap<String, BTreeMap<Key, Committed>>) -> anyhow::Result<(File, u64)> {
    let mut buf = Vec::new();
    for (group, offsets) in groups {
        let offsets = offsets.iter().map(|(k, c)| (*k, c.clone())).collect();
        encode(&mut buf, &Entry::Commit { group: group.clone(), offsets })?;
    }
    Ok((replace_file(dir, FILE, &buf)?, buf.len() as u64))
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let first = o.len as usize;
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
        o.rewrite_at = 1000;
        let mut largest = 0;
        for i in 0..100 {
            o.commit("g", vec![((A, 0), at(i))]).unwrap();
            largest = largest.max(o.len);
            o.rewrite_at = o.rewrite_at.min(1000);
        }
        assert!(largest < 1000, "{largest}");
        assert_eq!(o.len, fs::metadata(tmp.path().join(FILE)).unwrap().len());
        drop(o);
        assert_eq!(open(tmp.path()).groups["g"][&(A, 0)], at(99));
    }
}

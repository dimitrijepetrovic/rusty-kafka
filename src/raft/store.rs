//! Keeps on disk what a Raft node must not forget, in the file `raft.log`.

use std::path::Path;

use anyhow::{Context, ensure};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::{Change, Durable};
use crate::journal::Journal;

pub const FILE: &str = "raft.log";

pub struct Store {
    journal: Journal,
    failed: bool,
}

impl Store {
    /// Also returns what was saved before. A node whose file is lost must not
    /// simply start again: it may have promised its vote to someone.
    pub fn open<C, S>(dir: &Path) -> anyhow::Result<(Self, Durable<C, S>)>
    where
        C: Clone + Serialize + DeserializeOwned,
        S: Serialize + DeserializeOwned,
    {
        let mut durable = Durable::default();
        Journal::read_synced(dir, FILE, |change: Change<C, S>| durable.apply(change))?;
        let journal = Journal::create(dir, FILE, std::iter::once(durable.whole()))?;
        Ok((Self { journal, failed: false }, durable))
    }

    /// Returns once `change` is on disk. `durable` is the state it led to.
    ///
    /// After an error nothing can be saved any more. What is on disk is unknown
    /// then, even if a later attempt seems to work.
    pub fn save<C, S>(&mut self, change: &Change<C, S>, durable: &Durable<C, S>) -> anyhow::Result<()>
    where
        C: Clone + Serialize,
        S: Serialize,
    {
        ensure!(!self.failed, "an earlier attempt to write {FILE} failed");
        self.failed = true;
        self.journal.append(change).with_context(|| format!("writing {FILE}"))?;
        self.journal.sync().with_context(|| format!("syncing {FILE}"))?;
        self.failed = false;
        if self.journal.has_grown() {
            self.journal.rewrite(std::iter::once(durable.whole()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::{Raft, founders};
    use std::fs;

    type Node = Raft<String, Vec<String>>;

    /// Does what a node's owner has to do, and returns the commands carried out.
    fn run(node: &mut Node, store: &mut Store) -> Vec<String> {
        let ready = node.ready();
        if let Some(change) = &ready.change {
            store.save(change, node.durable()).unwrap();
        }
        ready.committed.into_iter().filter_map(|(_, e)| e.command).collect()
    }

    fn open(dir: &Path) -> (Node, Store) {
        let (store, durable) = Store::open(dir).unwrap();
        (Raft::new(1, &founders(1..=1), durable, 1), store)
    }

    fn elect(node: &mut Node) {
        while !node.is_leader() {
            node.tick();
        }
    }

    #[test]
    fn everything_is_there_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (mut node, mut store) = open(dir.path());
        elect(&mut node);
        for c in ["a", "b", "c"] {
            node.propose(c.into()).unwrap();
        }
        assert_eq!(run(&mut node, &mut store), ["a", "b", "c"]);
        node.compact(3, vec!["a".into(), "b".into()]);
        node.propose("d".into()).unwrap();
        assert_eq!(run(&mut node, &mut store), ["d"]);
        let before = (node.term(), node.durable().clone());
        drop(store);

        for _ in 0..2 {
            let (mut node, mut store) = open(dir.path());
            assert_eq!((node.term(), node.durable()), (before.0, &before.1));
            let ready = node.ready();
            assert_eq!(ready.snapshot.unwrap().state, ["a", "b"]);
            assert!(ready.committed.is_empty(), "not known to be committed yet");
            elect(&mut node);
            assert!(node.term() > before.0);
            // Nothing of this is saved.
            assert_eq!(node.ready().committed.len(), 3);
            store.failed = true;
            assert!(store.save(&before.1.whole(), &before.1).is_err());
        }
    }

    #[test]
    fn the_file_does_not_grow_for_ever() {
        let dir = tempfile::tempdir().unwrap();
        let (mut node, mut store) = open(dir.path());
        elect(&mut node);
        run(&mut node, &mut store);
        for i in 0..20 {
            node.propose("x".repeat(1 << 20)).unwrap();
            assert_eq!(run(&mut node, &mut store).len(), 1);
            node.compact(i + 2, vec![i.to_string()]);
        }
        run(&mut node, &mut store);
        assert!(fs::metadata(dir.path().join(FILE)).unwrap().len() < 6 << 20);
        drop(store);
        assert_eq!(open(dir.path()).0.ready().snapshot.unwrap().state, ["19"]);
    }

    #[test]
    fn a_torn_last_write_is_dropped_but_other_damage_is_not_accepted() {
        let dir = tempfile::tempdir().unwrap();
        let (mut node, mut store) = open(dir.path());
        elect(&mut node);
        let mut sizes = Vec::new();
        for c in ["a", "b"] {
            node.propose(c.into()).unwrap();
            run(&mut node, &mut store);
            sizes.push(store.journal.len as usize);
        }
        drop(store);
        let path = dir.path().join(FILE);
        let good = fs::read(&path).unwrap();
        for size in sizes[0]..sizes[1] {
            fs::write(&path, &good[..size]).unwrap();
            let (_, durable) = Store::open::<String, Vec<String>>(dir.path()).unwrap();
            assert_eq!(durable.last_index(), 2, "the first entry of the term and a");
        }
        for at in 0..sizes[0] {
            let mut bad = good.clone();
            bad[at] ^= 1;
            fs::write(&path, &bad).unwrap();
            assert!(Store::open::<String, Vec<String>>(dir.path()).is_err(), "damage at {at}");
            assert_eq!(fs::read(&path).unwrap(), bad, "left as it was");
        }
    }
}

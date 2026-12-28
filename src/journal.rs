//! An append-only file of changes, from which state is rebuilt at startup.
//!
//! It is a sequence of entries: payload length and CRC-32C (both big-endian
//! u32), then the payload as JSON. An entry survives a crash as a whole or not at
//! all. Once the file has grown severalfold, its owner replaces it with one that
//! holds just the current state.

use std::fs::{self, File};
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::thread::JoinHandle;

use anyhow::{Context, ensure};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tracing::{error, warn};

use crate::catalog::replace_file;

/// Below this size the file is not worth rewriting.
const REWRITE_MIN: u64 = 4 << 20;
const REWRITE_GROWTH: u64 = 4;

pub struct Journal {
    dir: PathBuf,
    name: &'static str,
    file: File,
    pub(crate) len: u64,
    pub(crate) rewrite_at: u64,
    replacement: Option<Replacement>,
    /// Whether a crash could bring back the file that the current one replaced.
    replaced: bool,
}

/// A shorter file in the making.
struct Replacement {
    /// Writes it under its temporary name, and flushes it.
    thread: JoinHandle<io::Result<File>>,
    len: u64,
    /// It stands for this much of the current file.
    covers: u64,
}

impl Drop for Journal {
    fn drop(&mut self) {
        // Whoever opens the journal next may use the same temporary name.
        if let Some(r) = self.replacement.take() {
            let _ = r.thread.join();
        }
    }
}

impl Journal {
    /// Passes on every entry of an existing file, up to the first damaged one.
    pub fn read<E: DeserializeOwned>(dir: &Path, name: &str, mut f: impl FnMut(E)) -> anyhow::Result<()> {
        Self::read_undamaged(dir, name, &mut f).map(|rest| {
            if !rest.is_empty() {
                warn!("dropping {} damaged bytes at the end of {name}", rest.len());
            }
        })
    }

    /// As `read`, but for files where every entry was synced before going on, so
    /// that only the last can be damaged by a crash. Fails if any follows it.
    pub fn read_synced<E: DeserializeOwned>(
        dir: &Path,
        name: &str,
        mut f: impl FnMut(E),
    ) -> anyhow::Result<()> {
        let rest = Self::read_undamaged(dir, name, &mut f)?;
        // Every payload is a JSON object, which rules out most places at once.
        let entry_at = |i| rest.get(i + 8) == Some(&b'{') && split_entry(&rest[i..]).is_some();
        ensure!(!(0..rest.len()).any(entry_at), "{} is damaged", dir.join(name).display());
        if !rest.is_empty() {
            warn!("dropping an incomplete entry at the end of {name}");
        }
        Ok(())
    }

    /// Returns what comes after the last good entry.
    fn read_undamaged<E: DeserializeOwned>(
        dir: &Path,
        name: &str,
        f: &mut impl FnMut(E),
    ) -> anyhow::Result<Vec<u8>> {
        let path = dir.join(name);
        let data = if path.exists() { fs::read(&path)? } else { Vec::new() };
        let mut rest = &data[..];
        while let Some((payload, after)) = split_entry(rest) {
            f(serde_json::from_slice(payload)
                .with_context(|| format!("{} was written by another version", path.display()))?);
            rest = after;
        }
        Ok(rest.to_vec())
    }

    /// Creates or replaces the file.
    pub fn create<E: Serialize>(
        dir: &Path,
        name: &'static str,
        entries: impl Iterator<Item = E>,
    ) -> anyhow::Result<Self> {
        let buf = encode_all(entries)?;
        let file = replace_file(dir, name, &buf)?;
        let len = buf.len() as u64;
        Ok(Self {
            dir: dir.to_owned(),
            name,
            file,
            len,
            rewrite_at: next_rewrite(len),
            replacement: None,
            replaced: false,
        })
    }

    pub fn append(&mut self, entry: &impl Serialize) -> anyhow::Result<()> {
        let mut buf = Vec::new();
        encode(&mut buf, entry)?;
        // After a failure `len` is unchanged, so the next entry overwrites
        // whatever part of this one was written.
        self.file.write_all_at(&buf, self.len)?;
        self.len += buf.len() as u64;
        Ok(())
    }

    /// Whether so much is outdated that `rewrite` is worthwhile.
    pub fn has_grown(&self) -> bool {
        self.len >= self.rewrite_at
    }

    /// Replaces the content with entries for the current state.
    pub fn rewrite<E: Serialize>(&mut self, entries: impl Iterator<Item = E>) {
        match Self::create(&self.dir, self.name, entries) {
            Ok(new) => *self = new,
            // The existing file is still complete, only large.
            Err(e) => {
                error!("rewriting {}: {e:#}", self.name);
                self.rewrite_at = next_rewrite(self.len);
            }
        }
    }

    /// To be called after every `append`. Once so much is outdated that it is worthwhile,
    /// this replaces the content with `entries` for the current state. As flushing can take
    /// long on a busy drive, that happens in the background, and entries can be appended
    /// meanwhile.
    ///
    /// Until `sync` returns, a crash of the system can bring back the old file, so this is
    /// not for journals of which every entry has to last.
    pub fn keep_short<E: Serialize>(&mut self, entries: impl Iterator<Item = E>) {
        let result = match self.replacement.take_if(|r| r.thread.is_finished()) {
            Some(r) => self.finish(r).with_context(|| format!("rewriting {}", self.name)),
            None if self.replacement.is_none() && self.has_grown() => self.start(entries),
            None => return,
        };
        if let Err(e) = result {
            // The existing file is still complete, only large.
            error!("{e:#}");
            self.rewrite_at = next_rewrite(self.len);
        }
    }

    fn start<E: Serialize>(&mut self, entries: impl Iterator<Item = E>) -> anyhow::Result<()> {
        let buf = encode_all(entries)?;
        let len = buf.len() as u64;
        let path = self.temporary();
        let thread = std::thread::Builder::new().spawn(move || {
            let mut file = File::options().read(true).write(true).create(true).truncate(true).open(path)?;
            file.write_all(&buf)?;
            file.sync_all()?;
            Ok(file)
        })?;
        self.replacement = Some(Replacement { thread, len, covers: self.len });
        Ok(())
    }

    /// Adds what was appended in the meantime, and changes to the new file.
    fn finish(&mut self, r: Replacement) -> io::Result<()> {
        let file = r.thread.join().unwrap_or_else(|_| Err(io::Error::other("the thread panicked")))?;
        let mut since = vec![0; (self.len - r.covers) as usize];
        self.file.read_exact_at(&mut since, r.covers)?;
        file.write_all_at(&since, r.len)?;
        fs::rename(self.temporary(), self.dir.join(self.name))?;
        self.file = file;
        self.len = r.len + since.len() as u64;
        self.rewrite_at = next_rewrite(r.len);
        self.replaced = true;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn wait_for_replacement(&self) {
        while self.replacement.as_ref().is_some_and(|r| !r.thread.is_finished()) {
            std::thread::yield_now();
        }
    }

    fn temporary(&self) -> PathBuf {
        self.dir.join(format!("{}.tmp", self.name))
    }

    pub fn sync(&self) -> io::Result<()> {
        self.file.sync_all()?;
        if self.replaced {
            File::open(&self.dir)?.sync_all()?;
        }
        Ok(())
    }
}

fn encode_all<E: Serialize>(entries: impl Iterator<Item = E>) -> anyhow::Result<Vec<u8>> {
    let mut buf = Vec::new();
    for entry in entries {
        encode(&mut buf, &entry)?;
    }
    Ok(buf)
}

fn next_rewrite(len: u64) -> u64 {
    (len * REWRITE_GROWTH).max(REWRITE_MIN)
}

fn encode(buf: &mut Vec<u8>, entry: &impl Serialize) -> anyhow::Result<()> {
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

#[cfg(test)]
mod tests {
    use super::*;

    const FILE: &str = "test.log";

    fn content(dir: &Path) -> Vec<u32> {
        let mut found = Vec::new();
        Journal::read(dir, FILE, |n: u32| found.push(n)).unwrap();
        found
    }

    #[test]
    fn keeps_what_is_appended_during_a_rewrite() {
        let dir = tempfile::tempdir().unwrap();
        let mut journal = Journal::create(dir.path(), FILE, 0..100_u32).unwrap();
        journal.keep_short(0..0_u32);
        assert!(journal.replacement.is_none(), "still short");
        journal.rewrite_at = 1;
        journal.keep_short([1000_u32].into_iter());
        assert!(journal.replacement.is_some());
        journal.append(&1001).unwrap();
        journal.append(&1002).unwrap();
        // A crash now loses nothing.
        assert_eq!(content(dir.path()), (0..100).chain([1001, 1002]).collect::<Vec<_>>());

        journal.wait_for_replacement();
        journal.keep_short([0_u32; 0].into_iter());
        assert_eq!(content(dir.path()), [1000, 1001, 1002]);
        assert_eq!(journal.len, fs::metadata(dir.path().join(FILE)).unwrap().len());
        assert!(!journal.temporary().exists());
        journal.append(&1003).unwrap();
        journal.sync().unwrap();
        assert_eq!(content(dir.path()), [1000, 1001, 1002, 1003]);
    }

    #[test]
    fn a_failed_rewrite_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut journal = Journal::create(dir.path(), FILE, 0..10_u32).unwrap();
        fs::create_dir(journal.temporary()).unwrap();
        journal.rewrite_at = 1;
        journal.keep_short([1000_u32].into_iter());
        journal.wait_for_replacement();
        journal.keep_short([1000_u32].into_iter());
        assert!(journal.replacement.is_none(), "does not try again at once");
        journal.append(&10).unwrap();
        assert_eq!(content(dir.path()), (0..11).collect::<Vec<_>>());
    }
}

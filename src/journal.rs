//! An append-only file of changes, from which state is rebuilt at startup.
//!
//! It is a sequence of entries: payload length and CRC-32C (both big-endian
//! u32), then the payload as JSON. An entry survives a crash as a whole or not at
//! all. Once the file has grown severalfold, its owner replaces it with one that
//! holds just the current state.

use std::fs::{self, File};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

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
        let mut buf = Vec::new();
        for entry in entries {
            encode(&mut buf, &entry)?;
        }
        let file = replace_file(dir, name, &buf)?;
        let len = buf.len() as u64;
        Ok(Self { dir: dir.to_owned(), name, file, len, rewrite_at: next_rewrite(len) })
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

    pub fn sync(&self) -> std::io::Result<()> {
        self.file.sync_all()
    }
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

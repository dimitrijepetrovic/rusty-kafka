//! Compaction: rewriting segments so that only the newest record of each key stays.
//!
//! This works on finished segments, which nobody writes to, and only produces new
//! files. Swapping them in is up to the log.

use std::collections::HashMap;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

use anyhow::{Context, ensure};
use bytes::Bytes;
use siphasher::sip128::SipHasher13;
use uuid::Uuid;

use crate::batch::{BatchHeader, HEADER_LEN, Record};
use crate::log::AbortedTransaction;

/// Keys looked at in one pass. A log with more takes several passes. This many
/// just fit a hash table of 4 Mi slots, about 105 MB.
pub const MAX_KEYS: usize = (1 << 22) / 8 * 7;

/// A finished segment.
pub struct Source {
    pub base_offset: i64,
    pub path: PathBuf,
    pub size: u64,
}

/// First offset and marker of aborted transactions, in order, by producer.
pub struct Aborted(HashMap<i64, Vec<(i64, i64)>>);

impl Aborted {
    pub fn new<'a>(transactions: impl Iterator<Item = &'a AbortedTransaction>) -> Self {
        let mut by_producer: HashMap<_, Vec<_>> = HashMap::new();
        for t in transactions {
            by_producer.entry(t.producer_id).or_default().push((t.first_offset, t.marker));
        }
        Self(by_producer)
    }

    fn contains(&self, batch: &BatchHeader) -> bool {
        let Some(ranges) = self.0.get(&batch.producer_id) else { return false };
        // A producer has one transaction at a time.
        let next = ranges.partition_point(|r| r.0 <= batch.base_offset);
        batch.is_transactional() && next > 0 && batch.base_offset < ranges[next - 1].1
    }
}

/// Returned as an error when the broker or the topic goes away during a pass.
#[derive(Debug)]
pub struct Stopped;

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("stopped")
    }
}

impl std::error::Error for Stopped {}

/// Calls `f` for every batch, after checking that it is intact.
fn each_batch(
    source: &Source,
    stop: &AtomicU32,
    mut f: impl FnMut(BatchHeader, Bytes) -> anyhow::Result<bool>,
) -> anyhow::Result<bool> {
    let file = File::open(&source.path).with_context(|| format!("opening {}", source.path.display()))?;
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let mut pos = 0;
    while pos < source.size {
        if stop.load(Ordering::Relaxed) > 0 {
            return Err(Stopped.into());
        }
        let damaged = || format!("{} is damaged at byte {pos}", source.path.display());
        let mut head = [0; HEADER_LEN];
        reader.read_exact(&mut head).with_context(damaged)?;
        let header = BatchHeader::parse(&head).with_context(damaged)?;
        ensure!(header.size as u64 <= source.size - pos, damaged());
        let mut batch = vec![0; header.size];
        batch[..HEADER_LEN].copy_from_slice(&head);
        reader.read_exact(&mut batch[HEADER_LEN..]).with_context(damaged)?;
        ensure!(header.crc_matches(&batch), damaged());
        if !f(header, batch.into()).with_context(damaged)? {
            return Ok(false);
        }
        pos += header.size as u64;
    }
    Ok(true)
}

/// The offset of the newest record of every key in a range of the log.
pub struct Newest {
    /// By 128-bit keyed hash, so that memory does not depend on the size of keys.
    offsets: HashMap<[u8; 16], i64>,
    /// Base offset of the last batch of every producer below `end`. It carries the
    /// sequence number to expect next, so it stays even if none of its records do.
    /// Later batches don't count, as they may not be confirmed and could still go.
    last_batches: HashMap<i64, i64>,
    hasher: SipHasher13,
    /// Records from here on have not been looked at.
    pub end: i64,
}

impl Newest {
    /// Looks at offsets `from..to`, or fewer if there are more than `max_keys` keys.
    pub fn find(
        sources: &[Source],
        from: i64,
        to: i64,
        aborted: &Aborted,
        max_keys: usize,
        stop: &AtomicU32,
    ) -> anyhow::Result<Self> {
        let hasher = SipHasher13::new_with_key(Uuid::new_v4().as_bytes());
        let mut newest = Self { offsets: HashMap::new(), last_batches: HashMap::new(), hasher, end: to };
        for source in sources {
            let finished = each_batch(source, stop, |header, batch| {
                let skip = header.last_offset() < from || aborted.contains(&header);
                if header.is_control() || skip {
                    newest.note_last(&header);
                    return Ok(true);
                }
                let known = newest.offsets.len();
                if known > 0 && known + header.count.max(0) as usize > max_keys {
                    newest.end = header.base_offset;
                    return Ok(false);
                }
                newest.note_last(&header);
                let payload = header.payload(&batch)?;
                for r in header.records(&payload)? {
                    if let Some(key) = r.key {
                        let digest = newest.digest(key);
                        newest.offsets.insert(digest, r.offset);
                    }
                }
                Ok(true)
            })?;
            if !finished {
                break;
            }
        }
        Ok(newest)
    }

    fn note_last(&mut self, header: &BatchHeader) {
        if header.producer_id >= 0 && !header.is_control() {
            self.last_batches.insert(header.producer_id, header.base_offset);
        }
    }

    fn digest(&self, key: &[u8]) -> [u8; 16] {
        self.hasher.hash(key).as_bytes()
    }

    /// Records without a key date from before the topic was compacted. Nothing
    /// could ever replace them, so they go.
    fn is_current(&self, r: &Record) -> bool {
        r.offset >= self.end
            || r.key
                .is_some_and(|k| self.offsets.get(&self.digest(k)).is_none_or(|&newest| r.offset >= newest))
    }
}

pub struct Rules<'a> {
    pub newest: &'a Newest,
    pub now_ms: i64,
    pub delete_retention_ms: i64,
    pub aborted: &'a Aborted,
    /// How far earlier passes got. Aborted data below this is gone.
    pub clean_until: i64,
}

impl Rules<'_> {
    /// What becomes of a batch: `None` if nothing in it is needed any more.
    fn apply(&self, header: &BatchHeader, batch: Bytes) -> anyhow::Result<Option<Bytes>> {
        if header.base_offset >= self.newest.end {
            return Ok(Some(batch));
        }
        if header.is_control() {
            return self.apply_to_marker(header, batch);
        }
        let payload = header.payload(&batch)?;
        let records = header.records(&payload)?;
        let horizon = header.delete_horizon();
        let aborted = self.aborted.contains(header);
        let tombstones_expired = horizon.is_some_and(|h| self.now_ms >= h);
        let kept: Vec<_> = records
            .iter()
            .filter(|r| !aborted && self.newest.is_current(r) && (r.value.is_some() || !tombstones_expired))
            .collect();
        let is_last = self.newest.last_batches.get(&header.producer_id) == Some(&header.base_offset);
        if kept.is_empty() && !is_last {
            return Ok(None);
        }
        // The clock for tombstones starts when compaction first keeps them:
        // from then on a consumer may no longer see what they deleted.
        let new_horizon = (horizon.is_none() && kept.iter().any(|r| r.value.is_none()))
            .then(|| self.now_ms.saturating_add(self.delete_retention_ms));
        if kept.len() == records.len() && new_horizon.is_none() {
            return Ok(Some(batch));
        }
        header.rebuild(&batch, &kept, new_horizon).map(Some)
    }

    /// Markers go like tombstones do, but only once their transaction is settled
    /// on disk. Before that, its data would count as undecided after a restart.
    fn apply_to_marker(&self, header: &BatchHeader, batch: Bytes) -> anyhow::Result<Option<Bytes>> {
        if header.base_offset >= self.clean_until {
            return Ok(Some(batch));
        }
        match header.delete_horizon() {
            Some(horizon) if self.now_ms >= horizon => Ok(None),
            Some(_) => Ok(Some(batch)),
            None => {
                let payload = header.payload(&batch)?;
                let records = header.records(&payload)?;
                let horizon = self.now_ms.saturating_add(self.delete_retention_ms);
                header.rebuild(&batch, &records.iter().collect::<Vec<_>>(), Some(horizon)).map(Some)
            }
        }
    }
}

/// Writes what is left of `sources` to `out` and reports each batch written.
/// Returns whether anything is different from before.
pub fn rewrite(
    sources: &[Source],
    out: &File,
    rules: &Rules,
    stop: &AtomicU32,
    mut wrote: impl FnMut(&BatchHeader),
) -> anyhow::Result<bool> {
    let mut out = BufWriter::with_capacity(1 << 20, out);
    let mut changed = false;
    for source in sources {
        each_batch(source, stop, |header, batch| {
            let Some(new) = rules.apply(&header, batch.clone())? else {
                changed = true;
                return Ok(true);
            };
            changed |= new != batch;
            out.write_all(&new)?;
            wrote(&BatchHeader::parse(&new).expect("just built"));
            Ok(true)
        })?;
    }
    out.flush()?;
    Ok(changed)
}

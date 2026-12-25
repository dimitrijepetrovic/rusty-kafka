//! The on-disk log of one partition.
//!
//! A log is a directory of segment files, each named after its first offset and
//! holding record batches back to back. There are no index files: the sparse
//! index and the producer state are rebuilt from batch headers at startup.
//!
//! Durability matches Kafka's defaults. A write is acknowledged once it is in
//! the page cache, so it survives a killed process but, on a single node, not
//! necessarily a power cut. Finished segments are fsynced in the background, and
//! no more than one is ever outstanding, so after a crash only the last two
//! segments can be damaged. Recovery checksums exactly those.
//!
//! Old segments go away in two ways. Retention unlinks them, oldest first.
//! Compaction replaces a run of them by one file:
//!
//! 1. The new content is written to `<first offset>.cleaned` and fsynced.
//! 2. It is renamed to `<first offset>-<end offset>.swap`. From here on it counts:
//!    the name says which segments it replaces, so a restart can finish the job.
//! 3. The old segments are removed and the file gets its final name.
//!
//! Compaction leaves gaps between offsets. `compaction.json` says up to where, and
//! beyond that a gap still means that something is missing.
//!
//! Records of a transaction are stored as they arrive, and a marker follows when
//! it ends. Until then nobody who reads only committed data gets past its first
//! record; the offset of the oldest such record is the last stable offset. What
//! was aborted stays in the log, and fetches of committed data come with a list
//! of what to skip. All that is rebuilt at startup too, from data and markers.
//! Compaction does the skipping for good, so below where it has been nothing is
//! aborted, and markers there are of no more use.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, IoSlice, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError, Weak};
use std::thread::JoinHandle;
use std::time::UNIX_EPOCH;

use anyhow::{Context, bail, ensure};
use bytes::Bytes;
use kafka_protocol::ResponseError;
use kafka_protocol::records::RecordBatchDecoder;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tracing::{error, info, warn};

use crate::batch::{self, BatchHeader, HEADER_LEN};
use crate::catalog::replace_file;
use crate::compact::{self, Aborted, MAX_KEYS, Newest, Rules, Source, Stopped};
use crate::config::TopicSettings;
use crate::pool::Pool;

/// Bytes of log per index entry. At 24 bytes each, that is about 1.5 MiB of
/// memory per GiB of log. Lookups scan at most this much, plus one batch.
const INDEX_INTERVAL: u64 = 16 * 1024;

/// Enough for the largest fetch response, or for several ordinary ones.
static READ_BUFFERS: Pool = Pool::new(64 * 1024 * 1024);
/// How many recent batches per producer can be recognised as retries. Kafka
/// clients keep at most this many requests in flight when idempotence is on.
const RETRY_WINDOW: usize = 5;
/// Forget producers idle for this long (Kafka's `producer.id.expiration.ms`).
const PRODUCER_EXPIRY_MS: i64 = 86_400_000;
/// Single-node: leadership never moves, so the epoch never changes.
pub const LEADER_EPOCH: i32 = 0;
const COMPACTION_FILE: &str = "compaction.json";
/// How long to leave a log alone after compacting it has failed.
const COMPACTION_RETRY_MS: i64 = 600_000;

/// When to finish a segment and start the next.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub segment_bytes: u64,
    /// Between the first record of the segment and the one about to be written.
    pub segment_ms: i64,
}

impl From<&TopicSettings> for Limits {
    fn from(s: &TopicSettings) -> Self {
        Self { segment_bytes: s.segment_bytes as u64, segment_ms: s.roll_ms() }
    }
}

/// How far compaction has come.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
struct Compaction {
    /// Below this, every key occurs only once.
    clean_until: i64,
    /// Offsets may be missing below this.
    gaps_until: i64,
}

struct IndexEntry {
    offset: i64,
    pos: u64,
    /// Highest timestamp from here up to the next entry.
    max_timestamp: i64,
}

struct Segment {
    base_offset: i64,
    path: PathBuf,
    file: Arc<File>,
    size: u64,
    index: Vec<IndexEntry>,
    /// Of the first batch; -1 if it has none.
    first_timestamp: i64,
    max_timestamp: i64,
    /// One before `base_offset` if there are no batches.
    last_offset: i64,
}

impl Segment {
    fn create(dir: &Path, base_offset: i64) -> io::Result<Self> {
        let path = segment_path(dir, base_offset);
        let file = OpenOptions::new().read(true).append(true).create_new(true).open(&path)?;
        File::open(dir)?.sync_all()?;
        Ok(Self::new(path, file, base_offset))
    }

    fn new(path: PathBuf, file: File, base_offset: i64) -> Self {
        Self {
            base_offset,
            path,
            file: Arc::new(file),
            size: 0,
            index: Vec::new(),
            first_timestamp: -1,
            max_timestamp: -1,
            last_offset: base_offset - 1,
        }
    }

    /// Accounts for a batch that now sits at the end of the file.
    fn push(&mut self, batch: &BatchHeader) {
        // A batch emptied by compaction has no record to find by time.
        let max_timestamp = if batch.count > 0 { batch.max_timestamp } else { -1 };
        match self.index.last_mut() {
            Some(last) if self.size - last.pos < INDEX_INTERVAL => {
                last.max_timestamp = last.max_timestamp.max(max_timestamp);
            }
            _ => self.index.push(IndexEntry { offset: batch.base_offset, pos: self.size, max_timestamp }),
        }
        if self.size == 0 {
            self.first_timestamp = batch.max_timestamp;
        }
        self.size += batch.size as u64;
        self.max_timestamp = self.max_timestamp.max(max_timestamp);
        self.last_offset = batch.last_offset();
    }

    /// The time of the newest record or, if there is none, of the last write.
    fn age_from(&self) -> io::Result<i64> {
        if self.max_timestamp >= 0 {
            return Ok(self.max_timestamp);
        }
        let modified = self.file.metadata()?.modified()?;
        Ok(modified.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64))
    }

    fn read_from(&self, entry: Option<&IndexEntry>, offset: i64) -> ReadPlan {
        ReadPlan {
            file: Arc::clone(&self.file),
            offset,
            pos: entry.map_or(0, |e| e.pos),
            end: self.size,
            until: i64::MAX,
        }
    }
}

fn segment_path(dir: &Path, base_offset: i64) -> PathBuf {
    dir.join(format!("{base_offset:020}.log"))
}

#[derive(Default)]
struct Producer {
    epoch: i16,
    /// First sequence, last sequence and base offset of recent batches.
    recent: VecDeque<(i32, i32, i64)>,
    last_timestamp: i64,
    /// Where its open transaction starts.
    open_from: Option<i64>,
    /// Whether any of its transactions has ended here.
    has_ended: bool,
}

/// What `DescribeProducers` tells about a producer.
#[derive(Debug, Clone, PartialEq)]
pub struct ProducerInfo {
    pub id: i64,
    pub epoch: i16,
    /// -1 if there is none in this epoch.
    pub last_sequence: i32,
    pub last_timestamp: i64,
    pub open_from: Option<i64>,
    pub has_ended: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AbortedTransaction {
    pub producer_id: i64,
    pub first_offset: i64,
    /// Offset of the marker that ended it.
    pub marker: i64,
}

enum Sequence {
    Next,
    /// Already stored at this offset: the producer retried after a lost response.
    Duplicate(i64),
}

#[derive(Default)]
struct Producers {
    known: HashMap<i64, Producer>,
    /// First offsets of open transactions.
    open: BTreeSet<i64>,
    /// In the order they ended.
    aborted: VecDeque<AbortedTransaction>,
}

impl Producers {
    fn check(&self, batch: &BatchHeader) -> Result<Sequence, ResponseError> {
        // An unknown producer may start anywhere: its history may have expired.
        let Some(known) = self.known.get(&batch.producer_id) else {
            return Ok(Sequence::Next);
        };
        if batch.producer_epoch < known.epoch {
            return Err(ResponseError::InvalidProducerEpoch);
        }
        if known.open_from.is_some() && !batch.is_transactional() {
            return Err(ResponseError::InvalidTxnState);
        }
        if batch.producer_epoch > known.epoch {
            return if batch.base_sequence == 0 {
                Ok(Sequence::Next)
            } else {
                Err(ResponseError::OutOfOrderSequenceNumber)
            };
        }
        let range = (batch.base_sequence, batch.last_sequence());
        if let Some(seen) = known.recent.iter().find(|r| (r.0, r.1) == range) {
            return Ok(Sequence::Duplicate(seen.2));
        }
        let last = known.recent.back().map_or(-1, |r| r.1);
        let expected = if last == i32::MAX { 0 } else { last + 1 };
        if batch.base_sequence == expected {
            Ok(Sequence::Next)
        } else {
            Err(ResponseError::OutOfOrderSequenceNumber)
        }
    }

    /// Accounts for a batch of data. `settled` if it is known not to be part of an
    /// open or aborted transaction.
    fn record(&mut self, batch: &BatchHeader, settled: bool) {
        if batch.producer_id < 0 {
            return;
        }
        let known = self.known.entry(batch.producer_id).or_default();
        if known.epoch != batch.producer_epoch {
            known.epoch = batch.producer_epoch;
            known.recent.clear();
        }
        if known.recent.len() == RETRY_WINDOW {
            known.recent.pop_front();
        }
        known.recent.push_back((batch.base_sequence, batch.last_sequence(), batch.base_offset));
        known.last_timestamp = known.last_timestamp.max(batch.max_timestamp);
        if batch.is_transactional() && !settled && known.open_from.is_none() {
            known.open_from = Some(batch.base_offset);
            self.open.insert(batch.base_offset);
        }
    }

    /// Accounts for a marker.
    fn end(&mut self, marker: &BatchHeader, commit: bool) {
        // If nothing else is known of the producer, its data is gone or there never
        // was any. The next batch may have any sequence number then.
        let Some(known) = self.known.get_mut(&marker.producer_id) else { return };
        if marker.producer_epoch > known.epoch {
            known.epoch = marker.producer_epoch;
            known.recent.clear();
        }
        known.last_timestamp = known.last_timestamp.max(marker.max_timestamp);
        known.has_ended = true;
        if let Some(first_offset) = known.open_from.take() {
            self.open.remove(&first_offset);
            if !commit {
                self.aborted.push_back(AbortedTransaction {
                    producer_id: marker.producer_id,
                    first_offset,
                    marker: marker.base_offset,
                });
            }
        }
    }

    /// Forgets transactions that ended before `offset`.
    fn prune_aborted(&mut self, offset: i64) {
        let count = self.aborted.partition_point(|a| a.marker < offset);
        self.aborted.drain(..count);
    }
}

pub struct Log {
    dir: PathBuf,
    limits: Limits,
    /// Never empty; the last one is being written.
    segments: Vec<Segment>,
    next_offset: i64,
    producers: Producers,
    compaction: Compaction,
    /// Background fsync of the most recently finished segment.
    syncing: Option<JoinHandle<io::Result<()>>>,
    /// Set after an I/O error that leaves the file in an unknown state.
    failed: bool,
}

/// Where to read; carried out without holding the log's lock.
struct ReadPlan {
    file: Arc<File>,
    offset: i64,
    pos: u64,
    end: u64,
    /// Batches from this offset on are not to be read.
    until: i64,
}

impl ReadPlan {
    fn read_at(&self, pos: u64, len: usize) -> io::Result<Bytes> {
        READ_BUFFERS.filled(len, |buf| self.file.read_exact_at(buf, pos))
    }

    /// Whole batches from the one holding `offset`, at most `max_bytes` of them,
    /// except that `at_least_one` returns the first batch whatever its size.
    fn read(mut self, max_bytes: usize, at_least_one: bool) -> io::Result<Bytes> {
        loop {
            let want = (max_bytes as u64).saturating_add(INDEX_INTERVAL).min(self.end - self.pos);
            let buf = self.read_at(self.pos, (want as usize).max(HEADER_LEN))?;
            let mut start = 0;
            while let Some(b) = buf.get(start..).and_then(BatchHeader::parse) {
                if b.last_offset() >= self.offset {
                    break;
                }
                start += b.size;
            }
            let Some(first) = buf.get(start..).and_then(BatchHeader::parse) else {
                // The batch starts beyond this chunk.
                if start == 0 {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "unreadable batch header"));
                }
                self.pos += start as u64;
                if self.pos >= self.end {
                    return Ok(Bytes::new());
                }
                continue;
            };
            if first.base_offset >= self.until {
                return Ok(Bytes::new());
            }
            let mut end = start;
            while let Some(b) = buf.get(end..).and_then(BatchHeader::parse) {
                if end + b.size > buf.len() || end + b.size - start > max_bytes || b.base_offset >= self.until
                {
                    break;
                }
                end += b.size;
            }
            if end > start {
                return Ok(buf.slice(start..end));
            }
            return if at_least_one {
                self.read_at(self.pos + start as u64, first.size)
            } else {
                Ok(Bytes::new())
            };
        }
    }
}

impl Log {
    /// Creates an empty log. The directory must not exist yet.
    pub fn create(dir: &Path, limits: Limits) -> anyhow::Result<Self> {
        fs::create_dir(dir).with_context(|| format!("creating {}", dir.display()))?;
        let first = Segment::create(dir, 0)?;
        Ok(Self::with(dir, limits, vec![first], 0, Producers::default(), Compaction::default()))
    }

    fn with(
        dir: &Path,
        limits: Limits,
        segments: Vec<Segment>,
        next_offset: i64,
        producers: Producers,
        compaction: Compaction,
    ) -> Self {
        Self {
            dir: dir.to_owned(),
            limits,
            segments,
            next_offset,
            producers,
            compaction,
            syncing: None,
            failed: false,
        }
    }

    /// Opens an existing log, cutting off anything a crash left half-written.
    pub fn open(dir: &Path, limits: Limits) -> anyhow::Result<Self> {
        finish_swaps(dir).with_context(|| format!("recovering {}", dir.display()))?;
        let mut compaction = match fs::read(dir.join(COMPACTION_FILE)) {
            Ok(json) => serde_json::from_slice(&json)
                .with_context(|| format!("parsing {COMPACTION_FILE} in {}", dir.display()))?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Compaction::default(),
            Err(e) => return Err(e.into()),
        };
        let mut found = Vec::new();
        for entry in fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
            let path = entry?.path();
            if path.extension().is_some_and(|e| e == "log") {
                let base = path.file_stem().and_then(|s| s.to_str()).and_then(|s| s.parse().ok());
                found.push((base.with_context(|| format!("unexpected file {}", path.display()))?, path));
            }
        }
        found.sort();
        ensure!(!found.is_empty(), "no segments in {}", dir.display());

        let mut segments: Vec<Segment> = Vec::new();
        let mut producers = Producers::default();
        let mut next_offset = found[0].0;
        let count = found.len();
        let mut found = found.into_iter().enumerate();
        while let Some((i, (base, path))) = found.next() {
            ensure!(
                base == next_offset || (base > next_offset && base <= compaction.gaps_until),
                "gap in the log: {} should start at {next_offset}",
                path.display()
            );
            next_offset = base;
            // Older segments were fsynced before the newer ones were started.
            let may_be_torn = i + 2 >= count;
            let file = OpenOptions::new().read(true).append(true).open(&path)?;
            let len = file.metadata()?.len();
            let mut segment = Segment::new(path, file, base);
            scan(&mut segment, len, may_be_torn, compaction, &mut next_offset, &mut producers)?;
            let torn = segment.size < len;
            if torn {
                if !may_be_torn {
                    bail!("{} is damaged at byte {}", segment.path.display(), segment.size);
                }
                warn!(
                    "{}: dropping {} damaged bytes after offset {next_offset}",
                    segment.path.display(),
                    len - segment.size
                );
                segment.file.set_len(segment.size)?;
                segment.file.sync_all()?;
            }
            segments.push(segment);
            if torn {
                // Later records would leave a gap in the offsets.
                for (_, (_, later)) in found.by_ref() {
                    warn!("{}: dropping segment after damaged one", later.display());
                    fs::remove_file(later)?;
                }
                File::open(dir)?.sync_all()?;
            }
        }
        if compaction.clean_until > next_offset {
            // What was cut off will be written anew, and is not clean then.
            compaction.clean_until = next_offset;
            save_compaction(dir, compaction)?;
        }
        Ok(Self::with(dir, limits, segments, next_offset, producers, compaction))
    }

    pub fn start_offset(&self) -> i64 {
        self.segments[0].base_offset
    }

    /// The offset the next record will get. Single-node, so also the high watermark.
    pub fn end_offset(&self) -> i64 {
        self.next_offset
    }

    /// Everything below this has been committed or aborted.
    pub fn last_stable_offset(&self) -> i64 {
        self.producers.open.first().map_or(self.next_offset, |&first| first.max(self.start_offset()))
    }

    pub fn producers(&self) -> Vec<ProducerInfo> {
        let info = |(&id, p): (&i64, &Producer)| ProducerInfo {
            id,
            epoch: p.epoch,
            last_sequence: p.recent.back().map_or(-1, |r| r.1),
            last_timestamp: p.last_timestamp,
            open_from: p.open_from,
            has_ended: p.has_ended,
        };
        self.producers.known.iter().map(info).collect()
    }

    /// Whether the producer has records here whose fate is undecided.
    pub fn has_open_transaction(&self, producer_id: i64) -> bool {
        self.producers.known.get(&producer_id).is_some_and(|p| p.open_from.is_some())
    }

    pub fn set_limits(&mut self, limits: Limits) {
        self.limits = limits;
    }

    /// Stores one validated batch and returns the offset of its first record.
    pub fn append(&mut self, records: &[u8], header: &BatchHeader) -> Result<i64, ResponseError> {
        if self.failed {
            return Err(ResponseError::KafkaStorageError);
        }
        if header.producer_id >= 0
            && let Sequence::Duplicate(offset) = self.producers.check(header)?
        {
            return Ok(offset);
        }
        let stored = self.write(records, header).map_err(|e| self.append_failed(e))?;
        self.producers.record(&stored, false);
        Ok(stored.base_offset)
    }

    fn append_failed(&self, e: io::Error) -> ResponseError {
        error!("{}: append failed: {e}", self.dir.display());
        ResponseError::KafkaStorageError
    }

    /// Ends the producer's transaction.
    fn append_marker(&mut self, id: i64, epoch: i16, commit: bool, now_ms: i64) -> Result<(), ResponseError> {
        if self.failed {
            return Err(ResponseError::KafkaStorageError);
        }
        let (header, records) = batch::marker(id, epoch, commit, now_ms);
        let stored = self.write(&records, &header).map_err(|e| self.append_failed(e))?;
        self.producers.end(&stored, commit);
        Ok(())
    }

    /// Returns the header as stored. Telling `producers` is up to the caller.
    fn write(&mut self, records: &[u8], header: &BatchHeader) -> io::Result<BatchHeader> {
        let active = self.active();
        // Without timestamps there is no telling how old a segment is.
        let old = active.first_timestamp >= 0
            && header.max_timestamp - active.first_timestamp > self.limits.segment_ms;
        let full = active.size + records.len() as u64 > self.limits.segment_bytes;
        if active.size > 0 && (full || old) {
            self.roll(header.max_timestamp)?;
        }
        let header = BatchHeader { base_offset: self.next_offset, ..*header };
        let mut prefix = [0; 16];
        prefix[..8].copy_from_slice(&header.base_offset.to_be_bytes());
        prefix[8..12].copy_from_slice(&records[8..12]);
        prefix[12..].copy_from_slice(&LEADER_EPOCH.to_be_bytes());

        let active = self.segments.last_mut().expect("never empty");
        if let Err(e) = append_all(&active.file, &prefix, &records[prefix.len()..]) {
            // Remove a partial write, or later batches would land after garbage.
            if let Err(undo) = active.file.set_len(active.size) {
                error!("{}: taking the partition offline: {undo}", active.path.display());
                self.failed = true;
            }
            return Err(e);
        }
        active.push(&header);
        self.next_offset = header.last_offset() + 1;
        Ok(header)
    }

    fn active(&self) -> &Segment {
        self.segments.last().expect("never empty")
    }

    fn roll(&mut self, now_ms: i64) -> io::Result<()> {
        // Recovery relies on at most one finished segment being unsynced.
        self.finish_sync()?;
        let next = Segment::create(&self.dir, self.next_offset)?;
        let file = Arc::clone(&self.active().file);
        self.syncing = Some(std::thread::spawn(move || file.sync_data()));
        self.segments.push(next);
        self.producers
            .known
            .retain(|_, p| p.open_from.is_some() || now_ms - p.last_timestamp < PRODUCER_EXPIRY_MS);
        Ok(())
    }

    fn finish_sync(&mut self) -> io::Result<()> {
        let Some(thread) = self.syncing.take() else { return Ok(()) };
        let result = thread.join().unwrap_or_else(|_| Err(io::Error::other("fsync thread panicked")));
        // After a failed fsync the kernel may have dropped the dirty pages, so a
        // retry would report success for data that is gone.
        self.failed |= result.is_err();
        result
    }

    /// Forces everything written so far to disk.
    pub fn sync(&mut self) -> io::Result<()> {
        self.finish_sync()?;
        self.active().file.sync_data()
    }

    /// With `committed`, only up to the last stable offset. Also returns aborted
    /// transactions that may overlap with what the plan finds.
    fn plan_read(&self, offset: i64, committed: bool) -> Result<Option<Planned>, ResponseError> {
        if self.failed {
            return Err(ResponseError::KafkaStorageError);
        }
        if offset < self.start_offset() || offset > self.next_offset {
            return Err(ResponseError::OffsetOutOfRange);
        }
        let until = if committed { self.last_stable_offset() } else { self.next_offset };
        if offset >= until {
            return Ok(None);
        }
        // Compaction may have removed everything from here to the end of a segment.
        let from = self.segments.partition_point(|s| s.base_offset <= offset) - 1;
        let Some(segment) = self.segments[from..].iter().find(|s| s.size > 0 && s.last_offset >= offset)
        else {
            return Ok(None);
        };
        let entry = segment.index.partition_point(|e| e.offset <= offset).saturating_sub(1);
        let mut plan = segment.read_from(segment.index.get(entry), offset);
        let mut aborted = Vec::new();
        if committed {
            plan.until = until;
            if let Some(beyond) = segment.index.get(segment.index.partition_point(|e| e.offset < until)) {
                plan.end = beyond.pos;
            }
            let ended = self.producers.aborted.partition_point(|a| a.marker < offset);
            let candidates = self.producers.aborted.range(ended..);
            aborted.extend(candidates.filter(|a| a.first_offset <= segment.last_offset));
        }
        Ok(Some((plan, aborted)))
    }

    /// Where to look for the first record at or after `timestamp`: a place in every
    /// segment that may have one, because headers promise more than they must keep.
    fn plan_time_lookup(&self, timestamp: i64) -> Vec<ReadPlan> {
        let mut plans = Vec::new();
        for segment in self.segments.iter().filter(|s| s.max_timestamp >= timestamp) {
            if let Some(entry) = segment.index.iter().find(|e| e.max_timestamp >= timestamp) {
                plans.push(segment.read_from(Some(entry), entry.offset));
            }
        }
        plans
    }

    /// Takes segments off the front that retention no longer covers. Their files
    /// are still there: removing them can take a while and needs no lock.
    fn expire(&mut self, retention_ms: i64, retention_bytes: i64, now_ms: i64) -> io::Result<Vec<Segment>> {
        if self.failed {
            return Ok(Vec::new());
        }
        let mut excess = match u64::try_from(retention_bytes) {
            Ok(limit) => self.segments.iter().map(|s| s.size).sum::<u64>().saturating_sub(limit),
            Err(_) => 0,
        };
        let mut count = 0;
        for segment in &self.segments {
            // An empty active segment is as good as none.
            if segment.size == 0 && count + 1 == self.segments.len() {
                break;
            }
            let too_much = excess > 0 && excess >= segment.size;
            if !too_much && (retention_ms < 0 || now_ms - segment.age_from()? <= retention_ms) {
                break;
            }
            excess = excess.saturating_sub(segment.size);
            count += 1;
        }
        if count == self.segments.len() {
            // The next offset lives on in the name of the new segment.
            self.roll(now_ms)?;
        }
        let expired = self.segments.drain(..count).collect();
        self.producers.prune_aborted(self.start_offset());
        Ok(expired)
    }

    /// Whether compaction is due and, if so, what it has to look at.
    fn plan_compaction(&self, settings: &TopicSettings, now_ms: i64) -> Option<Plan> {
        if self.failed {
            return None;
        }
        let finished = &self.segments[..self.segments.len() - 1];
        let lag = settings.min_compaction_lag_ms;
        let stable = self.last_stable_offset();
        let settled = |s: &&Segment| {
            s.last_offset < stable && (lag == 0 || s.max_timestamp <= now_ms.saturating_sub(lag))
        };
        let count = finished.iter().take_while(settled).count();
        let to = self.segments[count].base_offset;
        let from = self.compaction.clean_until.max(self.start_offset());
        if from >= to {
            return None;
        }
        // The segment that holds `from` may be clean in part, but counts as dirty.
        let clean = self.segments.partition_point(|s| s.base_offset <= from) - 1;
        let size = |segments: &[Segment]| segments.iter().map(|s| s.size).sum::<u64>();
        let (total, dirty) = (size(&finished[..count]), &finished[clean..count]);
        let overdue = now_ms.saturating_sub(settings.max_compaction_lag_ms);
        let due = dirty.iter().any(|s| (0..overdue).contains(&s.first_timestamp));
        if !due && size(dirty) as f64 <= total as f64 * settings.min_cleanable_dirty_ratio {
            return None;
        }
        let sources = finished[..count]
            .iter()
            .map(|s| Source { base_offset: s.base_offset, path: s.path.clone(), size: s.size })
            .collect();
        let last_batches =
            self.producers.known.iter().filter_map(|(id, p)| Some((*id, p.recent.back()?.2))).collect();
        let aborted = Aborted::new(self.producers.aborted.iter());
        Some(Plan { sources, from, to, last_batches, aborted, segment_bytes: self.limits.segment_bytes })
    }

    /// Puts `new` in the place of the segments from its first offset to `end`.
    fn replace(&mut self, new: Segment, end: i64) {
        let from = self.segments.partition_point(|s| s.base_offset < new.base_offset);
        let to = self.segments.partition_point(|s| s.base_offset < end);
        self.segments.splice(from..to, [new]);
    }
}

type Planned = (ReadPlan, Vec<AbortedTransaction>);

struct Plan {
    sources: Vec<Source>,
    /// First offset that may repeat an earlier key.
    from: i64,
    /// Where the segments that must be left alone begin.
    to: i64,
    last_batches: HashMap<i64, i64>,
    aborted: Aborted,
    segment_bytes: u64,
}

fn save_compaction(dir: &Path, compaction: Compaction) -> io::Result<()> {
    replace_file(dir, COMPACTION_FILE, &serde_json::to_vec(&compaction)?).map(drop)
}

fn swap_path(dir: &Path, base_offset: i64, end: i64) -> PathBuf {
    dir.join(format!("{base_offset:020}-{end:020}.swap"))
}

/// Completes a replacement that has been decided on. May be repeated at any point.
fn finish_swap(dir: &Path, swap: &Path, base_offset: i64, end: i64) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        // The first one is replaced by the rename below.
        if segment_offset(&path).is_some_and(|offset| offset > base_offset && offset < end) {
            fs::remove_file(path)?;
        }
    }
    fs::rename(swap, segment_path(dir, base_offset))?;
    File::open(dir)?.sync_all()
}

fn segment_offset(path: &Path) -> Option<i64> {
    let is_segment = path.extension().is_some_and(|e| e == "log");
    is_segment.then(|| path.file_stem()?.to_str()?.parse().ok())?
}

/// Tidies up after a crash during compaction.
fn finish_swaps(dir: &Path) -> anyhow::Result<()> {
    let paths = fs::read_dir(dir)?.map(|e| Ok(e?.path())).collect::<io::Result<Vec<_>>>()?;
    for path in paths {
        match path.extension().and_then(|e| e.to_str()) {
            // Never put to use.
            Some("cleaned" | "tmp") => fs::remove_file(path)?,
            Some("swap") => {
                let range = path.file_stem().and_then(|s| s.to_str()).and_then(|s| s.split_once('-'));
                let range = range.and_then(|(from, to)| Some((from.parse().ok()?, to.parse().ok()?)));
                let (from, to) = range.with_context(|| format!("unexpected file {}", path.display()))?;
                finish_swap(dir, &path, from, to)?;
            }
            _ => {}
        }
    }
    Ok(())
}

/// Reads batch headers up to the first bad one, filling in the segment's state.
/// With `verify`, also checksums the contents.
fn scan(
    segment: &mut Segment,
    len: u64,
    verify: bool,
    compaction: Compaction,
    next_offset: &mut i64,
    producers: &mut Producers,
) -> io::Result<()> {
    let file = Arc::clone(&segment.file);
    let mut reader = io::BufReader::with_capacity(1 << 20, &*file);
    let mut batch = vec![0; HEADER_LEN];
    while len - segment.size >= HEADER_LEN as u64 {
        batch.resize(HEADER_LEN, 0);
        reader.read_exact(&mut batch)?;
        let Some(header) = BatchHeader::parse(&batch) else { break };
        let follows = header.base_offset == *next_offset
            || (header.base_offset > *next_offset && header.base_offset <= compaction.gaps_until);
        if !follows || header.size as u64 > len - segment.size {
            break;
        }
        let mut commits = None;
        if verify || header.is_control() {
            batch.resize(header.size, 0);
            reader.read_exact(&mut batch[HEADER_LEN..])?;
            if !header.crc_matches(&batch) {
                break;
            }
            if header.is_control() {
                commits = header.commits(&Bytes::copy_from_slice(&batch));
            }
        } else {
            reader.seek_relative((header.size - HEADER_LEN) as i64)?;
        }
        segment.push(&header);
        if header.is_control() {
            if let Some(commit) = commits {
                producers.end(&header, commit);
            }
        } else {
            producers.record(&header, header.base_offset < compaction.clean_until);
        }
        *next_offset = header.last_offset() + 1;
    }
    Ok(())
}

/// Writes both parts to a file opened in append mode, without copying them together.
fn append_all(mut file: &File, a: &[u8], b: &[u8]) -> io::Result<()> {
    let mut done = 0;
    while done < a.len() {
        match file.write_vectored(&[IoSlice::new(&a[done..]), IoSlice::new(b)]) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => done += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    file.write_all(&b[done - a.len()..])
}

/// A log shared between connections, with a way to wait for new records.
pub struct Partition {
    log: Mutex<Log>,
    waiters: Mutex<Vec<Weak<Notify>>>,
    /// Held while finished segments are being removed or replaced.
    upkeep: Mutex<Upkeep>,
    /// Makes compaction give up.
    stop: AtomicBool,
}

#[derive(Default)]
struct Upkeep {
    no_compaction_before: i64,
}

pub struct Fetched {
    pub records: Bytes,
    pub start_offset: i64,
    pub end_offset: i64,
    pub last_stable_offset: i64,
    /// Transactions with data among the records, if only committed data counts.
    pub aborted: Vec<AbortedTransaction>,
}

impl Partition {
    pub fn new(log: Log) -> Self {
        Self {
            log: Mutex::new(log),
            waiters: Mutex::default(),
            upkeep: Mutex::default(),
            stop: AtomicBool::new(false),
        }
    }

    pub fn log(&self) -> MutexGuard<'_, Log> {
        self.log.lock().expect("a thread panicked while holding the log")
    }

    pub fn append(&self, records: &[u8], header: &BatchHeader) -> Result<i64, ResponseError> {
        let offset = self.log().append(records, header)?;
        self.wake();
        Ok(offset)
    }

    /// Ends the producer's transaction in this partition.
    pub fn append_marker(&self, id: i64, epoch: i16, commit: bool, now_ms: i64) -> Result<(), ResponseError> {
        self.log().append_marker(id, epoch, commit, now_ms)?;
        self.wake();
        Ok(())
    }

    fn wake(&self) {
        let waiters = std::mem::take(&mut *self.waiters.lock().expect("waiters lock"));
        waiters.iter().filter_map(Weak::upgrade).for_each(|w| w.notify_one());
    }

    /// Notifies `waiter` once, at the next append.
    pub fn notify_on_append(&self, waiter: &Arc<Notify>) {
        let mut waiters = self.waiters.lock().expect("waiters lock");
        // Idle partitions would otherwise collect every poll that timed out.
        waiters.retain(|w| w.strong_count() > 0);
        waiters.push(Arc::downgrade(waiter));
    }

    /// With `committed`, stops at the first record that may still be aborted.
    pub fn fetch(
        &self,
        offset: i64,
        max_bytes: usize,
        at_least_one: bool,
        committed: bool,
    ) -> Result<Fetched, ResponseError> {
        let (plan, start_offset, end_offset, last_stable_offset) = {
            let log = self.log();
            let plan = log.plan_read(offset, committed)?;
            (plan, log.start_offset(), log.end_offset(), log.last_stable_offset())
        };
        let (mut records, mut aborted) = (Bytes::new(), Vec::new());
        if let Some((plan, candidates)) = plan {
            records = plan.read(max_bytes, at_least_one).map_err(storage_error)?;
            aborted = candidates;
        }
        if !aborted.is_empty() {
            let (mut pos, mut last) = (0, -1);
            while let Some(b) = records.get(pos..).and_then(BatchHeader::parse) {
                last = b.last_offset();
                pos += b.size;
            }
            aborted.retain(|a| a.first_offset <= last);
        }
        Ok(Fetched { records, start_offset, end_offset, last_stable_offset, aborted })
    }

    /// Offset and timestamp of the first record at or after `timestamp`.
    pub fn offset_for_time(&self, timestamp: i64) -> Result<Option<(i64, i64)>, ResponseError> {
        let plans = self.log().plan_time_lookup(timestamp);
        for mut plan in plans {
            // The index entry covers several batches; step through them.
            while plan.pos < plan.end {
                let head = plan.read_at(plan.pos, HEADER_LEN).map_err(storage_error)?;
                let header = BatchHeader::parse(&head).ok_or(ResponseError::KafkaStorageError)?;
                if header.count > 0 && header.max_timestamp >= timestamp {
                    let mut batch = plan.read_at(plan.pos, header.size).map_err(storage_error)?;
                    let records = RecordBatchDecoder::decode(&mut batch)
                        .map_err(|_| ResponseError::CorruptMessage)?
                        .records;
                    if let Some(r) = records.iter().find(|r| r.timestamp >= timestamp) {
                        return Ok(Some((r.offset, r.timestamp)));
                    }
                }
                plan.pos += header.size as u64;
            }
        }
        Ok(None)
    }

    /// Offset and timestamp of the newest record by timestamp.
    pub fn offset_of_max_time(&self) -> Result<Option<(i64, i64)>, ResponseError> {
        let newest = self.log().segments.iter().map(|s| s.max_timestamp).max();
        match newest {
            Some(timestamp) if timestamp >= 0 => self.offset_for_time(timestamp),
            _ => Ok(None),
        }
    }

    fn upkeep(&self) -> MutexGuard<'_, Upkeep> {
        // A panic is no worse than a crash, which may happen at any point.
        self.upkeep.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Makes work in the background end soon.
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }

    /// As `stop`, but returns only once nothing touches the files any more.
    pub fn stop_and_wait(&self) {
        self.stop();
        drop(self.upkeep());
    }

    /// Deletes old segments as the topic's settings ask. Returns how many.
    pub fn apply_retention(&self, settings: &TopicSettings, now_ms: i64) -> io::Result<usize> {
        // Compaction can take long. There will be another chance after it.
        let _upkeep = match self.upkeep.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(e)) => e.into_inner(),
            Err(TryLockError::WouldBlock) => return Ok(0),
        };
        if !settings.delete || self.stop.load(Ordering::Relaxed) {
            return Ok(0);
        }
        let expired = self.log().expire(settings.retention_ms, settings.retention_bytes, now_ms)?;
        for segment in &expired {
            // Oldest first: a crash in between must not leave a gap.
            fs::remove_file(&segment.path)?;
        }
        Ok(expired.len())
    }

    /// Compacts the log if enough has been written since the last time.
    pub fn compact(&self, settings: &TopicSettings, now_ms: i64) -> anyhow::Result<()> {
        let mut upkeep = self.upkeep();
        if now_ms < upkeep.no_compaction_before {
            return Ok(());
        }
        let result = self.compact_with(settings, now_ms, MAX_KEYS);
        if result.is_err() {
            upkeep.no_compaction_before = now_ms + COMPACTION_RETRY_MS;
        }
        result
    }

    /// The caller holds `upkeep`.
    fn compact_with(&self, settings: &TopicSettings, now_ms: i64, max_keys: usize) -> anyhow::Result<()> {
        let (dir, before) = {
            let log = self.log();
            (log.dir.clone(), log.compaction)
        };
        let Some(plan) = self.log().plan_compaction(settings, now_ms) else { return Ok(()) };
        let newest = Newest::find(&plan.sources, plan.from, plan.to, &plan.aborted, max_keys, &self.stop)?;
        let rules = Rules {
            newest: &newest,
            now_ms,
            delete_retention_ms: settings.delete_retention_ms,
            last_batches: &plan.last_batches,
            aborted: &plan.aborted,
            clean_until: before.clean_until,
        };
        // Must be on disk before the first gap is.
        let during = Compaction { gaps_until: before.gaps_until.max(plan.to), ..before };
        save_compaction(&dir, during)?;
        self.log().compaction = during;

        let count = plan.sources.partition_point(|s| s.base_offset < newest.end);
        let sources = &plan.sources[..count];
        let mut from = 0;
        while from < count {
            // Neighbours that fit into one segment become one.
            let mut size = sources[from].size;
            let mut to = from + 1;
            while to < count
                && size + sources[to].size <= plan.segment_bytes
                && sources[to].base_offset - sources[from].base_offset < i64::from(i32::MAX)
            {
                size += sources[to].size;
                to += 1;
            }
            let end = plan.sources.get(to).map_or(plan.to, |s| s.base_offset);
            self.compact_group(&dir, &sources[from..to], end, &rules)?;
            from = to;
        }
        let after = Compaction { clean_until: newest.end, ..during };
        save_compaction(&dir, after)?;
        {
            let mut log = self.log();
            log.compaction = after;
            // The next pass may remove their markers. Without those, a consumer
            // would skip everything the producer has written since.
            log.producers.prune_aborted(after.clean_until);
        }
        let old: u64 = sources.iter().map(|s| s.size).sum();
        let log = self.log();
        let new: u64 = log.segments.iter().filter(|s| s.base_offset < newest.end).map(|s| s.size).sum();
        info!("{}: compacted offsets below {} from {old} to {new} bytes", dir.display(), newest.end);
        Ok(())
    }

    /// Replaces `sources`, which reach up to offset `end`, by one new segment.
    fn compact_group(&self, dir: &Path, sources: &[Source], end: i64, rules: &Rules) -> anyhow::Result<()> {
        let base_offset = sources[0].base_offset;
        let cleaned = dir.join(format!("{base_offset:020}.cleaned"));
        let result = (|| {
            let file = OpenOptions::new().read(true).append(true).create_new(true).open(&cleaned)?;
            let mut segment = Segment::new(segment_path(dir, base_offset), file, base_offset);
            let file = Arc::clone(&segment.file);
            let changed = compact::rewrite(sources, &file, rules, &self.stop, |b| segment.push(b))?;
            if !changed && sources.len() == 1 {
                fs::remove_file(&cleaned)?;
                return Ok(());
            }
            // Retention goes by this if no records are left.
            let newest = fs::metadata(&sources[sources.len() - 1].path)?.modified()?;
            file.set_modified(newest)?;
            file.sync_all()?;
            if self.stop.load(Ordering::Relaxed) {
                return Err(Stopped.into());
            }
            let swap = swap_path(dir, base_offset, end);
            fs::rename(&cleaned, &swap)?;
            File::open(dir)?.sync_all()?;
            finish_swap(dir, &swap, base_offset, end).inspect_err(|_| {
                // A restart would complete it, whatever has been written since.
                error!("{}: taking the partition offline", dir.display());
                self.log().failed = true;
            })?;
            self.log().replace(segment, end);
            anyhow::Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&cleaned);
        }
        result
    }
}

fn storage_error(e: io::Error) -> ResponseError {
    error!("reading log: {e}");
    ResponseError::KafkaStorageError
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::validate;
    use bytes::BytesMut;
    use kafka_protocol::indexmap::IndexMap;
    use kafka_protocol::records::{
        Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
    };

    fn limits(segment_bytes: u64) -> Limits {
        Limits { segment_bytes, segment_ms: i64::MAX }
    }

    fn batch(values: &[&str], timestamp: i64, producer: Option<(i64, i16, i32)>) -> Bytes {
        let (producer_id, producer_epoch, sequence) = producer.unwrap_or((-1, -1, -1));
        let records: Vec<Record> = values
            .iter()
            .enumerate()
            .map(|(i, v)| Record {
                transactional: false,
                control: false,
                delete_horizon: false,
                partition_leader_epoch: -1,
                producer_id,
                producer_epoch,
                timestamp_type: TimestampType::Creation,
                offset: i as i64,
                // Must advance with the offset, or the encoder starts a new batch.
                sequence: sequence.wrapping_add(i as i32),
                timestamp: timestamp + i as i64,
                key: None,
                value: Some(Bytes::copy_from_slice(v.as_bytes())),
                headers: IndexMap::new(),
            })
            .collect();
        let mut buf = BytesMut::new();
        let options = RecordEncodeOptions { version: 2, compression: Compression::None };
        RecordBatchEncoder::encode(&mut buf, &records, &options).unwrap();
        buf.freeze()
    }

    fn append(p: &Partition, b: &Bytes) -> Result<i64, ResponseError> {
        p.append(b, &validate(b, usize::MAX, i64::MAX / 2)?)
    }

    fn values(mut records: Bytes) -> Vec<(i64, String)> {
        let sets = RecordBatchDecoder::decode_all(&mut records).unwrap();
        sets.into_iter()
            .flat_map(|s| s.records)
            .map(|r| (r.offset, String::from_utf8(r.value.unwrap().to_vec()).unwrap()))
            .collect()
    }

    fn segment_files(dir: &Path) -> Vec<PathBuf> {
        let mut files: Vec<_> = fs::read_dir(dir).unwrap().map(|e| e.unwrap().path()).collect();
        files.sort();
        files
    }

    /// 100 batches of 3 records over several segments.
    fn filled(dir: &Path) -> Partition {
        let p = Partition::new(Log::create(dir, limits(2000)).unwrap());
        for i in 0..100 {
            let v = format!("v{i}");
            assert_eq!(append(&p, &batch(&[&v, &v, &v], 1000 + i * 10, None)).unwrap(), i * 3);
        }
        p
    }

    #[test]
    fn every_offset_is_readable_before_and_after_reopen() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("0");
        let p = filled(&dir);
        assert!(segment_files(&dir).len() > 3);
        let check = |p: &Partition| {
            for offset in 0..300 {
                let got = values(p.fetch(offset, 1, true, false).unwrap().records);
                assert!(got.iter().any(|(o, v)| *o == offset && *v == format!("v{}", offset / 3)));
            }
            assert!(p.fetch(300, 100, true, false).unwrap().records.is_empty());
            assert_eq!(p.fetch(301, 100, true, false).err(), Some(ResponseError::OffsetOutOfRange));
            assert_eq!(p.fetch(-1, 100, true, false).err(), Some(ResponseError::OffsetOutOfRange));
        };
        check(&p);
        drop(p);
        let p = Partition::new(Log::open(&dir, limits(2000)).unwrap());
        check(&p);
        assert_eq!(append(&p, &batch(&["next"], 5000, None)).unwrap(), 300);
    }

    #[test]
    fn fetch_honours_size_limit() {
        let tmp = tempfile::tempdir().unwrap();
        let p = Partition::new(Log::create(&tmp.path().join("0"), limits(1 << 20)).unwrap());
        let b = batch(&["x"], 1, None);
        for _ in 0..10 {
            append(&p, &b).unwrap();
        }
        let len = |max, one| p.fetch(0, max, one, false).unwrap().records.len();
        assert_eq!(len(b.len() * 3 + 1, false), b.len() * 3);
        assert_eq!(len(1, false), 0);
        assert_eq!(len(1, true), b.len());
        // A first batch bigger than the whole chunk that was read.
        let big = "y".repeat(100_000);
        append(&p, &batch(&[&big], 1, None)).unwrap();
        assert_eq!(values(p.fetch(10, 1, true, false).unwrap().records), [(10, big)]);
    }

    #[test]
    fn finds_offsets_by_time() {
        let tmp = tempfile::tempdir().unwrap();
        let p = filled(&tmp.path().join("0"));
        assert_eq!(p.offset_for_time(0).unwrap(), Some((0, 1000)));
        assert_eq!(p.offset_for_time(1501).unwrap(), Some((151, 1501)));
        assert_eq!(p.offset_for_time(1503).unwrap(), Some((153, 1510)));
        assert_eq!(p.offset_for_time(9999).unwrap(), None);
        assert_eq!(p.offset_of_max_time().unwrap(), Some((299, 1992)));
    }

    #[test]
    fn recovery_drops_only_the_damaged_tail() {
        for damage in ["truncate", "flip", "garbage"] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path().join("0");
            drop(filled(&dir));
            let last = segment_files(&dir).pop().unwrap();
            let mut data = fs::read(&last).unwrap();
            let len = data.len();
            let expected = match damage {
                "truncate" => {
                    data.truncate(len - 5);
                    297
                }
                "flip" => {
                    data[len - 3] ^= 1;
                    297
                }
                _ => {
                    data.extend_from_slice(&[0; 100]);
                    300
                }
            };
            fs::write(&last, data).unwrap();
            let p = Partition::new(Log::open(&dir, limits(2000)).unwrap());
            assert_eq!(p.log().end_offset(), expected, "{damage}");
            assert_eq!(append(&p, &batch(&["new"], 1, None)).unwrap(), expected);
            assert_eq!(values(p.fetch(expected, 1, true, false).unwrap().records)[0].1, "new");
        }
    }

    #[test]
    fn damage_before_the_last_segment_drops_later_ones_or_refuses() {
        let damage = |from_end: usize| {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path().join("0");
            drop(filled(&dir));
            let files = segment_files(&dir);
            let target = &files[files.len() - from_end];
            let mut data = fs::read(target).unwrap();
            data.truncate(data.len() - 1);
            fs::write(target, data).unwrap();
            let opened = Log::open(&dir, limits(2000)).map(|l| l.end_offset());
            (opened, segment_files(&dir).len(), files.len())
        };
        let (opened, left, total) = damage(2);
        assert!(opened.unwrap() < 300);
        assert_eq!(left, total - 1);
        // Already fsynced, so this is not a crash: keep the evidence.
        let (opened, left, total) = damage(3);
        assert!(opened.is_err());
        assert_eq!(left, total);
    }

    #[test]
    fn idempotent_retries_are_stored_once() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("0");
        let mut p = Partition::new(Log::create(&dir, limits(1 << 20)).unwrap());
        let first = batch(&["a", "b"], 1, Some((7, 0, 0)));
        let second = batch(&["c"], 1, Some((7, 0, 2)));
        assert_eq!(append(&p, &first).unwrap(), 0);
        assert_eq!(append(&p, &second).unwrap(), 2);
        for _ in 0..2 {
            assert_eq!(append(&p, &first).unwrap(), 0);
            assert_eq!(append(&p, &second).unwrap(), 2);
            assert_eq!(p.log().end_offset(), 3);
            let gap = batch(&["z"], 1, Some((7, 0, 9)));
            assert_eq!(append(&p, &gap), Err(ResponseError::OutOfOrderSequenceNumber));
            // The second round runs on state rebuilt from disk.
            drop(p);
            p = Partition::new(Log::open(&dir, limits(1 << 20)).unwrap());
        }
        assert_eq!(append(&p, &batch(&["d"], 1, Some((7, 1, 0)))).unwrap(), 3);
        assert_eq!(append(&p, &batch(&["e"], 1, Some((7, 0, 3)))), Err(ResponseError::InvalidProducerEpoch));
    }

    #[test]
    fn sequence_numbers_wrap() {
        let tmp = tempfile::tempdir().unwrap();
        let p = Partition::new(Log::create(&tmp.path().join("0"), limits(1 << 20)).unwrap());
        append(&p, &batch(&["a"], 1, Some((7, 0, i32::MAX)))).unwrap();
        assert_eq!(append(&p, &batch(&["b"], 1, Some((7, 0, 0)))).unwrap(), 1);
    }

    #[test]
    fn invalid_batches_are_rejected() {
        let good = batch(&["a"], 1, None);
        let check = |b: &[u8]| validate(b, 1000, 1).err();
        assert_eq!(check(&good), None);
        assert_eq!(check(&good[..good.len() - 1]), Some(ResponseError::CorruptMessage));
        assert_eq!(check(&[&good[..], &good[..]].concat()), Some(ResponseError::InvalidRecord));
        let mut flipped = good.to_vec();
        *flipped.last_mut().unwrap() ^= 1;
        assert_eq!(check(&flipped), Some(ResponseError::CorruptMessage));
        assert_eq!(validate(&good, 10, 1).err(), Some(ResponseError::MessageTooLarge));
        assert_eq!(check(&batch(&["a"], 9_999_999, None)), Some(ResponseError::InvalidTimestamp));
        assert_eq!(check(&[]), Some(ResponseError::CorruptMessage));
    }

    /// One batch of (key, value) records; no value makes a tombstone.
    fn keyed(
        records: &[(&str, Option<&str>)],
        timestamp: i64,
        producer: (i64, i32),
        compression: Compression,
    ) -> Bytes {
        let records: Vec<Record> = records
            .iter()
            .enumerate()
            .map(|(i, (key, value))| Record {
                transactional: false,
                control: false,
                delete_horizon: false,
                partition_leader_epoch: -1,
                producer_id: producer.0,
                producer_epoch: if producer.0 < 0 { -1 } else { 0 },
                timestamp_type: TimestampType::Creation,
                offset: i as i64,
                sequence: producer.1 + i as i32,
                timestamp: timestamp + i as i64,
                key: Some(Bytes::copy_from_slice(key.as_bytes())),
                value: value.map(|v| Bytes::copy_from_slice(v.as_bytes())),
                headers: IndexMap::new(),
            })
            .collect();
        let mut buf = BytesMut::new();
        RecordBatchEncoder::encode(&mut buf, &records, &RecordEncodeOptions { version: 2, compression })
            .unwrap();
        buf.freeze()
    }

    const NO_PRODUCER: (i64, i32) = (-1, -1);

    type Row = (i64, i64, String, Option<String>);

    /// Offset, timestamp, key and value of everything, read as a consumer would.
    fn rows(p: &Partition) -> Vec<Row> {
        let text = |b: Bytes| String::from_utf8(b.to_vec()).unwrap();
        let mut rows = Vec::new();
        let mut offset = p.log().start_offset();
        loop {
            let mut data = p.fetch(offset, 500, true, false).unwrap().records;
            let Some(first) = BatchHeader::parse(&data) else { return rows };
            assert!(first.last_offset() >= offset);
            while let Some(header) = BatchHeader::parse(&data) {
                let mut batch = data.split_to(header.size);
                assert!(header.crc_matches(&batch));
                let set = RecordBatchDecoder::decode(&mut batch).unwrap();
                for r in set.records.into_iter().filter(|r| r.offset >= offset) {
                    rows.push((r.offset, r.timestamp, text(r.key.unwrap()), r.value.map(text)));
                }
                offset = header.last_offset() + 1;
            }
        }
    }

    fn bounds(p: &Partition) -> (i64, i64) {
        let log = p.log();
        (log.start_offset(), log.end_offset())
    }

    fn compacting() -> TopicSettings {
        TopicSettings { compact: true, delete: false, min_cleanable_dirty_ratio: 0.0, ..Default::default() }
    }

    fn copy_dir(from: &Path, to: &Path) {
        fs::create_dir(to).unwrap();
        for file in segment_files(from) {
            fs::copy(&file, to.join(file.file_name().unwrap())).unwrap();
        }
    }

    /// 200 batches from two producers and every codec, over few keys.
    fn filled_with_keys(dir: &Path) -> Partition {
        use Compression::*;
        let p = Partition::new(Log::create(dir, limits(3000)).unwrap());
        for i in 0..200 {
            let codec = [None, Gzip, Snappy, Lz4, Zstd][i % 5];
            let keys = [format!("k{}", i * 7 % 23), format!("k{}", i * 5 % 11), format!("rare{}", i / 50)];
            let value = format!("v{i}");
            let records: Vec<_> = keys.iter().map(|k| (k.as_str(), Some(value.as_str()))).collect();
            let producer = (i as i64 % 2, i as i32 / 2 * 3);
            append(&p, &keyed(&records, 1000 + i as i64 * 10, producer, codec)).unwrap();
        }
        p
    }

    /// What should be left of `all` once everything below `end` is compacted.
    fn newest_per_key(all: &[Row], end: i64) -> Vec<Row> {
        let mut newest = HashMap::new();
        for r in all.iter().filter(|r| r.0 < end) {
            newest.insert(r.2.clone(), r.0);
        }
        all.iter().filter(|r| r.0 >= end || newest[&r.2] == r.0).cloned().collect()
    }

    #[test]
    fn compaction_keeps_the_newest_record_of_each_key() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("0");
        let p = filled_with_keys(&dir);
        let all = rows(&p);
        assert_eq!(all.len(), 600);
        let (files, active) = (segment_files(&dir).len(), p.log().active().base_offset);
        assert!(files > 5);
        p.compact(&compacting(), 5000).unwrap();
        let expected = newest_per_key(&all, active);
        assert!(expected.len() < 100);

        let check = |p: &Partition| {
            assert_eq!(rows(p), expected);
            assert_eq!(bounds(p), (0, 600));
            // From an offset that is gone, reading goes on with the next that is not.
            for offset in 0..600 {
                let next = expected.iter().find(|r| r.0 >= offset).unwrap();
                let mut from = offset;
                let found = loop {
                    let mut data = p.fetch(from, 1, true, false).unwrap().records;
                    let last = BatchHeader::parse(&data).unwrap().last_offset();
                    let set = RecordBatchDecoder::decode(&mut data).unwrap();
                    if let Some(r) = set.records.iter().find(|r| r.offset >= offset) {
                        break r.offset;
                    }
                    from = last + 1;
                };
                assert_eq!(found, next.0);
            }
            for time in (990..3000).step_by(7) {
                let next = expected.iter().find(|r| r.1 >= time).map(|r| (r.0, r.1));
                assert_eq!(p.offset_for_time(time).unwrap(), next);
            }
        };
        check(&p);
        drop(p);
        let p = Partition::new(Log::open(&dir, limits(3000)).unwrap());
        check(&p);
        // Nothing new, nothing to do.
        assert!(p.log().plan_compaction(&compacting(), 5000).is_none());
        for i in 0..60 {
            append(&p, &keyed(&[("k1", Some("new"))], 5000 + i, NO_PRODUCER, Compression::None)).unwrap();
        }
        let (all, active) = (rows(&p), p.log().active().base_offset);
        assert!(active > 600);
        p.compact(&compacting(), 6000).unwrap();
        assert_eq!(rows(&p), newest_per_key(&all, active));
        // What the first pass left is small enough to share segments now.
        assert!(p.log().segments.len() <= files / 2);
    }

    #[test]
    fn many_keys_are_compacted_in_several_passes() {
        let tmp = tempfile::tempdir().unwrap();
        let p = filled_with_keys(&tmp.path().join("0"));
        let (all, active) = (rows(&p), p.log().active().base_offset);
        let mut passes = 0;
        while p.log().compaction.clean_until < active {
            p.compact_with(&compacting(), 5000, 10).unwrap();
            passes += 1;
            assert!(passes < 1000);
        }
        assert!(passes > 3);
        assert_eq!(rows(&p), newest_per_key(&all, active));
    }

    #[test]
    fn producers_can_go_on_after_compaction_removed_their_records() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("0");
        let p = Partition::new(Log::create(&dir, limits(400)).unwrap());
        let send = |p: &Partition, key: &str, producer| {
            append(p, &keyed(&[(key, Some("x"))], 1000, producer, Compression::Gzip))
        };
        for sequence in 0..5 {
            send(&p, &format!("k{}", sequence % 4), (7, sequence)).unwrap();
        }
        for i in 0..20 {
            send(&p, &format!("k{}", i % 4), NO_PRODUCER).unwrap();
        }
        p.compact(&compacting(), 5000).unwrap();
        drop(p);
        let p = Partition::new(Log::open(&dir, limits(400)).unwrap());
        assert!(rows(&p).iter().all(|r| r.0 > 4));
        assert_eq!(send(&p, "k0", (7, 4)).unwrap(), 4, "a retry of the last batch");
        assert_eq!(send(&p, "k0", (7, 9)), Err(ResponseError::OutOfOrderSequenceNumber));
        assert_eq!(send(&p, "k0", (7, 5)).unwrap(), 25);
    }

    #[test]
    fn tombstones_go_once_consumers_had_time_to_see_them() {
        let tmp = tempfile::tempdir().unwrap();
        let p = Partition::new(Log::create(&tmp.path().join("0"), limits(1)).unwrap());
        let settings = TopicSettings { delete_retention_ms: 100, ..compacting() };
        let write = |records: &[(&str, Option<&str>)]| {
            append(&p, &keyed(records, 1000, NO_PRODUCER, Compression::Zstd)).unwrap();
        };
        let left = || rows(&p).into_iter().map(|r| (r.0, r.1, r.2, r.3.is_some())).collect::<Vec<_>>();
        let row = |offset, timestamp, key: &str, value| (offset, timestamp, key.to_owned(), value);
        write(&[("a", Some("1")), ("b", Some("1"))]);
        write(&[("c", Some("1")), ("a", None)]);
        write(&[("d", Some("1"))]);
        p.compact(&settings, 5000).unwrap();
        let all = [row(1, 1001, "b", true), row(2, 1000, "c", true), row(3, 1001, "a", false)];
        assert_eq!(left()[..3], all);
        write(&[("e", Some("1"))]);
        p.compact(&settings, 5099).unwrap();
        assert_eq!(left()[..3], all, "too early");
        write(&[("f", Some("1"))]);
        p.compact(&settings, 5100).unwrap();
        assert_eq!(left()[..3], [all[0].clone(), all[1].clone(), row(4, 1000, "d", true)]);
    }

    #[test]
    fn compaction_waits_until_it_is_worth_it_or_overdue() {
        let tmp = tempfile::tempdir().unwrap();
        let p = Partition::new(Log::create(&tmp.path().join("0"), limits(1)).unwrap());
        let write = |i: i64| {
            let key = format!("k{i:02}");
            append(&p, &keyed(&[(&key, Some("x"))], i * 1000, NO_PRODUCER, Compression::None)).unwrap();
        };
        let due = |s: &TopicSettings, now| p.log().plan_compaction(s, now).map(|plan| plan.to);
        let half = TopicSettings { min_cleanable_dirty_ratio: 0.5, ..compacting() };
        write(1);
        assert_eq!(due(&half, 9000), None, "only an active segment");
        (2..=9).for_each(write);
        assert_eq!(due(&half, 9000), Some(8));
        assert_eq!(due(&TopicSettings { min_compaction_lag_ms: 4000, ..half.clone() }, 9000), Some(5));
        p.compact(&half, 9000).unwrap();
        (10..=17).for_each(write);
        assert_eq!(due(&half, 17_000), None, "exactly half is dirty");
        assert_eq!(due(&TopicSettings { max_compaction_lag_ms: 8000, ..half.clone() }, 17_000), None);
        assert_eq!(due(&TopicSettings { max_compaction_lag_ms: 7999, ..half.clone() }, 17_000), Some(16));
        write(18);
        assert_eq!(due(&half, 17_000), Some(17));
    }

    #[test]
    fn a_crash_at_any_point_of_compaction_is_repaired() {
        let tmp = tempfile::tempdir().unwrap();
        let (old, new) = (tmp.path().join("old"), tmp.path().join("new"));
        let p = filled_with_keys(&old);
        let before = rows(&p);
        copy_dir(&old, &new);
        let p = Partition::new(Log::open(&new, limits(1 << 20)).unwrap());
        let active = p.log().active().base_offset;
        p.compact(&compacting(), 5000).unwrap();
        let after = rows(&p);
        assert_eq!(segment_files(&new).len(), 3, "one segment, the active one and the state");
        assert_ne!(before, after);

        let first = segment_path(&new, 0);
        let old_segments = segment_files(&old).len() - 1;
        let crash = |name: &str, prepare: &dyn Fn(&Path), expected: &[Row]| {
            let dir = tmp.path().join(name);
            copy_dir(&old, &dir);
            fs::copy(new.join(COMPACTION_FILE), dir.join(COMPACTION_FILE)).unwrap();
            prepare(&dir);
            // Twice, as recovery must leave nothing behind that breaks the next one.
            for _ in 0..2 {
                let p = Partition::new(Log::open(&dir, limits(3000)).unwrap());
                assert_eq!(rows(&p), expected, "{name}");
                assert_eq!(p.log().end_offset(), 600);
            }
            let odd = segment_files(&dir)
                .into_iter()
                .filter(|f| f.extension().is_none_or(|e| e != "log") && !f.ends_with(COMPACTION_FILE));
            assert_eq!(odd.count(), 0);
        };
        crash(
            "while-writing",
            &|dir| {
                let half = fs::read(&first).unwrap();
                fs::write(dir.join(format!("{:020}.cleaned", 0)), &half[..half.len() / 2]).unwrap();
            },
            &before,
        );
        for removed in 0..old_segments {
            crash(
                &format!("swap-{removed}"),
                &|dir| {
                    fs::copy(&first, swap_path(dir, 0, active)).unwrap();
                    for file in segment_files(dir)
                        .into_iter()
                        .filter(|f| segment_offset(f).is_some())
                        .skip(1)
                        .take(removed)
                    {
                        fs::remove_file(file).unwrap();
                    }
                },
                &after,
            );
        }
    }

    #[test]
    fn a_missing_segment_is_noticed_even_after_compaction() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("0");
        let p = filled_with_keys(&dir);
        p.compact(&compacting(), 5000).unwrap();
        for i in 0..100 {
            append(&p, &keyed(&[("k", Some("x"))], 5000 + i, NO_PRODUCER, Compression::None)).unwrap();
        }
        let first_new = p.log().compaction.gaps_until;
        drop(p);
        let files = segment_files(&dir);
        let victim =
            files.iter().filter(|f| segment_offset(f).is_some_and(|o| o > first_new)).nth(1).unwrap();
        fs::remove_file(victim).unwrap();
        assert!(Log::open(&dir, limits(3000)).is_err());
    }

    #[test]
    fn damaged_logs_are_not_compacted() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("0");
        let p = filled_with_keys(&dir);
        let file = segment_files(&dir)[1].clone();
        let mut data = fs::read(&file).unwrap();
        *data.last_mut().unwrap() ^= 1;
        fs::write(&file, &data).unwrap();
        let files = segment_files(&dir);
        assert!(p.compact(&compacting(), 5000).is_err());
        assert_eq!(segment_files(&dir), files);
        // It is not tried again right away.
        assert!(p.compact(&compacting(), 5001).is_ok());
        assert!(p.compact(&compacting(), 5000 + COMPACTION_RETRY_MS).is_err());
    }

    #[test]
    fn retention_deletes_whole_segments_by_age_or_size() {
        let settings = |retention_ms, retention_bytes| TopicSettings {
            retention_ms,
            retention_bytes,
            ..Default::default()
        };
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("0");
        let p = filled(&dir); // Timestamps 1000 to 1992.
        assert_eq!(p.apply_retention(&settings(-1, -1), i64::MAX).unwrap(), 0);
        assert_eq!(p.apply_retention(&settings(1000, -1), 2000).unwrap(), 0);
        let never = TopicSettings { delete: false, ..settings(1, 1) };
        assert_eq!(p.apply_retention(&never, 9000).unwrap(), 0);

        let (reader, _) = p.log().plan_read(0, false).unwrap().unwrap();
        let newest: Vec<_> = p.log().segments.iter().map(|s| s.max_timestamp).collect();
        // The second segment's newest record is just within the limit.
        assert_eq!(p.apply_retention(&settings(1000, -1), newest[1] + 1000).unwrap(), 1);
        assert_eq!(values(reader.read(1, true).unwrap())[0].0, 0, "a reader that had already started");
        let start = p.log().start_offset();
        assert!(start > 0);
        assert_eq!(p.fetch(0, 1, true, false).err(), Some(ResponseError::OffsetOutOfRange));
        assert_eq!(values(p.fetch(start, 1, true, false).unwrap().records)[0].0, start);

        let total = |p: &Partition| p.log().segments.iter().map(|s| s.size).sum::<u64>();
        assert!(total(&p) > 4000);
        assert!(p.apply_retention(&settings(-1, 4000), 0).unwrap() > 0);
        assert!((4000..6000).contains(&total(&p)));
        let (start, files) = (p.log().start_offset(), segment_files(&dir).len());
        assert_eq!(files, p.log().segments.len());
        drop(p);

        let p = Partition::new(Log::open(&dir, limits(2000)).unwrap());
        assert_eq!(bounds(&p), (start, 300));
        // Everything is too old, but offsets must not start over.
        assert_eq!(p.apply_retention(&settings(1000, -1), 9000).unwrap(), files);
        assert_eq!(p.apply_retention(&settings(1000, -1), 9000).unwrap(), 0);
        drop(p);
        let p = Partition::new(Log::open(&dir, limits(2000)).unwrap());
        assert_eq!(bounds(&p), (300, 300));
        assert_eq!(append(&p, &batch(&["next"], 9000, None)).unwrap(), 300);
    }

    #[test]
    fn segments_are_finished_by_age() {
        let tmp = tempfile::tempdir().unwrap();
        let limits = Limits { segment_bytes: 1 << 20, segment_ms: 100 };
        let p = Partition::new(Log::create(&tmp.path().join("0"), limits).unwrap());
        for (timestamp, segments) in [(1000, 1), (1100, 1), (1101, 2), (1150, 2), (1202, 3)] {
            append(&p, &batch(&["x"], timestamp, None)).unwrap();
            assert_eq!(p.log().segments.len(), segments, "at {timestamp}");
        }
    }

    /// Marks a batch as part of a transaction, in the given epoch.
    fn transactional(b: &Bytes, epoch: i16) -> Bytes {
        let mut b = b.to_vec();
        b[22] |= 0x10;
        b[51..53].copy_from_slice(&epoch.to_be_bytes());
        let crc = crc32c::crc32c(&b[21..]);
        b[17..21].copy_from_slice(&crc.to_be_bytes());
        b.into()
    }

    /// Reads as a consumer of committed data does. Returns the end as well.
    fn committed_rows(p: &Partition, mut offset: i64) -> (Vec<(i64, String, Option<String>)>, i64) {
        let text = |b: Bytes| String::from_utf8(b.to_vec()).unwrap();
        let mut rows = Vec::new();
        loop {
            let f = p.fetch(offset, 300, true, true).unwrap();
            let mut data = f.records;
            if data.is_empty() {
                return (rows, f.last_stable_offset);
            }
            let mut aborted = std::collections::HashSet::new();
            // As the Java client does it: each is taken once, when its start is reached.
            let mut listed: Vec<_> = f.aborted.iter().map(|a| (a.first_offset, a.producer_id)).collect();
            listed.sort_unstable_by(|a, b| b.cmp(a));
            while let Some(header) = BatchHeader::parse(&data) {
                let mut batch = data.split_to(header.size);
                assert!(header.base_offset < f.last_stable_offset);
                while let Some((_, id)) = listed.pop_if(|a| a.0 <= header.last_offset()) {
                    aborted.insert(id);
                }
                if header.is_control() {
                    if header.commits(&batch) == Some(false) {
                        aborted.remove(&header.producer_id);
                    }
                } else if !(header.is_transactional() && aborted.contains(&header.producer_id)) {
                    for r in RecordBatchDecoder::decode(&mut batch).unwrap().records {
                        if r.offset >= offset {
                            rows.push((r.offset, text(r.key.unwrap()), r.value.map(text)));
                        }
                    }
                }
                offset = header.last_offset() + 1;
            }
        }
    }

    #[test]
    fn open_and_aborted_transactions_are_hidden() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("0");
        let p = Partition::new(Log::create(&dir, limits(200)).unwrap());
        let send = |p: &Partition, id, epoch, sequence, value| {
            let b = keyed(&[("k", Some(value))], 1000, (id, sequence), Compression::None);
            append(p, &transactional(&b, epoch))
        };
        send(&p, 1, 0, 0, "a1").unwrap();
        send(&p, 2, 0, 0, "b1").unwrap();
        send(&p, 1, 0, 1, "a2").unwrap();
        let plain = keyed(&[("k", Some("plain"))], 1000, (1, 2), Compression::None);
        assert_eq!(append(&p, &plain), Err(ResponseError::InvalidTxnState));
        p.append_marker(2, 1, true, 1000).unwrap();
        let seen = |p: &Partition| {
            let start = p.log().start_offset();
            let (rows, end) = committed_rows(p, start);
            (rows.into_iter().map(|r| r.2.unwrap()).collect::<Vec<_>>(), end)
        };
        assert_eq!(seen(&p), (vec![], 0));
        p.append_marker(1, 1, false, 1000).unwrap();
        assert_eq!(send(&p, 1, 0, 2, "late"), Err(ResponseError::InvalidProducerEpoch));
        send(&p, 1, 1, 0, "a3").unwrap();
        append(&p, &keyed(&[("k", Some("after"))], 1000, NO_PRODUCER, Compression::None)).unwrap();
        assert_eq!(seen(&p), (vec!["b1".to_owned()], 5));
        let producers = |p: &Partition| {
            let mut all = p.log().producers();
            all.sort_by_key(|p| p.id);
            all
        };
        let before = producers(&p);
        assert_eq!((before[0].epoch, before[0].last_sequence, before[0].open_from), (1, 0, Some(5)));
        assert_eq!((before[1].epoch, before[1].last_sequence, before[1].open_from), (1, -1, None));
        drop(p);

        let p = Partition::new(Log::open(&dir, limits(200)).unwrap());
        assert_eq!(producers(&p), before);
        assert_eq!(seen(&p), (vec!["b1".to_owned()], 5));
        assert!(p.log().has_open_transaction(1));
        assert!(!p.log().has_open_transaction(2));
        p.append_marker(1, 2, true, 1000).unwrap();
        assert_eq!(seen(&p), (["b1", "a3", "after"].map(str::to_owned).to_vec(), 8));

        // Retention forgets what it has removed.
        let settings = TopicSettings { retention_ms: 10, ..Default::default() };
        p.apply_retention(&settings, 5000).unwrap();
        assert_eq!(bounds(&p), (8, 8));
        assert!(p.log().producers.aborted.is_empty());
    }

    /// Random transactions of several producers, compacted and reopened at random
    /// points. What consumers see is compared with a simple model.
    #[test]
    fn compaction_keeps_what_was_committed() {
        std::thread::scope(|scope| {
            for thread in 0..6 {
                scope.spawn(move || (1..=60).skip(thread).step_by(6).for_each(random_transactions));
            }
        });
    }

    fn random_transactions(seed: u64) {
        {
            let mut state = seed;
            let mut random = |n: u64| {
                state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                (state >> 33) % n
            };
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path().join("0");
            let mut p = Partition::new(Log::create(&dir, limits(600)).unwrap());
            let settings = TopicSettings { delete_retention_ms: 50, ..compacting() };
            // Epoch, next sequence and undecided records of every producer.
            let mut producers = vec![(0_i16, 0_i32, Vec::new()); 3];
            let mut committed = std::collections::BTreeMap::new();
            let mut passes = 0;
            for step in 0..400_i64 {
                let now = 1000 + step * 10;
                let id = random(3) as usize;
                match random(20) {
                    0..12 => {
                        let (epoch, sequence, open) = &mut producers[id];
                        let (key, value) = (format!("k{}", random(6)), format!("v{step}"));
                        let value = (random(6) > 0).then_some(value);
                        let b = keyed(
                            &[(&key, value.as_deref())],
                            now,
                            (id as i64, *sequence),
                            Compression::None,
                        );
                        let offset = append(&p, &transactional(&b, *epoch)).unwrap();
                        *sequence += 1;
                        open.push((offset, (key, value)));
                    }
                    12..17 => {
                        let (epoch, sequence, open) = &mut producers[id];
                        let commit = random(2) == 0;
                        *epoch += 1;
                        *sequence = 0;
                        p.append_marker(id as i64, *epoch, commit, now).unwrap();
                        let ended = std::mem::take(open);
                        committed.extend(ended.into_iter().filter(|_| commit));
                    }
                    17 | 18 => {
                        let max_keys = 1 + random(6) as usize;
                        let before = p.log().compaction;
                        p.compact_with(&settings, now, max_keys).unwrap();
                        passes += i32::from(p.log().compaction != before);
                    }
                    _ => {
                        drop(p);
                        p = Partition::new(Log::open(&dir, limits(600)).unwrap());
                    }
                }
                let stable = p.log().last_stable_offset();
                let open = producers.iter().filter_map(|p| Some(p.2.first()?.0)).min();
                assert_eq!(stable, open.unwrap_or(p.log().end_offset()), "seed {seed} step {step}");
                let from = if step % 2 == 0 { 0 } else { random(stable as u64 + 1) as i64 };
                let (rows, end) = committed_rows(&p, from);
                assert_eq!(end, stable);
                let mut newest = HashMap::new();
                for (offset, (key, value)) in committed.range(from..stable) {
                    newest.insert(key.clone(), (*offset, value.clone()));
                }
                for (offset, key, value) in &rows {
                    assert_eq!(
                        committed.get(offset),
                        Some(&(key.clone(), value.clone())),
                        "seed {seed} step {step}"
                    );
                    if newest.get(key).is_some_and(|n| n.0 == *offset) {
                        newest.remove(key);
                    }
                }
                let lost: Vec<_> = newest.iter().filter(|n| n.1.1.is_some()).collect();
                assert!(lost.is_empty(), "seed {seed} step {step}: lost {lost:?}");
            }
            assert!(passes > 3, "seed {seed}: {passes} passes");
            // Once all is settled and old enough, no aborted record or old marker is left.
            for (id, producer) in producers.iter().enumerate() {
                p.append_marker(id as i64, producer.0 + 1, false, 10_000).unwrap();
            }
            for i in 0..4 {
                for _ in 0..10 {
                    let b = keyed(&[("end", Some("x"))], 10_000 + i * 1000, NO_PRODUCER, Compression::None);
                    append(&p, &b).unwrap();
                }
                p.compact(&settings, 10_000 + i * 1000).unwrap();
            }
            let clean = p.log().compaction.clean_until;
            let mut offset = 0;
            while offset < clean {
                let data = p.fetch(offset, 1, true, false).unwrap().records;
                let header = BatchHeader::parse(&data).unwrap();
                assert!(!header.is_control() || header.base_offset >= clean, "seed {seed}");
                offset = header.last_offset() + 1;
            }
        }
    }
}

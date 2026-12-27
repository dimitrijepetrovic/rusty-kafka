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
//!
//! In a cluster, only the leader of a partition takes batches from clients. The
//! others copy them as they are, offsets and gaps included. See [`crate::replica`].
//! Where each leader's epoch starts is rebuilt from the batches too, except for the
//! part that has gaps, for which `compaction.json` lists it.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, UNIX_EPOCH};

use anyhow::{Context, anyhow, bail, ensure};
use bytes::{Bytes, BytesMut};
use kafka_protocol::ResponseError;
use kafka_protocol::records::RecordBatchDecoder;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tracing::{error, info, warn};

use crate::batch::{self, BatchHeader, HEADER_LEN};
use crate::catalog::replace_file;
use crate::compact::{self, Aborted, MAX_KEYS, Newest, Rules, Source, Stopped};
use crate::config::TopicSettings;
use crate::disk::{BLOCK, BUFFERS, End, LogFile};
use crate::metadata::Placement;
use crate::raft::NodeId;
use crate::replica::{EpochStart, Epochs, Leading, Role};

/// Bytes of log per index entry. At 24 bytes each, that is about 1.5 MiB of
/// memory per GiB of log. Lookups scan at most this much, plus one batch.
const INDEX_INTERVAL: u64 = 16 * 1024;

/// With direct I/O, how much of the newest data all logs together keep in memory for
/// readers that keep up. Every log gets the same share, within these limits.
const RECENT_BYTES: usize = 128 << 20;
const RECENT_PER_LOG: (usize, usize) = (64 << 10, 4 << 20);
/// How many recent batches per producer can be recognised as retries. Kafka
/// clients keep at most this many requests in flight when idempotence is on.
const RETRY_WINDOW: usize = 5;
/// Forget producers idle for this long (Kafka's `producer.id.expiration.ms`).
const PRODUCER_EXPIRY_MS: i64 = 86_400_000;
/// How much of a log to read at a time when passing on all of it.
const REPLAY_BYTES: usize = 1 << 20;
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
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Compaction {
    /// Below this, every key occurs only once.
    clean_until: i64,
    /// Offsets may be missing below this.
    gaps_until: i64,
    /// The epochs that start below `gaps_until`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    epochs: Vec<EpochStart>,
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
    file: Arc<LogFile>,
    size: u64,
    index: Vec<IndexEntry>,
    /// Of the first batch; -1 if it has none.
    first_timestamp: i64,
    max_timestamp: i64,
    /// One before `base_offset` if there are no batches.
    last_offset: i64,
}

impl Segment {
    /// The caller has to sync the directory.
    fn create(dir: &Path, base_offset: i64) -> io::Result<Self> {
        let path = segment_path(dir, base_offset);
        let file = LogFile::create(&path)?;
        Ok(Self::new(path, file, base_offset))
    }

    fn new(path: PathBuf, file: LogFile, base_offset: i64) -> Self {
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
        let modified = self.file.file().metadata()?.modified()?;
        Ok(modified.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64))
    }

    fn read_from(&self, entry: Option<&IndexEntry>, offset: i64) -> ReadPlan {
        ReadPlan {
            file: Arc::clone(&self.file),
            offset,
            pos: entry.map_or(0, |e| e.pos),
            end: self.size,
            until: i64::MAX,
            recent: Vec::new(),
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

/// The newest batches of the segment that is being written, without gaps.
struct Recent {
    /// Position, last offset and contents.
    batches: VecDeque<(u64, i64, Bytes)>,
    bytes: usize,
}

/// How many logs there are to share the memory.
static RECENTS: AtomicUsize = AtomicUsize::new(0);

impl Recent {
    fn new() -> Self {
        RECENTS.fetch_add(1, Ordering::Relaxed);
        Self { batches: VecDeque::new(), bytes: 0 }
    }

    fn clear(&mut self) {
        self.batches.clear();
        self.bytes = 0;
    }

    fn push(&mut self, pos: u64, last_offset: i64, batch: Bytes) {
        self.bytes += batch.len();
        self.batches.push_back((pos, last_offset, batch));
        let share = RECENT_BYTES / RECENTS.load(Ordering::Relaxed).max(1);
        while self.bytes > share.clamp(RECENT_PER_LOG.0, RECENT_PER_LOG.1) && self.batches.len() > 1 {
            self.bytes -= self.batches.pop_front().map_or(0, |b| b.2.len());
        }
    }

    /// Has `plan` read from memory if the batch with its offset is here.
    fn serve(&self, plan: &mut ReadPlan, max_bytes: usize) {
        let from = self.batches.partition_point(|b| b.1 < plan.offset);
        // The first one may only be what comes after the batch in question.
        let Some(first) = self.batches.get(from) else { return };
        if from == 0 && BatchHeader::parse(&first.2).is_none_or(|b| b.base_offset > plan.offset) {
            return;
        }
        let mut end = first.0;
        for (pos, _, batch) in self.batches.range(from..) {
            if *pos >= plan.end || (end - first.0) as usize >= max_bytes.max(1) {
                break;
            }
            plan.recent.push(batch.clone());
            end += batch.len() as u64;
        }
        if !plan.recent.is_empty() {
            (plan.pos, plan.end) = (first.0, end);
        }
    }
}

impl Drop for Recent {
    fn drop(&mut self) {
        RECENTS.fetch_sub(1, Ordering::Relaxed);
    }
}

pub struct Log {
    dir: PathBuf,
    limits: Limits,
    /// Never empty; the last one is being written.
    segments: Vec<Segment>,
    /// Of the file that is being written.
    end: End,
    recent: Recent,
    next_offset: i64,
    producers: Producers,
    compaction: Compaction,
    epochs: Epochs,
    role: Role,
    /// The latest order of a coordinator for each producer, while this node leads.
    orders: Orders<i64>,
    /// All below is confirmed. Does not count if there is no cluster.
    high_watermark: i64,
    /// Background fsync of the most recently finished segment, and of the directory
    /// for the name of the one after it.
    syncing: Option<JoinHandle<io::Result<()>>>,
    /// Set after an I/O error that leaves the file in an unknown state.
    failed: bool,
}

/// Where to read; carried out without holding the log's lock.
struct ReadPlan {
    file: Arc<LogFile>,
    offset: i64,
    pos: u64,
    end: u64,
    /// Batches from this offset on are not to be read.
    until: i64,
    /// If not empty, everything from the `pos` it was made with to `end`.
    recent: Vec<Bytes>,
}

impl ReadPlan {
    fn read_at(&self, pos: u64, len: usize) -> io::Result<Bytes> {
        if self.recent.is_empty() {
            return self.file.read_at(pos, len);
        }
        let start = self.end - self.recent.iter().map(|b| b.len() as u64).sum::<u64>();
        let from = (pos - start) as usize;
        if let [only] = &self.recent[..] {
            return Ok(only.slice(from..from + len));
        }
        let all = BUFFERS.filled(from + len, |mut left| {
            for batch in &self.recent {
                let (now, later) = left.split_at_mut(batch.len().min(left.len()));
                now.copy_from_slice(&batch[..now.len()]);
                left = later;
            }
            Ok::<_, io::Error>(())
        })?;
        Ok(all.slice(from..))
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
        File::open(dir)?.sync_all()?;
        Ok(Self::with(dir, limits, vec![first], 0))
    }

    fn with(dir: &Path, limits: Limits, segments: Vec<Segment>, next_offset: i64) -> Self {
        Self {
            dir: dir.to_owned(),
            limits,
            high_watermark: segments[0].base_offset,
            segments,
            end: End::default(),
            recent: Recent::new(),
            next_offset,
            producers: Producers::default(),
            compaction: Compaction::default(),
            epochs: Epochs::default(),
            role: Role::Alone,
            orders: Orders::default(),
            syncing: None,
            failed: false,
        }
    }

    /// Opens an existing log, cutting off anything a crash left half-written.
    pub fn open(dir: &Path, limits: Limits) -> anyhow::Result<Self> {
        finish_swaps(dir).with_context(|| format!("recovering {}", dir.display()))?;
        let mut compaction: Compaction = match fs::read(dir.join(COMPACTION_FILE)) {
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
        let mut epochs = Epochs::from(compaction.epochs.clone());
        let mut next_offset = found[0].0;
        let count = found.len();
        let mut found = found.into_iter().enumerate().peekable();
        while let Some((i, (base, path))) = found.next() {
            ensure!(
                base == next_offset || (base > next_offset && base <= compaction.gaps_until),
                "gap in the log: {} should start at {next_offset}",
                path.display()
            );
            next_offset = base;
            // Older segments were fsynced before the newer ones were started.
            let may_be_torn = i + 2 >= count;
            let file = LogFile::open(&path)?;
            let len = file.file().metadata()?.len();
            let mut segment = Segment::new(path, file, base);
            scan(&mut segment, len, may_be_torn, &compaction, &mut next_offset, &mut producers, &mut epochs)?;
            let rest = len - segment.size;
            // The next segment tells whether anything is missing.
            let complete = found.peek().is_none_or(|(_, (base, _))| {
                *base == next_offset || (*base > next_offset && *base <= compaction.gaps_until)
            });
            let padded = may_be_torn
                && complete
                && rest > 0
                && rest < BLOCK as u64
                && segment.file.read_at(segment.size, rest as usize)?.iter().all(|&b| b == 0);
            if padded {
                segment.file.file().set_len(segment.size)?;
            }
            let torn = rest > 0 && !padded;
            if torn {
                if !may_be_torn {
                    bail!("{} is damaged at byte {}", segment.path.display(), segment.size);
                }
                warn!(
                    "{}: dropping {} damaged bytes after offset {next_offset}",
                    segment.path.display(),
                    len - segment.size
                );
                segment.file.file().set_len(segment.size)?;
                segment.file.file().sync_all()?;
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
        if compaction.clean_until > next_offset || compaction.epochs.iter().any(|e| e.1 >= next_offset) {
            // What was cut off will be written anew, and is not clean then.
            compaction.clean_until = compaction.clean_until.min(next_offset);
            compaction.epochs.retain(|e| e.1 < next_offset);
            save_compaction(dir, &compaction)?;
        }
        epochs.cut(next_offset);
        Ok(Self { producers, compaction, epochs, ..Self::with(dir, limits, segments, next_offset) })
    }

    pub fn start_offset(&self) -> i64 {
        self.segments[0].base_offset
    }

    /// The offset the next record will get.
    pub fn end_offset(&self) -> i64 {
        self.next_offset
    }

    /// Everything below this is on all nodes that are in sync. Consumers see no more.
    pub fn high_watermark(&self) -> i64 {
        if matches!(self.role, Role::Alone) { self.next_offset } else { self.high_watermark }
    }

    /// Everything below this has been committed or aborted.
    pub fn last_stable_offset(&self) -> i64 {
        let open = self.producers.open.first().map_or(i64::MAX, |&first| first.max(self.start_offset()));
        open.min(self.high_watermark())
    }

    /// The epoch in which this node leads. `None` if it does not.
    pub fn leads_in(&self) -> Option<i32> {
        match &self.role {
            Role::Alone => Some(0),
            Role::Leader(leading) => Some(leading.epoch),
            Role::Follower { .. } => None,
        }
    }

    /// Where the last epoch up to `epoch` ends.
    pub fn end_of_epoch(&self, epoch: i32) -> EpochStart {
        self.epochs.end_of(epoch, self.next_offset)
    }

    /// The epoch in which the record at `offset` was written.
    pub fn epoch_at(&self, offset: i64) -> i32 {
        self.epochs.at(offset)
    }

    /// Whether the high watermark may still be lower than clients have seen it.
    pub fn is_catching_up(&self) -> bool {
        matches!(&self.role, Role::Leader(leading) if self.high_watermark < leading.start)
    }

    /// Raises the high watermark if the followers have more by now. False if not.
    fn confirm(&mut self) -> bool {
        let Role::Leader(leading) = &self.role else { return false };
        let confirmed = leading.confirmed(self.next_offset);
        self.raise_high_watermark(confirmed.unwrap_or(0))
    }

    fn raise_high_watermark(&mut self, to: i64) -> bool {
        let to = to.min(self.next_offset);
        let raised = to > self.high_watermark;
        self.high_watermark = self.high_watermark.max(to);
        raised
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
        let epoch = self.leads_in().ok_or(ResponseError::NotLeaderOrFollower)?;
        if header.producer_id >= 0
            && let Sequence::Duplicate(offset) = self.producers.check(header)?
        {
            return Ok(offset);
        }
        let stored = self.write_next(records, header, epoch).map_err(|e| self.append_failed(e))?;
        self.producers.record(&stored, false);
        Ok(stored.base_offset)
    }

    fn append_failed(&self, e: io::Error) -> ResponseError {
        error!("{}: append failed: {e}", self.dir.display());
        ResponseError::KafkaStorageError
    }

    /// What has to stay as it is while the coordinator is asked whether this producer
    /// may write.
    pub fn permit(&self, producer_id: i64) -> Result<Permit, ResponseError> {
        let epoch = self.leads_in().ok_or(ResponseError::NotLeaderOrFollower)?;
        Ok(Permit { epoch, order: self.orders.last(&producer_id) })
    }

    /// Whether the producer has a transaction open here that began in its current epoch.
    pub fn is_in_transaction(&self, producer: (i64, i16)) -> bool {
        let known = self.producers.known.get(&producer.0);
        known.is_some_and(|p| p.epoch == producer.1 && p.open_from.is_some())
    }

    /// Ends the producer's transaction.
    fn append_marker(&mut self, id: i64, epoch: i16, commit: bool, now_ms: i64) -> Result<(), ResponseError> {
        if self.failed {
            return Err(ResponseError::KafkaStorageError);
        }
        let leader_epoch = self.leads_in().ok_or(ResponseError::NotLeaderOrFollower)?;
        let (header, records) = batch::marker(id, epoch, commit, now_ms);
        let stored = self.write_next(&records, &header, leader_epoch).map_err(|e| self.append_failed(e))?;
        self.producers.end(&stored, commit);
        Ok(())
    }

    /// Writes a batch with the next offsets and returns its header as stored.
    fn write_next(&mut self, records: &[u8], header: &BatchHeader, epoch: i32) -> io::Result<BatchHeader> {
        let header = BatchHeader { base_offset: self.next_offset, leader_epoch: epoch, ..*header };
        self.write(records, &header)?;
        self.confirm();
        Ok(header)
    }

    /// Offset and epoch are taken from `header`. Telling `producers` is up to the caller.
    fn write(&mut self, records: &[u8], header: &BatchHeader) -> io::Result<()> {
        let active = self.active();
        // Without timestamps there is no telling how old a segment is.
        let old = active.first_timestamp >= 0
            && header.max_timestamp - active.first_timestamp > self.limits.segment_ms;
        let full = active.size + records.len() as u64 > self.limits.segment_bytes;
        if active.size > 0 && (full || old) {
            self.roll(header.max_timestamp)?;
        }
        let mut prefix = [0; 16];
        prefix[..8].copy_from_slice(&header.base_offset.to_be_bytes());
        prefix[8..12].copy_from_slice(&records[8..12]);
        prefix[12..].copy_from_slice(&header.leader_epoch.to_be_bytes());

        let active = self.segments.last_mut().expect("never empty");
        let rest = &records[prefix.len()..];
        if let Err(e) = active.file.append(&mut self.end, active.size, &prefix, rest) {
            self.end = End::default();
            // Remove a partial write, or later batches would land after garbage.
            if let Err(undo) = active.file.file().set_len(active.size) {
                error!("{}: taking the partition offline: {undo}", active.path.display());
                self.failed = true;
            }
            return Err(e);
        }
        if active.file.is_direct() {
            let mut batch = BytesMut::with_capacity(records.len());
            batch.extend_from_slice(&prefix);
            batch.extend_from_slice(rest);
            self.recent.push(active.size, header.last_offset(), batch.freeze());
        }
        active.push(header);
        self.epochs.note(header.leader_epoch, header.base_offset);
        self.next_offset = header.last_offset() + 1;
        Ok(())
    }

    fn active(&self) -> &Segment {
        self.segments.last().expect("never empty")
    }

    fn roll(&mut self, now_ms: i64) -> io::Result<()> {
        // Recovery relies on at most one finished segment being unsynced.
        self.finish_sync()?;
        let dir = File::open(&self.dir)?;
        let active = self.segments.last().expect("never empty");
        active.file.trim(&mut self.end, active.size)?;
        let next = Segment::create(&self.dir, self.next_offset)?;
        let file = Arc::clone(&self.active().file);
        self.recent.clear();
        // On a busy disk either can take long, and nobody can use the log until this
        // returns. If a crash takes the new file, the one before is the last again.
        self.syncing = Some(std::thread::spawn(move || {
            file.file().sync_all()?;
            dir.sync_all()
        }));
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
        self.active().file.file().sync_data()
    }

    /// Reading more than `max_bytes` with the plan may be in vain, except for the first batch.
    /// Also returns aborted transactions that may overlap with what the plan finds, if
    /// only committed data counts.
    fn plan_read(&self, offset: i64, view: View, max_bytes: usize) -> Result<Option<Planned>, ResponseError> {
        if self.failed {
            return Err(ResponseError::KafkaStorageError);
        }
        if offset < self.start_offset() || offset > self.next_offset {
            return Err(ResponseError::OffsetOutOfRange);
        }
        let until = match view {
            View::Everything => self.next_offset,
            View::Confirmed => self.high_watermark(),
            View::Committed => self.last_stable_offset(),
        };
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
        if until < self.next_offset {
            plan.until = until;
            if let Some(beyond) = segment.index.get(segment.index.partition_point(|e| e.offset < until)) {
                plan.end = beyond.pos;
            }
        }
        if segment.base_offset == self.active().base_offset {
            self.recent.serve(&mut plan, max_bytes);
        }
        if view == View::Committed {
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
            // What is not confirmed may have to be cut off, but not to be missing.
            if segment.last_offset >= self.high_watermark() {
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
            self.finish_sync()?;
        }
        // The batches that tell where these epochs start are about to go. Most often all
        // is noted already, and the log need not wait for the disk.
        let start = self.segments[count].base_offset;
        if self.epochs.between(0, start).iter().any(|e| !self.compaction.epochs.contains(e)) {
            self.allow_gaps(start, &[])?;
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
        let aborted = Aborted::new(self.producers.aborted.iter());
        Some(Plan { sources, from, to, aborted, segment_bytes: self.limits.segment_bytes })
    }

    /// Must happen before offsets below `until` can be missing. `epochs` are some that
    /// the log is about to get, but maybe without their first batches.
    fn allow_gaps(&mut self, until: i64, epochs: &[EpochStart]) -> io::Result<()> {
        let mut all = self.epochs.clone();
        epochs.iter().for_each(|(epoch, start)| all.note(*epoch, *start));
        let gaps_until = self.compaction.gaps_until.max(until);
        let compaction = Compaction {
            clean_until: self.compaction.clean_until,
            gaps_until,
            epochs: all.between(0, gaps_until),
        };
        if compaction != self.compaction {
            save_compaction(&self.dir, &compaction)?;
            self.compaction = compaction;
        }
        self.epochs = all;
        Ok(())
    }

    /// Stores batches from the leader as they are, up to offset `next`.
    fn copy(&mut self, batches: &[(BatchHeader, Bytes)], next: i64) -> anyhow::Result<()> {
        for (header, batch) in batches {
            let gap =
                header.base_offset > self.next_offset && header.base_offset <= self.compaction.gaps_until;
            ensure!(
                header.base_offset == self.next_offset || gap,
                "got offset {} instead of {}",
                header.base_offset,
                self.next_offset
            );
            self.write(batch, header)?;
            match header.commits(batch) {
                Some(commit) => self.producers.end(header, commit),
                None if header.is_control() => {}
                None => self.producers.record(header, false),
            }
        }
        if next > self.next_offset {
            ensure!(next <= self.compaction.gaps_until, "nothing between {} and {next}", self.next_offset);
            // Only the name of a segment can keep an offset without a batch.
            self.next_offset = next;
            let now = self.active().max_timestamp;
            self.roll(now)?;
        }
        Ok(())
    }

    /// Removes all batches that reach to `offset` or beyond. The caller sees to it that
    /// nothing else touches the files.
    fn truncate(&mut self, offset: i64) -> anyhow::Result<()> {
        self.finish_sync()?;
        // Newest first: a crash in between must not leave a gap.
        while self.segments.len() > 1 && self.active().base_offset >= offset {
            let segment = self.segments.pop().expect("more than one");
            fs::remove_file(&segment.path)?;
        }
        let last = self.active();
        let entry = last.index.partition_point(|e| e.offset <= offset).saturating_sub(1);
        // The batch of the entry may reach beyond `offset`, but the one before cannot.
        let mut plan = last.read_from(last.index.get(entry), offset);
        while plan.pos < plan.end {
            let header = BatchHeader::parse(&plan.read_at(plan.pos, HEADER_LEN)?).context("not a batch")?;
            if header.last_offset() >= offset {
                break;
            }
            plan.pos += header.size as u64;
        }
        last.file.file().set_len(plan.pos)?;
        last.file.file().sync_all()?;
        File::open(&self.dir)?.sync_all()?;
        // Producers and transactions have to be as they were at that point.
        let mut log = Self::open(&self.dir, self.limits)?;
        log.high_watermark = self.high_watermark.clamp(log.start_offset(), log.next_offset);
        std::mem::swap(&mut log.role, &mut self.role);
        *self = log;
        Ok(())
    }

    /// Drops everything and goes on at `offset`. `epochs` are those that start before.
    fn restart(&mut self, offset: i64, epochs: Vec<EpochStart>) -> anyhow::Result<()> {
        self.finish_sync()?;
        // After a crash at any point there is a sound log, if only a shorter one.
        while self.segments.len() > 1 {
            let segment = self.segments.pop().expect("more than one");
            fs::remove_file(&segment.path)?;
        }
        let old = self.active();
        old.file.file().set_len(0)?;
        old.file.file().sync_all()?;
        let path = segment_path(&self.dir, offset);
        fs::rename(&old.path, &path)?;
        File::open(&self.dir)?.sync_all()?;
        let compaction = Compaction { clean_until: 0, gaps_until: offset, epochs: epochs.clone() };
        save_compaction(&self.dir, &compaction)?;
        let segment = Segment::new(path.clone(), LogFile::open(&path)?, offset);
        *self = Self {
            compaction,
            epochs: epochs.into(),
            role: std::mem::replace(&mut self.role, Role::Alone),
            ..Self::with(&self.dir, self.limits, vec![segment], offset)
        };
        Ok(())
    }

    /// Puts `new` in the place of the segments from its first offset to `end`.
    fn replace(&mut self, new: Segment, end: i64) {
        let from = self.segments.partition_point(|s| s.base_offset < new.base_offset);
        let to = self.segments.partition_point(|s| s.base_offset < end);
        self.segments.splice(from..to, [new]);
    }
}

/// How much of a log a reader gets to see.
#[derive(Clone, Copy, PartialEq)]
enum View {
    /// For followers.
    Everything,
    /// Up to the high watermark.
    Confirmed,
    /// Up to the last stable offset.
    Committed,
}

type Planned = (ReadPlan, Vec<AbortedTransaction>);

struct Plan {
    sources: Vec<Source>,
    /// First offset that may repeat an earlier key.
    from: i64,
    /// Where the segments that must be left alone begin.
    to: i64,
    aborted: Aborted,
    segment_bytes: u64,
}

fn save_compaction(dir: &Path, compaction: &Compaction) -> io::Result<()> {
    replace_file(dir, COMPACTION_FILE, &serde_json::to_vec(compaction)?).map(drop)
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
    compaction: &Compaction,
    next_offset: &mut i64,
    producers: &mut Producers,
    epochs: &mut Epochs,
) -> io::Result<()> {
    let file = Arc::clone(&segment.file);
    let mut reader = file.reader();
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
        epochs.note(header.leader_epoch, header.base_offset);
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

/// A log shared between connections, with a way to wait for new records.
pub struct Partition {
    log: Mutex<Log>,
    /// They wait for something new at the end.
    followers: Waiters,
    /// They wait for more to be confirmed, or for news about who leads.
    clients: Waiters,
    /// Held while finished segments are being removed or replaced.
    upkeep: Mutex<Upkeep>,
    /// Compaction gives up while this is not 0.
    stop: AtomicU32,
}

#[derive(Default)]
struct Waiters(Mutex<Vec<Weak<Notify>>>);

impl Waiters {
    fn wake(&self) {
        let waiters = std::mem::take(&mut *self.0.lock().expect("waiters lock"));
        waiters.iter().filter_map(Weak::upgrade).for_each(|w| w.notify_one());
    }

    fn add(&self, waiter: &Arc<Notify>) {
        let mut waiters = self.0.lock().expect("waiters lock");
        // Idle partitions would otherwise collect every poll that timed out.
        waiters.retain(|w| w.strong_count() > 0);
        waiters.push(Arc::downgrade(waiter));
    }
}

#[derive(Default)]
struct Upkeep {
    no_compaction_before: i64,
}

/// What became of a produced batch.
#[derive(Debug, Clone, Copy)]
pub struct Appended {
    pub base_offset: i64,
    pub end_offset: i64,
    /// The epoch of the leader that took it.
    pub epoch: i32,
}

/// Orders the requests of coordinators to end transactions: which leader of the
/// coordinator's own partition it is from, and its place among those.
pub type Order = (i32, u64);

/// The latest order for each key. Those that came late must not count any more.
pub(crate) struct Orders<K>(HashMap<K, (Order, Instant)>, usize);

/// By then, no request can still be on its way.
const ORDERS_KEPT: Duration = Duration::from_secs(600);

impl<K> Default for Orders<K> {
    fn default() -> Self {
        Self(HashMap::new(), 1000)
    }
}

impl<K: std::hash::Hash + Eq> Orders<K> {
    pub fn last(&self, key: &K) -> Option<Order> {
        self.0.get(key).map(|known| known.0)
    }

    /// Whether nothing later has been here before.
    pub fn admit(&mut self, key: K, order: Order) -> bool {
        if self.last(&key).is_some_and(|last| last > order) {
            return false;
        }
        let now = Instant::now();
        if self.0.len() >= self.1 {
            self.0.retain(|_, known| now.duration_since(known.1) < ORDERS_KEPT);
            self.1 = (2 * self.0.len()).max(1000);
        }
        self.0.insert(key, (order, now));
        true
    }
}

/// See [`Log::permit`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Permit {
    pub epoch: i32,
    order: Option<Order>,
}

impl Permit {
    /// For what has nothing to do with transactions.
    pub(crate) fn in_epoch(epoch: i32) -> Self {
        Self { epoch, order: None }
    }
}

/// The end of a producer's transaction in one partition.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Ending {
    pub producer: (i64, i16),
    pub commit: bool,
    /// Whether this may have been carried out before.
    pub again: bool,
    pub order: Order,
}

/// How far a follower has come.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Position {
    /// Where its log ends.
    pub offset: i64,
    /// Epoch of its last batch.
    pub last_epoch: i32,
    pub high_watermark: i64,
    /// The version of the placement by which it follows.
    pub version: i32,
}

/// What the leader has to say to that.
#[derive(Debug, Serialize, Deserialize)]
pub enum Answer {
    Records {
        high_watermark: i64,
        /// Where to go on. Beyond the last batch if compaction has removed what was there.
        next: i64,
        /// Offsets may be missing below this. 0 if none are.
        gaps_until: i64,
        /// Those that the follower would not find out about because of the gaps.
        epochs: Vec<EpochStart>,
        #[serde(skip)]
        records: Bytes,
    },
    /// In the leader's log, the follower's last epoch or the one before it ends here.
    Diverged { epoch: i32, end: i64 },
    /// What comes next has been deleted. The log now starts here.
    TooOld { start: i64, epochs: Vec<EpochStart> },
}

pub struct Fetched {
    pub records: Bytes,
    pub start_offset: i64,
    pub high_watermark: i64,
    pub last_stable_offset: i64,
    /// Transactions with data among the records, if only committed data counts.
    pub aborted: Vec<AbortedTransaction>,
}

impl Partition {
    pub fn new(log: Log) -> Self {
        Self {
            log: Mutex::new(log),
            followers: Waiters::default(),
            clients: Waiters::default(),
            upkeep: Mutex::default(),
            stop: AtomicU32::new(0),
        }
    }

    pub fn log(&self) -> MutexGuard<'_, Log> {
        self.log.lock().expect("a thread panicked while holding the log")
    }

    pub fn append(&self, records: &[u8], header: &BatchHeader) -> Result<i64, ResponseError> {
        self.append_if(records, header, 1, None).map(|a| a.base_offset)
    }

    /// Stores a batch, provided that `min_isr` nodes are in sync if there is a cluster,
    /// and that what `permit` stands for has not changed.
    pub fn append_if(
        &self,
        records: &[u8],
        header: &BatchHeader,
        min_isr: usize,
        permit: Option<Permit>,
    ) -> Result<Appended, ResponseError> {
        let (appended, raised) = {
            let mut log = self.log();
            let epoch = log.leads_in().ok_or(ResponseError::NotLeaderOrFollower)?;
            if permit.is_some_and(|p| log.permit(header.producer_id) != Ok(p)) {
                // The transaction may have ended since. The client will ask again.
                return Err(ResponseError::NotEnoughReplicas);
            }
            if matches!(&log.role, Role::Leader(leading) if leading.isr_len() < min_isr) {
                return Err(ResponseError::NotEnoughReplicas);
            }
            let confirmed = log.high_watermark();
            let base_offset = log.append(records, header)?;
            let end_offset = base_offset + i64::from(header.last_offset_delta) + 1;
            let raised = log.high_watermark() > confirmed;
            (Appended { base_offset, end_offset, epoch }, raised)
        };
        self.wake(raised);
        Ok(appended)
    }

    /// Whether all nodes in sync have what was appended. Fails if this can no longer be
    /// said, or if fewer than `min_isr` are left.
    pub fn is_confirmed(&self, appended: &Appended, min_isr: usize) -> Result<bool, ResponseError> {
        let log = self.log();
        if log.leads_in() != Some(appended.epoch) {
            return Err(ResponseError::NotLeaderOrFollower);
        }
        if log.high_watermark() < appended.end_offset {
            return Ok(false);
        }
        match &log.role {
            Role::Leader(leading) if leading.isr_len() < min_isr => {
                Err(ResponseError::NotEnoughReplicasAfterAppend)
            }
            _ => Ok(true),
        }
    }

    /// Ends the producer's transaction in this partition.
    pub fn append_marker(&self, id: i64, epoch: i16, commit: bool, now_ms: i64) -> Result<(), ResponseError> {
        let raised = {
            let mut log = self.log();
            let confirmed = log.high_watermark();
            log.append_marker(id, epoch, commit, now_ms)?;
            log.high_watermark() > confirmed
        };
        self.wake(raised);
        Ok(())
    }

    /// Ends a producer's transaction as its coordinator demands. `epoch` is that of the
    /// leader whom it means to ask, so that what others were asked cannot count here.
    pub fn end_transaction(&self, epoch: i32, e: &Ending, now_ms: i64) -> Result<Appended, ResponseError> {
        let (appended, raised) = {
            let mut log = self.log();
            if log.leads_in() != Some(epoch) {
                return Err(ResponseError::NotLeaderOrFollower);
            }
            let id = e.producer.0;
            if !log.orders.admit(id, e.order) {
                return Err(ResponseError::TransactionCoordinatorFenced);
            }
            let (base_offset, confirmed) = (log.end_offset(), log.high_watermark());
            // If there seems to be nothing to end, another node may lead and know better.
            // Only what is written gets confirmed by the others, so write it anyway.
            let replaceable = matches!(&log.role, Role::Leader(leading) if !leading.is_alone());
            if !e.again || replaceable || log.has_open_transaction(id) {
                log.append_marker(id, e.producer.1, e.commit, now_ms)?;
            }
            let appended = Appended { base_offset, end_offset: log.end_offset(), epoch };
            (appended, log.high_watermark() > confirmed)
        };
        self.wake(raised);
        Ok(appended)
    }

    /// Waits until everyone in sync has what was appended.
    pub async fn confirmed(&self, appended: &Appended, deadline: Instant) -> Result<(), ResponseError> {
        loop {
            let waiter = Arc::new(Notify::new());
            // Registered before looking, so nothing in between is missed.
            self.notify_on_change(&waiter);
            if self.is_confirmed(appended, 1)? {
                return Ok(());
            }
            let deadline = tokio::time::Instant::from_std(deadline);
            if tokio::time::timeout_at(deadline, waiter.notified()).await.is_err() {
                return Err(ResponseError::RequestTimedOut);
            }
        }
    }

    /// Waits until all that this node has as the new leader is confirmed. Then passes
    /// it on, one batch after the other.
    pub async fn replay(
        &self,
        epoch: i32,
        mut f: impl FnMut(&BatchHeader, &Bytes) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let (mut offset, end) = loop {
            let waiter = Arc::new(Notify::new());
            self.notify_on_change(&waiter);
            {
                let log = self.log();
                ensure!(log.leads_in() == Some(epoch), "this node does not lead any more");
                if log.high_watermark() >= log.end_offset() {
                    break (log.start_offset(), log.end_offset());
                }
            }
            waiter.notified().await;
        };
        while offset < end {
            let plan = self
                .log()
                .plan_read(offset, View::Everything, REPLAY_BYTES)
                .map_err(|e| anyhow!("reading: {e}"))?;
            let Some((plan, _)) = plan else { break };
            let records = plan.read(REPLAY_BYTES, true)?;
            let before = offset;
            for (pos, header) in headers(&records) {
                if let Some(batch) =
                    (pos + header.size <= records.len()).then(|| records.slice(pos..pos + header.size))
                {
                    f(&header, &batch)?;
                    offset = header.last_offset() + 1;
                }
            }
            ensure!(offset > before, "no batch at offset {before}");
        }
        Ok(())
    }

    /// Tells those who wait that there is something new and, if `raised`, that more
    /// is confirmed.
    fn wake(&self, raised: bool) {
        self.followers.wake();
        if raised {
            self.clients.wake();
        }
    }

    /// Notifies `waiter` once, at the next append.
    pub fn notify_on_append(&self, waiter: &Arc<Notify>) {
        self.followers.add(waiter);
    }

    /// Notifies `waiter` once, when more is confirmed or somebody else leads.
    pub fn notify_on_change(&self, waiter: &Arc<Notify>) {
        self.clients.add(waiter);
    }

    /// Makes this node the leader or a follower, as the cluster has agreed.
    pub fn assign(&self, me: NodeId, placement: &Placement, now: Instant) {
        {
            let mut log = self.log();
            let end = log.next_offset;
            match &mut log.role {
                Role::Leader(leading) if placement.leader == Some(me) && leading.epoch == placement.epoch => {
                    leading.update(placement, now);
                }
                role if placement.leader == Some(me) => {
                    *role = Role::Leader(Leading::new(me, placement, end, now));
                    log.orders = Orders::default();
                }
                role => *role = Role::Follower { epoch: placement.epoch, version: placement.version },
            }
            log.confirm();
        }
        self.wake(true);
    }

    /// The partition is gone, or this node may not have a say in it yet.
    pub fn retire(&self) {
        self.log().role = Role::Follower { epoch: -1, version: -1 };
        self.wake(true);
    }

    /// What to ask the leader of `epoch` for. `None` if this node does not follow it.
    pub fn position(&self, epoch: i32) -> Option<Position> {
        let log = self.log();
        let Role::Follower { epoch: followed, version } = log.role else { return None };
        (followed == epoch && !log.failed).then(|| Position {
            offset: log.next_offset,
            last_epoch: log.epochs.last(),
            high_watermark: log.high_watermark,
            version,
        })
    }

    /// Answers a follower. `None` if there is no news, or if the two do not agree on
    /// `epoch` and `version` yet. `version` must be from the same metadata by which the
    /// caller has checked who is asking.
    pub fn serve(
        &self,
        node: NodeId,
        (epoch, version): (i32, i32),
        at: Position,
        max_bytes: usize,
        at_least_one: bool,
        now: Instant,
    ) -> Result<Option<Answer>, ResponseError> {
        let (plan, raised, high_watermark, end, gaps_until, mut epochs) = {
            let mut guard = self.log();
            let log = &mut *guard;
            let (found, epoch_end) = log.end_of_epoch(at.last_epoch);
            let (start, end) = (log.start_offset(), log.next_offset);
            let Role::Leader(leading) = &mut log.role else { return Ok(None) };
            if (leading.epoch, leading.version) != (epoch, version) || leading.is_outdated(node, at.version) {
                return Ok(None);
            }
            if at.offset < start {
                return Ok(Some(Answer::TooOld { start, epochs: log.epochs.between(0, start) }));
            }
            if found != at.last_epoch || at.offset > epoch_end {
                return Ok(Some(Answer::Diverged { epoch: found, end: epoch_end }));
            }
            leading.asked(node, at.offset, end, now);
            let raised = log.confirm();
            let plan = log.plan_read(at.offset, View::Everything, max_bytes);
            let gaps_until = Some(log.compaction.gaps_until).filter(|until| at.offset < *until);
            let epochs = gaps_until.map(|_| log.epochs.between(at.last_epoch, end));
            (plan, raised, log.high_watermark, end, gaps_until.unwrap_or(0), epochs.unwrap_or_default())
        };
        if raised {
            self.clients.wake();
        }
        let (records, next) = match plan? {
            Some((plan, _)) => {
                let records = plan.read(max_bytes, at_least_one).map_err(storage_error)?;
                let last = headers(&records).last().map(|(_, header)| header.last_offset() + 1);
                (records, last.unwrap_or(at.offset))
            }
            None => (Bytes::new(), end),
        };
        if next == at.offset && high_watermark.min(next) <= at.high_watermark {
            return Ok(None);
        }
        epochs.retain(|e| e.1 < next);
        let gaps_until = gaps_until.min(next);
        Ok(Some(Answer::Records { high_watermark, next, gaps_until, epochs, records }))
    }

    /// Does what the leader of `epoch` has answered when this node was at `at`. Changes
    /// nothing if it does not follow this leader any more.
    pub fn follow(&self, epoch: i32, at: Position, answer: Answer) -> anyhow::Result<()> {
        let mut batches = Vec::new();
        let _upkeep = if let Answer::Records { records, .. } = &answer {
            let mut size = 0;
            for (pos, header) in headers(records) {
                size = pos + header.size;
                ensure!(size <= records.len(), "the last batch is incomplete");
                let batch = records.slice(pos..size);
                ensure!(header.crc_matches(&batch), "the batch at offset {} is damaged", header.base_offset);
                batches.push((header, batch));
            }
            ensure!(size == records.len(), "there is something other than batches");
            None
        } else {
            // Compaction works on files that are about to change.
            self.stop.fetch_add(1, Ordering::Relaxed);
            let upkeep = self.upkeep();
            self.stop.fetch_sub(1, Ordering::Relaxed);
            Some(upkeep)
        };
        let mut log = self.log();
        let follows = matches!(log.role, Role::Follower { epoch: e, .. } if e == epoch);
        if !follows || log.failed || log.next_offset != at.offset || log.epochs.last() != at.last_epoch {
            return Ok(());
        }
        let result = match answer {
            Answer::Records { high_watermark, next, gaps_until, epochs, .. } => {
                if gaps_until > at.offset {
                    log.allow_gaps(gaps_until, &epochs)?;
                }
                let result = log.copy(&batches, next);
                log.raise_high_watermark(high_watermark);
                let end = log.next_offset;
                if log.epochs.cut(end) {
                    // Something failed before their first batches arrived.
                    log.allow_gaps(0, &[])?;
                }
                return result;
            }
            Answer::Diverged { epoch, end } => {
                let offset = end.min(log.end_of_epoch(epoch).1);
                ensure!(offset < at.offset, "the leader has the same up to {offset}, but says otherwise");
                warn!(
                    "{}: dropping offsets {offset} to {}, which the leader does not have",
                    log.dir.display(),
                    at.offset
                );
                if offset > log.start_offset() {
                    log.truncate(offset)
                } else {
                    let epochs = log.epochs.between(0, offset);
                    log.restart(offset, epochs)
                }
            }
            Answer::TooOld { start, epochs } => {
                ensure!(start > at.offset, "the leader starts at {start}, which is not too late");
                info!("{}: starting again at offset {start}", log.dir.display());
                log.restart(start, epochs)
            }
        };
        if result.is_err() {
            // The files may not be what `log` thinks they are.
            log.failed = true;
        }
        result
    }

    /// Whom the leader wants in sync, with epoch and version, if that is a change.
    pub fn wanted_isr(&self, lag: Duration, now: Instant) -> Option<(i32, i32, Vec<NodeId>)> {
        let mut log = self.log();
        let (high_watermark, end) = (log.high_watermark, log.next_offset);
        let Role::Leader(leading) = &mut log.role else { return None };
        let isr = leading.wish(high_watermark, end, lag, now)?;
        Some((leading.epoch, leading.version, isr))
    }

    /// What the leader wanted in `version` has been decided on.
    pub fn isr_settled(&self, epoch: i32, version: i32) {
        let raised = {
            let mut log = self.log();
            if let Role::Leader(leading) = &mut log.role
                && leading.epoch == epoch
            {
                leading.settled(version);
            }
            log.confirm()
        };
        if raised {
            self.clients.wake();
        }
    }

    /// With `committed`, stops at the first record that may still be aborted.
    pub fn fetch(
        &self,
        offset: i64,
        max_bytes: usize,
        at_least_one: bool,
        committed: bool,
    ) -> Result<Fetched, ResponseError> {
        let (plan, start_offset, high_watermark, last_stable_offset) = {
            let log = self.log();
            log.leads_in().ok_or(ResponseError::NotLeaderOrFollower)?;
            let view = if committed { View::Committed } else { View::Confirmed };
            let plan = log.plan_read(offset, view, max_bytes)?;
            (plan, log.start_offset(), log.high_watermark(), log.last_stable_offset())
        };
        let (mut records, mut aborted) = (Bytes::new(), Vec::new());
        if let Some((plan, candidates)) = plan {
            records = plan.read(max_bytes, at_least_one).map_err(storage_error)?;
            aborted = candidates;
        }
        if !aborted.is_empty() {
            let last = headers(&records).last().map_or(-1, |(_, header)| header.last_offset());
            aborted.retain(|a| a.first_offset <= last);
        }
        Ok(Fetched { records, start_offset, high_watermark, last_stable_offset, aborted })
    }

    /// Offset and timestamp of the first record at or after `timestamp`.
    pub fn offset_for_time(&self, timestamp: i64) -> Result<Option<(i64, i64)>, ResponseError> {
        let (plans, high_watermark) = {
            let log = self.log();
            (log.plan_time_lookup(timestamp), log.high_watermark())
        };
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
                        return Ok(Some((r.offset, r.timestamp)).filter(|found| found.0 < high_watermark));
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
        self.stop.fetch_add(1, Ordering::Relaxed);
    }

    /// As `stop`, but returns only once nothing touches the files any more.
    pub fn stop_and_wait(&self) {
        self.stop();
        drop(self.upkeep());
    }

    /// Bytes that the records take up.
    pub fn size(&self) -> u64 {
        self.log().segments.iter().map(|s| s.size).sum()
    }

    /// Deletes old segments as the topic's settings ask. Returns how many.
    pub fn apply_retention(&self, settings: &TopicSettings, now_ms: i64) -> io::Result<usize> {
        // Compaction can take long. There will be another chance after it.
        let _upkeep = match self.upkeep.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(e)) => e.into_inner(),
            Err(TryLockError::WouldBlock) => return Ok(0),
        };
        if !settings.delete || self.stop.load(Ordering::Relaxed) > 0 {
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
        let (dir, clean_until) = {
            let log = self.log();
            (log.dir.clone(), log.compaction.clean_until)
        };
        let Some(plan) = self.log().plan_compaction(settings, now_ms) else { return Ok(()) };
        let newest = Newest::find(&plan.sources, plan.from, plan.to, &plan.aborted, max_keys, &self.stop)?;
        let rules = Rules {
            newest: &newest,
            now_ms,
            delete_retention_ms: settings.delete_retention_ms,
            aborted: &plan.aborted,
            clean_until,
        };
        // Must be on disk before the first gap is.
        self.log().allow_gaps(plan.to, &[])?;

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
        {
            // A follower may have allowed more gaps meanwhile.
            let mut log = self.log();
            let after = Compaction { clean_until: newest.end, ..log.compaction.clone() };
            save_compaction(&dir, &after)?;
            log.compaction = after;
            // The next pass may remove their markers. Without those, a consumer
            // would skip everything the producer has written since.
            log.producers.prune_aborted(newest.end);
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
            let file = LogFile::create(&cleaned)?;
            let mut segment = Segment::new(segment_path(dir, base_offset), file, base_offset);
            let file = Arc::clone(&segment.file);
            let changed = compact::rewrite(sources, &file, rules, &self.stop, |b| segment.push(b))?;
            if !changed && sources.len() == 1 {
                fs::remove_file(&cleaned)?;
                return Ok(());
            }
            // Retention goes by this if no records are left.
            let newest = fs::metadata(&sources[sources.len() - 1].path)?.modified()?;
            file.trim(&mut End::default(), segment.size)?;
            file.file().set_modified(newest)?;
            file.file().sync_all()?;
            if self.stop.load(Ordering::Relaxed) > 0 {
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

/// The batches in `records` with their positions. The last one may be incomplete.
fn headers(records: &[u8]) -> impl Iterator<Item = (usize, BatchHeader)> {
    let mut pos = 0;
    std::iter::from_fn(move || {
        let header = BatchHeader::parse(records.get(pos..)?)?;
        pos += header.size;
        Some((pos - header.size, header))
    })
}

fn storage_error(e: io::Error) -> ResponseError {
    error!("reading log: {e}");
    ResponseError::KafkaStorageError
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::batch::validate;
    use bytes::BytesMut;
    use kafka_protocol::indexmap::IndexMap;
    use kafka_protocol::records::{
        Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
    };

    pub(crate) fn limits(segment_bytes: u64) -> Limits {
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

    /// Closes the log so that its last file ends with the last batch.
    fn without_padding(p: Partition) {
        let mut log = p.log();
        let (file, size) = (Arc::clone(&log.active().file), log.active().size);
        file.trim(&mut log.end, size).unwrap();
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
    fn memory_and_disk_give_the_same_answers() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("0");
        let p = Partition::new(Log::create(&dir, limits(1 << 30)).unwrap());
        for i in 0..300 {
            let value = "x".repeat(i * 37 % 5000);
            append(&p, &batch(&[&value, "y"], 1000, None)).unwrap();
        }
        let direct = p.log().active().file.is_direct();
        assert_eq!(p.log().recent.batches.len(), if direct { 300 } else { 0 });
        let ask = |p: &Partition| {
            let sizes = [0, 1, 700, 4096, 60_000, 1 << 20, usize::MAX];
            let fetch = |(offset, size)| p.fetch(offset, size, offset % 2 == 0, false).unwrap().records;
            (0..600).flat_map(|o| sizes.map(|s| (o, s))).map(fetch).collect::<Vec<_>>()
        };
        let answers = ask(&p);
        // As if the first half had been too much.
        for _ in 0..150 {
            p.log().recent.batches.pop_front();
        }
        assert!(answers == ask(&p));
        // Nothing was finished, so there is padding with direct I/O.
        drop(p);
        let p = Partition::new(Log::open(&dir, limits(1 << 30)).unwrap());
        assert!(p.log().recent.batches.is_empty());
        assert!(answers == ask(&p));
        append(&p, &batch(&["z"], 1000, None)).unwrap();
        assert_eq!(values(p.fetch(600, 1, true, false).unwrap().records), [(600, "z".to_owned())]);
        let same_start = |(old, new): (&Bytes, &Bytes)| new.starts_with(old);
        assert!(answers.iter().zip(&ask(&p)).all(same_start));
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
            without_padding(filled(&dir));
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
            without_padding(filled(&dir));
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
        // The newest segment may be missing altogether.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("0");
        drop(filled(&dir));
        let files = segment_files(&dir);
        let newest = files.last().unwrap();
        let starts = segment_offset(newest).unwrap();
        fs::remove_file(newest).unwrap();
        assert_eq!(Log::open(&dir, limits(2000)).unwrap().end_offset(), starts);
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

    pub(crate) fn led_by(leader: NodeId, epoch: i32) -> Placement {
        Placement {
            replicas: vec![1, 2],
            isr: vec![1, 2],
            leader: Some(leader),
            epoch,
            version: 0,
            adding: vec![],
            removing: vec![],
        }
    }

    /// Lets node 2 ask node 1 until there is no more news.
    pub(crate) fn catch_up(leader: &Partition, follower: &Partition, epoch: i32) {
        for _ in 0..100 {
            let at = follower.position(epoch).unwrap();
            let Some(answer) = leader.serve(2, (epoch, 0), at, 1, true, Instant::now()).unwrap() else {
                return;
            };
            follower.follow(epoch, at, answer).unwrap();
        }
        panic!("there is no end to it");
    }

    #[test]
    fn a_follower_drops_what_the_leader_does_not_have() {
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let one = Partition::new(Log::create(&a.path().join("t"), limits(200)).unwrap());
        let two = Partition::new(Log::create(&b.path().join("t"), limits(200)).unwrap());
        let assign = |leader, epoch| {
            one.assign(1, &led_by(leader, epoch), Instant::now());
            two.assign(2, &led_by(leader, epoch), Instant::now());
        };
        let read = |p: &Partition| {
            let mut all = Vec::new();
            while let Some((plan, _)) = p.log().plan_read(all.len() as i64, View::Everything, 1).unwrap() {
                all.extend(values(plan.read(1, true).unwrap()));
            }
            all.into_iter().map(|(_, value)| value).collect::<Vec<_>>()
        };
        assign(1, 0);
        for value in ["a", "b", "c", "d", "e"] {
            append(&one, &batch(&[value], 0, None)).unwrap();
        }
        assert_eq!(one.log().high_watermark(), 0, "the follower has nothing yet");
        catch_up(&one, &two, 0);
        assert_eq!((one.log().high_watermark(), two.log().high_watermark()), (5, 5));

        // Each goes on alone, and the younger epoch counts.
        assign(2, 1);
        for value in ["x", "y", "z", "z", "z"] {
            append(&two, &batch(&[value], 0, None)).unwrap();
        }
        assert_eq!(append(&one, &batch(&["no"], 0, None)), Err(ResponseError::NotLeaderOrFollower));
        assign(1, 2);
        append(&one, &batch(&["f"], 0, None)).unwrap();
        catch_up(&one, &two, 2);
        let expected = ["a", "b", "c", "d", "e", "f"];
        assert_eq!(read(&one), expected);
        assert_eq!(read(&two), expected);
        assert_eq!((one.log().high_watermark(), two.log().high_watermark()), (6, 6));

        // What was dropped is gone from the disk too.
        drop(two);
        let two = Partition::new(Log::open(&b.path().join("t"), limits(200)).unwrap());
        assert_eq!(read(&two), expected);
        two.assign(2, &led_by(1, 2), Instant::now());
        assert_eq!(two.position(2).map(|at| (at.offset, at.last_epoch)), Some((6, 2)));
    }

    #[test]
    fn a_follower_starts_again_where_the_leader_starts() {
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let one = Partition::new(Log::create(&a.path().join("t"), limits(200)).unwrap());
        let two = Partition::new(Log::create(&b.path().join("t"), limits(200)).unwrap());
        let alone = Placement { isr: vec![1], ..led_by(1, 0) };
        one.assign(1, &alone, Instant::now());
        two.assign(2, &alone, Instant::now());
        for i in 0..20 {
            append(&one, &batch(&["old"], i, None)).unwrap();
        }
        catch_up(&one, &two, 0);
        for i in 20..40 {
            append(&one, &batch(&["new"], i, None)).unwrap();
        }
        let settings = TopicSettings { retention_bytes: 300, retention_ms: -1, ..Default::default() };
        one.apply_retention(&settings, 0).unwrap();
        let start = one.log().start_offset();
        assert!(start > 20 && start < 40, "{start}");
        catch_up(&one, &two, 0);
        let ends = |p: &Partition| {
            let log = p.log();
            (log.start_offset(), log.end_offset())
        };
        assert_eq!(ends(&one), (start, 40));
        assert_eq!(ends(&two), (start, 40));
        drop(two);
        let two = Partition::new(Log::open(&b.path().join("t"), limits(200)).unwrap());
        assert_eq!(ends(&two), (start, 40));
    }

    #[test]
    fn compaction_does_not_rely_on_unconfirmed_batches() {
        let tmp = tempfile::tempdir().unwrap();
        // Every batch gets its own segment.
        let p = Partition::new(Log::create(&tmp.path().join("t"), limits(1)).unwrap());
        p.assign(1, &led_by(1, 0), Instant::now());
        let one = |key, producer| keyed(&[(key, Some("v"))], 1, producer, Compression::None);
        for (key, producer) in [("a", (7, 0)), ("b", (7, 1)), ("b", (8, 0)), ("c", (8, 1))] {
            append(&p, &one(key, producer)).unwrap();
        }
        let at = Position { offset: 4, last_epoch: 0, high_watermark: 0, version: 0 };
        p.serve(2, (0, 0), at, 1, true, Instant::now()).unwrap();
        append(&p, &one("d", (7, 2))).unwrap();
        assert_eq!(p.log().high_watermark(), 4);
        p.compact(&compacting(), 1000).unwrap();
        assert!(p.log().compaction.clean_until > 2, "nothing was compacted");

        // Another leader does not have the last batch, so the producer sends it again.
        p.assign(1, &led_by(2, 1), Instant::now());
        p.follow(1, p.position(1).unwrap(), Answer::Diverged { epoch: 0, end: 4 }).unwrap();
        assert_eq!(p.log().end_offset(), 4);
        p.assign(1, &led_by(1, 2), Instant::now());
        assert_eq!(append(&p, &one("d", (7, 2))), Ok(4));
    }

    #[test]
    fn a_later_election_leaves_open_what_became_of_a_record() {
        let tmp = tempfile::tempdir().unwrap();
        let p = Partition::new(Log::create(&tmp.path().join("t"), limits(1 << 20)).unwrap());
        p.assign(1, &led_by(1, 0), Instant::now());
        let b = batch(&["a"], 0, None);
        let appended = p.append_if(&b, &validate(&b, usize::MAX, i64::MAX / 2).unwrap(), 1, None).unwrap();
        assert_eq!(p.is_confirmed(&appended, 1), Ok(false));
        p.assign(1, &led_by(2, 1), Instant::now());
        assert_eq!(p.is_confirmed(&appended, 1), Err(ResponseError::NotLeaderOrFollower));
        // There may be another record at this offset by now.
        p.assign(1, &Placement { isr: vec![1], ..led_by(1, 2) }, Instant::now());
        assert_eq!(p.log().high_watermark(), 1);
        assert_eq!(p.is_confirmed(&appended, 1), Err(ResponseError::NotLeaderOrFollower));
    }

    #[test]
    fn followers_with_other_metadata_have_to_wait() {
        let tmp = tempfile::tempdir().unwrap();
        let p = Partition::new(Log::create(&tmp.path().join("t"), limits(1 << 20)).unwrap());
        p.assign(1, &Placement { version: 3, ..led_by(1, 1) }, Instant::now());
        append(&p, &batch(&["a"], 0, None)).unwrap();
        let at = Position { offset: 1, last_epoch: 1, high_watermark: 0, version: 3 };
        let serve = |epoch| p.serve(2, epoch, at, 1, true, Instant::now()).unwrap().is_some();
        for other in [(1, 2), (1, 4), (0, 3), (2, 3)] {
            assert!(!serve(other), "{other:?}");
            assert_eq!(p.log().high_watermark(), 0, "{other:?} must not count");
        }
        assert!(serve((1, 3)));
        assert_eq!(p.log().high_watermark(), 1);

        // Once the partition has left node 2 and returned, what it said before is void.
        let alone = Placement { replicas: vec![1], isr: vec![1], version: 4, ..led_by(1, 1) };
        p.assign(1, &alone, Instant::now());
        p.assign(1, &Placement { isr: vec![1], version: 5, ..led_by(1, 1) }, Instant::now());
        append(&p, &batch(&["b"], 0, None)).unwrap();
        for (version, counts) in [(3, false), (4, false), (5, true)] {
            let at = Position { version, ..at };
            assert_eq!(p.serve(2, (1, 5), at, 1, true, Instant::now()).unwrap().is_some(), counts);
        }
    }

    #[test]
    fn epochs_whose_batches_did_not_arrive_are_forgotten() {
        let tmp = tempfile::tempdir().unwrap();
        let p = Partition::new(Log::create(&tmp.path().join("t"), limits(1 << 20)).unwrap());
        p.assign(2, &led_by(1, 7), Instant::now());
        let mut misplaced = batch(&["b"], 0, None).to_vec();
        misplaced[..8].copy_from_slice(&10i64.to_be_bytes());
        let answer = Answer::Records {
            high_watermark: 0,
            next: 11,
            gaps_until: 5,
            epochs: vec![(7, 3)],
            records: [&batch(&["a"], 0, None)[..], &misplaced].concat().into(),
        };
        assert!(p.follow(7, p.position(7).unwrap(), answer).is_err());
        // Otherwise the leader would take the two logs for equal.
        assert_eq!(p.position(7).map(|at| (at.offset, at.last_epoch)), Some((1, 0)));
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

        let (reader, _) = p.log().plan_read(0, View::Confirmed, 1).unwrap().unwrap();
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
    fn retention_notes_an_epoch_once() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("t");
        // Every batch gets its own segment.
        let p = Partition::new(Log::create(&dir, limits(1)).unwrap());
        for epoch in [3, 5] {
            p.assign(1, &Placement { isr: vec![1], ..led_by(1, epoch) }, Instant::now());
            for i in 0..5 {
                append(&p, &batch(&["x"], i, None)).unwrap();
            }
        }
        let size = p.log().active().size as i64;
        let keep = |count: i64| {
            let settings =
                TopicSettings { retention_bytes: count * size, retention_ms: -1, ..Default::default() };
            p.apply_retention(&settings, 0).unwrap();
            let noted = fs::read(dir.join(COMPACTION_FILE)).unwrap();
            let reopened = Log::open(&dir, limits(1)).unwrap();
            assert_eq!(reopened.start_offset(), 10 - count);
            assert_eq!(reopened.epochs, p.log().epochs);
            assert_eq!(reopened.epochs.between(0, 10), [(3, 0), (5, 5)]);
            noted
        };
        let first = keep(8);
        // The batch at 5 still tells where its epoch starts.
        assert_eq!(keep(5), first);
        let second = keep(4);
        assert_ne!(second, first);
        assert_eq!(keep(2), second);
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
                        let before = p.log().compaction.clone();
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

    fn ending(commit: bool, again: bool, order: Order) -> Ending {
        Ending { producer: (7, 0), commit, again, order }
    }

    #[test]
    fn nothing_late_gets_into_a_transaction() {
        let tmp = tempfile::tempdir().unwrap();
        let p = Partition::new(Log::create(&tmp.path().join("t"), limits(1 << 20)).unwrap());
        let lead = |epoch| {
            p.assign(1, &Placement { isr: vec![1], ..led_by(1, epoch) }, Instant::now());
        };
        lead(0);
        let write = |sequence, permit| {
            let b = transactional(&batch(&["v"], 0, Some((7, 0, sequence))), 0);
            p.append_if(&b, &validate(&b, usize::MAX, i64::MAX / 2).unwrap(), 1, permit)
                .map(|a| a.base_offset)
        };
        let permit = || Some(p.log().permit(7).unwrap());
        let refused = Err(ResponseError::NotEnoughReplicas);
        let before = permit();
        assert_eq!(write(0, before), Ok(0));
        assert!(p.log().is_in_transaction((7, 0)));
        assert!(!p.log().is_in_transaction((7, 1)));
        p.end_transaction(0, &ending(true, false, (3, 5)), 0).unwrap();
        assert!(!p.log().is_in_transaction((7, 0)));
        assert_eq!(write(1, before), refused, "a transaction has ended since");
        assert_eq!(write(1, permit()), Ok(2));

        // What an earlier coordinator, or the same one, wanted before counts no more.
        for order in [(3, 4), (2, 9)] {
            let late = p.end_transaction(0, &ending(false, false, order), 0);
            assert_eq!(late.map(|_| ()), Err(ResponseError::TransactionCoordinatorFenced));
        }
        assert!(p.log().is_in_transaction((7, 0)));
        let ended = p.end_transaction(0, &ending(true, true, (3, 5)), 0).unwrap();
        assert_eq!((ended.base_offset, ended.end_offset), (3, 4));
        // Repeating it adds nothing.
        let ended = p.end_transaction(0, &ending(true, true, (4, 1)), 0).unwrap();
        assert_eq!((ended.base_offset, ended.end_offset), (4, 4));

        // Unless others could have taken over: then they have to confirm it.
        p.assign(1, &Placement { isr: vec![1, 2], version: 1, ..led_by(1, 0) }, Instant::now());
        let ended = p.end_transaction(0, &ending(true, true, (4, 2)), 0).unwrap();
        assert_eq!((ended.base_offset, ended.end_offset), (4, 5));
        assert!(!p.is_confirmed(&ended, 1).unwrap());

        // A new leader does not know what has ended.
        let before = permit();
        lead(1);
        assert_eq!(write(2, before), refused);
        assert_eq!(write(2, permit()), Ok(5));
        let wrong = p.end_transaction(0, &ending(true, false, (9, 9)), 0);
        assert_eq!(wrong.map(|_| ()), Err(ResponseError::NotLeaderOrFollower));
        assert!(p.log().is_in_transaction((7, 0)));
    }

    #[tokio::test]
    async fn a_new_leader_replays_only_what_is_confirmed() {
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let one = Partition::new(Log::create(&a.path().join("t"), limits(200)).unwrap());
        let two = Partition::new(Log::create(&b.path().join("t"), limits(200)).unwrap());
        one.assign(1, &led_by(1, 0), Instant::now());
        two.assign(2, &led_by(1, 0), Instant::now());
        for i in 0..20 {
            append(&one, &batch(&["a", "b"], i, None)).unwrap();
        }
        let mut offsets = Vec::new();
        {
            let replay = one.replay(0, |header, batch| {
                assert_eq!(batch.len(), header.size);
                offsets.push(header.base_offset);
                Ok(())
            });
            tokio::pin!(replay);
            let early = tokio::time::timeout(Duration::from_millis(50), &mut replay).await;
            assert!(early.is_err(), "the other one may not have it all");
            catch_up(&one, &two, 0);
            replay.await.unwrap();
        }
        assert_eq!(offsets, (0..20).map(|i| i * 2).collect::<Vec<_>>());
        assert!(one.replay(1, |_, _| Ok(())).await.is_err());
        assert!(two.replay(0, |_, _| Ok(())).await.is_err());
    }

    #[test]
    fn old_orders_are_forgotten() {
        let mut orders = Orders::default();
        for i in 0..1000 {
            assert!(orders.admit(i, (1, 1)));
        }
        let long_ago = Instant::now().checked_sub(ORDERS_KEPT * 2).unwrap();
        orders.0.values_mut().take(600).for_each(|o| o.1 = long_ago);
        assert!(orders.admit(1000, (1, 1)));
        assert_eq!((orders.0.len(), orders.last(&1000)), (401, Some((1, 1))));
    }
}

//! Topics and broker-wide state, persisted in `meta.json`.
//!
//! Layout of the data directory:
//!
//! ```text
//! lock                        held while a broker is running
//! meta.json                   topics, cluster id, producer id counter
//! offsets.log                 what consumer groups have committed
//! topics/<topic id>/<n>/      the log of partition n
//! ```
//!
//! Directories are named by topic id, so a deleted and recreated topic can never
//! pick up its predecessor's data.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use anyhow::{Context, anyhow, bail};
use kafka_protocol::ResponseError;
use serde::{Deserialize, Serialize};
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::config::{Overrides, TopicSettings};
use crate::log::{Limits, Log, Partition};

/// Producer ids are reserved on disk in blocks, so most requests need no write.
const PRODUCER_ID_BLOCK: i64 = 1000;
/// Guards against a typo creating millions of files.
const MAX_PARTITIONS: i32 = 10_000;

/// An error code plus an explanation for the person at the other end.
#[derive(Debug)]
pub struct ApiError(pub ResponseError, pub String);

pub type ApiResult<T> = Result<T, ApiError>;

fn fail<T>(code: ResponseError, message: impl Into<String>) -> ApiResult<T> {
    Err(ApiError(code, message.into()))
}

#[derive(Serialize, Deserialize)]
struct TopicMeta {
    id: Uuid,
    partitions: i32,
    #[serde(default)]
    config: Overrides,
}

#[derive(Serialize, Deserialize)]
struct Meta {
    cluster_id: String,
    /// Every producer id below this may have been handed out.
    producer_ids_reserved: i64,
    topics: BTreeMap<String, TopicMeta>,
}

pub struct Topic {
    pub name: String,
    pub id: Uuid,
    pub overrides: Overrides,
    /// The broker's defaults with `overrides` on top.
    pub settings: TopicSettings,
    pub partitions: Vec<Arc<Partition>>,
}

impl Topic {
    pub fn partition(&self, index: i32) -> Option<&Arc<Partition>> {
        self.partitions.get(usize::try_from(index).ok()?)
    }
}

#[derive(Default)]
struct Live {
    by_name: BTreeMap<String, Arc<Topic>>,
    by_id: HashMap<Uuid, Arc<Topic>>,
}

struct Admin {
    meta: Meta,
    next_producer_id: i64,
}

#[derive(Debug, Clone)]
pub struct Defaults {
    pub partitions: i32,
    pub settings: TopicSettings,
}

pub struct Catalog {
    dir: PathBuf,
    pub cluster_id: String,
    pub defaults: Defaults,
    live: RwLock<Live>,
    /// Serialises every change. Taken before `live`, never after.
    admin: Mutex<Admin>,
    /// Held for its lock on the data directory.
    _lock: File,
}

impl Catalog {
    pub fn open(dir: &Path, defaults: Defaults) -> anyhow::Result<Self> {
        fs::create_dir_all(dir.join("topics")).with_context(|| format!("creating {}", dir.display()))?;
        let lock = File::create(dir.join("lock"))?;
        if lock.try_lock().is_err() {
            bail!("{} is in use by another broker", dir.display());
        }

        let path = dir.join("meta.json");
        let meta = if path.exists() {
            serde_json::from_slice(&fs::read(&path)?)
                .with_context(|| format!("parsing {}", path.display()))?
        } else {
            if fs::read_dir(dir.join("topics"))?.next().is_some() {
                bail!("{} holds topics but meta.json is missing", dir.display());
            }
            let meta = Meta {
                cluster_id: Uuid::new_v4().simple().to_string(),
                producer_ids_reserved: 0,
                topics: BTreeMap::new(),
            };
            save(dir, &meta)?;
            meta
        };

        let mut live = Live::default();
        for (name, t) in &meta.topics {
            let settings = defaults
                .settings
                .with(&t.config)
                .map_err(|ApiError(_, message)| anyhow!("settings of topic {name}: {message}"))?;
            let partitions = (0..t.partitions)
                .map(|i| {
                    let log = Log::open(&partition_dir(dir, t.id, i), Limits::from(&settings))
                        .with_context(|| format!("opening {name}-{i}"))?;
                    Ok(Arc::new(Partition::new(log)))
                })
                .collect::<anyhow::Result<_>>()?;
            let overrides = t.config.clone();
            live.insert(Topic { name: name.clone(), id: t.id, overrides, settings, partitions });
        }
        for entry in fs::read_dir(dir.join("topics"))? {
            let entry = entry?;
            let id = entry.file_name().to_str().and_then(|n| Uuid::parse_str(n).ok());
            if !id.is_some_and(|id| live.by_id.contains_key(&id)) {
                warn!("{} belongs to no topic, probably left by a crash", entry.path().display());
            }
        }
        info!("opened {} with {} topics", dir.display(), live.by_name.len());
        Ok(Self {
            dir: dir.to_owned(),
            cluster_id: meta.cluster_id.clone(),
            defaults,
            live: RwLock::new(live),
            admin: Mutex::new(Admin { next_producer_id: meta.producer_ids_reserved, meta }),
            _lock: lock,
        })
    }

    pub fn by_name(&self, name: &str) -> Option<Arc<Topic>> {
        self.live.read().expect("catalog lock").by_name.get(name).cloned()
    }

    pub fn by_id(&self, id: Uuid) -> Option<Arc<Topic>> {
        self.live.read().expect("catalog lock").by_id.get(&id).cloned()
    }

    pub fn all(&self) -> Vec<Arc<Topic>> {
        self.live.read().expect("catalog lock").by_name.values().cloned().collect()
    }

    fn admin(&self) -> MutexGuard<'_, Admin> {
        self.admin.lock().expect("admin lock")
    }

    /// Creates a topic, or only checks that it could be.
    pub fn create(
        &self,
        name: &str,
        partitions: i32,
        overrides: Overrides,
        dry_run: bool,
    ) -> ApiResult<Uuid> {
        check_name(name)?;
        let settings = self.defaults.settings.with(&overrides)?;
        check_partition_count(partitions)?;
        let mut admin = self.admin();
        if admin.meta.topics.contains_key(name) {
            return fail(ResponseError::TopicAlreadyExists, format!("Topic '{name}' already exists."));
        }
        // Kafka refuses these because its metric names cannot tell them apart.
        let canonical = name.replace('.', "_");
        if let Some(other) = admin.meta.topics.keys().find(|k| k.replace('.', "_") == canonical) {
            return fail(
                ResponseError::InvalidTopicException,
                format!("Topic '{name}' collides with existing topic: {other}"),
            );
        }
        if dry_run {
            return Ok(Uuid::nil());
        }

        let id = Uuid::new_v4();
        let topic_dir = self.dir.join("topics").join(id.to_string());
        let undo = || drop(fs::remove_dir_all(&topic_dir));
        fs::create_dir(&topic_dir).map_err(storage)?;
        let logs = self.create_logs(id, 0..partitions, &settings).inspect_err(|_| undo())?;
        // Logs first: metadata must never name a partition that is not there.
        let topic = TopicMeta { id, partitions, config: overrides.clone() };
        admin.meta.topics.insert(name.to_owned(), topic);
        if let Err(e) = save(&self.dir, &admin.meta) {
            admin.meta.topics.remove(name);
            undo();
            return Err(storage(e));
        }
        self.live.write().expect("catalog lock").insert(Topic {
            name: name.to_owned(),
            id,
            overrides,
            settings,
            partitions: logs,
        });
        info!("created topic {name} with {partitions} partitions");
        Ok(id)
    }

    /// Raises the number of partitions to `total`.
    pub fn grow(&self, name: &str, total: i32, dry_run: bool) -> ApiResult<()> {
        let mut admin = self.admin();
        let Some(old) = self.by_name(name) else {
            return fail(
                ResponseError::UnknownTopicOrPartition,
                "This server does not host this topic-partition.",
            );
        };
        let current = old.partitions.len() as i32;
        if total <= current {
            return fail(
                ResponseError::InvalidPartitions,
                format!("Topic '{name}' has {current} partitions; the new count {total} must be higher."),
            );
        }
        check_partition_count(total)?;
        if dry_run {
            return Ok(());
        }
        let mut partitions = old.partitions.clone();
        partitions.extend(self.create_logs(old.id, current..total, &old.settings)?);
        admin.meta.topics.get_mut(name).expect("live topics are in meta").partitions = total;
        if let Err(e) = save(&self.dir, &admin.meta) {
            admin.meta.topics.get_mut(name).expect("just updated").partitions = current;
            self.remove_logs(old.id, current..total);
            return Err(storage(e));
        }
        self.live.write().expect("catalog lock").insert(Topic {
            name: name.to_owned(),
            id: old.id,
            overrides: old.overrides.clone(),
            settings: old.settings.clone(),
            partitions,
        });
        Ok(())
    }

    /// Changes a topic's settings. `change` gets the current overrides to edit.
    pub fn alter(
        &self,
        name: &str,
        change: impl FnOnce(&mut Overrides, &TopicSettings) -> ApiResult<()>,
        dry_run: bool,
    ) -> ApiResult<()> {
        let mut admin = self.admin();
        let Some(old) = self.by_name(name) else {
            return fail(
                ResponseError::UnknownTopicOrPartition,
                format!("The topic '{name}' does not exist."),
            );
        };
        let mut overrides = old.overrides.clone();
        change(&mut overrides, &old.settings)?;
        let settings = self.defaults.settings.with(&overrides)?;
        if dry_run {
            return Ok(());
        }
        admin.meta.topics.get_mut(name).expect("live topics are in meta").config = overrides.clone();
        if let Err(e) = save(&self.dir, &admin.meta) {
            admin.meta.topics.get_mut(name).expect("just updated").config = old.overrides.clone();
            return Err(storage(e));
        }
        for partition in &old.partitions {
            partition.log().set_limits(Limits::from(&settings));
        }
        info!("settings of topic {name} are now {overrides:?}");
        self.live.write().expect("catalog lock").insert(Topic {
            name: name.to_owned(),
            id: old.id,
            overrides,
            settings,
            partitions: old.partitions.clone(),
        });
        Ok(())
    }

    pub fn delete(&self, topic: &Topic) -> ApiResult<()> {
        let mut admin = self.admin();
        let current = admin.meta.topics.get(&topic.name).map(|t| t.id);
        if current != Some(topic.id) {
            return fail(
                ResponseError::UnknownTopicOrPartition,
                "This server does not host this topic-partition.",
            );
        }
        let meta = admin.meta.topics.remove(&topic.name).expect("checked above");
        if let Err(e) = save(&self.dir, &admin.meta) {
            admin.meta.topics.insert(topic.name.clone(), meta);
            return Err(storage(e));
        }
        {
            let mut live = self.live.write().expect("catalog lock");
            live.by_name.remove(&topic.name);
            live.by_id.remove(&topic.id);
        }
        // `topic` may be from before a partition was added, but those are new and
        // compacting them takes no time.
        topic.partitions.iter().for_each(|p| p.stop_and_wait());
        // The topic is gone either way; a failure here only leaks disk space.
        let dir = self.dir.join("topics").join(topic.id.to_string());
        if let Err(e) = fs::remove_dir_all(&dir) {
            error!("removing {}: {e}", dir.display());
        }
        info!("deleted topic {}", topic.name);
        Ok(())
    }

    fn create_logs(
        &self,
        id: Uuid,
        range: std::ops::Range<i32>,
        settings: &TopicSettings,
    ) -> ApiResult<Vec<Arc<Partition>>> {
        let limits = Limits::from(settings);
        let created = range
            .clone()
            .map(|i| Ok(Arc::new(Partition::new(Log::create(&partition_dir(&self.dir, id, i), limits)?))))
            .collect::<anyhow::Result<Vec<_>>>()
            .and_then(|logs| {
                File::open(self.dir.join("topics").join(id.to_string()))?.sync_all()?;
                File::open(self.dir.join("topics"))?.sync_all()?;
                Ok(logs)
            });
        created.map_err(|e| {
            // Otherwise a second attempt would trip over these directories.
            self.remove_logs(id, range);
            storage(e)
        })
    }

    /// Cleans up logs that were created but never became part of a topic.
    fn remove_logs(&self, id: Uuid, range: std::ops::Range<i32>) {
        for i in range {
            let _ = fs::remove_dir_all(partition_dir(&self.dir, id, i));
        }
    }

    /// A producer id never handed out before, not even before a crash.
    pub fn new_producer_id(&self) -> ApiResult<i64> {
        let mut admin = self.admin();
        if admin.next_producer_id == admin.meta.producer_ids_reserved {
            admin.meta.producer_ids_reserved += PRODUCER_ID_BLOCK;
            if let Err(e) = save(&self.dir, &admin.meta) {
                admin.meta.producer_ids_reserved -= PRODUCER_ID_BLOCK;
                return Err(storage(e));
            }
        }
        admin.next_producer_id += 1;
        Ok(admin.next_producer_id - 1)
    }

    /// Forces every log to disk, for a clean shutdown.
    pub fn sync(&self) {
        let topics = self.all();
        topics.iter().flat_map(|t| &t.partitions).for_each(|p| p.stop());
        for topic in topics {
            for (i, p) in topic.partitions.iter().enumerate() {
                if let Err(e) = p.log().sync() {
                    error!("syncing {}-{i}: {e}", topic.name);
                }
            }
        }
    }
}

impl Live {
    fn insert(&mut self, topic: Topic) {
        let topic = Arc::new(topic);
        self.by_id.insert(topic.id, Arc::clone(&topic));
        self.by_name.insert(topic.name.clone(), topic);
    }
}

fn partition_dir(dir: &Path, id: Uuid, index: i32) -> PathBuf {
    dir.join("topics").join(id.to_string()).join(index.to_string())
}

fn storage(e: impl Into<anyhow::Error>) -> ApiError {
    let e = e.into();
    error!("storage error: {e:#}");
    ApiError(ResponseError::KafkaStorageError, "Disk error; see the broker's log.".into())
}

fn save(dir: &Path, meta: &Meta) -> anyhow::Result<()> {
    replace_file(dir, "meta.json", &serde_json::to_vec_pretty(meta)?)?;
    Ok(())
}

/// Replaces a file atomically: a crash leaves the old or the new version.
/// Returns the new file, open for writing.
pub fn replace_file(dir: &Path, name: &str, content: &[u8]) -> std::io::Result<File> {
    let tmp = dir.join(format!("{name}.tmp"));
    let mut file = File::create(&tmp)?;
    file.write_all(content)?;
    file.sync_all()?;
    fs::rename(&tmp, dir.join(name))?;
    File::open(dir)?.sync_all()?;
    Ok(file)
}

pub fn check_name(name: &str) -> ApiResult<()> {
    let legal = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-');
    if name.is_empty() || name.len() > 249 || name == "." || name == ".." || !name.chars().all(legal) {
        return fail(
            ResponseError::InvalidTopicException,
            "Topic names must be 1 to 249 of a-z, A-Z, 0-9, '.', '_' and '-', and not '.' or '..'.",
        );
    }
    Ok(())
}

fn check_partition_count(n: i32) -> ApiResult<()> {
    if (1..=MAX_PARTITIONS).contains(&n) {
        return Ok(());
    }
    fail(
        ResponseError::InvalidPartitions,
        format!("Number of partitions must be between 1 and {MAX_PARTITIONS}, not {n}."),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn defaults() -> Defaults {
        Defaults { partitions: 1, settings: TopicSettings::default() }
    }

    #[test]
    fn state_survives_reopening() {
        let tmp = tempfile::tempdir().unwrap();
        let c = Catalog::open(tmp.path(), defaults()).unwrap();
        assert!(Catalog::open(tmp.path(), defaults()).is_err(), "second broker on the same directory");
        let mut config = Overrides::from([("max.message.bytes".into(), "5".into())]);
        let id = c.create("a.b", 2, config.clone(), false).unwrap();
        c.grow("a.b", 3, false).unwrap();
        let change = |o: &mut Overrides, value: &str| {
            o.insert("retention.ms".into(), value.into());
            Ok(())
        };
        c.alter("a.b", |o, _| change(o, "1"), true).unwrap();
        assert!(c.alter("a.b", |o, _| change(o, "x"), false).is_err());
        assert_eq!(c.by_id(id).unwrap().overrides, config);
        c.alter("a.b", |o, _| change(o, "7"), false).unwrap();
        change(&mut config, "7").unwrap();
        c.create("gone", 1, Overrides::new(), false).unwrap();
        c.delete(&c.by_name("gone").unwrap()).unwrap();
        let producer = c.new_producer_id().unwrap();
        let cluster = c.cluster_id.clone();
        drop(c);

        let c = Catalog::open(tmp.path(), defaults()).unwrap();
        assert_eq!(c.cluster_id, cluster);
        assert_eq!(c.all().len(), 1);
        let t = c.by_id(id).unwrap();
        assert_eq!((t.name.as_str(), t.partitions.len(), &t.overrides), ("a.b", 3, &config));
        assert_eq!((t.settings.max_message_bytes, t.settings.retention_ms), (5, 7));
        assert!(c.new_producer_id().unwrap() > producer);
        assert_eq!(fs::read_dir(tmp.path().join("topics")).unwrap().count(), 1);
    }

    #[test]
    fn bad_topics_are_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let c = Catalog::open(tmp.path(), defaults()).unwrap();
        let create = |name: &str, n| c.create(name, n, Overrides::new(), false).map_err(|e| e.0);
        create("a.b", 1).unwrap();
        assert_eq!(create("a.b", 1), Err(ResponseError::TopicAlreadyExists));
        assert_eq!(create("a_b", 1), Err(ResponseError::InvalidTopicException));
        assert_eq!(create("../x", 1), Err(ResponseError::InvalidTopicException));
        assert_eq!(create("..", 1), Err(ResponseError::InvalidTopicException));
        assert_eq!(create("x", 0), Err(ResponseError::InvalidPartitions));
    }

    #[test]
    fn missing_metadata_or_log_stops_startup() {
        let tmp = tempfile::tempdir().unwrap();
        let c = Catalog::open(tmp.path(), defaults()).unwrap();
        let id = c.create("t", 1, Overrides::new(), false).unwrap();
        drop(c);
        let meta = fs::read(tmp.path().join("meta.json")).unwrap();
        fs::remove_file(tmp.path().join("meta.json")).unwrap();
        assert!(Catalog::open(tmp.path(), defaults()).is_err());
        fs::write(tmp.path().join("meta.json"), meta).unwrap();
        fs::remove_dir_all(partition_dir(tmp.path(), id, 0)).unwrap();
        assert!(Catalog::open(tmp.path(), defaults()).is_err());
    }
}

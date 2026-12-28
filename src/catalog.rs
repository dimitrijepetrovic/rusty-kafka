//! Topics and their logs on this node, and the metadata in `meta.json`.
//!
//! Layout of the data directory:
//!
//! ```text
//! lock                        held while a broker is running
//! member                      id of this node, if it belongs to a cluster
//! meta.json                   topics, cluster id, producer id counter
//! raft.log                    what the cluster has agreed on lately
//! offsets.log                 what consumer groups have committed
//! topics/<topic id>/<n>/      the log of partition n
//! ```
//!
//! Directories are named by topic id, so a deleted and recreated topic can never
//! pick up its predecessor's data.
//!
//! In a cluster, `meta.json` says what this node has carried out. So it is known
//! after a restart which logs must be there, and which are still to be created.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock, RwLockReadGuard};
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail, ensure};
use kafka_protocol::ResponseError;
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::time::timeout;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::cluster::{Proposal, Proposals};
use crate::config::{Overrides, TopicSettings};
use crate::log::{Limits, Log, Partition};
use crate::metadata::{Address, Broker, Command, Metadata, PRODUCER_ID_BLOCK, Placement, TopicMeta, fail};
pub use crate::metadata::{ApiError, ApiResult};
use crate::raft::{self, NodeId};

/// How long to wait before trying to join again.
const RETRY: Duration = Duration::from_millis(500);
/// How long to wait for the others to know that this node stops.
const FAREWELL: Duration = Duration::from_secs(2);
/// Three ticks of the cluster, as it runs in production.
const LAST_WORDS: Duration = Duration::from_millis(300);

pub struct Topic {
    pub name: String,
    pub id: Uuid,
    pub overrides: Overrides,
    /// The broker's defaults with `overrides` on top.
    pub settings: TopicSettings,
    /// See [`TopicMeta::placement`].
    placement: Vec<Placement>,
    /// This node, if it belongs to a cluster.
    me: Option<NodeId>,
    /// One for each partition. `None` for those on other nodes.
    logs: Vec<Option<Arc<Partition>>>,
}

impl Topic {
    /// Number of partitions, wherever they are.
    pub fn len(&self) -> i32 {
        self.logs.len() as i32
    }

    pub fn is_empty(&self) -> bool {
        self.logs.is_empty()
    }

    pub fn has(&self, index: i32) -> bool {
        (0..self.len()).contains(&index)
    }

    /// A partition that this node leads.
    pub fn partition(&self, index: i32) -> Result<&Arc<Partition>, ResponseError> {
        let log = self.replica(index)?;
        let leads = self.placement(index).is_none_or(|p| p.leader == self.me);
        if leads { Ok(log) } else { Err(ResponseError::NotLeaderOrFollower) }
    }

    /// Also if this node just follows.
    pub fn replica(&self, index: i32) -> Result<&Arc<Partition>, ResponseError> {
        let log = usize::try_from(index).ok().and_then(|i| self.logs.get(i));
        log.ok_or(ResponseError::UnknownTopicOrPartition)?.as_ref().ok_or(ResponseError::NotLeaderOrFollower)
    }

    /// The partitions on this node, as leader or follower.
    pub fn local(&self) -> impl Iterator<Item = (i32, &Arc<Partition>)> {
        (0..).zip(&self.logs).filter_map(|(i, log)| Some((i, log.as_ref()?)))
    }

    /// `None` without a cluster.
    pub fn placement(&self, index: i32) -> Option<&Placement> {
        self.placement.get(usize::try_from(index).ok()?)
    }

    fn matches(&self, meta: &TopicMeta) -> bool {
        self.overrides == meta.config && self.len() == meta.partitions && self.placement == meta.placement
    }
}

#[derive(Default)]
struct Live {
    by_name: BTreeMap<String, Arc<Topic>>,
    by_id: HashMap<Uuid, Arc<Topic>>,
    /// Copies, for requests that must not wait for a change to reach the disk.
    cluster_id: String,
    brokers: BTreeMap<NodeId, Broker>,
}

impl Live {
    fn insert(&mut self, topic: Topic) {
        let topic = Arc::new(topic);
        self.by_id.insert(topic.id, Arc::clone(&topic));
        self.by_name.insert(topic.name.clone(), topic);
    }
}

#[derive(Debug, Clone)]
pub struct Defaults {
    pub partitions: i32,
    pub replication: usize,
    pub settings: TopicSettings,
}

/// What a node of a cluster needs to know about it.
struct Member {
    id: NodeId,
    nodes: AtomicUsize,
    proposals: Arc<Proposals>,
    /// Tells this run of the broker from earlier ones.
    session: Uuid,
    /// Set once clients can be sent here.
    address: OnceLock<Address>,
    /// Told when anything has changed.
    changes: watch::Sender<()>,
    leaving: watch::Sender<bool>,
}

pub struct Catalog {
    dir: PathBuf,
    pub defaults: Defaults,
    member: Option<Member>,
    live: RwLock<Live>,
    /// Locked during every change. Taken before `live`, never after.
    state: Mutex<Metadata>,
    /// Reserved, but not yet handed out.
    producer_ids: Mutex<Range<i64>>,
    /// Held for its lock on the data directory.
    _lock: File,
}

impl Catalog {
    /// For a broker on its own.
    pub fn open(dir: &Path, defaults: Defaults) -> anyhow::Result<Self> {
        Self::open_as(dir, defaults, None)
    }

    /// For node `id` of a cluster. Changes wait for [`crate::cluster::Cluster`].
    pub fn open_member(dir: &Path, defaults: Defaults, id: NodeId) -> anyhow::Result<Self> {
        let member = Member {
            id,
            nodes: AtomicUsize::new(1),
            proposals: Arc::default(),
            session: Uuid::new_v4(),
            address: OnceLock::new(),
            changes: watch::Sender::default(),
            leaving: watch::Sender::default(),
        };
        Self::open_as(dir, defaults, Some(member))
    }

    fn open_as(dir: &Path, defaults: Defaults, member: Option<Member>) -> anyhow::Result<Self> {
        fs::create_dir_all(dir.join("topics")).with_context(|| format!("creating {}", dir.display()))?;
        let lock = File::create(dir.join("lock"))?;
        if lock.try_lock().is_err() {
            bail!("{} is in use by another broker", dir.display());
        }

        let path = dir.join("meta.json");
        let fresh = !path.exists();
        check_owner(dir, member.as_ref().map(|m| m.id), fresh)?;
        let state: Metadata = if fresh {
            let used = fs::read_dir(dir.join("topics"))?.next().is_some();
            if used || dir.join(raft::store::FILE).exists() {
                bail!("{} has been used but meta.json is missing", dir.display());
            }
            let mut state = Metadata::default();
            if member.is_none() {
                state.cluster_id = Uuid::new_v4().simple().to_string();
            }
            save(dir, &state)?;
            state
        } else {
            serde_json::from_slice(&fs::read(&path)?)
                .with_context(|| format!("parsing {}", path.display()))?
        };

        let catalog = Self {
            dir: dir.to_owned(),
            defaults,
            member,
            live: RwLock::default(),
            state: Mutex::default(),
            producer_ids: Mutex::new(0..0),
            _lock: lock,
        };
        let mut live =
            Live { cluster_id: state.cluster_id.clone(), brokers: state.brokers.clone(), ..Live::default() };
        for (name, meta) in &state.topics {
            let open = |i, limits| {
                Log::open(&catalog.partition_dir(meta.id, i), limits)
                    .with_context(|| format!("opening {name}-{i}"))
            };
            let topic = catalog.topic(name, meta, open)?;
            if catalog.is_member() {
                // What this node was before may not be true any more.
                topic.local().for_each(|(_, p)| p.retire());
                catalog.remove_moved(&topic)?;
            }
            live.insert(topic);
        }
        for entry in fs::read_dir(dir.join("topics"))? {
            let entry = entry?;
            let id = entry.file_name().to_str().and_then(|n| Uuid::parse_str(n).ok());
            if !id.is_some_and(|id| live.by_id.contains_key(&id)) {
                warn!("{} belongs to no topic, probably left by a crash", entry.path().display());
            }
        }
        info!("opened {} with {} topics", dir.display(), live.by_name.len());
        *catalog.live.write().expect("catalog lock") = live;
        *catalog.state() = state;
        Ok(catalog)
    }

    /// Builds a topic, with `log` providing the partitions that belong on this node.
    fn topic(
        &self,
        name: &str,
        meta: &TopicMeta,
        mut log: impl FnMut(i32, Limits) -> anyhow::Result<Log>,
    ) -> anyhow::Result<Topic> {
        let settings = self
            .defaults
            .settings
            .with(&meta.config)
            .map_err(|ApiError(_, message)| anyhow!("settings of topic {name}: {message}"))?;
        let old = self.by_id(meta.id);
        let me = self.member.as_ref().map(|m| m.id);
        let mut logs = Vec::with_capacity(meta.partitions as usize);
        for i in 0..meta.partitions {
            logs.push(if me.is_some_and(|me| !meta.placement[i as usize].replicas.contains(&me)) {
                None
            } else if let Some(open) = old.as_ref().and_then(|t| t.logs.get(i as usize)?.as_ref()) {
                Some(Arc::clone(open))
            } else {
                Some(Arc::new(Partition::new(log(i, Limits::from(&settings))?)))
            });
        }
        Ok(Topic {
            name: name.to_owned(),
            id: meta.id,
            overrides: meta.config.clone(),
            settings,
            placement: meta.placement.clone(),
            me,
            logs,
        })
    }

    /// Removes logs of partitions that this node had before they moved elsewhere, in
    /// case it stopped before it could do so.
    fn remove_moved(&self, topic: &Topic) -> anyhow::Result<()> {
        for i in (0..topic.len()).filter(|i| topic.logs[*i as usize].is_none()) {
            let dir = self.partition_dir(topic.id, i);
            if dir.exists() {
                info!("removing {}, as {}-{i} has moved to other nodes", dir.display(), topic.name);
                fs::remove_dir_all(&dir)?;
            }
        }
        Ok(())
    }

    fn live(&self) -> RwLockReadGuard<'_, Live> {
        self.live.read().expect("catalog lock")
    }

    fn state(&self) -> MutexGuard<'_, Metadata> {
        self.state.lock().expect("metadata lock")
    }

    pub fn by_name(&self, name: &str) -> Option<Arc<Topic>> {
        self.live().by_name.get(name).cloned()
    }

    pub fn by_id(&self, id: Uuid) -> Option<Arc<Topic>> {
        self.live().by_id.get(&id).cloned()
    }

    pub fn all(&self) -> Vec<Arc<Topic>> {
        self.live().by_name.values().cloned().collect()
    }

    /// Where the data is.
    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn cluster_id(&self) -> String {
        self.live().cluster_id.clone()
    }

    /// The brokers that are running. Empty without a cluster.
    pub fn brokers(&self) -> BTreeMap<NodeId, Address> {
        let live = self.live();
        live.brokers.iter().filter(|(_, b)| b.up).map(|(node, b)| (*node, b.address.clone())).collect()
    }

    /// Runs that are up, by node.
    pub(crate) fn sessions(&self) -> BTreeMap<NodeId, Uuid> {
        self.live().brokers.iter().filter(|(_, b)| b.up).map(|(node, b)| (*node, b.session)).collect()
    }

    /// The topics with these ids, as they are while `session` is the current run of
    /// `node`. `None` if it is not.
    pub(crate) fn topics_for(
        &self,
        node: NodeId,
        session: Uuid,
        ids: impl Iterator<Item = Uuid>,
    ) -> Option<HashMap<Uuid, Arc<Topic>>> {
        let live = self.live();
        live.brokers.get(&node).filter(|b| b.up && b.session == session)?;
        Some(ids.filter_map(|id| Some((id, Arc::clone(live.by_id.get(&id)?)))).collect())
    }

    /// This run of this node, if it belongs to a cluster.
    pub(crate) fn session(&self) -> Option<Uuid> {
        self.member.as_ref().map(|m| m.session)
    }

    /// Sees every change to what this node knows of the cluster.
    pub(crate) fn changes(&self) -> watch::Receiver<()> {
        self.member.as_ref().map_or_else(|| watch::channel(()).1, |m| m.changes.subscribe())
    }

    pub fn metadata(&self) -> Metadata {
        self.state().clone()
    }

    pub fn is_member(&self) -> bool {
        self.member.is_some()
    }

    pub(crate) fn proposals(&self) -> Option<&Arc<Proposals>> {
        self.member.as_ref().map(|m| &m.proposals)
    }

    /// How many nodes the cluster has, whether they are up or not.
    pub(crate) fn nodes(&self) -> usize {
        self.member.as_ref().map_or(1, |m| m.nodes.load(Ordering::Relaxed))
    }

    pub(crate) fn set_nodes(&self, count: usize) {
        if let Some(member) = &self.member {
            member.nodes.store(count, Ordering::Relaxed);
        }
    }

    /// Index of the last command that was carried out, and the nodes that are not to
    /// take part any more. `None` while something is being carried out.
    pub(crate) fn removed(&self) -> Option<(u64, BTreeSet<NodeId>)> {
        let state = self.state.try_lock().ok()?;
        Some((state.applied, state.removed.clone()))
    }

    /// Removes a node from the cluster. Only for members.
    pub(crate) async fn unregister(&self, node: NodeId) -> ApiResult<()> {
        let proposals = self.proposals().expect("a member of a cluster");
        proposals.submit(Command::Unregister { node }).await.map(drop)
    }

    /// Makes this broker known to the cluster. Afterwards, this node knows
    /// everything that was agreed on before. Keeps trying until dropped.
    pub async fn join(&self, address: Address) {
        let Some(member) = &self.member else { return };
        self.register(member, address.clone()).await;
        info!("joined cluster {} as node {}", self.cluster_id(), member.id);
        let _ = member.address.set(address);
        // For `stay`, which can do nothing without the address.
        member.changes.send_replace(());
    }

    async fn register(&self, member: &Member, address: Address) {
        let cluster_id = Uuid::new_v4().simple().to_string();
        let command = Command::Register { node: member.id, address, cluster_id, session: member.session };
        while let Err(ApiError(_, message)) = member.proposals.submit(command.clone()).await {
            warn!("could not join the cluster yet: {message}");
            tokio::time::sleep(RETRY).await;
        }
    }

    /// Corrects the others whenever they take this node to be down.
    pub(crate) async fn stay(&self) {
        let Some(member) = &self.member else { return };
        let (mut changes, mut leaving) = (member.changes.subscribe(), member.leaving.subscribe());
        loop {
            tokio::select! {
                Ok(()) = changes.changed() => {}
                Ok(_) = leaving.wait_for(|leaving| *leaving) => return,
                else => return,
            }
            // A delayed registration of an earlier run can also be the reason.
            let down = !self.sessions().get(&member.id).is_some_and(|session| *session == member.session);
            if let Some(address) = member.address.get().filter(|_| down) {
                warn!("the others took this node to be down");
                tokio::select! {
                    () = self.register(member, address.clone()) => {}
                    Ok(_) = leaving.wait_for(|leaving| *leaving) => return,
                }
            }
        }
    }

    /// Hands over to the other nodes before this one stops, if they answer soon.
    pub async fn leave(&self) {
        let Some(member) = &self.member else { return };
        member.leaving.send_replace(true);
        let command = Command::Down { node: member.id, session: member.session };
        if !matches!(timeout(FAREWELL, member.proposals.submit(command)).await, Ok(Ok(_))) {
            warn!("the other nodes do not know that this one stops");
            return;
        }
        // If this node leads the cluster, the others only learn from its next messages
        // that this is agreed. Without those they would have to elect somebody first.
        tokio::time::sleep(LAST_WORDS).await;
    }

    /// Carries out a command, on all nodes if there is a cluster. May block for long.
    fn execute(&self, command: Command) -> ApiResult<i64> {
        if let Some(proposals) = self.proposals() {
            return Handle::current().block_on(proposals.submit(command));
        }
        let mut state = self.state();
        let mut next = state.clone();
        let result = next.apply(&command)?;
        self.realise(&mut state, next).map_err(|e| {
            error!("storage error: {e:#}");
            ApiError(ResponseError::KafkaStorageError, "Disk error; see the broker's log.".into())
        })?;
        Ok(result)
    }

    /// Looks for something that is to be changed. If this node does not know it, it may just
    /// be behind: another node may have confirmed the creation already. So it first catches up
    /// with all that was agreed before this call.
    pub(crate) async fn find<T>(&self, look: impl Fn(&Self) -> Option<T>) -> ApiResult<Option<T>> {
        let found = look(self);
        let (None, Some(proposals)) = (&found, self.proposals()) else { return Ok(found) };
        // Changes nothing, but this node has to carry out everything before it.
        proposals.submit(Command::Elect { partitions: Vec::new() }).await?;
        Ok(look(self))
    }

    /// As `find`, for those that may block.
    pub(crate) fn find_blocking<T>(&self, look: impl Fn(&Self) -> Option<T>) -> ApiResult<Option<T>> {
        // Not every user of a single node has a runtime.
        if self.proposals().is_none() {
            return Ok(look(self));
        }
        Handle::current().block_on(self.find(look))
    }

    /// As `execute`, but only finds out whether it would work.
    fn rehearse(&self, command: &Command) -> ApiResult<i64> {
        self.metadata().apply(command)
    }

    /// Carries out what the cluster has agreed on, unless that was done before a
    /// restart. An error means that this node differs from the others now.
    pub(crate) fn commit(
        &self,
        index: u64,
        proposal: Option<Proposal>,
    ) -> anyhow::Result<Option<ApiResult<i64>>> {
        let mut state = self.state();
        if index <= state.applied {
            return Ok(None);
        }
        ensure!(index == state.applied + 1, "entry {index} follows {}", state.applied);
        let Some(Proposal { id, command }) = proposal else {
            state.applied = index;
            return Ok(None);
        };
        let mut next = state.clone();
        next.applied = index;
        if !next.remember(id) {
            *state = next;
            // Its result has been passed on, unless that was part of a snapshot.
            return Ok(Some(fail(ResponseError::RequestTimedOut, "The outcome is not known.")));
        }
        let result = next.apply(&command);
        match result {
            Ok(_) => self.realise(&mut state, next)?,
            // Need not be saved: it would fail in the same way again.
            Err(_) => *state = next,
        }
        Ok(Some(result))
    }

    /// Skips to a later state of the cluster.
    pub(crate) fn restore(&self, next: &Metadata) -> anyhow::Result<()> {
        let mut state = self.state();
        if next.applied > state.applied {
            self.realise(&mut state, next.clone())?;
        }
        Ok(())
    }

    /// Makes `next` the current state, and creates and deletes logs accordingly.
    /// After an error everything is as before.
    fn realise(&self, state: &mut Metadata, next: Metadata) -> anyhow::Result<()> {
        // Logs first: metadata must never name a partition that is not there.
        let mut created = Vec::new();
        let changed = self.prepare(&next, &mut created).and_then(|changed| {
            save(&self.dir, &next)?;
            Ok(changed)
        });
        let changed = changed.inspect_err(|_| {
            for dir in &created {
                let _ = fs::remove_dir_all(dir);
            }
        })?;
        *state = next;

        // Until the cluster has heard of this run, others may lead what this node led.
        let active = self
            .member
            .as_ref()
            .filter(|m| state.brokers.get(&m.id).is_some_and(|b| b.up && b.session == m.session));
        let now = Instant::now();
        // Partitions that have moved to other nodes.
        let mut moved = Vec::new();
        for topic in &changed {
            let limits = Limits::from(&topic.settings);
            for (i, p) in topic.local() {
                p.log().set_limits(limits);
                match (topic.placement(i), active) {
                    (Some(placement), Some(member)) => p.assign(member.id, placement, now),
                    (Some(_), None) => p.retire(),
                    (None, _) => {}
                }
            }
            let old = self.by_id(topic.id);
            for (i, p) in old.iter().flat_map(|old| old.local()) {
                if topic.logs[i as usize].is_none() {
                    moved.push((topic.name.clone(), i, self.partition_dir(topic.id, i), Arc::clone(p)));
                }
            }
            if old.is_some_and(|old| old.overrides == topic.overrides && old.len() == topic.len()) {
                continue;
            }
            info!("topic {}: {} partitions, settings {:?}", topic.name, topic.len(), topic.overrides);
        }
        let mut gone = Vec::new();
        {
            let mut live = self.live.write().expect("catalog lock");
            live.by_name.retain(|name, topic| {
                let keep = state.topics.get(name).is_some_and(|meta| meta.id == topic.id);
                if !keep {
                    gone.push(Arc::clone(topic));
                }
                keep
            });
            gone.iter().for_each(|topic| drop(live.by_id.remove(&topic.id)));
            changed.into_iter().for_each(|topic| live.insert(topic));
            live.cluster_id.clone_from(&state.cluster_id);
            live.brokers.clone_from(&state.brokers);
        }
        if let Some(member) = &self.member {
            member.changes.send_replace(());
        }
        for (name, i, dir, p) in moved {
            p.retire();
            p.stop_and_wait();
            // What is left will be removed at the next start.
            match fs::remove_dir_all(&dir) {
                Err(e) if e.kind() != ErrorKind::NotFound => error!("removing {}: {e}", dir.display()),
                _ => info!("{name}-{i} has moved to other nodes"),
            }
        }
        for topic in gone {
            for (_, p) in topic.local() {
                p.retire();
                p.stop_and_wait();
            }
            // The topic is gone either way; a failure here only leaks disk space.
            let dir = self.topic_dir(topic.id);
            match fs::remove_dir_all(&dir) {
                Err(e) if e.kind() != ErrorKind::NotFound => error!("removing {}: {e}", dir.display()),
                _ => {}
            }
            info!("deleted topic {}", topic.name);
        }
        Ok(())
    }

    /// Topics that are new or different in `next`. Lists directories in `created`
    /// before creating them.
    fn prepare(&self, next: &Metadata, created: &mut Vec<PathBuf>) -> anyhow::Result<Vec<Topic>> {
        let mut changed = Vec::new();
        for (name, meta) in &next.topics {
            if self.by_id(meta.id).is_some_and(|t| t.matches(meta)) {
                continue;
            }
            let dir = self.topic_dir(meta.id);
            let before = created.len();
            let topic = self.topic(name, meta, |i, limits| {
                if !dir.exists() {
                    created.push(dir.clone());
                    fs::create_dir(&dir)?;
                }
                let dir = self.partition_dir(meta.id, i);
                remove_unused(&dir)?;
                created.push(dir.clone());
                Log::create(&dir, limits)
            })?;
            if created.len() > before {
                File::open(&dir)?.sync_all()?;
                File::open(self.dir.join("topics"))?.sync_all()?;
            }
            changed.push(topic);
        }
        Ok(changed)
    }

    /// Creates a topic, or only checks that it could be. `assignment` can name the
    /// nodes for each partition, otherwise `replication` of them are chosen.
    pub fn create(
        &self,
        name: &str,
        partitions: i32,
        replication: usize,
        assignment: Vec<Vec<NodeId>>,
        overrides: Overrides,
        dry_run: bool,
    ) -> ApiResult<Uuid> {
        check_name(name)?;
        self.defaults.settings.with(&overrides)?;
        let id = if dry_run { Uuid::nil() } else { Uuid::new_v4() };
        let (name, config) = (name.to_owned(), overrides);
        let command = Command::Create { name, id, partitions, replication, config, assignment };
        if dry_run { self.rehearse(&command) } else { self.execute(command) }.map(|_| id)
    }

    /// Raises the number of partitions to `total`.
    pub fn grow(&self, name: &str, total: i32, assignment: Vec<Vec<NodeId>>, dry_run: bool) -> ApiResult<()> {
        let command = Command::Grow { name: name.to_owned(), total, assignment };
        if dry_run { self.rehearse(&command) } else { self.execute(command) }.map(drop)
    }

    /// Changes a topic's settings. `change` gets the current overrides to edit.
    pub fn alter(
        &self,
        name: &str,
        change: impl Fn(&mut Overrides, &TopicSettings) -> ApiResult<()>,
        dry_run: bool,
    ) -> ApiResult<()> {
        loop {
            let Some(topic) = self.find_blocking(|catalog| catalog.by_name(name))? else {
                return fail(
                    ResponseError::UnknownTopicOrPartition,
                    format!("The topic '{name}' does not exist."),
                );
            };
            let mut new = topic.overrides.clone();
            change(&mut new, &topic.settings)?;
            self.defaults.settings.with(&new)?;
            if dry_run {
                return Ok(());
            }
            match self.execute(Command::Configure { id: topic.id, old: topic.overrides.clone(), new }) {
                // Someone else was faster, and this node knows about it by now.
                Err(ApiError(ResponseError::InvalidUpdateVersion, _)) => {}
                result => return result.map(drop),
            }
        }
    }

    /// Has the preferred leaders of these partitions lead, where they can.
    pub fn elect(&self, partitions: Vec<(Uuid, i32)>) -> ApiResult<()> {
        self.execute(Command::Elect { partitions }).map(drop)
    }

    /// Has a partition move to these nodes, or stop moving. Only for members.
    pub(crate) async fn reassign(
        &self,
        topic: Uuid,
        partition: i32,
        target: Option<Vec<NodeId>>,
    ) -> ApiResult<()> {
        let proposals = self.proposals().expect("only a member's partitions move");
        proposals.submit(Command::Move { topic, partition, target }).await.map(drop)
    }

    pub fn delete(&self, topic: &Topic) -> ApiResult<()> {
        self.execute(Command::Delete { id: topic.id }).map(drop)
    }

    /// A producer id never handed out before, not even before a crash.
    pub fn new_producer_id(&self) -> ApiResult<i64> {
        let mut ids = self.producer_ids.lock().expect("producer ids lock");
        if ids.is_empty() {
            let first = self.execute(Command::ReserveProducerIds)?;
            *ids = first..first + PRODUCER_ID_BLOCK;
        }
        Ok(ids.next().expect("just filled"))
    }

    /// Forces every log to disk, for a clean shutdown.
    pub fn sync(&self) {
        let topics = self.all();
        topics.iter().flat_map(|t| t.local()).for_each(|(_, p)| p.stop());
        for topic in topics {
            for (i, p) in topic.local() {
                if let Err(e) = p.log().sync() {
                    error!("syncing {}-{i}: {e}", topic.name);
                }
            }
        }
    }

    fn topic_dir(&self, id: Uuid) -> PathBuf {
        self.dir.join("topics").join(id.to_string())
    }

    fn partition_dir(&self, id: Uuid, index: i32) -> PathBuf {
        self.topic_dir(id).join(index.to_string())
    }
}

/// Makes sure that a data directory is not used by another node, or by a single
/// broker after it was part of a cluster. Neither would know about its contents.
fn check_owner(dir: &Path, me: Option<NodeId>, fresh: bool) -> anyhow::Result<()> {
    let owner = match fs::read_to_string(dir.join("member")) {
        Ok(id) => Some(id.trim().parse::<NodeId>().context("parsing the file `member`")?),
        Err(e) if e.kind() == ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    match (owner, me) {
        (None, Some(me)) if fresh => {
            replace_file(dir, "member", format!("{me}\n").as_bytes())?;
        }
        (None, Some(_)) => bail!(
            "{} belongs to a broker without a cluster, which cannot be converted. Start with an empty directory",
            dir.display()
        ),
        (Some(owner), None) => {
            bail!("{} belongs to node {owner} of a cluster, but no cluster was given", dir.display());
        }
        (Some(owner), Some(me)) => {
            ensure!(owner == me, "{} belongs to node {owner}, not to node {me}", dir.display());
        }
        (None, None) => {}
    }
    Ok(())
}

/// Removes what a crash has left of creating a log, but never any records.
fn remove_unused(dir: &Path) -> anyhow::Result<()> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    for entry in entries {
        let entry = entry?;
        ensure!(
            entry.metadata()?.len() == 0,
            "{} has data, but meta.json does not mention it",
            entry.path().display()
        );
    }
    fs::remove_dir_all(dir)?;
    Ok(())
}

fn save(dir: &Path, meta: &Metadata) -> anyhow::Result<()> {
    replace_file(dir, "meta.json", &serde_json::to_vec_pretty(meta)?)?;
    Ok(())
}

/// Replaces a file atomically: a crash leaves the old or the new version.
/// Returns the new file, open for writing.
pub fn replace_file(dir: &Path, name: &str, content: &[u8]) -> std::io::Result<File> {
    let tmp = dir.join(format!("{name}.tmp"));
    // A journal also reads what it has written.
    let mut file = File::options().read(true).write(true).create(true).truncate(true).open(&tmp)?;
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

#[cfg(test)]
mod tests {
    use super::*;

    fn defaults() -> Defaults {
        Defaults { partitions: 1, replication: 1, settings: TopicSettings::default() }
    }

    #[test]
    fn state_survives_reopening() {
        let tmp = tempfile::tempdir().unwrap();
        let c = Catalog::open(tmp.path(), defaults()).unwrap();
        assert!(Catalog::open(tmp.path(), defaults()).is_err(), "second broker on the same directory");
        let mut config = Overrides::from([("max.message.bytes".into(), "5".into())]);
        let id = c.create("a.b", 2, 1, vec![], config.clone(), false).unwrap();
        c.grow("a.b", 3, vec![], false).unwrap();
        let change = |o: &mut Overrides, value: &str| {
            o.insert("retention.ms".into(), value.into());
            Ok(())
        };
        c.alter("a.b", |o, _| change(o, "1"), true).unwrap();
        assert!(c.alter("a.b", |o, _| change(o, "x"), false).is_err());
        assert_eq!(c.by_id(id).unwrap().overrides, config);
        c.alter("a.b", |o, _| change(o, "7"), false).unwrap();
        change(&mut config, "7").unwrap();
        c.create("gone", 1, 1, vec![], Overrides::new(), false).unwrap();
        c.delete(&c.by_name("gone").unwrap()).unwrap();
        let producer = c.new_producer_id().unwrap();
        let cluster = c.cluster_id();
        drop(c);

        let c = Catalog::open(tmp.path(), defaults()).unwrap();
        assert_eq!(c.cluster_id(), cluster);
        assert_eq!(c.all().len(), 1);
        let t = c.by_id(id).unwrap();
        assert_eq!((t.name.as_str(), t.len(), &t.overrides), ("a.b", 3, &config));
        assert_eq!((t.settings.max_message_bytes, t.settings.retention_ms), (5, 7));
        assert!(c.new_producer_id().unwrap() > producer);
        assert_eq!(fs::read_dir(tmp.path().join("topics")).unwrap().count(), 1);
    }

    #[test]
    fn bad_topics_are_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let c = Catalog::open(tmp.path(), defaults()).unwrap();
        let create = |name: &str, n| c.create(name, n, 1, vec![], Overrides::new(), false).map_err(|e| e.0);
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
        let id = c.create("t", 1, 1, vec![], Overrides::new(), false).unwrap();
        drop(c);
        let meta = fs::read(tmp.path().join("meta.json")).unwrap();
        fs::remove_file(tmp.path().join("meta.json")).unwrap();
        assert!(Catalog::open(tmp.path(), defaults()).is_err());
        fs::write(tmp.path().join("meta.json"), meta).unwrap();
        fs::remove_dir_all(tmp.path().join("topics").join(id.to_string()).join("0")).unwrap();
        assert!(Catalog::open(tmp.path(), defaults()).is_err());
    }

    fn member(dir: &Path, id: NodeId) -> anyhow::Result<Catalog> {
        let defaults = Defaults { partitions: 1, replication: 1, settings: TopicSettings::default() };
        Catalog::open_member(dir, defaults, id)
    }

    #[test]
    fn a_partition_that_moves_away_is_removed() {
        let tmp = tempfile::tempdir().unwrap();
        let c = member(tmp.path(), 1).unwrap();
        let id = Uuid::new_v4();
        let to = |node| proposal(Command::Move { topic: id, partition: 0, target: Some(vec![node]) });
        let synced = |version, isr: &[NodeId]| {
            let isr = isr.to_vec();
            let change = crate::metadata::IsrChange { topic: id, partition: 0, epoch: 0, version, isr };
            proposal(Command::Isr { changes: vec![change] })
        };
        for (i, entry) in [register(1), register(2), creation("t", id, vec![1, 2]), to(2)].iter().enumerate()
        {
            c.commit(i as u64 + 1, entry.clone()).unwrap();
        }
        let dir = c.partition_dir(id, 0);
        let log = Arc::clone(c.by_name("t").unwrap().replica(0).unwrap());
        assert!(dir.exists());
        c.commit(5, synced(1, &[1, 2])).unwrap();
        assert!(!dir.exists() && log.log().leads_in().is_none());
        assert_eq!(c.by_name("t").unwrap().local().count(), 0);

        // It stopped before the files were gone.
        drop(c);
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("00000000000000000000.log"), "x").unwrap();
        let c = member(tmp.path(), 1).unwrap();
        assert!(!dir.exists());
        // And back again.
        c.commit(6, to(1)).unwrap();
        assert!(dir.exists() && c.by_name("t").unwrap().replica(0).is_ok());
    }

    fn proposal(command: Command) -> Option<Proposal> {
        Some(Proposal { id: Uuid::new_v4(), command })
    }

    fn register(node: NodeId) -> Option<Proposal> {
        let address = Address { host: "h".into(), port: 1 };
        proposal(Command::Register {
            node,
            address,
            cluster_id: "c".into(),
            session: Uuid::from_u128(node as u128),
        })
    }

    fn creation(name: &str, id: Uuid, assignment: Vec<NodeId>) -> Option<Proposal> {
        let partitions = assignment.len() as i32;
        let config = Overrides::new();
        let assignment = assignment.into_iter().map(|node| vec![node]).collect();
        proposal(Command::Create { name: name.into(), id, partitions, replication: 1, config, assignment })
    }

    #[test]
    fn a_member_can_repeat_what_it_did_before_a_restart() {
        let tmp = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4();
        let create = creation("t", id, vec![1, 2, 1]);
        let log = [
            register(1),
            None,
            register(2),
            create.clone(),
            // Fails, and so is not saved by itself.
            creation("t", Uuid::new_v4(), vec![1]),
            proposal(Command::Delete { id }),
            // Arrived twice. The topic must stay deleted.
            create,
            creation("u", Uuid::new_v4(), vec![2, 1]),
        ];
        let c = member(tmp.path(), 1).unwrap();
        for (i, entry) in log.iter().enumerate() {
            c.commit(i as u64 + 1, entry.clone()).unwrap();
            if let Some(t) = c.by_name("t") {
                assert_eq!(t.local().map(|(i, _)| i).collect::<Vec<_>>(), [0, 2]);
                assert_eq!(t.partition(1).err(), Some(ResponseError::NotLeaderOrFollower));
                assert_eq!(t.partition(3).err(), Some(ResponseError::UnknownTopicOrPartition));
            }
        }
        let state = c.metadata();
        assert_eq!(state.topics.keys().collect::<Vec<_>>(), ["u"]);
        assert!(!c.topic_dir(id).exists());
        assert!(c.commit(20, None).is_err(), "a gap went unnoticed");

        // Another node can take over the result at once.
        let other = tempfile::tempdir().unwrap();
        let o = member(other.path(), 2).unwrap();
        o.restore(&state).unwrap();
        assert_eq!(o.by_name("u").unwrap().local().map(|(i, _)| i).collect::<Vec<_>>(), [0]);
        assert_eq!(o.cluster_id(), "c");

        // The file can lag behind memory, but following the log again leads to the same.
        for known in 0..log.len() {
            let tmp = tempfile::tempdir().unwrap();
            let c = member(tmp.path(), 1).unwrap();
            let follow = |c: &Catalog| {
                for (i, entry) in log.iter().enumerate() {
                    c.commit(i as u64 + 1, entry.clone()).unwrap();
                }
            };
            log[..known].iter().enumerate().for_each(|(i, e)| drop(c.commit(i as u64 + 1, e.clone())));
            drop(c);
            let c = member(tmp.path(), 1).unwrap();
            follow(&c);
            assert_eq!(c.metadata(), state);
        }
    }

    #[test]
    fn leftovers_of_a_crash_are_replaced_unless_they_have_data() {
        for data in ["", "x"] {
            let tmp = tempfile::tempdir().unwrap();
            let c = member(tmp.path(), 1).unwrap();
            c.commit(1, register(1)).unwrap();
            let id = Uuid::new_v4();
            let left = c.partition_dir(id, 0);
            fs::create_dir_all(&left).unwrap();
            fs::write(left.join("00000000000000000000.log"), data).unwrap();
            let result = c.commit(2, creation("t", id, vec![1]));
            assert_eq!(result.is_ok(), data.is_empty());
            assert_eq!(c.by_name("t").is_some(), data.is_empty());
            assert!(left.exists());
        }
    }

    #[test]
    fn data_directories_cannot_be_mixed_up() {
        let tmp = tempfile::tempdir().unwrap();
        drop(member(tmp.path(), 1).unwrap());
        assert!(member(tmp.path(), 1).is_ok());
        assert!(member(tmp.path(), 2).is_err());
        let defaults = Defaults { partitions: 1, replication: 1, settings: TopicSettings::default() };
        assert!(Catalog::open(tmp.path(), defaults.clone()).is_err());
        fs::write(tmp.path().join("raft.log"), "").unwrap();
        fs::remove_file(tmp.path().join("meta.json")).unwrap();
        assert!(member(tmp.path(), 1).is_err());

        let single = tempfile::tempdir().unwrap();
        drop(Catalog::open(single.path(), defaults.clone()).unwrap());
        assert!(member(single.path(), 1).is_err());
        assert!(Catalog::open(single.path(), defaults).is_ok());
    }
}

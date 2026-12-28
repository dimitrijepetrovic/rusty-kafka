//! Runs Raft between the nodes of a cluster, so that all have the same metadata.
//!
//! ```text
//!  request on any node ──► Proposals ──► leader ──► Raft log on a majority
//!                              ▲                            │
//!                              └── answer ◄── Catalog ◄─────┘ on every node
//! ```
//!
//! The node that got a request waits until it has itself carried out the command.
//! It then knows the outcome without being told, and its answer agrees with what it
//! says afterwards.
//!
//! The nodes that a cluster starts with are given to each of them. Later, the leader
//! adds nodes that ask for it, first without a vote until they have caught up, and
//! takes the votes of those that were unregistered. Raft makes sure that all agree on
//! who takes part; see [`crate::raft`].
//!
//! Nodes talk over connections of their own, without encryption or authentication.
//! Each node opens one to every other node and only sends on it. Whatever is lost
//! on the way, Raft or the waiting node sends again. Others, to the same port, serve
//! to copy partitions and to ask questions; see [`crate::replication`] and
//! [`crate::calls`].

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use anyhow::{Context, anyhow, ensure};
use kafka_protocol::ResponseError;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::{JoinSet, block_in_place};
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::calls::{self, Calls, Question};
use crate::catalog::Catalog;
use crate::metadata::{ApiResult, Command, Metadata, fail};
use crate::raft::store::{FILE, Store};
use crate::raft::{Entry, Life, Member, Members, Message, NodeId, Party, Raft, Snapshot};
use crate::replication;
use crate::server::{MAX_REQUEST, read_frame};

/// Changes when nodes of different versions could misunderstand each other.
const PROTOCOL: u32 = 4;
/// How long a request waits to be carried out.
const PATIENCE: Duration = Duration::from_secs(10);
/// Ticks after which a command that has not been carried out is sent again.
const RESEND_TICKS: u64 = 10;
/// Ticks without a word after which the leader takes a node to be down.
const DOWN_TICKS: u64 = 30;
/// How often to check whether followers keep up, and for how long they may not.
const ISR_CHECK_TICKS: u32 = 5;
const LAG_TICKS: u32 = 100;
/// Commands after which a snapshot replaces them.
pub const SNAPSHOT_EVERY: u64 = if cfg!(debug_assertions) { 50 } else { 1000 };
/// Messages that may wait for one node. Beyond that they are dropped.
const QUEUE: usize = 1000;
/// For the last messages of a node that was removed.
const LAST_WORDS: Duration = Duration::from_millis(300);
/// Limits on connecting, and on how long sent data may stay unacknowledged.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const SILENCE: Duration = Duration::from_secs(5);
const RECONNECT: Duration = Duration::from_millis(500);

#[derive(Debug, Clone)]
pub struct Config {
    pub id: NodeId,
    /// Where nodes listen for the others, including this one. A new cluster consists of
    /// these; later they only say where to find nodes that have moved.
    pub nodes: BTreeMap<NodeId, String>,
    /// Whether a node without data joins a cluster that exists.
    pub join: bool,
    /// Raft's unit of time. Elections take some 10 to 20.
    pub tick: Duration,
    /// How often preferred leaders get their partitions back, zero for never.
    pub rebalance: Duration,
}

/// Reads a list like `1=host:9093,2=other:9093`.
pub fn parse_nodes(list: &str) -> anyhow::Result<BTreeMap<NodeId, String>> {
    let mut nodes = BTreeMap::new();
    for item in list.split(',') {
        let node = item.trim().split_once('=').and_then(|(id, address)| {
            let (host, port) = address.rsplit_once(':')?;
            let valid = !host.is_empty() && port.parse::<u16>().is_ok_and(|p| p > 0);
            Some((id.parse().ok().filter(|id| *id >= 0 && valid)?, address))
        });
        let (id, address): (NodeId, _) = node.with_context(|| format!("'{item}' is not id=host:port"))?;
        ensure!(nodes.values().all(|a| a != address), "{address} is listed twice");
        ensure!(nodes.insert(id, address.to_owned()).is_none(), "node {id} is listed twice");
    }
    Ok(nodes)
}

/// A command with an id, by which it is recognised if it arrives twice.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Proposal {
    pub id: Uuid,
    pub command: Command,
}

/// What a connection is for.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
enum Purpose {
    /// More envelopes follow.
    Raft,
    /// See [`crate::replication`].
    Copies,
    /// See [`crate::calls`].
    Calls,
}

#[derive(Serialize, Deserialize)]
enum Envelope {
    /// Comes first on each connection. What other versions lack has a default, so that
    /// they can be told apart.
    Hello {
        protocol: u32,
        from: NodeId,
        #[serde(default)]
        life: Life,
        /// Where the sender listens.
        #[serde(default)]
        address: String,
        to: NodeId,
        /// The nodes that the sender's cluster started with, unless they have changed.
        #[serde(default)]
        founders: Option<Vec<NodeId>>,
        purpose: Purpose,
    },
    /// For one life of the node that gets it.
    Raft(Life, Message<Proposal, Metadata>),
    /// To the leader: this node, which may be another than the sender, wants to join.
    Join { node: NodeId, life: Life, address: String },
    /// The answer if that is not possible.
    Turned { life: Life, reason: String },
    /// To the leader, for it to propose.
    Forward(Proposal),
}

struct Waiting {
    command: Command,
    /// The tick at which it was last sent.
    sent: Option<u64>,
    answer: oneshot::Sender<ApiResult<i64>>,
}

/// Commands from this node that have yet to be carried out.
pub struct Proposals {
    waiting: Mutex<HashMap<Uuid, Waiting>>,
    added: Notify,
    /// -1 if unknown.
    leader: AtomicI32,
}

impl Default for Proposals {
    fn default() -> Self {
        Self { waiting: Mutex::default(), added: Notify::new(), leader: AtomicI32::new(-1) }
    }
}

impl Proposals {
    fn waiting(&self) -> MutexGuard<'_, HashMap<Uuid, Waiting>> {
        self.waiting.lock().expect("proposals lock")
    }

    pub fn leader(&self) -> Option<NodeId> {
        Some(self.leader.load(Ordering::Relaxed)).filter(|id| *id >= 0)
    }

    /// Returns once this node has carried out the command. After `RequestTimedOut`
    /// it may still happen.
    pub async fn submit(&self, command: Command) -> ApiResult<i64> {
        let id = Uuid::new_v4();
        let (answer, result) = oneshot::channel();
        self.waiting().insert(id, Waiting { command, sent: None, answer });
        self.added.notify_one();
        if let Ok(Ok(result)) = timeout(PATIENCE, result).await {
            return result;
        }
        self.waiting().remove(&id);
        fail(
            ResponseError::RequestTimedOut,
            "The cluster did not agree in time; is a majority of it running?",
        )
    }

    fn answer(&self, id: Uuid, result: ApiResult<i64>) {
        if let Some(waiting) = self.waiting().remove(&id) {
            // Whoever asked may have given up.
            let _ = waiting.answer.send(result);
        }
    }
}

/// What Raft hands to the thread that carries it out.
enum Work {
    Snapshot(Arc<Snapshot<Metadata>>),
    Entry(u64, Entry<Proposal>),
}

/// The connections to another node.
struct Link {
    address: String,
    queue: mpsc::Sender<Envelope>,
    /// The tick at which the node was last heard from.
    heard: u64,
    /// They end together with this.
    _tasks: JoinSet<()>,
}

/// This node's part in the cluster.
pub struct Cluster {
    me: Arc<Me>,
    calls: Arc<Calls>,
    config: Config,
    raft: Raft<Proposal, Metadata>,
    store: Store,
    catalog: Arc<Catalog>,
    proposals: Arc<Proposals>,
    /// As of the last time that connections were adapted to them.
    members: Arc<Members>,
    /// To members, and to others that this node has heard from lately.
    links: HashMap<NodeId, Link>,
    /// Where nodes say that they are.
    introduced: HashMap<NodeId, (Life, String)>,
    /// Why this node cannot join.
    turned: Option<String>,
    now: u64,
    /// Leader and term when commands were last sent.
    sent_to: Option<(NodeId, u64)>,
    /// The tick at which each node was last heard from, as far as the leader cares.
    heard: HashMap<NodeId, u64>,
}

impl Cluster {
    pub fn open(dir: &Path, config: Config, catalog: Arc<Catalog>) -> anyhow::Result<Self> {
        let own = config.nodes.get(&config.id);
        let address =
            own.with_context(|| format!("node {} is not in the cluster's list", config.id))?.clone();
        ensure!(
            !config.join || config.nodes.len() > 1,
            "to join a cluster, one of its nodes has to be known"
        );
        // Without its file, this node could vote twice or forget what it confirmed.
        ensure!(
            catalog.metadata().applied == 0 || dir.join(FILE).exists(),
            "{FILE} is missing from {}",
            dir.display()
        );
        let (store, durable) = Store::open(dir)?;
        let founder = |(id, address): (&NodeId, &String)| {
            (*id, Member { address: address.clone(), votes: true, life: 0 })
        };
        let founders = if config.join { Members::new() } else { config.nodes.iter().map(founder).collect() };
        let raft = Raft::new(config.id, &founders, durable, Uuid::new_v4().as_u128() as u64);
        if !raft.members().is_empty() && !raft.members().keys().eq(config.nodes.keys()) {
            info!(
                "the cluster has the nodes {:?} by now; the given list only counts for addresses",
                raft.members().keys().collect::<Vec<_>>()
            );
        }
        let proposals = Arc::clone(catalog.proposals().context("the catalog is not part of a cluster")?);
        let me = Me { id: config.id, life: raft.life(), address, founders: Mutex::default() };
        Ok(Self {
            me: Arc::new(me),
            calls: Arc::default(),
            config,
            raft,
            store,
            catalog,
            proposals,
            members: Arc::default(),
            links: HashMap::new(),
            introduced: HashMap::new(),
            turned: None,
            now: 0,
            sent_to: None,
            heard: HashMap::new(),
        })
    }

    /// How this node's broker reaches the others.
    pub fn calls(&self) -> Arc<Calls> {
        Arc::clone(&self.calls)
    }

    /// Takes part until dropped. Returns only if this node cannot go on.
    pub async fn run(mut self, listener: TcpListener) -> anyhow::Error {
        let mut tasks = JoinSet::new();
        let (received, mut inbox) = mpsc::channel(QUEUE);
        let (catalog, calls) = (Arc::clone(&self.catalog), Arc::clone(&self.calls));
        tasks.spawn(accept(listener, Arc::clone(&self.me), catalog, calls, received));
        if self.raft.members().is_empty() {
            for (node, address) in self.config.nodes.clone() {
                self.connect(node, address);
            }
        }
        self.follow_members();
        let (every, lag) = (self.config.tick * ISR_CHECK_TICKS, self.config.tick * LAG_TICKS);
        tasks.spawn(replication::watch_followers(Arc::clone(&self.catalog), every, lag));
        let catalog = Arc::clone(&self.catalog);
        tasks.spawn(async move { catalog.stay().await });

        // Creating many logs takes long, and Raft must not fall silent meanwhile.
        let (work, todo) = std::sync::mpsc::channel();
        let (done, mut results) = mpsc::unbounded_channel();
        let (catalog, proposals) = (Arc::clone(&self.catalog), Arc::clone(&self.proposals));
        std::thread::spawn(move || {
            if let Err(e) = carry_out(&catalog, &proposals, todo, &done) {
                let _ = done.send(Err(e));
            }
        });

        let mut ticks = interval(self.config.tick);
        // After a pause others may have waited long, but this node has not.
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let proposals = Arc::clone(&self.proposals);
        loop {
            tokio::select! {
                Some((from, envelope)) = inbox.recv() => {
                    self.receive(from, envelope);
                    // Together they need only one write to disk.
                    for _ in 0..QUEUE {
                        let Ok((from, envelope)) = inbox.try_recv() else { break };
                        self.receive(from, envelope);
                    }
                }
                _ = ticks.tick() => {
                    self.now += 1;
                    self.raft.tick();
                    self.ask_to_join();
                    self.manage_members();
                    self.forget_strangers();
                    while tasks.try_join_next().is_some() {}
                    for command in self.missing().into_iter().chain(self.rebalance()) {
                        let proposals = Arc::clone(&proposals);
                        tasks.spawn(async move { drop(proposals.submit(command).await) });
                    }
                }
                () = proposals.added.notified() => {}
                result = results.recv() => match result {
                    Some(Ok(state)) => self.raft.compact(state.applied, state),
                    Some(Err(e)) => return e.context("carrying out what the cluster agreed on"),
                    None => return anyhow!("the thread that changes the metadata has ended"),
                }
            }
            self.pass_on();
            if let Err(e) = block_in_place(|| self.step(&work)) {
                return e;
            }
            self.follow_members();
            if let Some(reason) = self.turned.take() {
                return anyhow!(reason);
            }
            if self.raft.is_removed() {
                // If it was the leader, others have to learn that this is complete.
                sleep(LAST_WORDS).await;
                return anyhow!(
                    "node {} was removed from the cluster. To have it join again, start it with an empty \
                     data directory and --join",
                    self.config.id
                );
            }
        }
    }

    /// Says which nodes are down, if this one leads and has not heard from them lately.
    fn missing(&mut self) -> Vec<Command> {
        if self.raft.leader() != Some(self.config.id) {
            // Whoever is elected gives everyone time to answer.
            self.heard.clear();
            return Vec::new();
        }
        let mut commands = Vec::new();
        for (node, session) in self.catalog.sessions() {
            let heard = self.heard.entry(node).or_insert(self.now);
            if node != self.config.id && self.now - *heard >= DOWN_TICKS {
                warn!("node {node} does not answer");
                *heard = self.now;
                commands.push(Command::Down { node, session });
            }
        }
        commands
    }

    /// Gives partitions back to their preferred leaders every now and then.
    fn rebalance(&self) -> Option<Command> {
        let every = self.config.rebalance.div_duration_f64(self.config.tick).ceil() as u64;
        if every == 0 || !self.now.is_multiple_of(every) || self.raft.leader() != Some(self.config.id) {
            return None;
        }
        let partitions = self.catalog.metadata().misled();
        if partitions.is_empty() {
            return None;
        }
        info!("{} partitions go back to their preferred leaders", partitions.len());
        Some(Command::Elect { partitions })
    }

    /// Whether this is a member, and not another node with the same id.
    fn is_member(&self, (node, life): Party) -> bool {
        self.raft.members().get(&node).is_some_and(|m| m.life == life)
    }

    fn receive(&mut self, from: Party, envelope: Envelope) {
        if self.is_member(from) || !self.raft.members().contains_key(&from.0) {
            self.heard.insert(from.0, self.now);
            if let Some(link) = self.links.get_mut(&from.0) {
                link.heard = self.now;
            }
        }
        match envelope {
            Envelope::Raft(life, message) => self.raft.receive(from, life, message),
            // If this is not the leader, the sender will find the right one.
            Envelope::Forward(proposal) if self.is_member(from) => drop(self.raft.propose(proposal)),
            Envelope::Forward(_) => {}
            Envelope::Hello { address, .. } => self.introduce(from, address),
            Envelope::Join { node, life, address } => {
                if self.raft.is_leader() {
                    self.add((node, life), address);
                } else if node == from.0
                    && let Some(leader) = self.raft.leader()
                {
                    self.send(leader, Envelope::Join { node, life, address });
                }
            }
            Envelope::Turned { life, reason } => {
                if life == self.raft.life() && self.raft.members().is_empty() {
                    self.turned = Some(reason);
                }
            }
        }
    }

    /// What does not fit into the queue is lost, like anything that a broken
    /// connection does not deliver.
    fn send(&self, node: NodeId, envelope: Envelope) {
        if let Some(link) = self.links.get(&node) {
            let _ = link.queue.try_send(envelope);
        }
    }

    /// Opens connections, unless there are some to this address.
    fn connect(&mut self, node: NodeId, address: String) {
        let same = self.links.get(&node).is_some_and(|link| link.address == address);
        if node == self.me.id || address.is_empty() || same {
            return;
        }
        let (queue, envelopes) = mpsc::channel(QUEUE);
        let peer = Peer { me: Arc::clone(&self.me), id: node, address: address.clone() };
        let mut tasks = JoinSet::new();
        tasks.spawn(copy(peer.clone(), Arc::clone(&self.catalog)));
        tasks.spawn(ask(peer.clone(), self.calls.connect(node)));
        tasks.spawn(send(peer, envelopes));
        self.links.insert(node, Link { address, queue, heard: self.now, _tasks: tasks });
    }

    fn introduce(&mut self, from: Party, address: String) {
        // Another node with the id of a member must not come between it and this one.
        let heard = self.links.get(&from.0).is_some_and(|link| self.now - link.heard < DOWN_TICKS);
        if self.raft.members().contains_key(&from.0) && !self.is_member(from) && heard {
            return;
        }
        self.introduced.insert(from.0, (from.1, address.clone()));
        self.connect(from.0, address);
    }

    /// Connects to those that are members now.
    fn follow_members(&mut self) {
        if Arc::ptr_eq(&self.members, self.raft.members()) {
            return;
        }
        self.members = Arc::clone(self.raft.members());
        let nodes: Vec<_> = self.members.keys().copied().collect();
        self.catalog.set_nodes(nodes.len());
        if !self.raft.has_founders_only() {
            info!("the cluster has the nodes {nodes:?}");
        }
        *self.me.founders.lock().expect("founders lock") = self.raft.has_founders_only().then_some(nodes);
        for (node, member) in Arc::clone(&self.members).iter() {
            let introduced = self.introduced.get(node).filter(|(life, _)| *life == member.life);
            let address = introduced.map(|(_, address)| address).or(self.config.nodes.get(node));
            self.connect(*node, address.unwrap_or(&member.address).clone());
        }
    }

    /// Those that were removed are still told so if they ask.
    fn forget_strangers(&mut self) {
        let members = self.raft.members();
        if !members.contains_key(&self.me.id) {
            return;
        }
        let (now, calls) = (self.now, &self.calls);
        self.links.retain(|node, link| {
            let keep = members.contains_key(node) || now - link.heard < DOWN_TICKS;
            if !keep {
                calls.disconnect(*node);
            }
            keep
        });
        let links = &self.links;
        self.introduced.retain(|node, _| links.contains_key(node));
    }

    fn ask_to_join(&self) {
        if self.raft.members().is_empty() && self.now % RESEND_TICKS == 1 {
            let Me { id, life, address, .. } = &*self.me;
            for node in self.links.keys() {
                self.send(*node, Envelope::Join { node: *id, life: *life, address: address.clone() });
            }
        }
    }

    /// If the leader can change the members now: the nodes that must not be among them.
    fn unwanted(&self) -> Option<BTreeSet<NodeId>> {
        if !self.raft.can_change_members() {
            return None;
        }
        // What was decided before the last change has to be known.
        let (applied, removed) = self.catalog.removed()?;
        (applied >= self.raft.members_since()).then_some(removed)
    }

    /// Adds a node that wants to join.
    fn add(&mut self, node: Party, address: String) {
        self.introduce(node, address.clone());
        let Some(unwanted) = self.unwanted() else { return };
        let (id, life) = node;
        let known = self.raft.members().get(&id);
        if unwanted.contains(&id) {
            // It is a member until its vote is taken away.
            if known.is_none() {
                let command = Command::Admit { node: id };
                let _ = self.raft.propose(Proposal { id: Uuid::new_v4(), command });
            }
            return;
        }
        match known {
            Some(member) if member.life == life => return,
            Some(member) if member.votes => {
                let reason = format!(
                    "the cluster has a node {id} already. If that has lost its data, unregister it first"
                );
                return self.send(id, Envelope::Turned { life, reason });
            }
            // One without a vote has promised nothing, so another can take its place.
            _ => {}
        }
        info!("node {id} at {address} joins");
        let mut members = Members::clone(self.raft.members());
        members.insert(id, Member { address, votes: false, life });
        self.raft.change_members(members);
    }

    /// Makes one change that is due, if this node leads.
    fn manage_members(&mut self) {
        let Some(unwanted) = self.unwanted() else { return };
        let mut members = Members::clone(self.raft.members());
        let voters: Vec<_> = members.iter().filter(|m| m.1.votes).map(|m| *m.0).collect();
        let runs = |node: NodeId| {
            node == self.me.id || self.links.get(&node).is_some_and(|link| self.now - link.heard < DOWN_TICKS)
        };
        // Without most of the remaining votes, nothing could be decided any more.
        let dispensable = |node: NodeId| {
            let others = || voters.iter().filter(|other| **other != node);
            2 * others().filter(|other| runs(**other)).count() > others().count()
        };
        let ready = |(node, member): &(&NodeId, &Member)| {
            !member.votes && !unwanted.contains(node) && self.raft.is_caught_up(**node)
        };
        let moved = |(node, member): (&NodeId, &Member)| {
            let (life, address) = self.introduced.get(node)?;
            (*life == member.life && *address != member.address).then(|| (*node, address.clone()))
        };
        if let Some(node) = members.iter().find(ready).map(|m| *m.0) {
            info!("node {node} has caught up and gets a vote");
            members.get_mut(&node).expect("just found").votes = true;
        } else if let Some(node) = unwanted.into_iter().find(|n| members.contains_key(n) && dispensable(*n)) {
            info!("node {node} is removed");
            members.remove(&node);
        } else if let Some((node, address)) = members.iter().find_map(moved) {
            info!("node {node} is at {address} now");
            members.get_mut(&node).expect("just found").address = address;
        } else {
            return;
        }
        self.raft.change_members(members);
    }

    /// Sends waiting commands to the leader: new ones, and those that may be lost.
    fn pass_on(&mut self) {
        let leader = self.raft.leader();
        if self.proposals.leader() != leader {
            match leader {
                Some(id) => info!("node {id} leads the cluster in term {}", self.raft.term()),
                None => info!("the cluster has no leader that this node knows of"),
            }
            self.proposals.leader.store(leader.unwrap_or(-1), Ordering::Relaxed);
        }
        let Some(leader) = leader else { return };
        let target = Some((leader, self.raft.term()));
        let moved = self.sent_to != target;
        self.sent_to = target;
        for (id, waiting) in self.proposals.waiting().iter_mut() {
            if !moved && waiting.sent.is_some_and(|sent| self.now - sent < RESEND_TICKS) {
                continue;
            }
            waiting.sent = Some(self.now);
            let proposal = Proposal { id: *id, command: waiting.command.clone() };
            if leader == self.config.id {
                let _ = self.raft.propose(proposal);
            } else if let Some(link) = self.links.get(&leader) {
                let _ = link.queue.try_send(Envelope::Forward(proposal));
            }
        }
    }

    /// Does what Raft wants done, in the order that it demands.
    fn step(&mut self, work: &std::sync::mpsc::Sender<Work>) -> anyhow::Result<()> {
        let ready = self.raft.ready();
        if let Some(change) = &ready.change {
            self.store.save(change, self.raft.durable())?;
        }
        for ((to, life), message) in ready.messages {
            self.send(to, Envelope::Raft(life, message));
        }
        let entries = ready.committed.into_iter().map(|(index, entry)| Work::Entry(index, entry));
        for item in ready.snapshot.map(Work::Snapshot).into_iter().chain(entries) {
            // If the thread has ended, `results` tells why.
            let _ = work.send(item);
        }
        Ok(())
    }
}

impl Drop for Cluster {
    /// Nobody will answer those who still wait.
    fn drop(&mut self) {
        self.proposals.waiting().clear();
    }
}

/// Runs in a thread of its own until the cluster is dropped or something fails.
fn carry_out(
    catalog: &Catalog,
    proposals: &Proposals,
    todo: std::sync::mpsc::Receiver<Work>,
    done: &mpsc::UnboundedSender<anyhow::Result<Metadata>>,
) -> anyhow::Result<()> {
    let mut snapshot_at = 0;
    for work in todo {
        let index = match work {
            Work::Snapshot(snapshot) => {
                catalog.restore(&snapshot.state)?;
                snapshot_at = snapshot.index;
                snapshot.index
            }
            Work::Entry(index, entry) => {
                let id = entry.command.as_ref().map(|p| p.id);
                let result = catalog.commit(index, entry.command)?;
                if let Some((id, result)) = id.zip(result) {
                    proposals.answer(id, result);
                }
                index
            }
        };
        if index - snapshot_at >= SNAPSHOT_EVERY {
            let state = catalog.metadata();
            // After a restart, the catalog can be ahead of what is known to be agreed.
            if state.applied == index {
                snapshot_at = index;
                let _ = done.send(Ok(state));
            }
        }
    }
    Ok(())
}

pub(crate) fn encode(envelope: &impl Serialize) -> anyhow::Result<Vec<u8>> {
    let mut frame = vec![0; 4];
    serde_json::to_writer(&mut frame, envelope)?;
    let len = u32::try_from(frame.len() - 4)?;
    frame[..4].copy_from_slice(&len.to_be_bytes());
    Ok(frame)
}

/// What this node tells others about itself.
struct Me {
    id: NodeId,
    life: Life,
    address: String,
    /// The nodes that the cluster started with, unless they have changed.
    founders: Mutex<Option<Vec<NodeId>>>,
}

impl Me {
    fn founders(&self) -> Option<Vec<NodeId>> {
        self.founders.lock().expect("founders lock").clone()
    }
}

/// Another node, as seen from this one.
#[derive(Clone)]
struct Peer {
    me: Arc<Me>,
    id: NodeId,
    address: String,
}

impl Peer {
    async fn connect(&self, purpose: Purpose) -> anyhow::Result<TcpStream> {
        let mut socket = timeout(CONNECT_TIMEOUT, TcpStream::connect(&self.address)).await??;
        socket.set_nodelay(true)?;
        give_up_on_silence(&socket)?;
        let hello = Envelope::Hello {
            protocol: PROTOCOL,
            from: self.me.id,
            life: self.me.life,
            address: self.me.address.clone(),
            to: self.id,
            founders: self.me.founders(),
            purpose,
        };
        socket.write_all(&encode(&hello)?).await?;
        Ok(socket)
    }
}

/// Keeps copying the partitions that `peer` leads.
async fn copy(peer: Peer, catalog: Arc<Catalog>) {
    loop {
        // If this fails, `send` fails too and reports it.
        if let Ok(socket) = peer.connect(Purpose::Copies).await {
            let (read, write) = socket.into_split();
            if let Err(e) = replication::follow(&catalog, peer.id, BufReader::new(read), write).await {
                warn!("copying from node {}: {e:#}", peer.id);
            }
        }
        sleep(RECONNECT).await;
    }
}

/// Keeps a connection to one node and sends it what comes through `queue`.
async fn send(peer: Peer, mut queue: mpsc::Receiver<Envelope>) {
    let (to, address) = (peer.id, &peer.address);
    let mut reported = false;
    loop {
        let result: anyhow::Result<()> = async {
            let socket = peer.connect(Purpose::Raft).await?;
            // What waited for the connection is of no use any more.
            while queue.try_recv().is_ok() {}
            info!("connected to node {to} at {address}");
            reported = false;
            let (mut read, mut write) = socket.into_split();
            loop {
                tokio::select! {
                    envelope = queue.recv() => {
                        let Some(envelope) = envelope else { return Ok(()) };
                        write.write_all(&encode(&envelope)?).await?;
                    }
                    // Nothing is ever sent back, so this is the end of the connection.
                    _ = read.read_u8() => anyhow::bail!("closed by the other side"),
                }
            }
        }
        .await;
        match result {
            Ok(()) => return,
            Err(e) if !reported => {
                warn!("no connection to node {to} at {address}: {e:#}");
                reported = true;
            }
            Err(_) => {}
        }
        sleep(RECONNECT).await;
    }
}

/// Otherwise it can take minutes to notice that a machine has lost its power.
fn give_up_on_silence(socket: &TcpStream) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let millis = SILENCE.as_millis() as libc::c_uint;
    // SAFETY: the pointer and length describe `millis`, which outlives the call.
    let result = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_USER_TIMEOUT,
            (&raw const millis).cast(),
            size_of_val(&millis) as libc::socklen_t,
        )
    };
    if result == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) }
}

/// Passes questions of this node on to `peer`.
async fn ask(peer: Peer, mut questions: mpsc::Receiver<Question>) {
    loop {
        if let Ok(socket) = peer.connect(Purpose::Calls).await {
            let (read, write) = socket.into_split();
            if let Err(e) = calls::ask_all(BufReader::new(read), write, &mut questions).await {
                debug!("asking node {}: {e:#}", peer.id);
            }
        }
        // Whoever asks now should not wait in vain.
        let refuse = async { while questions.recv().await.is_some() {} };
        let _ = timeout(RECONNECT, refuse).await;
    }
}

async fn accept(
    listener: TcpListener,
    me: Arc<Me>,
    catalog: Arc<Catalog>,
    calls: Arc<Calls>,
    received: mpsc::Sender<(Party, Envelope)>,
) {
    let mut connections = JoinSet::new();
    loop {
        let (socket, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                warn!("accepting a connection from another node: {e}");
                sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        while connections.try_join_next().is_some() {}
        let (me, calls) = (Arc::clone(&me), Arc::clone(&calls));
        let (catalog, received) = (Arc::clone(&catalog), received.clone());
        connections.spawn(async move {
            if let Err(e) = receive_from(socket, &me, &catalog, &calls, &received).await {
                warn!("closing connection of {peer} to the cluster port: {e:#}");
            }
        });
    }
}

async fn receive_from(
    socket: TcpStream,
    me: &Me,
    catalog: &Catalog,
    calls: &Calls,
    received: &mpsc::Sender<(Party, Envelope)>,
) -> anyhow::Result<()> {
    socket.set_nodelay(true)?;
    give_up_on_silence(&socket)?;
    let (read, write) = socket.into_split();
    let mut read = BufReader::new(read);
    let Some(frame) = timeout(CONNECT_TIMEOUT, read_frame(&mut read, MAX_REQUEST)).await?? else {
        return Ok(());
    };
    let hello: Envelope = serde_json::from_slice(&frame)?;
    let Envelope::Hello { protocol, from, life, to, founders, purpose, .. } = &hello else {
        anyhow::bail!("it did not introduce itself");
    };
    let (sender, purpose) = ((*from, *life), *purpose);
    let (from, id) = (sender.0, me.id);
    ensure!(*protocol == PROTOCOL, "node {from} speaks version {protocol} of the protocol, not {PROTOCOL}");
    ensure!(*to == id, "node {from} takes this node, {id}, for node {to}");
    ensure!(from != id, "it claims to be node {from}, too");
    // Once nodes were added or removed, it is up to Raft to tell who belongs together.
    if let (Some(theirs), Some(ours)) = (founders, me.founders()) {
        ensure!(*theirs == ours, "node {from} was started with the nodes {theirs:?}, this one with {ours:?}");
    }
    match purpose {
        Purpose::Raft => received.send((sender, hello)).await?,
        Purpose::Copies => return replication::serve(catalog, from, read, write).await,
        Purpose::Calls => return calls::answer_all(calls, read, write).await,
    }
    while let Some(frame) = read_frame(&mut read, MAX_REQUEST).await? {
        if received.send((sender, serde_json::from_slice(&frame)?)).await.is_err() {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists_of_nodes_are_checked() {
        let nodes = parse_nodes("2=b:9093, 1=[::1]:9093").unwrap();
        assert_eq!(nodes, BTreeMap::from([(1, "[::1]:9093".into()), (2, "b:9093".into())]));
        for bad in ["", "a:1", "1=a", "1=:1", "1=a:0", "-1=a:1", "1=a:1,1=b:1", "1=a:1,2=a:1", "1=a:1,"] {
            assert!(parse_nodes(bad).is_err(), "{bad}");
        }
    }
}

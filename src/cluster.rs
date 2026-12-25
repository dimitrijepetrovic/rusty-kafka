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
//! Nodes talk over connections of their own, without encryption or authentication.
//! Each node opens one to every other node and only sends on it. Whatever is lost
//! on the way, Raft or the waiting node sends again.

use std::collections::{BTreeMap, HashMap};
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
use tracing::{info, warn};
use uuid::Uuid;

use crate::catalog::Catalog;
use crate::metadata::{ApiResult, Command, Metadata, fail};
use crate::raft::store::{FILE, Store};
use crate::raft::{Entry, Message, NodeId, Raft, Snapshot};
use crate::server::read_frame;

/// Changes when nodes of different versions could misunderstand each other.
const PROTOCOL: u32 = 1;
/// How long a request waits to be carried out.
const PATIENCE: Duration = Duration::from_secs(10);
/// Ticks after which a command that has not been carried out is sent again.
const RESEND_TICKS: u64 = 10;
/// Commands after which a snapshot replaces them.
const SNAPSHOT_EVERY: u64 = if cfg!(debug_assertions) { 50 } else { 1000 };
/// Messages that may wait for one node. Beyond that they are dropped.
const QUEUE: usize = 1000;
/// Limits on connecting, and on how long sent data may stay unacknowledged.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const SILENCE: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct Config {
    pub id: NodeId,
    /// Where each node listens for the others, including this one.
    pub nodes: BTreeMap<NodeId, String>,
    /// Raft's unit of time. Elections take some 10 to 20.
    pub tick: Duration,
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

#[derive(Serialize, Deserialize)]
enum Envelope {
    /// Comes first on each connection.
    Hello {
        protocol: u32,
        from: NodeId,
        to: NodeId,
        nodes: Vec<NodeId>,
    },
    Raft(Message<Proposal, Metadata>),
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

/// This node's part in the cluster.
pub struct Cluster {
    config: Config,
    raft: Raft<Proposal, Metadata>,
    store: Store,
    catalog: Arc<Catalog>,
    proposals: Arc<Proposals>,
    peers: HashMap<NodeId, mpsc::Sender<Envelope>>,
    now: u64,
    /// Leader and term when commands were last sent.
    sent_to: Option<(NodeId, u64)>,
}

impl Cluster {
    pub fn open(dir: &Path, config: Config, catalog: Arc<Catalog>) -> anyhow::Result<Self> {
        ensure!(config.nodes.contains_key(&config.id), "node {} is not in the cluster's list", config.id);
        // Without its file, this node could vote twice or forget what it confirmed.
        ensure!(
            catalog.metadata().applied == 0 || dir.join(FILE).exists(),
            "{FILE} is missing from {}",
            dir.display()
        );
        let (store, durable) = Store::open(dir)?;
        let nodes: Vec<_> = config.nodes.keys().copied().collect();
        let raft = Raft::new(config.id, &nodes, durable, Uuid::new_v4().as_u128() as u64);
        let proposals = Arc::clone(catalog.proposals().context("the catalog is not part of a cluster")?);
        Ok(Self { config, raft, store, catalog, proposals, peers: HashMap::new(), now: 0, sent_to: None })
    }

    /// Takes part until dropped. Returns only if this node cannot go on.
    pub async fn run(mut self, listener: TcpListener) -> anyhow::Error {
        let mut tasks = JoinSet::new();
        let (received, mut inbox) = mpsc::channel(QUEUE);
        let nodes: Vec<_> = self.config.nodes.keys().copied().collect();
        tasks.spawn(accept(listener, self.config.id, nodes.clone(), received));
        for (node, address) in self.config.nodes.iter().filter(|(node, _)| **node != self.config.id) {
            let (sender, queue) = mpsc::channel(QUEUE);
            self.peers.insert(*node, sender);
            tasks.spawn(send(self.config.id, *node, address.clone(), nodes.clone(), queue));
        }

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
        }
    }

    fn receive(&mut self, from: NodeId, envelope: Envelope) {
        match envelope {
            Envelope::Raft(message) => self.raft.receive(from, message),
            // If this is not the leader, the sender will find the right one.
            Envelope::Forward(proposal) => drop(self.raft.propose(proposal)),
            Envelope::Hello { .. } => {}
        }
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
            } else if let Some(peer) = self.peers.get(&leader) {
                let _ = peer.try_send(Envelope::Forward(proposal));
            }
        }
    }

    /// Does what Raft wants done, in the order that it demands.
    fn step(&mut self, work: &std::sync::mpsc::Sender<Work>) -> anyhow::Result<()> {
        let ready = self.raft.ready();
        if let Some(change) = &ready.change {
            self.store.save(change, self.raft.durable())?;
        }
        for (to, message) in ready.messages {
            if let Some(peer) = self.peers.get(&to) {
                let _ = peer.try_send(Envelope::Raft(message));
            }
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

fn encode(envelope: &Envelope) -> anyhow::Result<Vec<u8>> {
    let mut frame = vec![0; 4];
    serde_json::to_writer(&mut frame, envelope)?;
    let len = u32::try_from(frame.len() - 4)?;
    frame[..4].copy_from_slice(&len.to_be_bytes());
    Ok(frame)
}

/// Keeps a connection to one node and sends it what comes through `queue`.
async fn send(
    me: NodeId,
    to: NodeId,
    address: String,
    nodes: Vec<NodeId>,
    mut queue: mpsc::Receiver<Envelope>,
) {
    let mut reported = false;
    loop {
        let hello = Envelope::Hello { protocol: PROTOCOL, from: me, to, nodes: nodes.clone() };
        let result: anyhow::Result<()> = async {
            let mut socket = timeout(CONNECT_TIMEOUT, TcpStream::connect(&address)).await??;
            socket.set_nodelay(true)?;
            give_up_on_silence(&socket)?;
            // What waited for the connection is of no use any more.
            while queue.try_recv().is_ok() {}
            socket.write_all(&encode(&hello)?).await?;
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
        sleep(Duration::from_millis(500)).await;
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

async fn accept(
    listener: TcpListener,
    me: NodeId,
    nodes: Vec<NodeId>,
    received: mpsc::Sender<(NodeId, Envelope)>,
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
        let (nodes, received) = (nodes.clone(), received.clone());
        connections.spawn(async move {
            if let Err(e) = receive_from(socket, me, &nodes, &received).await {
                warn!("closing connection of {peer} to the cluster port: {e:#}");
            }
        });
    }
}

async fn receive_from(
    socket: TcpStream,
    me: NodeId,
    nodes: &[NodeId],
    received: &mpsc::Sender<(NodeId, Envelope)>,
) -> anyhow::Result<()> {
    let mut read = BufReader::new(socket);
    let Some(frame) = timeout(CONNECT_TIMEOUT, read_frame(&mut read)).await?? else { return Ok(()) };
    let Envelope::Hello { protocol, from, to, nodes: theirs } = serde_json::from_slice(&frame)? else {
        anyhow::bail!("it did not introduce itself");
    };
    ensure!(protocol == PROTOCOL, "node {from} speaks version {protocol} of the protocol, not {PROTOCOL}");
    ensure!(to == me, "node {from} takes this node, {me}, for node {to}");
    ensure!(theirs == nodes, "node {from} was started with the nodes {theirs:?}, this one with {nodes:?}");
    ensure!(from != me && nodes.contains(&from), "it claims to be node {from}");
    while let Some(frame) = read_frame(&mut read).await? {
        if received.send((from, serde_json::from_slice(&frame)?)).await.is_err() {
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

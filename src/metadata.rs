//! What there is: brokers, topics and producer ids, and the commands that change it.
//!
//! In a cluster, every node carries out the same commands in the same order. So a
//! command must have the same outcome everywhere: nothing here may depend on the
//! time, on chance, or on how a node was started.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use kafka_protocol::ResponseError;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::Overrides;
use crate::raft::NodeId;

/// Producer ids are reserved in blocks, so most requests need no write.
pub const PRODUCER_ID_BLOCK: i64 = 1000;
/// Guards against a typo creating millions of files.
const MAX_PARTITIONS: i32 = 10_000;
/// A command that was sent again is recognised as long as no more than this many
/// others came in between.
const REMEMBERED: usize = 1000;

/// An error code plus an explanation for the person at the other end.
#[derive(Debug, Clone)]
pub struct ApiError(pub ResponseError, pub String);

pub type ApiResult<T> = Result<T, ApiError>;

pub(crate) fn fail<T>(code: ResponseError, message: impl Into<String>) -> ApiResult<T> {
    Err(ApiError(code, message.into()))
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TopicMeta {
    pub id: Uuid,
    pub partitions: i32,
    #[serde(default)]
    pub config: Overrides,
    /// Which nodes have each partition. Empty without a cluster.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub placement: Vec<Placement>,
}

/// The nodes of one partition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Placement {
    /// All that shall have a copy, the preferred leader first. While the partition is
    /// being moved, those that will not keep theirs come last.
    pub replicas: Vec<NodeId>,
    /// Those that have everything that was confirmed to clients. Never empty, and
    /// all of them are up unless there is only one.
    pub isr: Vec<NodeId>,
    /// One of `isr`, or nobody while that has only one node and it is down.
    pub leader: Option<NodeId>,
    /// Grows with every election.
    pub epoch: i32,
    /// Grows with every change that matters to the leader, so that it cannot change
    /// `isr` based on something outdated.
    pub version: i32,
    /// Replicas that are new. The move ends once all of them are in sync.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub adding: Vec<NodeId>,
    /// Replicas that are dropped then.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removing: Vec<NodeId>,
}

impl Placement {
    pub fn is_moving(&self) -> bool {
        !self.adding.is_empty() || !self.removing.is_empty()
    }

    /// Whether the preferred leader could lead, but does not.
    pub fn is_misled(&self) -> bool {
        // Without a leader, nobody in sync is up.
        let first = self.replicas[0];
        self.leader.is_some_and(|leader| leader != first) && self.isr.contains(&first)
    }

    /// Reduces the replicas to `kept`, of which at least one must be in sync.
    fn keep(&mut self, kept: Vec<NodeId>) {
        self.replicas = kept;
        self.isr.retain(|node| self.replicas.contains(node));
        if self.leader.is_some_and(|leader| !self.replicas.contains(&leader)) {
            self.leader = self.replicas.iter().copied().find(|node| self.isr.contains(node));
            self.epoch += 1;
        }
        self.version += 1;
    }

    /// Ends a move if everyone new is in sync.
    fn finish_move(&mut self) {
        let mut kept = self.replicas.clone();
        kept.retain(|node| !self.removing.contains(node));
        let ready = self.adding.iter().all(|node| self.isr.contains(node))
            && self.isr.iter().any(|node| kept.contains(node));
        if self.is_moving() && ready {
            self.adding.clear();
            self.removing.clear();
            self.keep(kept);
        }
    }
}

/// What a leader wants to change.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IsrChange {
    pub topic: Uuid,
    pub partition: i32,
    pub epoch: i32,
    pub version: i32,
    pub isr: Vec<NodeId>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Broker {
    pub address: Address,
    /// Differs each time that the broker starts.
    pub session: Uuid,
    pub up: bool,
}

/// Where clients reach a broker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Address {
    pub host: String,
    pub port: u16,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Metadata {
    pub cluster_id: String,
    /// Every producer id below this may have been handed out.
    pub producer_ids_reserved: i64,
    pub topics: BTreeMap<String, TopicMeta>,

    // The rest is only used in a cluster.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub brokers: BTreeMap<NodeId, Broker>,
    /// Nodes that must not take part any more, until they are admitted again.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub removed: BTreeSet<NodeId>,
    /// Index in the Raft log of the last command that this includes.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub applied: u64,
    /// Ids of the last commands.
    #[serde(default, skip_serializing_if = "VecDeque::is_empty")]
    recent: VecDeque<Uuid>,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Command {
    /// A broker has started, or is back after others took it to be down. The first
    /// one names the cluster.
    Register {
        node: NodeId,
        address: Address,
        cluster_id: String,
        session: Uuid,
    },
    /// A broker stops or does not answer any more.
    Down {
        node: NodeId,
        session: Uuid,
    },
    /// Removes a node that has no partitions. The leader then takes its vote away.
    Unregister {
        node: NodeId,
    },
    /// A removed node may join again, without the data that it had.
    Admit {
        node: NodeId,
    },
    /// `assignment` has the replicas of each partition, the preferred leader first. If
    /// it is empty, `replication` nodes are chosen for each.
    Create {
        name: String,
        id: Uuid,
        partitions: i32,
        replication: usize,
        config: Overrides,
        assignment: Vec<Vec<NodeId>>,
    },
    /// `assignment` is for the new partitions.
    Grow {
        name: String,
        total: i32,
        assignment: Vec<Vec<NodeId>>,
    },
    /// Leaves out what is based on an outdated epoch or version. The leader sees that
    /// in the outcome.
    Isr {
        changes: Vec<IsrChange>,
    },
    /// Has the preferred leaders of these partitions lead. Leaves out those that are not
    /// in sync.
    Elect {
        partitions: Vec<(Uuid, i32)>,
    },
    /// Moves a partition to other nodes, `target`, or gives up doing so.
    Move {
        topic: Uuid,
        partition: i32,
        target: Option<Vec<NodeId>>,
    },
    /// Fails with `InvalidUpdateVersion` if the settings are not `old` any more.
    Configure {
        id: Uuid,
        old: Overrides,
        new: Overrides,
    },
    Delete {
        id: Uuid,
    },
    ReserveProducerIds,
}

impl Metadata {
    /// Carries out a command, or changes nothing if that fails. Returns the first
    /// producer id if some were reserved, otherwise 0.
    pub fn apply(&mut self, command: &Command) -> ApiResult<i64> {
        match command {
            Command::Register { node, address, cluster_id, session } => {
                if self.removed.contains(node) {
                    return fail(
                        ResponseError::BrokerIdNotRegistered,
                        format!("Node {node} was removed from the cluster."),
                    );
                }
                if self.cluster_id.is_empty() {
                    self.cluster_id.clone_from(cluster_id);
                }
                if let Some(known) = self.brokers.get(node).filter(|b| b.up) {
                    if known.session == *session {
                        return Ok(0);
                    }
                    // It has restarted before anyone noticed. What it had not written
                    // to disk may be gone, so it must not count as in sync.
                    self.down(*node);
                }
                let broker = Broker { address: address.clone(), session: *session, up: true };
                self.brokers.insert(*node, broker);
                for p in self.placements_on(*node) {
                    p.version += 1;
                    if p.isr == [*node] {
                        p.leader = Some(*node);
                        p.epoch += 1;
                    }
                }
            }
            Command::Down { node, session } => {
                if self.brokers.get(node).is_none_or(|b| b.session != *session) {
                    return fail(ResponseError::StaleBrokerEpoch, format!("Node {node} has restarted."));
                }
                if self.brokers[node].up {
                    self.down(*node);
                }
            }
            Command::Unregister { node } => {
                if !self.brokers.contains_key(node) {
                    return fail(
                        ResponseError::BrokerIdNotRegistered,
                        format!("The cluster has no node {node}."),
                    );
                }
                let used = self.placements_on(*node).count();
                if used > 0 {
                    return fail(
                        ResponseError::InvalidRequest,
                        format!("Node {node} still has {used} partition(s). Move them to other nodes first."),
                    );
                }
                if self.brokers.len() == 1 {
                    return fail(ResponseError::InvalidRequest, "The last node cannot be removed.");
                }
                self.brokers.remove(node);
                self.removed.insert(*node);
            }
            Command::Admit { node } => {
                self.removed.remove(node);
            }
            Command::Isr { changes } => {
                let up = |node: &NodeId| self.brokers.get(node).is_some_and(|b| b.up);
                for change in changes {
                    let Some(p) = placement(&mut self.topics, change.topic, change.partition) else {
                        continue;
                    };
                    let current = (p.epoch, p.version) == (change.epoch, change.version);
                    let sound = p.leader.is_some_and(|leader| change.isr.contains(&leader))
                        && change.isr.iter().all(|node| p.replicas.contains(node) && up(node));
                    if current && sound {
                        p.isr.clone_from(&change.isr);
                        p.version += 1;
                        p.finish_move();
                    }
                }
            }
            Command::Elect { partitions } => {
                for (topic, partition) in partitions {
                    let p = placement(&mut self.topics, *topic, *partition);
                    if let Some(p) = p.filter(|p| p.is_misled()) {
                        p.leader = Some(p.replicas[0]);
                        p.epoch += 1;
                        p.version += 1;
                    }
                }
            }
            Command::Move { topic, partition, target } => {
                let brokers: Vec<_> = self.brokers.keys().copied().collect();
                let p = placement(&mut self.topics, *topic, *partition).ok_or_else(unknown)?;
                start_move(p, target.as_deref(), &brokers)?;
            }
            Command::Create { name, id, partitions, replication, config, assignment } => {
                check_partition_count(*partitions)?;
                if self.topics.contains_key(name) {
                    return fail(
                        ResponseError::TopicAlreadyExists,
                        format!("Topic '{name}' already exists."),
                    );
                }
                // Kafka refuses these because its metric names cannot tell them apart.
                let canonical = name.replace('.', "_");
                if let Some(other) = self.topics.keys().find(|k| k.replace('.', "_") == canonical) {
                    return fail(
                        ResponseError::InvalidTopicException,
                        format!("Topic '{name}' collides with existing topic: {other}"),
                    );
                }
                let placement = self.place(*partitions as usize, &[], *replication, assignment)?;
                let topic = TopicMeta { id: *id, partitions: *partitions, config: config.clone(), placement };
                self.topics.insert(name.clone(), topic);
            }
            Command::Grow { name, total, assignment } => {
                let Some(topic) = self.topics.get(name) else {
                    return fail(
                        ResponseError::UnknownTopicOrPartition,
                        "This server does not host this topic-partition.",
                    );
                };
                let current = topic.partitions;
                if *total <= current {
                    return fail(
                        ResponseError::InvalidPartitions,
                        format!(
                            "Topic '{name}' has {current} partitions; the new count {total} must be higher."
                        ),
                    );
                }
                check_partition_count(*total)?;
                let existing = &topic.placement;
                let replication = existing.first().map_or(1, |p| p.replicas.len());
                let new = self.place((total - current) as usize, existing, replication, assignment)?;
                let topic = self.topics.get_mut(name).expect("found above");
                topic.partitions = *total;
                topic.placement.extend(new);
            }
            Command::Configure { id, old, new } => {
                let topic = self.topics.values_mut().find(|t| t.id == *id).ok_or_else(unknown)?;
                if topic.config != *old {
                    return fail(ResponseError::InvalidUpdateVersion, "The settings have just been changed.");
                }
                topic.config.clone_from(new);
            }
            Command::Delete { id } => {
                let name = self.topics.iter().find(|(_, t)| t.id == *id).map(|(name, _)| name.clone());
                self.topics.remove(&name.ok_or_else(unknown)?);
            }
            Command::ReserveProducerIds => {
                self.producer_ids_reserved += PRODUCER_ID_BLOCK;
                return Ok(self.producer_ids_reserved - PRODUCER_ID_BLOCK);
            }
        }
        Ok(0)
    }

    /// Remembers a command by its id. False if it was there already.
    pub fn remember(&mut self, id: Uuid) -> bool {
        if self.recent.contains(&id) {
            return false;
        }
        if self.recent.len() == REMEMBERED {
            self.recent.pop_front();
        }
        self.recent.push_back(id);
        true
    }

    /// The partitions whose preferred leaders could lead, but do not.
    pub fn misled(&self) -> Vec<(Uuid, i32)> {
        let all = self.topics.values().flat_map(|t| t.placement.iter().zip(0..).map(|(p, i)| (p, t.id, i)));
        all.filter(|(p, ..)| p.is_misled()).map(|(_, id, index)| (id, index)).collect()
    }

    fn placements_on(&mut self, node: NodeId) -> impl Iterator<Item = &mut Placement> {
        self.topics.values_mut().flat_map(|t| &mut t.placement).filter(move |p| p.replicas.contains(&node))
    }

    fn down(&mut self, node: NodeId) {
        self.brokers.get_mut(&node).expect("a known broker").up = false;
        for p in self.placements_on(node) {
            p.version += 1;
            if p.isr.len() > 1 {
                p.isr.retain(|other| *other != node);
            }
            if p.leader == Some(node) {
                // Only a node that was in sync has everything. If there is no other, the
                // partition has to wait for this one.
                p.leader = p.replicas.iter().copied().find(|r| *r != node && p.isr.contains(r));
                p.epoch += 1;
            }
        }
    }

    /// Chooses nodes for `count` more partitions of a topic: those with the fewest
    /// of its partitions so far and, among these, the fewest of all.
    fn place(
        &self,
        count: usize,
        existing: &[Placement],
        replication: usize,
        assignment: &[Vec<NodeId>],
    ) -> ApiResult<Vec<Placement>> {
        let brokers = self.brokers.len().max(1);
        if replication == 0 || replication > brokers {
            return fail(
                ResponseError::InvalidReplicationFactor,
                format!("The replication factor {replication} is not possible with {brokers} broker(s)."),
            );
        }
        if self.brokers.is_empty() {
            return Ok(Vec::new());
        }
        let up = |node: &NodeId| self.brokers.get(node).is_some_and(|b| b.up);
        let placed = |replicas: Vec<NodeId>| {
            let isr: Vec<_> = replicas.iter().copied().filter(up).collect();
            Placement {
                leader: isr.first().copied(),
                replicas,
                isr,
                epoch: 0,
                version: 0,
                adding: Vec::new(),
                removing: Vec::new(),
            }
        };
        if !assignment.is_empty() {
            // New partitions must have as many replicas as the topic has already.
            let len = if existing.is_empty() { assignment[0].len() } else { replication };
            let sound = |replicas: &Vec<NodeId>| {
                replicas.len() == len
                    && replicas
                        .iter()
                        .enumerate()
                        .all(|(i, node)| self.brokers.contains_key(node) && !replicas[..i].contains(node))
                    && replicas.iter().any(up)
            };
            if assignment.len() != count || !assignment.iter().all(sound) {
                return fail(
                    ResponseError::InvalidReplicaAssignment,
                    format!(
                        "Each of the {count} new partitions needs {len} different brokers of {:?}, \
                         at least one of them running.",
                        self.brokers.keys().collect::<Vec<_>>()
                    ),
                );
            }
            return Ok(assignment.iter().cloned().map(placed).collect());
        }
        if !self.brokers.keys().any(up) {
            return fail(ResponseError::InvalidReplicationFactor, "No broker is running.");
        }

        /// How many partitions a node has, of this topic and in total.
        #[derive(Default)]
        struct Load {
            leads: (usize, usize),
            has: (usize, usize),
        }
        let mut load: BTreeMap<NodeId, Load> =
            self.brokers.keys().map(|node| (*node, Load::default())).collect();
        for p in self.topics.values().flat_map(|t| &t.placement) {
            load.entry(p.replicas[0]).or_default().leads.1 += 1;
            p.replicas.iter().for_each(|node| load.entry(*node).or_default().has.1 += 1);
        }
        for p in existing {
            load.entry(p.replicas[0]).or_default().leads.0 += 1;
            p.replicas.iter().for_each(|node| load.entry(*node).or_default().has.0 += 1);
        }
        let mut chosen = Vec::with_capacity(count);
        for _ in 0..count {
            let mut replicas = Vec::with_capacity(replication);
            for i in 0..replication {
                let (node, load) = load
                    .iter_mut()
                    .filter(|(node, _)| !replicas.contains(*node))
                    .min_by_key(|(node, load)| {
                        (!up(node), if i == 0 { load.leads } else { load.has }, **node)
                    })
                    .expect("there are enough brokers");
                if i == 0 {
                    load.leads.0 += 1;
                    load.leads.1 += 1;
                }
                load.has.0 += 1;
                load.has.1 += 1;
                replicas.push(*node);
            }
            chosen.push(placed(replicas));
        }
        Ok(chosen)
    }
}

fn placement(
    topics: &mut BTreeMap<String, TopicMeta>,
    topic: Uuid,
    partition: i32,
) -> Option<&mut Placement> {
    let topic = topics.values_mut().find(|t| t.id == topic)?;
    topic.placement.get_mut(usize::try_from(partition).ok()?)
}

/// Has a partition move to `target`, or back to where it was. What it was moving to
/// before does not matter any more.
fn start_move(p: &mut Placement, target: Option<&[NodeId]>, brokers: &[NodeId]) -> ApiResult<()> {
    let mut before = p.replicas.clone();
    before.retain(|node| !p.adding.contains(node));
    let Some(target) = target else {
        if !p.is_moving() {
            return fail(ResponseError::NoReassignmentInProgress, "The partition is not being moved.");
        }
        return change_replicas(p, before, Vec::new(), Vec::new());
    };
    let sound = |(i, node): (usize, &NodeId)| brokers.contains(node) && !target[..i].contains(node);
    if target.is_empty() || !target.iter().enumerate().all(sound) {
        return fail(
            ResponseError::InvalidReplicaAssignment,
            format!("A partition needs different brokers of {brokers:?}, not {target:?}."),
        );
    }
    let adding = target.iter().copied().filter(|node| !before.contains(node)).collect();
    let removing: Vec<_> = before.into_iter().filter(|node| !target.contains(node)).collect();
    change_replicas(p, [target, &removing].concat(), adding, removing)?;
    p.finish_move();
    Ok(())
}

fn change_replicas(
    p: &mut Placement,
    replicas: Vec<NodeId>,
    adding: Vec<NodeId>,
    removing: Vec<NodeId>,
) -> ApiResult<()> {
    if !p.isr.iter().any(|node| replicas.contains(node)) {
        return fail(
            ResponseError::InvalidReplicaAssignment,
            format!("Only {:?} have all records, and one of them has to stay.", p.isr),
        );
    }
    (p.adding, p.removing) = (adding, removing);
    p.keep(replicas);
    Ok(())
}

fn unknown() -> ApiError {
    ApiError(ResponseError::UnknownTopicOrPartition, "This server does not host this topic-partition.".into())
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

    fn session(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }

    fn register(m: &mut Metadata, node: NodeId, number: u128) {
        let (address, cluster_id) = (Address { host: "h".into(), port: 1 }, format!("by {node}"));
        m.apply(&Command::Register { node, address, cluster_id, session: session(number) }).unwrap();
    }

    fn cluster(nodes: &[NodeId]) -> Metadata {
        let mut m = Metadata::default();
        nodes.iter().for_each(|node| register(&mut m, *node, 1));
        m
    }

    fn creation(name: &str, partitions: i32, replication: usize, assignment: &[&[NodeId]]) -> Command {
        Command::Create {
            name: name.into(),
            id: Uuid::new_v4(),
            partitions,
            replication,
            config: Overrides::new(),
            assignment: assignment.iter().map(|r| r.to_vec()).collect(),
        }
    }

    fn replicas(m: &Metadata, name: &str) -> Vec<Vec<NodeId>> {
        m.topics[name].placement.iter().map(|p| p.replicas.clone()).collect()
    }

    fn create(m: &mut Metadata, name: &str, partitions: i32, assignment: &[&[NodeId]]) -> Vec<NodeId> {
        m.apply(&creation(name, partitions, 1, assignment)).unwrap();
        replicas(m, name).concat()
    }

    #[test]
    fn partitions_are_spread_over_the_brokers() {
        let mut m = cluster(&[3, 1, 2]);
        assert_eq!(m.cluster_id, "by 3");
        assert_eq!(create(&mut m, "a", 4, &[]), [1, 2, 3, 1]);
        // Small topics must not all end up on the first broker.
        assert_eq!(create(&mut m, "b", 1, &[]), [2]);
        assert_eq!(create(&mut m, "c", 1, &[]), [3]);
        assert_eq!(create(&mut m, "d", 2, &[&[3], &[3]]), [3, 3]);
        m.apply(&Command::Grow { name: "d".into(), total: 5, assignment: vec![] }).unwrap();
        assert_eq!(replicas(&m, "d").concat(), [3, 3, 1, 2, 1]);
        for assignment in [vec![vec![1]], vec![vec![1], vec![9]], vec![vec![1], vec![1, 2]]] {
            let before = m.clone();
            let grow = Command::Grow { name: "d".into(), total: 7, assignment };
            assert_eq!(m.apply(&grow).unwrap_err().0, ResponseError::InvalidReplicaAssignment);
            assert_eq!(m, before);
        }
    }

    #[test]
    fn replicas_are_spread_too() {
        let mut m = cluster(&[1, 2, 3, 4]);
        m.apply(&creation("a", 8, 3, &[])).unwrap();
        let all = replicas(&m, "a");
        for node in 1..=4 {
            assert_eq!(all.iter().filter(|r| r[0] == node).count(), 2, "{all:?}");
            assert_eq!(all.iter().filter(|r| r.contains(&node)).count(), 6, "{all:?}");
        }
        for r in &all {
            assert!(r[0] != r[1] && r[1] != r[2] && r[0] != r[2]);
        }
        for bad in [0, 5] {
            let result = m.apply(&creation("b", 1, bad, &[]));
            assert_eq!(result.unwrap_err().0, ResponseError::InvalidReplicationFactor);
        }
        let result = m.apply(&creation("b", 1, 1, &[&[1, 1]]));
        assert_eq!(result.unwrap_err().0, ResponseError::InvalidReplicaAssignment);

        // A node that is down gets copies only if there is no other choice, and does
        // not count as in sync.
        m.apply(&Command::Down { node: 1, session: session(1) }).unwrap();
        m.apply(&creation("b", 4, 3, &[])).unwrap();
        assert!(replicas(&m, "b").iter().all(|r| !r.contains(&1)));
        m.apply(&creation("c", 1, 4, &[])).unwrap();
        let p = &m.topics["c"].placement[0];
        assert!(p.replicas[3] == 1 && p.isr == p.replicas[..3]);
    }

    #[test]
    fn another_node_in_sync_takes_over() {
        let mut m = cluster(&[1, 2, 3]);
        m.apply(&creation("a", 1, 3, &[&[1, 2, 3]])).unwrap();
        let topic = m.topics["a"].id;
        let at = |m: &Metadata| {
            let p = &m.topics["a"].placement[0];
            (p.leader, p.isr.clone(), p.epoch, p.version)
        };
        let change = |m: &mut Metadata, epoch, version, isr: &[NodeId]| {
            let change = IsrChange { topic, partition: 0, epoch, version, isr: isr.to_vec() };
            m.apply(&Command::Isr { changes: vec![change] }).unwrap();
        };
        assert_eq!(at(&m), (Some(1), vec![1, 2, 3], 0, 0));
        change(&mut m, 0, 0, &[1, 3]);
        assert_eq!(at(&m), (Some(1), vec![1, 3], 0, 1));
        // Outdated, without the leader, and not a replica.
        for (version, isr) in [(0, vec![1, 2, 3]), (1, vec![3]), (1, vec![1, 9])] {
            change(&mut m, 0, version, &isr);
            assert_eq!(at(&m), (Some(1), vec![1, 3], 0, 1));
        }

        // 2 is not in sync, so it must be 3.
        m.apply(&Command::Down { node: 1, session: session(1) }).unwrap();
        assert_eq!(at(&m), (Some(3), vec![3], 1, 2));
        change(&mut m, 1, 2, &[3, 1]);
        assert_eq!(at(&m), (Some(3), vec![3], 1, 2), "1 is down");
        // Nobody else has everything, so the partition waits for 3.
        m.apply(&Command::Down { node: 3, session: session(1) }).unwrap();
        assert_eq!(at(&m), (None, vec![3], 2, 3));
        register(&mut m, 1, 2);
        assert_eq!(at(&m), (None, vec![3], 2, 4));
        register(&mut m, 3, 2);
        assert_eq!(at(&m), (Some(3), vec![3], 3, 5));

        // Late news of the last session changes nothing, nor does saying it twice.
        let before = m.clone();
        assert!(m.apply(&Command::Down { node: 3, session: session(1) }).is_err());
        register(&mut m, 3, 2);
        assert_eq!(m, before);

        // A quick restart is an election too, even if the same node wins.
        register(&mut m, 3, 3);
        assert_eq!(at(&m), (Some(3), vec![3], 5, 7));
        change(&mut m, 5, 7, &[3, 1]);
        register(&mut m, 3, 4);
        assert_eq!(at(&m), (Some(1), vec![1], 6, 10));
    }

    #[test]
    fn leadership_returns_once_the_preferred_leader_is_in_sync() {
        let mut m = cluster(&[1, 2, 3]);
        m.apply(&creation("a", 2, 3, &[&[1, 2, 3], &[2, 3, 1]])).unwrap();
        let topic = m.topics["a"].id;
        let elect = Command::Elect { partitions: vec![(topic, 0), (topic, 1), (topic, 2), (session(9), 0)] };
        let before = m.clone();
        m.apply(&elect).unwrap();
        assert_eq!(m, before, "all lead that should");
        m.apply(&Command::Down { node: 1, session: session(1) }).unwrap();
        register(&mut m, 1, 2);
        let before = m.clone();
        m.apply(&elect).unwrap();
        assert_eq!(m, before, "1 has yet to catch up");
        let p = &m.topics["a"].placement[0];
        let change =
            IsrChange { topic, partition: 0, epoch: p.epoch, version: p.version, isr: vec![2, 3, 1] };
        m.apply(&Command::Isr { changes: vec![change] }).unwrap();
        let before = m.topics["a"].placement[0].clone();
        assert!(before.is_misled() && before.leader == Some(2));
        m.apply(&elect).unwrap();
        let after = &m.topics["a"].placement[0];
        assert_eq!(after.leader, Some(1));
        assert_eq!((after.epoch, after.version), (before.epoch + 1, before.version + 1));
    }

    #[test]
    fn partitions_move_without_losing_a_copy() {
        let mut m = cluster(&[1, 2, 3, 4, 5]);
        m.apply(&creation("a", 1, 3, &[&[1, 2, 3]])).unwrap();
        let topic = m.topics["a"].id;
        let to = |m: &mut Metadata, target: Option<&[NodeId]>| {
            let target = target.map(<[_]>::to_vec);
            m.apply(&Command::Move { topic, partition: 0, target }).map(drop).map_err(|e| e.0)
        };
        let at = |m: &Metadata| m.topics["a"].placement[0].clone();
        let sync = |m: &mut Metadata, isr: &[NodeId]| {
            let p = at(m);
            let change =
                IsrChange { topic, partition: 0, epoch: p.epoch, version: p.version, isr: isr.to_vec() };
            m.apply(&Command::Isr { changes: vec![change] }).unwrap();
        };
        for bad in [&[][..], &[1, 1], &[1, 9]] {
            assert_eq!(to(&mut m, Some(bad)), Err(ResponseError::InvalidReplicaAssignment));
        }
        assert_eq!(to(&mut m, None), Err(ResponseError::NoReassignmentInProgress));
        assert_eq!(at(&m).version, 0);

        to(&mut m, Some(&[4, 5, 2])).unwrap();
        let p = at(&m);
        assert_eq!((p.replicas, p.adding, p.removing), (vec![4, 5, 2, 1, 3], vec![4, 5], vec![1, 3]));
        assert_eq!((p.leader, p.isr, p.epoch), (Some(1), vec![1, 2, 3], 0));
        sync(&mut m, &[1, 2, 3, 4]);
        assert!(at(&m).is_moving(), "5 is missing");
        // The leader is among those that go, so there has to be an election.
        sync(&mut m, &[1, 2, 3, 4, 5]);
        let p = at(&m);
        assert!(!p.is_moving());
        assert_eq!((p.replicas, p.isr, p.leader, p.epoch), (vec![4, 5, 2], vec![2, 4, 5], Some(4), 1));

        // Changing one's mind, first to another target and then altogether.
        to(&mut m, Some(&[1])).unwrap();
        to(&mut m, Some(&[4, 3])).unwrap();
        let p = at(&m);
        assert_eq!((p.replicas, p.adding, p.removing), (vec![4, 3, 5, 2], vec![3], vec![5, 2]));
        to(&mut m, None).unwrap();
        let p = at(&m);
        assert_eq!((p.replicas.len(), p.is_moving(), p.leader, p.epoch), (3, false, Some(4), 1));

        // Fewer copies, or another order, take effect at once.
        to(&mut m, Some(&[2, 5])).unwrap();
        let p = at(&m);
        assert_eq!((p.replicas, p.isr, p.leader), (vec![2, 5], vec![2, 5], Some(2)));
        to(&mut m, Some(&[5, 2])).unwrap();
        assert!(at(&m).is_misled() && !at(&m).is_moving());

        // The only node in sync must stay, whether it is up or not.
        sync(&mut m, &[2]);
        to(&mut m, Some(&[5])).unwrap();
        assert!(at(&m).is_moving());
        m.apply(&Command::Down { node: 2, session: session(1) }).unwrap();
        assert_eq!((at(&m).leader, at(&m).isr), (None, vec![2]));
        to(&mut m, Some(&[2, 1])).unwrap();
        assert_eq!((at(&m).leader, at(&m).adding), (None, vec![1]));
    }

    #[test]
    fn a_move_is_not_given_up_if_only_new_nodes_have_everything() {
        let mut m = cluster(&[1, 2, 3]);
        m.apply(&creation("a", 1, 1, &[&[1]])).unwrap();
        let p = &mut m.topics.get_mut("a").unwrap().placement[0];
        start_move(p, Some(&[2, 3]), &[1, 2, 3]).unwrap();
        // 2 has got everything, and then 1 failed.
        (p.isr, p.leader) = (vec![2], Some(2));
        let before = p.clone();
        for target in [None, Some(&[1, 3][..])] {
            let result = start_move(p, target, &[1, 2, 3]);
            assert_eq!(result.unwrap_err().0, ResponseError::InvalidReplicaAssignment);
            assert_eq!(*p, before);
        }
    }

    #[test]
    fn settings_only_change_from_what_they_were() {
        let mut m = cluster(&[1]);
        create(&mut m, "a", 1, &[]);
        let id = m.topics["a"].id;
        let value = |v: &str| Overrides::from([("retention.ms".into(), v.into())]);
        let configure = |old, new| Command::Configure { id, old, new };
        m.apply(&configure(Overrides::new(), value("1"))).unwrap();
        let late = m.apply(&configure(Overrides::new(), value("2")));
        assert_eq!(late.unwrap_err().0, ResponseError::InvalidUpdateVersion);
        assert_eq!(m.topics["a"].config, value("1"));
    }

    #[test]
    fn repeated_commands_are_recognised() {
        let mut m = Metadata::default();
        let ids: Vec<_> = (0..=REMEMBERED).map(|_| Uuid::new_v4()).collect();
        assert!(ids.iter().all(|id| m.remember(*id)));
        assert!(!m.remember(ids[1]) && !m.remember(ids[REMEMBERED]));
        assert_eq!(m.recent.len(), REMEMBERED);
    }

    #[test]
    fn files_of_a_single_node_look_as_before() {
        let old = r#"{"cluster_id":"c","producer_ids_reserved":1000,"topics":{"t":{"id":"6f1c4c1e-9f0b-4f0e-8a51-0d6f4d1f5a11","partitions":2,"config":{}}}}"#;
        let m: Metadata = serde_json::from_str(old).unwrap();
        assert_eq!(serde_json::to_string(&m).unwrap(), old);
    }

    #[test]
    fn only_nodes_without_partitions_can_go() {
        let mut m = cluster(&[1, 2, 3]);
        let (id, assignment) = (Uuid::from_u128(1), vec![vec![1, 2]]);
        let (name, config) = ("t".to_owned(), Overrides::new());
        let create = Command::Create { name, id, partitions: 1, replication: 2, config, assignment };
        m.apply(&create).unwrap();
        let before = m.clone();
        let code = |result: ApiResult<i64>| result.unwrap_err().0;
        assert_eq!(code(m.apply(&Command::Unregister { node: 2 })), ResponseError::InvalidRequest);
        assert_eq!(code(m.apply(&Command::Unregister { node: 4 })), ResponseError::BrokerIdNotRegistered);
        assert_eq!(m, before);

        m.apply(&Command::Unregister { node: 3 }).unwrap();
        let address = Address { host: "h".into(), port: 1 };
        let back = Command::Register { node: 3, address, cluster_id: "c".into(), session: session(2) };
        assert_eq!(code(m.apply(&back)), ResponseError::BrokerIdNotRegistered);
        m.apply(&Command::Admit { node: 3 }).unwrap();
        m.apply(&back).unwrap();
        assert!(m.brokers[&3].up && m.removed.is_empty());

        let mut m = cluster(&[1]);
        assert_eq!(code(m.apply(&Command::Unregister { node: 1 })), ResponseError::InvalidRequest);
    }
}

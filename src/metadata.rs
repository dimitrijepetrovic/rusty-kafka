//! What there is: brokers, topics and producer ids, and the commands that change it.
//!
//! In a cluster, every node carries out the same commands in the same order. So a
//! command must have the same outcome everywhere: nothing here may depend on the
//! time, on chance, or on how a node was started.

use std::collections::{BTreeMap, VecDeque};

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
#[derive(Debug)]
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
    /// The node that has each partition. Empty without a cluster.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub leaders: Vec<NodeId>,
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
    pub brokers: BTreeMap<NodeId, Address>,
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
    /// A broker has started. The first one names the cluster.
    Register {
        node: NodeId,
        address: Address,
        cluster_id: String,
    },
    /// `assignment` has a node for each partition, or nothing to leave the choice open.
    Create {
        name: String,
        id: Uuid,
        partitions: i32,
        config: Overrides,
        assignment: Vec<NodeId>,
    },
    /// `assignment` is for the new partitions.
    Grow {
        name: String,
        total: i32,
        assignment: Vec<NodeId>,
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
            Command::Register { node, address, cluster_id } => {
                if self.cluster_id.is_empty() {
                    self.cluster_id.clone_from(cluster_id);
                }
                self.brokers.insert(*node, address.clone());
            }
            Command::Create { name, id, partitions, config, assignment } => {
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
                let leaders = self.place(*partitions as usize, &[], assignment)?;
                let topic = TopicMeta { id: *id, partitions: *partitions, config: config.clone(), leaders };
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
                let new = self.place((total - current) as usize, &topic.leaders, assignment)?;
                let topic = self.topics.get_mut(name).expect("found above");
                topic.partitions = *total;
                topic.leaders.extend(new);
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

    /// Chooses nodes for `count` more partitions of a topic: those with the fewest
    /// of its partitions so far and, among these, the fewest of all.
    fn place(&self, count: usize, existing: &[NodeId], assignment: &[NodeId]) -> ApiResult<Vec<NodeId>> {
        if self.brokers.is_empty() {
            return Ok(Vec::new());
        }
        if !assignment.is_empty() {
            if assignment.len() != count || assignment.iter().any(|n| !self.brokers.contains_key(n)) {
                return fail(
                    ResponseError::InvalidReplicaAssignment,
                    format!(
                        "Each of the {count} new partitions needs one of the brokers {:?}.",
                        self.brokers.keys().collect::<Vec<_>>()
                    ),
                );
            }
            return Ok(assignment.to_vec());
        }
        let mut load: BTreeMap<NodeId, (usize, usize)> =
            self.brokers.keys().map(|node| (*node, (0, 0))).collect();
        for node in self.topics.values().flat_map(|t| &t.leaders) {
            load.entry(*node).or_default().1 += 1;
        }
        for node in existing {
            load.entry(*node).or_default().0 += 1;
        }
        let mut chosen = Vec::with_capacity(count);
        for _ in 0..count {
            let (node, load) =
                load.iter_mut().min_by_key(|(node, load)| (**load, **node)).expect("not empty");
            load.0 += 1;
            load.1 += 1;
            chosen.push(*node);
        }
        Ok(chosen)
    }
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

    fn cluster(nodes: &[NodeId]) -> Metadata {
        let mut m = Metadata::default();
        for node in nodes {
            let address = Address { host: "h".into(), port: 1 };
            m.apply(&Command::Register { node: *node, address, cluster_id: format!("by {node}") }).unwrap();
        }
        m
    }

    fn create(m: &mut Metadata, name: &str, partitions: i32, assignment: &[NodeId]) -> Vec<NodeId> {
        m.apply(&Command::Create {
            name: name.into(),
            id: Uuid::new_v4(),
            partitions,
            config: Overrides::new(),
            assignment: assignment.to_vec(),
        })
        .unwrap();
        m.topics[name].leaders.clone()
    }

    #[test]
    fn partitions_are_spread_over_the_brokers() {
        let mut m = cluster(&[3, 1, 2]);
        assert_eq!(m.cluster_id, "by 3");
        assert_eq!(create(&mut m, "a", 4, &[]), [1, 2, 3, 1]);
        // Small topics must not all end up on the first broker.
        assert_eq!(create(&mut m, "b", 1, &[]), [2]);
        assert_eq!(create(&mut m, "c", 1, &[]), [3]);
        assert_eq!(create(&mut m, "d", 2, &[3, 3]), [3, 3]);
        m.apply(&Command::Grow { name: "d".into(), total: 5, assignment: vec![] }).unwrap();
        assert_eq!(m.topics["d"].leaders, [3, 3, 1, 2, 1]);
        for assignment in [vec![1], vec![1, 9]] {
            let before = m.clone();
            let grow = Command::Grow { name: "d".into(), total: 7, assignment };
            assert_eq!(m.apply(&grow).unwrap_err().0, ResponseError::InvalidReplicaAssignment);
            assert_eq!(m, before);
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
}

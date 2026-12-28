//! Requests about which nodes have a partition and which one leads it.

use crate::calls::join_all;
use crate::catalog::{Catalog, Topic};
use crate::handlers::{Broker, string};
use crate::metadata::{ApiError, ApiResult, fail};
use crate::raft::NodeId;
use kafka_protocol::ResponseError;
use kafka_protocol::messages::alter_partition_reassignments_request::ReassignablePartition;
use kafka_protocol::messages::alter_partition_reassignments_response::{
    ReassignablePartitionResponse, ReassignableTopicResponse,
};
use kafka_protocol::messages::describe_log_dirs_response::{
    DescribeLogDirsPartition, DescribeLogDirsResult, DescribeLogDirsTopic,
};
use kafka_protocol::messages::elect_leaders_response::{PartitionResult, ReplicaElectionResult};
use kafka_protocol::messages::list_partition_reassignments_response::{
    OngoingPartitionReassignment, OngoingTopicReassignment,
};
use kafka_protocol::messages::{
    AlterPartitionReassignmentsRequest, AlterPartitionReassignmentsResponse, BrokerId,
    DescribeLogDirsRequest, DescribeLogDirsResponse, ElectLeadersRequest, ElectLeadersResponse,
    ListPartitionReassignmentsRequest, ListPartitionReassignmentsResponse, TopicName,
    UnregisterBrokerRequest, UnregisterBrokerResponse,
};
use std::sync::Arc;

/// Elects the preferred leader. The other type elects any node, even one that lacks
/// confirmed records.
const PREFERRED: i8 = 0;

impl Broker {
    pub(crate) fn elect_leaders(&self, request: ElectLeadersRequest) -> ElectLeadersResponse {
        let all = request.topic_partitions.is_none();
        let wanted: Vec<(TopicName, Vec<i32>)> = match request.topic_partitions {
            Some(topics) => topics.into_iter().map(|t| (t.topic, t.partitions)).collect(),
            None => {
                let topics = self.catalog.all();
                topics.iter().map(|t| (TopicName(string(&t.name)), (0..t.len()).collect())).collect()
            }
        };
        let misled = wanted.iter().flat_map(|(name, partitions)| {
            // Without an answer from the others, what this node knows has to do.
            let topic = self.catalog.find_blocking(|catalog| catalog.by_name(name)).ok().flatten();
            partitions.iter().filter_map(move |index| {
                let topic = topic.as_ref()?;
                topic.placement(*index)?.is_misled().then_some((topic.id, *index))
            })
        });
        let misled: Vec<_> = misled.collect();
        let tried = if request.election_type != PREFERRED {
            fail(ResponseError::InvalidRequest, "Only the preferred leader can be elected.")
        } else if misled.is_empty() {
            Ok(())
        } else {
            self.catalog.elect(misled.clone())
        };
        let results = wanted.into_iter().map(|(name, partitions)| {
            let topic = self.catalog.by_name(&name);
            let results = partitions.into_iter().map(|index| {
                let changed = topic.as_ref().is_some_and(|topic| misled.contains(&(topic.id, index)));
                let result = tried.clone().and_then(|()| check_leader(topic.as_ref(), index, changed));
                (index, result)
            });
            let results = results.filter(|(_, result)| {
                !all || !matches!(result, Err(ApiError(ResponseError::ElectionNotNeeded, _)))
            });
            let results = results.map(|(index, result)| {
                let (code, message) = outcome(result);
                PartitionResult::default()
                    .with_partition_id(index)
                    .with_error_code(code)
                    .with_error_message(message)
            });
            ReplicaElectionResult::default().with_topic(name).with_partition_result(results.collect())
        });
        let results = results.filter(|topic| !all || !topic.partition_result.is_empty());
        ElectLeadersResponse::default().with_replica_election_results(results.collect())
    }

    /// Returns once the moves have begun. How long they take depends on the data.
    pub(crate) async fn alter_reassignments(
        &self,
        request: AlterPartitionReassignmentsRequest,
    ) -> AlterPartitionReassignmentsResponse {
        // Always true before version 1.
        let any_number = request.allow_replication_factor_change;
        let responses = join_all(request.topics.into_iter().map(async |topic| {
            let partitions = join_all(topic.partitions.into_iter().map(async |p| {
                let index = p.partition_index;
                let (code, message) = outcome(self.reassign(&topic.name, p, any_number).await);
                ReassignablePartitionResponse::default()
                    .with_partition_index(index)
                    .with_error_code(code)
                    .with_error_message(message)
            }));
            let partitions = partitions.await;
            ReassignableTopicResponse::default().with_name(topic.name.clone()).with_partitions(partitions)
        }));
        AlterPartitionReassignmentsResponse::default()
            .with_allow_replication_factor_change(any_number)
            .with_responses(responses.await)
    }

    async fn reassign(&self, name: &str, p: ReassignablePartition, any_number: bool) -> ApiResult<()> {
        let index = p.partition_index;
        let look = |catalog: &Catalog| catalog.by_name(name).filter(|topic| topic.has(index));
        let topic = self.catalog.find(look).await?.ok_or_else(unknown)?;
        let target: Option<Vec<NodeId>> = p.replicas.map(|nodes| nodes.iter().map(|n| n.0).collect());
        if let (false, Some(target), Some(now)) = (any_number, &target, topic.placement(index)) {
            let before = now.replicas.len() - now.adding.len();
            if target.len() != before {
                return fail(
                    ResponseError::InvalidReplicationFactor,
                    format!("The partition has {before} replicas, and {} were asked for.", target.len()),
                );
            }
        }
        if self.catalog.is_member() {
            return self.catalog.reassign(topic.id, index, target).await;
        }
        match target {
            None => fail(ResponseError::NoReassignmentInProgress, "The partition is not being moved."),
            Some(target) if target == [self.node_id] => Ok(()),
            Some(_) => fail(
                ResponseError::InvalidReplicaAssignment,
                format!("Every partition must be assigned to broker {} only.", self.node_id),
            ),
        }
    }

    /// There is one directory. The size of its disk is left out, which the API allows for.
    pub(crate) fn describe_log_dirs(&self, request: DescribeLogDirsRequest) -> DescribeLogDirsResponse {
        let wanted = request.topics;
        let topics = self.catalog.all().into_iter().filter_map(|topic| {
            let asked = |index| {
                wanted.as_ref().is_none_or(|topics| {
                    topics.iter().any(|t| t.topic.as_str() == topic.name && t.partitions.contains(&index))
                })
            };
            let partitions: Vec<_> = topic
                .local()
                .filter(|(index, _)| asked(*index))
                .map(|(index, partition)| {
                    let size = i64::try_from(partition.size()).unwrap_or(i64::MAX);
                    DescribeLogDirsPartition::default().with_partition_index(index).with_partition_size(size)
                })
                .collect();
            let name = TopicName(string(topic.name.clone()));
            let found = DescribeLogDirsTopic::default().with_name(name).with_partitions(partitions);
            (!found.partitions.is_empty()).then_some(found)
        });
        let dir = std::path::absolute(self.catalog.dir()).unwrap_or_else(|_| self.catalog.dir().to_owned());
        let result = DescribeLogDirsResult::default()
            .with_log_dir(string(dir.display().to_string()))
            .with_topics(topics.collect());
        DescribeLogDirsResponse::default().with_results(vec![result])
    }

    pub(crate) async fn unregister(&self, request: UnregisterBrokerRequest) -> UnregisterBrokerResponse {
        let result = if self.catalog.is_member() {
            self.catalog.unregister(request.broker_id.0).await
        } else {
            fail(ResponseError::InvalidRequest, "This broker is not part of a cluster.")
        };
        let (code, message) = outcome(result);
        UnregisterBrokerResponse::default().with_error_code(code).with_error_message(message)
    }

    pub(crate) fn list_reassignments(
        &self,
        request: ListPartitionReassignmentsRequest,
    ) -> ListPartitionReassignmentsResponse {
        let nodes = |nodes: &[NodeId]| nodes.iter().copied().map(BrokerId).collect();
        let wanted: Vec<(Arc<Topic>, Vec<i32>)> = match request.topics {
            Some(topics) => {
                let known = |name: &str| self.catalog.by_name(name);
                topics.into_iter().filter_map(|t| Some((known(&t.name)?, t.partition_indexes))).collect()
            }
            None => {
                self.catalog.all().into_iter().map(|t| (Arc::clone(&t), (0..t.len()).collect())).collect()
            }
        };
        let topics = wanted.into_iter().map(|(topic, partitions)| {
            let moving = partitions.into_iter().filter_map(|index| {
                let placement = topic.placement(index).filter(|p| p.is_moving())?;
                Some(
                    OngoingPartitionReassignment::default()
                        .with_partition_index(index)
                        .with_replicas(nodes(&placement.replicas))
                        .with_adding_replicas(nodes(&placement.adding))
                        .with_removing_replicas(nodes(&placement.removing)),
                )
            });
            OngoingTopicReassignment::default()
                .with_partitions(moving.collect())
                .with_name(TopicName(string(&topic.name)))
        });
        ListPartitionReassignmentsResponse::default()
            .with_topics(topics.filter(|t| !t.partitions.is_empty()).collect())
    }
}

fn outcome(result: ApiResult<()>) -> (i16, Option<kafka_protocol::protocol::StrBytes>) {
    match result {
        Ok(()) => (0, None),
        Err(ApiError(e, message)) => (e.code(), Some(string(message))),
    }
}

fn unknown() -> ApiError {
    ApiError(ResponseError::UnknownTopicOrPartition, "The partition does not exist.".into())
}

/// How an election went: whether the preferred leader leads, and if that is new.
fn check_leader(topic: Option<&Arc<Topic>>, index: i32, changed: bool) -> ApiResult<()> {
    let topic = topic.filter(|topic| topic.has(index)).ok_or_else(unknown)?;
    let leads = topic.placement(index).is_none_or(|p| p.leader == Some(p.replicas[0]));
    match (leads, changed) {
        (true, true) => Ok(()),
        (true, false) => fail(ResponseError::ElectionNotNeeded, "The preferred leader leads already."),
        (false, _) => {
            fail(ResponseError::PreferredLeaderNotAvailable, "The preferred leader is down or not in sync.")
        }
    }
}

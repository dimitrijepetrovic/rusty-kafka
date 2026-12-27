//! Questions that brokers ask each other. A transaction concerns partitions and
//! groups that different nodes are in charge of, so its coordinator has to reach them,
//! and they have to reach it.
//!
//! Each node opens a connection to every other one for its own questions. They are
//! dealt with at the same time, so answers come in any order. If the connection
//! breaks, whoever asked gets an error and does not know whether anything was done.

use std::collections::HashMap;
use std::future::poll_fn;
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::task::Poll;
use std::time::Duration;

use kafka_protocol::ResponseError;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::cluster::encode;
use crate::handlers::Broker;
use crate::log::{Ending, Order};
use crate::offsets::Key;
use crate::raft::NodeId;
use crate::server::{MAX_REQUEST, read_frame};
use crate::store::CONFIRMATION;

/// Whoever is asked may itself have to wait for others.
const PATIENCE: Duration = CONFIRMATION.saturating_add(Duration::from_secs(2));
const QUEUE: usize = 1000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Call {
    /// To the coordinator of a transaction: may these producers write to these
    /// partitions? With `implicitly`, they are added to the transaction.
    EnlistPartitions { id: String, batches: Vec<((i64, i16), Key)>, implicitly: bool },
    /// The same for a group.
    EnlistGroup { id: String, sender: (i64, i16), group: String, implicitly: bool },
    /// To the leader of partitions, given with its epoch: write markers.
    EndInPartitions { ending: Ending, partitions: Vec<(Key, i32)> },
    /// To the coordinator of a group: commit or drop offsets.
    EndInGroup { group: String, id: String, commit: bool, order: Order },
}

/// One result for each partition, where they can differ.
pub(crate) type Answer = Result<Vec<Result<(), ResponseError>>, ResponseError>;
/// With numbers for the errors.
type Encoded = Result<Vec<i16>, i16>;

fn to_wire(answer: Answer) -> Encoded {
    let code = |r: Result<(), ResponseError>| r.err().map_or(0, |e| e.code());
    answer.map(|results| results.into_iter().map(code).collect()).map_err(|e| e.code())
}

fn from_wire(answer: Encoded) -> Answer {
    let error = |code| ResponseError::try_from_code(code);
    let results = |codes: Vec<i16>| codes.into_iter().map(|c| error(c).map_or(Ok(()), Err)).collect();
    answer.map(results).map_err(|code| error(code).unwrap_or(ResponseError::UnknownServerError))
}

pub(crate) struct Question {
    call: Call,
    answer: oneshot::Sender<Encoded>,
}

/// The way to the other nodes. A single node has none.
#[derive(Default)]
pub struct Calls {
    peers: RwLock<HashMap<NodeId, mpsc::Sender<Question>>>,
    /// Answers the questions of others, once it exists.
    broker: OnceLock<Weak<Broker>>,
}

impl Calls {
    /// Returns the questions for `node` from now on.
    pub(crate) fn connect(&self, node: NodeId) -> mpsc::Receiver<Question> {
        let (sender, queue) = mpsc::channel(QUEUE);
        self.peers.write().expect("calls lock").insert(node, sender);
        queue
    }

    pub(crate) fn disconnect(&self, node: NodeId) {
        self.peers.write().expect("calls lock").remove(&node);
    }

    /// From now on, `broker` answers.
    pub fn answer_with(&self, broker: &Arc<Broker>) {
        let _ = self.broker.set(Arc::downgrade(broker));
    }

    async fn ask(&self, node: NodeId, call: Call) -> Answer {
        let (sender, answer) = oneshot::channel();
        let peer = self.peers.read().expect("calls lock").get(&node).cloned();
        let peer = peer.ok_or(ResponseError::NetworkException)?;
        peer.try_send(Question { call, answer: sender }).map_err(|_| ResponseError::NetworkException)?;
        match timeout(PATIENCE, answer).await {
            Ok(Ok(answer)) => from_wire(answer),
            _ => Err(ResponseError::NetworkException),
        }
    }
}

impl Broker {
    /// Has `node`, which may be this one, answer a question.
    pub(crate) async fn ask(&self, node: NodeId, call: Call) -> Answer {
        if node == self.node_id {
            Box::pin(self.answer(call)).await
        } else {
            self.calls.ask(node, call).await
        }
    }

    async fn answer(&self, call: Call) -> Answer {
        match call {
            Call::EnlistPartitions { id, batches, implicitly } => {
                self.enlist_partitions(&id, &batches, implicitly).await
            }
            Call::EnlistGroup { id, sender, group, implicitly } => {
                self.enlist_group(&id, sender, &group, implicitly).await.map(|()| Vec::new())
            }
            Call::EndInPartitions { ending, partitions } => {
                self.end_transaction_in_partitions(&ending, &partitions).await.map(|()| Vec::new())
            }
            Call::EndInGroup { group, id, commit, order } => {
                self.end_transaction_in_group(&group, &id, commit, order).await.map(|()| Vec::new())
            }
        }
    }
}

async fn next<T: DeserializeOwned>(read: &mut (impl AsyncRead + Unpin)) -> anyhow::Result<Option<T>> {
    let frame = read_frame(read, MAX_REQUEST).await?;
    Ok(frame.map(|frame| serde_json::from_slice(&frame)).transpose()?)
}

/// Asks the node at the other end until the connection breaks.
pub(crate) async fn ask_all(
    mut read: impl AsyncRead + Unpin,
    mut write: impl AsyncWrite + Unpin,
    questions: &mut mpsc::Receiver<Question>,
) -> anyhow::Result<()> {
    let waiting = Mutex::new(HashMap::new());
    let ask = async {
        let mut number = 0u64;
        while let Some(Question { call, answer }) = questions.recv().await {
            if answer.is_closed() {
                continue;
            }
            number += 1;
            waiting.lock().expect("calls lock").insert(number, answer);
            write.write_all(&encode(&(number, call))?).await?;
        }
        Ok(())
    };
    let listen = async {
        while let Some((number, answer)) = next::<(u64, Encoded)>(&mut read).await? {
            if let Some(sender) = waiting.lock().expect("calls lock").remove(&number) {
                let _ = sender.send(answer);
            }
        }
        Ok(())
    };
    tokio::select! {
        result = ask => result,
        result = listen => result,
    }
}

/// Answers the node at the other end until the connection breaks.
pub(crate) async fn answer_all(
    calls: &Calls,
    mut read: impl AsyncRead + Unpin,
    mut write: impl AsyncWriteExt + Unpin,
) -> anyhow::Result<()> {
    let (done, mut answers) = mpsc::channel::<(u64, Answer)>(QUEUE);
    let listen = async {
        let mut tasks = JoinSet::new();
        while let Some((number, call)) = next::<(u64, Call)>(&mut read).await? {
            while tasks.try_join_next().is_some() {}
            let (broker, done) = (calls.broker.get().and_then(Weak::upgrade), done.clone());
            tasks.spawn(async move {
                let answer = match broker {
                    Some(broker) => broker.answer(call).await,
                    None => Err(ResponseError::CoordinatorLoadInProgress),
                };
                let _ = done.send((number, answer)).await;
            });
        }
        Ok(())
    };
    let answer = async {
        while let Some((number, answer)) = answers.recv().await {
            write.write_all(&encode(&(number, to_wire(answer)))?).await?;
        }
        Ok(())
    };
    tokio::select! {
        result = listen => result,
        result = answer => result,
    }
}

/// Runs all at the same time, within one task.
pub(crate) async fn join_all<F: Future>(futures: impl IntoIterator<Item = F>) -> Vec<F::Output> {
    let mut all: Vec<_> = futures.into_iter().map(|f| (Box::pin(f), None)).collect();
    poll_fn(|cx| {
        for (future, output) in all.iter_mut().filter(|f| f.1.is_none()) {
            if let Poll::Ready(result) = future.as_mut().poll(cx) {
                *output = Some(result);
            }
        }
        if all.iter().all(|f| f.1.is_some()) { Poll::Ready(()) } else { Poll::Pending }
    })
    .await;
    all.into_iter().map(|f| f.1.expect("all are ready")).collect()
}

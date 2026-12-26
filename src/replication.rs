//! Copies partitions from the nodes that lead them to those that follow.
//!
//! Every node keeps a connection to every other one and asks it, over and over, for
//! what comes next in the partitions that the other leads. By asking, it also tells
//! the leader how far it has come. An offset is confirmed once all nodes in sync have
//! asked for something beyond it, and only then do consumers see the record there.
//!
//! ```text
//!  follower ── Fetch: position in each partition ──────► leader
//!           ◄─ Reply: records, or where the logs part ──
//! ```
//!
//! A leader without news waits a little before it answers. A follower that has learned
//! of a change meanwhile interrupts it, so as to ask for something else.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow, bail, ensure};
use bytes::{Buf, Bytes};
use kafka_protocol::ResponseError;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::block_in_place;
use tokio::time::{Instant, sleep_until, timeout, timeout_at};
use tracing::warn;
use uuid::Uuid;

use crate::catalog::{Catalog, Topic};
use crate::log::{Answer, Partition, Position};
use crate::metadata::{ApiError, Command, IsrChange};
use crate::raft::NodeId;
use crate::server::{MAX_REQUEST, read_frame};

/// How long a leader without news waits before it answers.
const LONG_POLL: Duration = Duration::from_millis(500);
/// How long a follower waits for an answer before it connects again.
const SILENCE: Duration = Duration::from_secs(5);
/// How long a follower leaves a partition alone after an error.
const PAUSE: Duration = Duration::from_secs(1);
/// Limits on the records in one answer. A larger batch travels alone.
const PARTITION_BYTES: usize = 1 << 20;
const TOTAL_BYTES: usize = 10 << 20;
/// Leaves room for the largest batch that a client can send, and what goes with it.
const MAX_REPLY: usize = 2 * MAX_REQUEST;

#[derive(Serialize, Deserialize)]
enum ToLeader {
    Fetch {
        /// The run of the follower. What it had in an earlier one may be lost.
        session: Uuid,
        asks: Vec<Ask>,
    },
    /// Answer now, even if there is no news.
    Interrupt,
}

#[derive(Serialize, Deserialize)]
struct Ask {
    topic: Uuid,
    partition: i32,
    /// The leader's epoch, as far as the follower knows.
    epoch: i32,
    at: Position,
}

/// Is followed by the records of all answers, one after the other.
#[derive(Default, Serialize, Deserialize)]
struct Reply {
    answers: Vec<Item>,
}

#[derive(Serialize, Deserialize)]
struct Item {
    /// Which of the asks this is about. The others have no news.
    ask: usize,
    answer: Answer,
    /// Bytes of records that belong to it.
    size: usize,
}

/// Answers one follower until it closes the connection.
pub(crate) async fn serve(
    catalog: &Catalog,
    node: NodeId,
    mut read: impl AsyncRead + Unpin,
    mut write: impl AsyncWrite + Unpin,
) -> anyhow::Result<()> {
    let (sender, mut requests) = mpsc::channel(4);
    // Reading must go on while an answer waits, or there could be no interrupting it.
    let reading = async {
        while let Some(frame) = read_frame(&mut read, MAX_REQUEST).await? {
            let _ = sender.send(serde_json::from_slice(&frame)?).await;
        }
        anyhow::Ok(())
    };
    let answering = async {
        let mut changes = catalog.changes();
        while let Some(request) = requests.recv().await {
            // An answer was already on its way when the follower interrupted.
            let ToLeader::Fetch { session, asks } = request else { continue };
            let (reply, records) = answer(catalog, node, session, &asks, &mut changes, &mut requests).await;
            send_reply(&mut write, &reply, &records).await?;
        }
        anyhow::Ok(())
    };
    tokio::select! {
        result = reading => result,
        result = answering => result,
    }
}

/// Waits for news that the follower should have at once, but not for long.
async fn answer(
    catalog: &Catalog,
    node: NodeId,
    session: Uuid,
    asks: &[Ask],
    changes: &mut watch::Receiver<()>,
    requests: &mut mpsc::Receiver<ToLeader>,
) -> (Reply, Vec<Bytes>) {
    let deadline = Instant::now() + LONG_POLL;
    loop {
        // Both before looking, so that nothing in between is missed.
        changes.borrow_and_update();
        let news = Arc::new(Notify::new());
        // Unless this is the current run, nothing it says may count.
        let topics = catalog.topics_for(node, session, asks.iter().map(|a| a.topic));
        let (reply, records, urgent) =
            block_in_place(|| look(&topics.unwrap_or_default(), node, asks, &news));
        if urgent {
            return (reply, records);
        }
        tokio::select! {
            () = news.notified() => {}
            Ok(()) = changes.changed() => {}
            // Either an interrupt, or nobody is there any more.
            _ = requests.recv() => return (reply, records),
            () = sleep_until(deadline) => return (reply, records),
        }
    }
}

/// What there is to say right now, and whether it is more than a new high watermark.
fn look(
    topics: &HashMap<Uuid, Arc<Topic>>,
    node: NodeId,
    asks: &[Ask],
    news: &Arc<Notify>,
) -> (Reply, Vec<Bytes>, bool) {
    let mut reply = Reply::default();
    let mut all = Vec::new();
    let (mut total, mut urgent) = (0, false);
    for (i, ask) in asks.iter().enumerate() {
        let Some(topic) = topics.get(&ask.topic) else { continue };
        let (Ok(partition), Some(placement)) =
            (topic.partition(ask.partition), topic.placement(ask.partition))
        else {
            continue;
        };
        if placement.epoch != ask.epoch {
            continue;
        }
        partition.notify_on_append(news);
        let room = PARTITION_BYTES.min(TOTAL_BYTES.saturating_sub(total));
        let known = (placement.epoch, placement.version);
        let now = std::time::Instant::now();
        // The log has reported any error, and the follower will ask again.
        let Ok(Some(answer)) = partition.serve(node, known, ask.at, room, total == 0, now) else { continue };
        let mut size = 0;
        if let Answer::Records { next, records, .. } = &answer {
            urgent |= *next > ask.at.offset;
            size = records.len();
            all.push(records.clone());
        } else {
            urgent = true;
        }
        total += size;
        reply.answers.push(Item { ask: i, answer, size });
    }
    (reply, all, urgent)
}

async fn send_reply(
    write: &mut (impl AsyncWrite + Unpin),
    reply: &Reply,
    records: &[Bytes],
) -> anyhow::Result<()> {
    let json = serde_json::to_vec(reply)?;
    let size = 4 + json.len() + records.iter().map(Bytes::len).sum::<usize>();
    let mut head = Vec::with_capacity(8 + json.len());
    head.extend(u32::try_from(size)?.to_be_bytes());
    head.extend((json.len() as u32).to_be_bytes());
    head.extend(json);
    write.write_all(&head).await?;
    for records in records {
        write.write_all(records).await?;
    }
    Ok(())
}

fn parse_reply(mut frame: Bytes) -> anyhow::Result<Reply> {
    let len = frame.get_u32() as usize;
    ensure!(len <= frame.len(), "the answer is incomplete");
    let mut reply: Reply = serde_json::from_slice(&frame.split_to(len))?;
    for item in &mut reply.answers {
        ensure!(item.size <= frame.len(), "records are missing");
        let own = frame.split_to(item.size);
        if let Answer::Records { records, .. } = &mut item.answer {
            *records = own;
        }
    }
    ensure!(frame.is_empty(), "the answer has {} bytes too many", frame.len());
    Ok(reply)
}

struct Target {
    topic: Arc<Topic>,
    partition: i32,
    log: Arc<Partition>,
    epoch: i32,
    at: Position,
}

/// Copies what `leader` leads until the connection breaks.
pub(crate) async fn follow(
    catalog: &Catalog,
    leader: NodeId,
    mut read: impl AsyncRead + Unpin,
    mut write: impl AsyncWrite + Unpin,
) -> anyhow::Result<()> {
    let session = catalog.session().context("this node belongs to no cluster")?;
    let mut changes = catalog.changes();
    // Partitions that had an error, and when to try again.
    let mut paused: HashMap<(Uuid, i32), Instant> = HashMap::new();
    let mut round = 0;
    loop {
        changes.borrow_and_update();
        let now = Instant::now();
        paused.retain(|_, until| *until > now);
        let mut targets = block_in_place(|| targets(catalog, leader));
        targets.retain(|t| !paused.contains_key(&(t.topic.id, t.partition)));
        if targets.is_empty() {
            let until = paused.values().min().copied();
            tokio::select! {
                changed = changes.changed() => changed?,
                () = async { sleep_until(until.expect("checked")).await }, if until.is_some() => {}
                // The leader never speaks first, so this is the end of the connection.
                _ = read.read_u8() => bail!("closed by the other side"),
            }
            continue;
        }
        // An answer has limited room, and the first ones must not take it every time.
        round += 1;
        let first = round % targets.len();
        targets.rotate_left(first);

        let ask = |t: &Target| Ask { topic: t.topic.id, partition: t.partition, epoch: t.epoch, at: t.at };
        let request = ToLeader::Fetch { session, asks: targets.iter().map(ask).collect() };
        send_request(&mut write, &request).await?;
        let frame = {
            let deadline = Instant::now() + SILENCE;
            let mut reply = pin!(timeout_at(deadline, read_frame(&mut read, MAX_REPLY)));
            tokio::select! {
                frame = &mut reply => frame,
                Ok(()) = changes.changed() => {
                    timeout(SILENCE, send_request(&mut write, &ToLeader::Interrupt)).await??;
                    reply.await
                }
            }
        };
        let frame = frame.context("no answer")??.ok_or_else(|| anyhow!("closed by the other side"))?;
        let reply = parse_reply(frame)?;
        block_in_place(|| {
            for item in reply.answers {
                let t = targets.get(item.ask).context("an answer to a question that was not asked")?;
                if let Err(e) = t.log.follow(t.epoch, t.at, item.answer) {
                    warn!("{}-{}: copying from node {leader}: {e:#}", t.topic.name, t.partition);
                    paused.insert((t.topic.id, t.partition), Instant::now() + PAUSE);
                }
            }
            anyhow::Ok(())
        })?;
    }
}

/// The partitions that this node has to copy from `leader`, and how far they are.
fn targets(catalog: &Catalog, leader: NodeId) -> Vec<Target> {
    let mut targets = Vec::new();
    for topic in catalog.all() {
        for (partition, log) in topic.local() {
            let Some(placement) = topic.placement(partition).filter(|p| p.leader == Some(leader)) else {
                continue;
            };
            let epoch = placement.epoch;
            if let Some(at) = log.position(epoch) {
                targets.push(Target {
                    topic: Arc::clone(&topic),
                    partition,
                    log: Arc::clone(log),
                    epoch,
                    at,
                });
            }
        }
    }
    targets
}

async fn send_request(write: &mut (impl AsyncWrite + Unpin), request: &ToLeader) -> anyhow::Result<()> {
    let mut frame = vec![0; 4];
    serde_json::to_writer(&mut frame, request)?;
    let len = u32::try_from(frame.len() - 4)?;
    frame[..4].copy_from_slice(&len.to_be_bytes());
    Ok(write.write_all(&frame).await?)
}

/// Tells the cluster which followers keep up with the partitions that this node leads.
/// Those that have not had everything for as long as `lag` do not.
pub(crate) async fn watch_followers(catalog: Arc<Catalog>, every: Duration, lag: Duration) {
    let Some(proposals) = catalog.proposals() else { return };
    loop {
        tokio::time::sleep(every).await;
        let changes = block_in_place(|| wanted(&catalog, lag));
        if changes.is_empty() {
            continue;
        }
        match proposals.submit(Command::Isr { changes: changes.clone() }).await {
            // Whether it was carried out or came too late, this node knows by now.
            Ok(_) => {
                for change in changes {
                    let topic = catalog.by_id(change.topic);
                    if let Some(Ok(log)) = topic.as_ref().map(|t| t.partition(change.partition)) {
                        log.isr_settled(change.epoch, change.version);
                    }
                }
            }
            // It may still happen, so those who would be new must count until then.
            Err(ApiError(ResponseError::RequestTimedOut, _)) => {}
            Err(ApiError(e, message)) => warn!("changing who is in sync: {e}: {message}"),
        }
    }
}

fn wanted(catalog: &Catalog, lag: Duration) -> Vec<IsrChange> {
    let now = std::time::Instant::now();
    let mut changes = Vec::new();
    for topic in catalog.all() {
        for (partition, log) in topic.local() {
            if let Some((epoch, version, isr)) = log.wanted_isr(lag, now) {
                changes.push(IsrChange { topic: topic.id, partition, epoch, version, isr });
            }
        }
    }
    changes
}

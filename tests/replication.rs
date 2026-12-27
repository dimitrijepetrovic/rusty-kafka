//! One partition on three nodes, with everything between them left to chance: how late
//! each node learns of changes to the cluster, how long answers take, which nodes crash
//! or lose their power. Whatever happens, nothing that a consumer has seen or a
//! producer was told is safe may change or go missing.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use kafka_protocol::ResponseError;
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::records::*;
use rusty_kafka::batch::validate;
use rusty_kafka::config::{Overrides, TopicSettings};
use rusty_kafka::log::{Answer, Appended, Limits, Log, Partition, Position};
use rusty_kafka::metadata::{Address, Command, IsrChange, Metadata, Placement};
use tempfile::TempDir;
use uuid::Uuid;

const LAG: Duration = Duration::from_millis(300);
const LIMITS: Limits = Limits { segment_bytes: 700, segment_ms: i64::MAX };
const TOPIC: Uuid = Uuid::from_u128(1);

#[derive(Debug, Clone, Copy, PartialEq)]
enum Mode {
    KeepAll,
    Compact,
    DeleteOld,
}

struct Node {
    dir: PathBuf,
    /// `None` while it does not run.
    log: Option<Partition>,
    session: Uuid,
    /// The state of the cluster that it knows, as an index into the history.
    view: usize,
    /// The command that it waits for.
    outstanding: Option<(Uuid, i32, i32)>,
    /// How far its confirmed records have been compared.
    checked: i64,
    /// Counts the logs that it began, one each time that the partition moves here.
    logs: u32,
}

/// What a follower asks a leader for.
struct Question {
    follower: i32,
    leader: i32,
    session: Uuid,
    logs: u32,
    epoch: i32,
    at: Position,
}

struct Fetch {
    follower: i32,
    session: Uuid,
    logs: u32,
    epoch: i32,
    at: Position,
    answer: Answer,
}

/// Sends one record at a time, and again until it is confirmed.
struct Producer {
    sequence: i32,
    count: u32,
    sent: Option<(i32, Appended)>,
}

struct Simulation {
    mode: Mode,
    seed: u64,
    _tmp: TempDir,
    now: Duration,
    start: Instant,
    history: Vec<Metadata>,
    nodes: BTreeMap<i32, Node>,
    /// On their way to be agreed on.
    commands: Vec<(Uuid, Command)>,
    /// Where in the history they were carried out.
    done: HashMap<Uuid, usize>,
    questions: Vec<Question>,
    fetches: Vec<Fetch>,
    producers: Vec<Producer>,
    /// All that was ever confirmed.
    truth: BTreeMap<i64, (String, String)>,
    acknowledged: Vec<(i64, String)>,
    events: BTreeMap<&'static str, u32>,
}

fn record(key: &str, value: &str, producer: i64, sequence: i32, timestamp: i64) -> Bytes {
    let record = Record {
        transactional: false,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: -1,
        producer_id: producer,
        producer_epoch: 0,
        timestamp_type: TimestampType::Creation,
        offset: 0,
        sequence,
        timestamp,
        key: Some(Bytes::copy_from_slice(key.as_bytes())),
        value: Some(Bytes::copy_from_slice(value.as_bytes())),
        headers: IndexMap::new(),
    };
    let mut buf = BytesMut::new();
    let options = RecordEncodeOptions { version: 2, compression: Compression::None };
    RecordBatchEncoder::encode(&mut buf, [&record], &options).unwrap();
    buf.freeze()
}

/// All records from `offset` that consumers may see, by offset.
fn read(log: &Partition, mut offset: i64) -> Result<BTreeMap<i64, (String, String)>, ResponseError> {
    let mut found = BTreeMap::new();
    loop {
        let mut records = log.fetch(offset, 1 << 20, true, false)?.records;
        if records.is_empty() {
            return Ok(found);
        }
        // As consumers do: compaction can leave batches without any records.
        let mut next = offset;
        let mut rest = &records[..];
        while !rest.is_empty() {
            let field = |at: usize| i32::from_be_bytes(rest[at..at + 4].try_into().unwrap());
            let base = i64::from_be_bytes(rest[..8].try_into().unwrap());
            next = base + i64::from(field(23)) + 1;
            rest = &rest[12 + field(8) as usize..];
        }
        assert!(next > offset, "the same again at offset {offset}");
        offset = next;
        for r in RecordBatchDecoder::decode_all(&mut records).unwrap().into_iter().flat_map(|s| s.records) {
            let text = |b: Option<Bytes>| String::from_utf8(b.unwrap().to_vec()).unwrap();
            found.insert(r.offset, (text(r.key), text(r.value)));
        }
    }
}

impl Simulation {
    fn new(seed: u64) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let mode = [Mode::KeepAll, Mode::Compact, Mode::DeleteOld][seed as usize % 3];
        let mut nodes = BTreeMap::new();
        let mut state = Metadata::default();
        for id in 1..=3 {
            let dir = tmp.path().join(id.to_string());
            let log = Partition::new(Log::create(&dir, LIMITS).unwrap());
            log.retire();
            let session = Uuid::new_v4();
            state.apply(&register(id, session)).unwrap();
            let node = Node { dir, log: Some(log), session, view: 0, outstanding: None, checked: 0, logs: 0 };
            nodes.insert(id, node);
        }
        let create = Command::Create {
            name: "t".into(),
            id: TOPIC,
            partitions: 1,
            replication: 3,
            config: Overrides::new(),
            assignment: vec![],
        };
        state.apply(&create).unwrap();
        let producer = || Producer { sequence: 0, count: 0, sent: None };
        let mut new = Self {
            mode,
            seed,
            _tmp: tmp,
            now: Duration::ZERO,
            start: Instant::now(),
            history: vec![state],
            nodes,
            commands: vec![],
            done: HashMap::new(),
            questions: vec![],
            fetches: vec![],
            producers: vec![producer(), producer()],
            truth: BTreeMap::new(),
            acknowledged: vec![],
            events: BTreeMap::new(),
        };
        (1..=3).for_each(|id| new.learn(id, 0));
        new
    }

    fn random(&mut self, n: usize) -> usize {
        self.seed = self.seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (self.seed >> 33) as usize % n
    }

    fn note(&mut self, event: &'static str) {
        *self.events.entry(event).or_default() += 1;
    }

    fn instant(&self) -> Instant {
        self.start + self.now
    }

    fn now_ms(&self) -> i64 {
        1000 + self.now.as_millis() as i64
    }

    fn settings(&self) -> TopicSettings {
        TopicSettings {
            compact: self.mode == Mode::Compact,
            delete: self.mode == Mode::DeleteOld,
            min_cleanable_dirty_ratio: 0.1,
            delete_retention_ms: 50,
            retention_ms: -1,
            retention_bytes: 1500,
            ..TopicSettings::default()
        }
    }

    fn placement(state: &Metadata) -> &Placement {
        &state.topics["t"].placement[0]
    }

    /// The node now knows about the state at `index`.
    fn learn(&mut self, id: i32, index: usize) {
        let now = self.instant();
        let state = &self.history[index];
        let node = self.nodes.get_mut(&id).unwrap();
        node.view = index;
        if node.log.is_none() {
            return;
        }
        let b = &state.brokers[&id];
        if !Self::placement(state).replicas.contains(&id) {
            // An empty log that takes no part stands for none.
            node.log = None;
            fs::remove_dir_all(&node.dir).unwrap();
            let log = Partition::new(Log::create(&node.dir, LIMITS).unwrap());
            log.retire();
            node.log = Some(log);
            node.logs += 1;
            node.checked = 0;
            node.outstanding = None;
            return;
        }
        let log = node.log.as_ref().unwrap();
        if b.up && b.session == node.session {
            log.assign(id, Self::placement(state), now);
        } else {
            log.retire();
        }
        if let Some((command, epoch, version)) = node.outstanding
            && self.done.get(&command).is_some_and(|at| *at <= index)
        {
            log.isr_settled(epoch, version);
            node.outstanding = None;
        }
    }

    fn agree(&mut self, id: Uuid, command: &Command) {
        let mut state = self.history.last().unwrap().clone();
        let before = Self::placement(&state).clone();
        if state.apply(command).is_ok() {
            let after = Self::placement(&state).clone();
            if after.leader.is_some() && after.leader != before.leader {
                self.note("elections");
            }
            if after.isr.len() > before.isr.len() {
                self.note("joined");
            }
            if after.isr.len() < before.isr.len() && matches!(command, Command::Isr { .. }) {
                self.note("left behind");
            }
            if matches!(command, Command::Elect { .. }) && after != before {
                self.note("returned");
            }
            if before.is_moving() && !after.is_moving() {
                self.note(if matches!(command, Command::Move { .. }) { "given up" } else { "moved" });
            }
            self.history.push(state);
        }
        self.done.insert(id, self.history.len() - 1);
    }

    fn propose(&mut self, command: Command) -> Uuid {
        let id = Uuid::new_v4();
        self.commands.push((id, command));
        id
    }

    fn deliver(&mut self) {
        if !self.commands.is_empty() {
            let i = self.random(self.commands.len());
            let (id, command) = self.commands.swap_remove(i);
            self.agree(id, &command);
        }
    }

    /// The follower asks whom it takes to be the leader.
    fn ask(&mut self, id: i32) {
        let follower = &self.nodes[&id];
        let Some(log) = &follower.log else { return };
        let placement = Self::placement(&self.history[follower.view]);
        let Some(leader) = placement.leader.filter(|l| *l != id) else { return };
        let Some(at) = log.position(placement.epoch) else { return };
        let (session, logs, epoch) = (follower.session, follower.logs, placement.epoch);
        self.questions.push(Question { follower: id, leader, session, logs, epoch, at });
    }

    fn answer(&mut self, i: usize) {
        if i >= self.questions.len() {
            return;
        }
        let Question { follower: id, leader, session, logs, epoch, at } = self.questions.swap_remove(i);
        let now = self.instant();
        let leader = &self.nodes[&leader];
        let Some(log) = &leader.log else { return };
        let state = &self.history[leader.view];
        let known = Self::placement(state);
        let b = &state.brokers[&id];
        if !b.up || b.session != session || known.epoch != epoch {
            return;
        }
        let max = [1, 300, 2000][at.offset as usize % 3];
        if let Some(answer) = log.serve(id, (epoch, known.version), at, max, true, now).unwrap() {
            match answer {
                Answer::Diverged { .. } => self.note("diverged"),
                Answer::TooOld { .. } => self.note("too old"),
                Answer::Records { .. } => {}
            }
            self.fetches.push(Fetch { follower: id, session, logs, epoch, at, answer });
        }
    }

    fn receive(&mut self) {
        if self.fetches.is_empty() {
            return;
        }
        let i = self.random(self.fetches.len());
        let f = self.fetches.swap_remove(i);
        let node = &self.nodes[&f.follower];
        let same = (node.session, node.logs) == (f.session, f.logs);
        if let Some(log) = node.log.as_ref().filter(|_| same) {
            log.follow(f.epoch, f.at, f.answer).unwrap();
        }
    }

    /// Asks for a move to some of the nodes in some order, or for an end to it.
    fn reassign(&mut self) {
        let target = (self.random(5) > 0).then(|| {
            let mut nodes = vec![1, 2, 3];
            let mut target = Vec::new();
            for _ in 0..[1, 2, 2, 3, 3, 3][self.random(6)] {
                let i = self.random(nodes.len());
                target.push(nodes.swap_remove(i));
            }
            target
        });
        self.propose(Command::Move { topic: TOPIC, partition: 0, target });
    }

    fn watch_followers(&mut self, id: i32) {
        let now = self.instant();
        let node = &self.nodes[&id];
        let Some(log) = node.log.as_ref().filter(|_| node.outstanding.is_none()) else { return };
        let Some((epoch, version, isr)) = log.wanted_isr(LAG, now) else { return };
        let changes = vec![IsrChange { topic: TOPIC, partition: 0, epoch, version, isr }];
        let command = self.propose(Command::Isr { changes });
        self.nodes.get_mut(&id).unwrap().outstanding = Some((command, epoch, version));
    }

    fn produce(&mut self, i: usize) {
        let to = 1 + self.random(3) as i32;
        // Now and then it loses patience although all is well.
        let patient = self.random(10) > 0;
        let timestamp = self.now_ms();
        let p = &mut self.producers[i];
        let value = format!("{i}:{}", p.count);
        if let Some((node, appended)) = &p.sent {
            let log = self.nodes[node].log.as_ref();
            match log.map(|log| log.is_confirmed(appended, 1)) {
                Some(Ok(true)) => {
                    self.acknowledged.push((appended.base_offset, value));
                    p.sent = None;
                    p.sequence += 1;
                    p.count += 1;
                }
                Some(Ok(false)) if patient => {}
                _ => p.sent = None,
            }
            return;
        }
        let Some(log) = &self.nodes[&to].log else { return };
        let batch = record(&format!("k{}", p.count % 5), &value, i as i64, p.sequence, timestamp);
        match log.append_if(&batch, &validate(&batch, usize::MAX, i64::MAX / 2).unwrap(), 1, None) {
            Ok(appended) => p.sent = Some((to, appended)),
            Err(ResponseError::NotLeaderOrFollower) => {}
            // An outdated leader may lack what others have confirmed since, or have what
            // they do not.
            Err(ResponseError::OutOfOrderSequenceNumber | ResponseError::DuplicateSequenceNumber)
                if log.log().leads_in() != Some(Self::placement(self.history.last().unwrap()).epoch) => {}
            Err(e) => panic!("{e}"),
        }
    }

    fn crash(&mut self, id: i32) {
        if self.nodes[&id].log.is_none() {
            return;
        }
        let state = self.history.last().unwrap();
        // The others may not know yet that it has restarted.
        let session = state.brokers[&id].session;
        let isr = Self::placement(state).isr.clone();
        self.nodes.get_mut(&id).unwrap().log = None;
        let down = Command::Down { node: id, session };
        // Files are not flushed after each write. That is safe as long as somebody else
        // is in sync by the time that this node comes back.
        if self.random(2) == 0 || isr == [id] {
            self.note("crashes");
            self.propose(down);
            return;
        }
        self.note("power cuts");
        self.agree(Uuid::new_v4(), &down);
        let files = fs::read_dir(&self.nodes[&id].dir).unwrap().map(|e| e.unwrap().path());
        let last = files.filter(|p| p.extension().is_some_and(|e| e == "log")).max().unwrap();
        let file = fs::OpenOptions::new().write(true).open(last).unwrap();
        let len = file.metadata().unwrap().len();
        let left = self.random(len as usize + 1) as u64;
        file.set_len(left).unwrap();
    }

    fn restart(&mut self, id: i32) {
        let node = self.nodes.get_mut(&id).unwrap();
        if node.log.is_none() {
            let log = Partition::new(Log::open(&node.dir, LIMITS).unwrap());
            log.retire();
            node.log = Some(log);
            node.session = Uuid::new_v4();
            node.outstanding = None;
            node.checked = 0;
            let command = register(id, node.session);
            self.propose(command);
        }
    }

    /// Registers again if the others do not know that it runs.
    fn stay(&mut self, id: i32) {
        let node = &self.nodes[&id];
        let b = &self.history[node.view].brokers[&id];
        if node.log.is_some() && !(b.up && b.session == node.session) {
            self.propose(register(id, node.session));
        }
    }

    fn upkeep(&mut self, id: i32) {
        let (settings, now) = (self.settings(), self.now_ms());
        let Some(log) = &self.nodes[&id].log else { return };
        if settings.compact {
            log.compact(&settings, now).unwrap();
        }
        if log.apply_retention(&settings, now).unwrap() > 0 {
            self.note("deleted");
        }
    }

    /// Compares what consumers can see on this node with what they have seen before.
    fn check(&mut self, id: i32) {
        let again = self.random(20) == 0;
        let node = self.nodes.get_mut(&id).unwrap();
        let Some(log) = &node.log else { return };
        let (leads, start, end) = {
            let log = log.log();
            (log.leads_in().is_some(), log.start_offset(), log.high_watermark())
        };
        if !leads {
            node.checked = 0;
            return;
        }
        let from = if again { start } else { node.checked.max(start) };
        if from >= end {
            return;
        }
        let found = read(log, from).unwrap();
        node.checked = end;
        if self.mode != Mode::Compact {
            assert!(found.keys().copied().eq(from..end), "node {id} lacks something in {from}..{end}");
        }
        for (offset, record) in found {
            let known = self.truth.entry(offset).or_insert_with(|| record.clone());
            assert_eq!(*known, record, "node {id} has something else at offset {offset}");
        }
    }

    fn step(&mut self) {
        self.now += Duration::from_millis(10);
        // This does not last long with so many crashes.
        let p = Self::placement(self.history.last().unwrap());
        let could_return = p.leader != Some(p.replicas[0]) && p.isr.contains(&p.replicas[0]);
        if could_return && self.random(20) == 0 {
            self.propose(Command::Elect { partitions: vec![(TOPIC, 0)] });
        }
        let id = 1 + self.random(3) as i32;
        match self.random(100) {
            0..25 => {
                self.ask(id);
                // Few are late, but those may be very late.
                if self.random(10) > 0 {
                    self.answer(self.questions.len().saturating_sub(1));
                }
            }
            25 => {
                let i = self.random(self.questions.len().max(1));
                self.answer(i);
            }
            26..50 => self.receive(),
            50..64 => {
                let i = self.random(2);
                self.produce(i);
            }
            64..76 => {
                let next = self.nodes[&id].view + 1;
                if next < self.history.len() && self.nodes[&id].log.is_some() {
                    self.learn(id, next);
                }
            }
            76..84 => self.deliver(),
            84..89 => self.watch_followers(id),
            89 => self.stay(id),
            90..93 => self.upkeep(id),
            93 => self.crash(id),
            94..98 => self.restart(id),
            98 => {
                // Nobody can tell a slow node from one that is down.
                let session = self.nodes[&id].session;
                match self.random(3) {
                    0 => drop(self.propose(Command::Down { node: id, session })),
                    1 => drop(self.propose(Command::Elect { partitions: vec![(TOPIC, 0)] })),
                    _ => {}
                }
            }
            _ => match self.random(8) {
                0 => self.nodes.get_mut(&id).unwrap().outstanding = None,
                1..6 => drop(self.propose(Command::Elect { partitions: vec![(TOPIC, 0)] })),
                _ => self.reassign(),
            },
        }
        (1..=3).for_each(|id| self.check(id));
    }

    /// Lets everything recover, and compares the logs.
    fn finish(mut self) -> BTreeMap<&'static str, u32> {
        for round in 0.. {
            if round >= 5000 {
                for node in self.nodes.values() {
                    let log = node.log.as_ref().unwrap();
                    let position = log.position(Self::placement(&self.history[node.view]).epoch);
                    let log = log.log();
                    let ends = (log.start_offset(), log.high_watermark(), log.end_offset());
                    println!("{ends:?} {:?} {position:?} waits for {:?}", log.leads_in(), node.outstanding);
                }
                panic!("no recovery: {:?}", Self::placement(self.history.last().unwrap()));
            }
            self.now += Duration::from_millis(10);
            for id in 1..=3 {
                self.restart(id);
                self.stay(id);
                while !self.commands.is_empty() {
                    self.deliver();
                }
                self.learn(id, self.history.len() - 1);
                self.ask(id);
                while !self.questions.is_empty() {
                    self.answer(0);
                }
                while !self.fetches.is_empty() {
                    self.receive();
                }
                self.watch_followers(id);
                self.check(id);
            }
            let p = Self::placement(self.history.last().unwrap());
            let logs = p.replicas.iter().map(|id| self.nodes[id].log.as_ref().unwrap());
            let positions: HashSet<_> = logs.map(|log| log.log().end_offset()).collect();
            let leader = p.leader.and_then(|l| self.nodes[&l].log.as_ref());
            let done = leader.is_some_and(|l| Some(&l.log().high_watermark()) == positions.iter().next());
            if p.isr.len() == p.replicas.len() && !p.is_moving() && positions.len() == 1 && done {
                break;
            }
        }
        (1..=3).for_each(|id| self.check(id));
        let mut logs = Vec::new();
        for id in Self::placement(self.history.last().unwrap()).replicas.clone() {
            let node = self.nodes.get_mut(&id).unwrap();
            node.log = None;
            let log = Partition::new(Log::open(&node.dir, LIMITS).unwrap());
            let start = log.log().start_offset();
            logs.push((start, read(&log, start).unwrap()));
        }
        for (start, log) in &logs {
            match self.mode {
                Mode::KeepAll => assert_eq!(log, &self.truth),
                Mode::DeleteOld => assert!(log.iter().eq(self.truth.range(start..)), "{log:?}"),
                Mode::Compact => {
                    let latest = |log: &BTreeMap<i64, (String, String)>| -> HashMap<String, (i64, String)> {
                        log.iter().map(|(o, (k, v))| (k.clone(), (*o, v.clone()))).collect()
                    };
                    assert_eq!(latest(log), latest(&self.truth));
                    assert!(log.iter().all(|(o, record)| self.truth[o] == *record));
                }
            }
        }
        for (offset, value) in &self.acknowledged {
            // Compaction may have been faster than the check.
            match self.truth.get(offset) {
                Some(record) => assert_eq!(&record.1, value),
                None => assert_ne!(self.mode, Mode::KeepAll, "{value} at {offset} is missing"),
            }
        }
        // Sending again must not store anything twice, nor change the order. After old
        // records have been deleted, nothing may be left to recognise the producer by.
        if self.mode != Mode::DeleteOld {
            for i in 0..self.producers.len() {
                let own = self.truth.values().filter_map(|r| r.1.strip_prefix(&format!("{i}:")));
                let own: Vec<u32> = own.map(|n| n.parse().unwrap()).collect();
                assert!(own.is_sorted_by(|a, b| a < b), "producer {i}: {own:?}");
            }
        }
        *self.events.entry("acknowledged").or_default() += self.acknowledged.len() as u32;
        self.events
    }
}

fn register(node: i32, session: Uuid) -> Command {
    let address = Address { host: "h".into(), port: 1 };
    Command::Register { node, address, cluster_id: "c".into(), session }
}

#[test]
fn nothing_confirmed_is_ever_lost() {
    let seeds: u64 = std::env::var("SEEDS").map_or(240, |n| n.parse().unwrap());
    let first: u64 = std::env::var("FIRST_SEED").map_or(0, |n| n.parse().unwrap());
    let mut total: BTreeMap<&str, u32> = BTreeMap::new();
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|thread| {
                scope.spawn(move || {
                    let mut events = Vec::new();
                    for seed in (first..first + seeds).skip(thread).step_by(8) {
                        let run = std::panic::AssertUnwindSafe(|| {
                            let mut s = Simulation::new(seed);
                            (0..3000).for_each(|_| s.step());
                            s.finish()
                        });
                        match std::panic::catch_unwind(run) {
                            Ok(e) => events.extend(e),
                            Err(_) => panic!("failed with FIRST_SEED={seed}"),
                        }
                    }
                    events
                })
            })
            .collect();
        for (event, count) in threads.into_iter().flat_map(|t| t.join().unwrap()) {
            *total.entry(event).or_default() += count;
        }
    });
    println!("{total:?}");
    // Otherwise the simulation would prove little.
    for event in [
        "elections",
        "joined",
        "left behind",
        "diverged",
        "too old",
        "crashes",
        "power cuts",
        "deleted",
        "returned",
        "moved",
    ] {
        assert!(
            total.get(event).is_some_and(|n| u64::from(*n) > seeds / 10),
            "{event}: too few in {total:?}"
        );
    }
}

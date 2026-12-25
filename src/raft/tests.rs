//! Simulated clusters whose messages are lost, repeated, delayed and reordered, and
//! whose nodes crash and are cut off from each other, all at random.

use super::*;

/// What the simulated nodes compute from the commands: how many there were, and a
/// hash that depends on their order.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct State {
    count: u64,
    hash: u64,
}

impl State {
    fn apply(&mut self, entry: &Entry<u64>) {
        if let Some(command) = entry.command {
            self.count += 1;
            self.hash = (self.hash ^ command).wrapping_mul(0x100_0000_01b3).rotate_left(23);
        }
    }
}

type Node = Raft<u64, State>;

struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 20) % n as u64) as usize
    }

    fn percent(&mut self, p: usize) -> bool {
        self.below(100) < p
    }
}

/// How often something happened, to be sure that the simulation covers it.
#[derive(Debug, Default)]
struct Seen {
    crashes: u64,
    leaders: u64,
    snapshots: u64,
    refusals: u64,
    replaced: u64,
    committed: u64,
}

struct Machine {
    /// None while it is down.
    raft: Option<Node>,
    disk: Durable<u64, State>,
    state: State,
    applied: u64,
}

struct Cluster {
    random: Random,
    ids: Vec<NodeId>,
    machines: BTreeMap<NodeId, Machine>,
    network: Vec<(NodeId, NodeId, Message<u64, State>)>,
    /// Nodes only reach others with the same number.
    zones: BTreeMap<NodeId, usize>,
    faults: bool,
    next_command: u64,
    /// Every entry known to be committed, from index 1 on, and the state after it.
    history: Vec<(Entry<u64>, State)>,
    leaders: BTreeMap<u64, NodeId>,
    seen: Seen,
}

impl Cluster {
    fn new(size: i32, seed: u64) -> Self {
        let ids: Vec<_> = (1..=size).collect();
        let mut cluster = Self {
            random: Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1),
            machines: BTreeMap::new(),
            network: Vec::new(),
            zones: ids.iter().map(|id| (*id, 0)).collect(),
            faults: true,
            next_command: 0,
            history: Vec::new(),
            leaders: BTreeMap::new(),
            seen: Seen::default(),
            ids,
        };
        for id in cluster.ids.clone() {
            let machine =
                Machine { raft: None, disk: Durable::default(), state: State::default(), applied: 0 };
            cluster.machines.insert(id, machine);
            cluster.start(id);
        }
        cluster
    }

    fn start(&mut self, id: NodeId) {
        let seed = self.random.below(1 << 40) as u64;
        let m = self.machines.get_mut(&id).unwrap();
        if m.raft.is_none() {
            (m.state, m.applied) = (State::default(), 0);
            m.raft = Some(Raft::new(id, &self.ids, m.disk.clone(), seed));
        }
    }

    fn crash(&mut self, id: NodeId) {
        self.machines.get_mut(&id).unwrap().raft = None;
        self.seen.crashes += 1;
    }

    fn raft(&mut self, id: NodeId) -> Option<&mut Node> {
        self.machines.get_mut(&id).unwrap().raft.as_mut()
    }

    fn any(&mut self) -> NodeId {
        self.ids[self.random.below(self.ids.len())]
    }

    /// Does what a node asks for. With faults it may crash at any point of that.
    fn process(&mut self, id: NodeId) {
        let Some(raft) = self.raft(id) else { return };
        let ready = raft.ready();
        let (term, leads) = (raft.term(), raft.is_leader());
        if leads && self.leaders.insert(term, id).is_none_or(|before| before == id) {
            self.seen.leaders += 1;
        } else {
            assert!(!leads, "two leaders in term {term}");
        }
        let stop_after =
            if self.faults && self.random.percent(1) { self.random.below(6) } else { usize::MAX };
        if stop_after == 0 {
            return self.crash(id);
        }
        let m = self.machines.get_mut(&id).unwrap();
        if let Some(change) = ready.change {
            if change.entries.as_ref().is_some_and(|(from, _)| *from <= m.disk.last_index()) {
                self.seen.replaced += 1;
            }
            m.disk.apply(change);
        }
        assert_eq!(&m.disk, m.raft.as_ref().unwrap().durable(), "a change was not reported");
        for (i, (to, message)) in ready.messages.into_iter().enumerate() {
            if stop_after == i + 1 {
                return self.crash(id);
            }
            self.seen.refusals += u64::from(matches!(message, Message::Refused { .. }));
            self.network.push((id, to, message));
        }
        if let Some(s) = ready.snapshot {
            assert_eq!(s.state, self.history[s.index as usize - 1].1, "wrong state in a snapshot");
            (m.state, m.applied) = (s.state, s.index);
            self.seen.snapshots += 1;
        }
        for (index, entry) in ready.committed {
            assert_eq!(index, m.applied + 1, "entries are carried out in order");
            m.applied = index;
            m.state.apply(&entry);
            match self.history.get(index as usize - 1) {
                Some(known) => assert_eq!(known, &(entry, m.state), "nodes disagree about {index}"),
                None => self.history.push((entry, m.state)),
            }
        }
        // Whatever anyone considers committed has to be on the disks of a majority.
        while (self.seen.committed as usize) < self.history.len() {
            self.seen.committed += 1;
            let index = self.seen.committed;
            let term = self.history[index as usize - 1].0.term;
            let has = |m: &&Machine| index <= m.disk.start() || m.disk.term_at(index) == Some(term);
            let count = self.machines.values().filter(has).count();
            assert!(count > self.ids.len() / 2, "{index} is only on {count} disks");
        }
    }

    fn deliver(&mut self) {
        if self.network.is_empty() {
            return;
        }
        let i = self.random.below(self.network.len());
        let (from, to, message) = self.network.swap_remove(i);
        if self.faults && self.random.percent(5) {
            return;
        }
        if self.faults && self.random.percent(5) {
            self.network.push((from, to, message.clone()));
        }
        if self.zones[&from] == self.zones[&to]
            && let Some(raft) = self.raft(to)
        {
            raft.receive(from, message);
        }
    }

    fn propose(&mut self, id: NodeId) -> bool {
        self.next_command += 1;
        let command = self.next_command;
        self.raft(id).is_some_and(|r| r.propose(command).is_ok())
    }

    fn step(&mut self) {
        for id in self.ids.clone() {
            // Clocks do not run at the same speed.
            if self.random.percent(30)
                && let Some(raft) = self.raft(id)
            {
                raft.tick();
            }
        }
        for _ in 0..self.random.below(2 * self.ids.len()) + 1 {
            self.deliver();
        }
        // To all, as there may be several that believe to be the leader.
        for id in self.ids.clone() {
            if self.random.percent(15) {
                self.propose(id);
            }
        }
        if self.faults {
            let id = self.any();
            match self.random.below(300) {
                0 => self.crash(id),
                1..=8 => self.start(id),
                9..=13 => {
                    for zone in self.zones.values_mut() {
                        *zone = self.random.below(2);
                    }
                }
                14..=17 => self.zones.values_mut().for_each(|z| *z = 0),
                _ => {}
            }
        }
        for id in self.ids.clone() {
            if self.random.percent(80) {
                self.process(id);
            }
        }
        if self.random.percent(10) {
            let id = self.any();
            let m = self.machines.get_mut(&id).unwrap();
            if let Some(raft) = &mut m.raft
                && raft.log_len() > 5
            {
                raft.compact(m.applied, m.state);
            }
        }
    }

    /// Without faults: one round in which all that is sent arrives.
    fn calm_step(&mut self) {
        for id in self.ids.clone() {
            if let Some(raft) = self.raft(id) {
                raft.tick();
            }
            self.process(id);
        }
        while !self.network.is_empty() {
            self.deliver();
            self.ids.clone().into_iter().for_each(|id| self.process(id));
        }
    }

    fn leader(&mut self) -> Option<NodeId> {
        self.ids.clone().into_iter().find(|id| self.raft(*id).is_some_and(|r| r.is_leader()))
    }

    fn term(&mut self) -> u64 {
        self.ids.clone().into_iter().filter_map(|id| self.raft(id).map(|r| r.term())).max().unwrap()
    }

    /// Whatever has happened, nodes agree again soon after the faults end.
    fn recover(&mut self) {
        self.faults = false;
        self.zones.values_mut().for_each(|z| *z = 0);
        self.ids.clone().into_iter().for_each(|id| self.start(id));
        (0..150).for_each(|_| self.calm_step());
        let leader = self.leader().expect("a leader was elected");
        let (term, before) = (self.term(), self.history.len());
        assert!(self.propose(leader));
        (0..100).for_each(|_| self.calm_step());
        assert_eq!(self.history.len(), before + 1);
        assert_eq!((self.leader(), self.term()), (Some(leader), term), "it stays the leader");
        let state = self.history.last().unwrap().1;
        for m in self.machines.values() {
            assert_eq!((m.applied, m.state), (self.history.len() as u64, state));
        }
    }
}

fn calm(size: i32) -> Cluster {
    let mut cluster = Cluster::new(size, 7);
    cluster.faults = false;
    (0..60).for_each(|_| cluster.calm_step());
    cluster
}

#[test]
fn nodes_agree_whatever_happens() {
    let threads = 8;
    let seen: Vec<_> = std::thread::scope(|scope| {
        let run = |thread: u64| {
            move || {
                let mut all = Vec::new();
                for seed in (1..=400).skip(thread as usize).step_by(threads as usize) {
                    // Printed only if the test fails; the last one is the culprit.
                    println!("seed {seed}");
                    let mut cluster = Cluster::new([3, 5, 3, 4, 2, 1, 3, 5][seed as usize / 8 % 8], seed);
                    for _ in 0..4 {
                        cluster.faults = true;
                        (0..500).for_each(|_| cluster.step());
                        cluster.recover();
                    }
                    all.push(cluster.seen);
                }
                all
            }
        };
        let handles: Vec<_> = (0..threads).map(|t| scope.spawn(run(t))).collect();
        handles.into_iter().flat_map(|h| h.join().unwrap()).collect()
    });
    let sum = |f: fn(&Seen) -> u64| seen.iter().map(f).sum::<u64>();
    let counts = [
        sum(|s| s.crashes),
        sum(|s| s.snapshots),
        sum(|s| s.refusals),
        sum(|s| s.replaced),
        sum(|s| s.committed),
    ];
    println!("crashes, snapshots, refusals, replaced, committed: {counts:?}");
    assert!(counts.iter().all(|c| *c > 300), "the simulation misses something: {counts:?}");
}

#[test]
fn a_single_node_needs_nobody() {
    let mut raft: Node = Raft::new(1, &[1], Durable::default(), 1);
    assert_eq!(raft.propose(1), Err(NotLeader(None)));
    (0..2 * ELECTION_TICKS).for_each(|_| raft.tick());
    assert_eq!(raft.propose(5), Ok((2, 1)));
    let ready = raft.ready();
    assert!(ready.change.is_some() && ready.messages.is_empty());
    assert_eq!(ready.committed.last(), Some(&(2, Entry { term: 1, command: Some(5) })));
}

fn entries(terms: &[u64]) -> Vec<Entry<u64>> {
    terms.iter().map(|term| Entry { term: *term, command: Some(*term) }).collect()
}

/// Figure 8 of the paper: such an entry can still be replaced.
#[test]
fn entries_of_earlier_terms_are_not_committed_on_their_own() {
    let durable = Durable { term: 3, vote: None, snapshot: None, entries: entries(&[1, 2]) };
    let mut raft: Node = Raft::new(1, &[1, 2, 3], durable, 1);
    while raft.ready().messages.is_empty() {
        raft.tick();
    }
    raft.receive(2, Message::VoteReply { term: 4, trial: true, granted: true });
    raft.receive(2, Message::VoteReply { term: 4, trial: false, granted: true });
    assert!(raft.is_leader());
    raft.receive(2, Message::Accepted { term: 4, index: 2 });
    assert!(raft.ready().committed.is_empty());
    raft.receive(2, Message::Accepted { term: 4, index: 3 });
    assert_eq!(raft.ready().committed.len(), 3);
}

#[test]
fn a_snapshot_replaces_entries_of_another_history() {
    for (terms, term, kept) in [(&[1, 1, 2, 2], 1, 2), (&[1, 1, 1, 1], 2, 0)] {
        let durable = Durable { term: 3, vote: None, snapshot: None, entries: entries(terms) };
        let mut disk = durable.clone();
        let mut raft: Node = Raft::new(1, &[1, 2, 3], durable, 1);
        let snapshot = Arc::new(Snapshot { index: 2, term, state: State::default() });
        raft.receive(2, Message::Install { term: 3, snapshot });
        let ready = raft.ready();
        assert_eq!(ready.snapshot.unwrap().index, 2);
        disk.apply(ready.change.unwrap());
        assert_eq!((&disk, disk.entries.len()), (raft.durable(), kept));
    }
}

#[test]
fn a_returning_node_does_not_disturb() {
    let mut cluster = calm(3);
    let (leader, term) = (cluster.leader().unwrap(), cluster.term());
    let other = cluster.ids.iter().copied().find(|id| *id != leader).unwrap();
    cluster.zones.insert(other, 1);
    (0..200).for_each(|_| cluster.calm_step());
    assert!(cluster.propose(leader));
    cluster.zones.insert(other, 0);
    (0..60).for_each(|_| cluster.calm_step());
    assert_eq!((cluster.leader(), cluster.term()), (Some(leader), term));
    assert_eq!(cluster.machines[&other].applied, cluster.history.len() as u64);
}

#[test]
fn a_leader_without_a_majority_steps_down() {
    let mut cluster = calm(3);
    let leader = cluster.leader().unwrap();
    cluster.zones.insert(leader, 1);
    assert!(cluster.propose(leader), "it does not know yet");
    (0..60).for_each(|_| cluster.calm_step());
    let raft = cluster.raft(leader).unwrap();
    assert!(!raft.is_leader() && raft.propose(1) == Err(NotLeader(None)));
    let new = cluster.leader().unwrap();
    assert!(cluster.propose(new));
    cluster.recover();
    // Of the two commands, the one that only the old leader had is gone.
    let commands: Vec<_> = cluster.history.iter().filter_map(|(e, _)| e.command).collect();
    assert_eq!(commands, [2, 3]);
}

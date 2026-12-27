//! The Raft consensus algorithm, by which nodes agree on a sequence of commands.
//!
//! This is only the algorithm: no clock, network or disk. Its owner calls
//! [`Raft::tick`] at a steady pace, passes on what other nodes sent, and then does
//! what [`Raft::ready`] says. That makes it possible to test it against every kind
//! of failure in a simulation, see the tests below.
//!
//! Beyond the basic algorithm (Ongaro and Ousterhout, "In Search of an
//! Understandable Consensus Algorithm") there are:
//!
//! - snapshots, which replace the beginning of the log;
//! - a round of asking before each election, so that a node that was cut off does
//!   not depose a working leader when it returns;
//! - leaders that step down when they no longer reach a majority;
//! - changes of the set of nodes, one at a time (section 4 of Ongaro's dissertation,
//!   "Consensus: Bridging Theory and Practice"). An entry with new members counts for
//!   each node as soon as it has it. New nodes get all entries before they may vote.

pub mod store;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

pub type NodeId = i32;

/// Tells a node from one that had the same id before, but whose data is gone. Whatever
/// that one voted for or confirmed is forgotten, so neither may be taken for the other.
/// Zero for those that the cluster began with.
pub type Life = u64;
/// Who sends a message, or is to get it.
pub type Party = (NodeId, Life);

/// Leaders send something at least this often.
const HEARTBEAT_TICKS: u32 = 2;
/// Without a leader for this long, up to twice that, a node tries to become one.
const ELECTION_TICKS: u32 = 10;
/// Entries per message.
const MAX_BATCH: usize = if cfg!(test) { 3 } else { 100 };

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Member {
    /// Where the others reach it. Of no concern to the algorithm.
    pub address: String,
    /// Those that are new do not vote yet.
    pub votes: bool,
    #[serde(default)]
    pub life: Life,
}

pub type Members = BTreeMap<NodeId, Member>;

/// Members for tests.
#[cfg(test)]
pub fn founders(ids: impl IntoIterator<Item = NodeId>) -> Members {
    ids.into_iter().map(|id| (id, Member { address: String::new(), votes: true, life: 0 })).collect()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entry<C> {
    pub term: u64,
    /// Nothing in the entry with which each leader begins.
    pub command: Option<C>,
    /// All members from now on, if that changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub members: Option<Members>,
}

/// What all entries up to `index` amount to.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Snapshot<S> {
    pub index: u64,
    pub term: u64,
    pub state: S,
    /// Empty if they are still those that the cluster began with.
    #[serde(default)]
    pub members: Members,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Message<C, S> {
    /// Asks for a vote or, with `trial`, whether there would be one.
    Vote { term: u64, trial: bool, last_index: u64, last_term: u64 },
    /// To a granted trial, `term` is the one asked about.
    VoteReply { term: u64, trial: bool, granted: bool },
    /// Entries that follow the one at `prev_index`. Without any, a heartbeat.
    Append { term: u64, prev_index: u64, prev_term: u64, entries: Vec<Entry<C>>, commit: u64 },
    /// For nodes that need entries the leader no longer has.
    Install { term: u64, snapshot: Arc<Snapshot<S>> },
    /// The log is the same as the leader's up to `index`.
    Accepted { term: u64, index: u64 },
    /// It is not, and the leader should try again from `next`.
    Refused { term: u64, next: u64 },
    /// The receiver is no longer a member.
    Removed { term: u64 },
}

impl<C, S> Message<C, S> {
    fn term(&self) -> u64 {
        match *self {
            Self::Vote { term, .. }
            | Self::VoteReply { term, .. }
            | Self::Append { term, .. }
            | Self::Install { term, .. }
            | Self::Accepted { term, .. }
            | Self::Refused { term, .. }
            | Self::Removed { term } => term,
        }
    }
}

/// A change of what a node must not forget.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Change<C, S> {
    term: u64,
    vote: Option<NodeId>,
    snapshot: Option<Arc<Snapshot<S>>>,
    /// Replaces all entries from this index on.
    entries: Option<(u64, Vec<Entry<C>>)>,
    #[serde(default)]
    origin: Option<Origin>,
}

/// How a node began.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Origin {
    life: Life,
    /// The members that the cluster began with. Nobody for a node that joined later.
    founders: Members,
}

/// What a node must not forget.
#[derive(Debug, Clone, PartialEq)]
pub struct Durable<C, S> {
    term: u64,
    vote: Option<NodeId>,
    snapshot: Option<Arc<Snapshot<S>>>,
    /// Those after the snapshot.
    entries: Vec<Entry<C>>,
    /// `None` before the first start.
    origin: Option<Origin>,
}

impl<C, S> Default for Durable<C, S> {
    fn default() -> Self {
        Self { term: 0, vote: None, snapshot: None, entries: Vec::new(), origin: None }
    }
}

impl<C: Clone, S> Durable<C, S> {
    pub fn apply(&mut self, change: Change<C, S>) {
        self.term = change.term;
        self.vote = change.vote;
        if let Some(snapshot) = change.snapshot {
            self.install(snapshot);
        }
        if let Some((from, entries)) = change.entries {
            self.replace(from, entries);
        }
        if change.origin.is_some() {
            self.origin = change.origin;
        }
    }

    /// The change that leads here from nothing.
    pub fn whole(&self) -> Change<C, S> {
        let entries = Some((self.start() + 1, self.entries.clone()));
        let (snapshot, origin) = (self.snapshot.clone(), self.origin.clone());
        Change { term: self.term, vote: self.vote, snapshot, entries, origin }
    }

    /// The members after the entry `to`, and since which entry, if that is still known.
    fn members_at(&self, to: u64) -> (u64, Members) {
        let entries = &self.entries[..(to - self.start()) as usize];
        if let Some(i) = entries.iter().rposition(|e| e.members.is_some()) {
            return (self.start() + 1 + i as u64, entries[i].members.clone().expect("just seen"));
        }
        let later = self.snapshot.as_ref().map(|s| &s.members).filter(|m| !m.is_empty());
        (self.start(), later.or(self.origin.as_ref().map(|o| &o.founders)).cloned().unwrap_or_default())
    }

    /// Index of the last entry that is only in the snapshot.
    fn start(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, |s| s.index)
    }

    fn last_index(&self) -> u64 {
        self.start() + self.entries.len() as u64
    }

    fn last_term(&self) -> u64 {
        self.term_at(self.last_index()).expect("the last entry is known")
    }

    /// Unknown before the snapshot and after the end.
    fn term_at(&self, index: u64) -> Option<u64> {
        if index == self.start() {
            return Some(self.snapshot.as_ref().map_or(0, |s| s.term));
        }
        let position = index.checked_sub(self.start() + 1)?;
        self.entries.get(position as usize).map(|e| e.term)
    }

    /// Entries from `from`, which must come after the snapshot, up to `to`.
    fn range(&self, from: u64, to: u64) -> &[Entry<C>] {
        let start = self.start() + 1;
        &self.entries[(from - start) as usize..(to + 1 - start) as usize]
    }

    fn replace(&mut self, from: u64, entries: Vec<Entry<C>>) {
        self.entries.truncate((from - self.start() - 1) as usize);
        self.entries.extend(entries);
    }

    /// Keeps the entries that follow, unless they belong to another history.
    fn install(&mut self, snapshot: Arc<Snapshot<S>>) {
        if self.term_at(snapshot.index) == Some(snapshot.term) {
            self.entries.drain(..(snapshot.index - self.start()) as usize);
        } else {
            self.entries.clear();
        }
        self.snapshot = Some(snapshot);
    }
}

/// How far another node is, as its leader sees it.
struct Progress {
    /// It has the leader's entries up to here.
    matched: u64,
    /// What to send next, which is a guess until it has answered.
    next: u64,
    /// Whether it has answered since the leader last checked.
    heard: bool,
}

enum Role {
    Follower,
    /// Those who would vote for this node.
    Trial(BTreeSet<NodeId>),
    /// Those who have.
    Candidate(BTreeSet<NodeId>),
    Leader(BTreeMap<NodeId, Progress>),
}

/// What to do next, in this order.
pub struct Ready<C, S> {
    /// Has to be on disk before anything else is done. If that fails the node must
    /// stop, as it cannot know what it will remember.
    pub change: Option<Change<C, S>>,
    pub messages: Vec<(Party, Message<C, S>)>,
    /// Replaces all state so far.
    pub snapshot: Option<Arc<Snapshot<S>>>,
    /// Agreed on, with their indexes, and to be carried out.
    pub committed: Vec<(u64, Entry<C>)>,
}

/// This node is not the leader. Holds the one that is, if known.
#[derive(Debug, PartialEq)]
pub struct NotLeader(pub Option<NodeId>);

/// Whether so many out of `all` voters can decide.
fn is_majority(count: usize, all: usize) -> bool {
    count > all / 2
}

pub struct Raft<C, S> {
    id: NodeId,
    life: Life,
    /// According to the last entry that says so, whether it is committed or not.
    members: Arc<Members>,
    /// The index of that entry, or that of the snapshot.
    members_since: u64,
    removed: bool,
    durable: Durable<C, S>,
    role: Role,
    leader: Option<NodeId>,
    commit: u64,
    applied: u64,
    /// Ticks since the leader was heard from or, for a leader, since it checked
    /// that it is still in touch with a majority.
    elapsed: u32,
    since_heartbeat: u32,
    timeout: u32,
    random: u64,

    // What `ready` has not passed on yet.
    messages: Vec<(Party, Message<C, S>)>,
    state_changed: bool,
    origin_changed: bool,
    snapshot_changed: bool,
    /// Entries from this index on.
    changed_from: Option<u64>,
    installed: bool,
}

impl<C: Clone, S> Raft<C, S> {
    /// `founders` are the nodes that the cluster begins with. They only count at the
    /// first start, and there are none for a node that is to join a cluster. `seed`
    /// should differ between nodes, or they keep standing for election at the same time.
    pub fn new(id: NodeId, founders: &Members, mut durable: Durable<C, S>, seed: u64) -> Self {
        let origin_changed = durable.origin.is_none();
        let origin = durable.origin.get_or_insert_with(|| {
            let life = if founders.is_empty() { seed.max(1) } else { 0 };
            Origin { life, founders: founders.clone() }
        });
        let life = origin.life;
        let start = durable.start();
        let mut raft = Self {
            id,
            life,
            members: Arc::default(),
            members_since: 0,
            removed: false,
            installed: durable.snapshot.is_some(),
            durable,
            role: Role::Follower,
            leader: None,
            commit: start,
            applied: start,
            elapsed: 0,
            since_heartbeat: 0,
            timeout: 0,
            random: seed,
            messages: Vec::new(),
            state_changed: false,
            origin_changed,
            snapshot_changed: false,
            changed_from: None,
        };
        raft.follow(None);
        raft.update_members();
        raft
    }

    pub fn life(&self) -> Life {
        self.life
    }

    /// Those that this node knows of. Not all need to have agreed yet.
    pub fn members(&self) -> &Arc<Members> {
        &self.members
    }

    /// The entry with which they became members. Only a snapshot may be left of it.
    pub fn members_since(&self) -> u64 {
        self.members_since
    }

    /// Whether the members have never changed, as far as this node knows.
    pub fn has_founders_only(&self) -> bool {
        self.durable.origin.as_ref().is_some_and(|o| !o.founders.is_empty() && o.founders == *self.members)
    }

    /// Whether this node has been told that it is no longer a member.
    pub fn is_removed(&self) -> bool {
        self.removed
    }

    /// Whether another node has almost all entries, as far as this leader knows.
    pub fn is_caught_up(&self, node: NodeId) -> bool {
        let Role::Leader(progress) = &self.role else { return false };
        let last = self.durable.last_index();
        progress.get(&node).is_some_and(|p| p.matched >= self.members_since && p.matched + 10 >= last)
    }

    /// Whether this node leads and the last change of members is complete.
    pub fn can_change_members(&self) -> bool {
        // The second condition is easily forgotten. Without it, changes by two leaders
        // could each get a majority that does not know of the other one.
        self.is_leader()
            && self.commit >= self.members_since
            && self.durable.term_at(self.commit) == Some(self.durable.term)
    }

    /// Changes the members. At most one vote may be added or taken away at a time, so
    /// that every majority before has a node in common with every one after.
    /// Returns false if this has to wait.
    pub fn change_members(&mut self, members: Members) -> bool {
        let voters = |m: &Members| m.iter().filter(|m| m.1.votes).map(|m| *m.0).collect::<BTreeSet<_>>();
        let (before, after) = (voters(&self.members), voters(&members));
        assert!(before.symmetric_difference(&after).count() <= 1, "one vote at a time");
        assert!(!after.is_empty(), "someone has to vote");
        let possible = self.can_change_members();
        if possible {
            self.append(None, Some(members));
        }
        possible
    }

    pub fn term(&self) -> u64 {
        self.durable.term
    }

    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    pub fn is_leader(&self) -> bool {
        matches!(self.role, Role::Leader(_))
    }

    /// Everything to remember. Includes changes that `ready` has yet to report.
    pub fn durable(&self) -> &Durable<C, S> {
        &self.durable
    }

    /// Entries that a snapshot would replace.
    pub fn log_len(&self) -> u64 {
        self.applied - self.durable.start()
    }

    /// Adds a command. It counts once `ready` returns it as committed, and is lost
    /// if an entry of another term is committed at the returned index.
    pub fn propose(&mut self, command: C) -> Result<(u64, u64), NotLeader> {
        if !self.is_leader() {
            return Err(NotLeader(self.leader));
        }
        self.append(Some(command), None);
        Ok((self.durable.last_index(), self.durable.term))
    }

    /// Replaces entries up to `index` by the state they led to. They must have been
    /// returned by `ready`.
    pub fn compact(&mut self, index: u64, state: S) {
        assert!(index <= self.applied, "only what was carried out can be in a snapshot");
        if index <= self.durable.start() {
            return;
        }
        let term = self.durable.term_at(index).expect("applied entries are known");
        let (_, members) = self.durable.members_at(index);
        self.durable.install(Arc::new(Snapshot { index, term, state, members }));
        self.snapshot_changed = true;
        // Entries that are gone need not be reported any more.
        self.changed_from = self.changed_from.map(|from| from.max(index + 1));
        self.update_members();
    }

    /// Time passes.
    pub fn tick(&mut self) {
        self.elapsed += 1;
        if let Role::Leader(progress) = &mut self.role {
            if self.elapsed >= ELECTION_TICKS {
                self.elapsed = 0;
                let mut heard = BTreeSet::from([self.id]);
                heard.extend(
                    progress.iter_mut().filter_map(|(n, p)| std::mem::take(&mut p.heard).then_some(*n)),
                );
                if !self.is_majority(&heard) {
                    self.follow(None);
                    return;
                }
            }
            self.since_heartbeat += 1;
            if self.since_heartbeat >= HEARTBEAT_TICKS {
                self.broadcast();
            }
        } else if self.elapsed >= self.timeout {
            self.stand(true);
        }
    }

    /// `life` is that of the node which the message is meant for.
    pub fn receive(&mut self, sender: Party, life: Life, message: Message<C, S>) {
        if life != self.life {
            return;
        }
        // Even nodes that this one does not know can be members: it may not have been
        // told yet. Without knowing any, it is not one itself.
        let term = message.term();
        if let Message::Removed { .. } = message {
            // A leader that others have replaced may have missed that it was added again.
            self.removed |= term >= self.durable.term;
            return;
        }
        let trial = matches!(
            message,
            Message::Vote { trial: true, .. } | Message::VoteReply { trial: true, granted: true, .. }
        );
        let from = sender.0;
        let known = self.members.get(&from).is_some_and(|m| m.life == sender.1);
        let stranger = self.can_change_members() && !known;
        let newer = match message {
            // Nothing is sent to it that it would refuse because of its term.
            Message::Vote { trial: true, term, .. } if stranger => Some(term - 1),
            _ => (!trial).then_some(term),
        };
        if let Some(term) = newer.filter(|term| *term > self.durable.term) {
            self.durable.term = term;
            self.durable.vote = None;
            self.state_changed = true;
            self.follow(None);
        } else if stranger && matches!(message, Message::Vote { .. }) {
            return self.reply(sender, Message::Removed { term: self.durable.term });
        }
        let current = self.durable.term;
        match message {
            Message::Vote { trial, last_index, last_term, .. } => {
                let up_to_date =
                    (last_term, last_index) >= (self.durable.last_term(), self.durable.last_index());
                let granted = up_to_date
                    && if trial {
                        // Not while there is a leader that works.
                        let content =
                            self.is_leader() || (self.leader.is_some() && self.elapsed < ELECTION_TICKS);
                        term > current && !content
                    } else {
                        term == current && self.durable.vote.is_none_or(|v| v == from)
                    };
                if granted && !trial {
                    if self.durable.vote.is_none() {
                        self.durable.vote = Some(from);
                        self.state_changed = true;
                    }
                    self.elapsed = 0;
                }
                let term = if granted { term } else { current };
                self.reply(sender, Message::VoteReply { term, trial, granted });
            }
            Message::VoteReply { trial, granted, .. } => {
                let votes = match &mut self.role {
                    Role::Trial(votes) if trial && term == current + 1 => votes,
                    Role::Candidate(votes) if !trial && term == current => votes,
                    _ => return,
                };
                if granted && known {
                    votes.insert(from);
                    self.count_votes();
                }
            }
            Message::Append { .. } | Message::Install { .. } if term < current => {
                // Tells a former leader, or one that this node has left behind in
                // an election it did not win, about the newer term.
                self.reply(sender, Message::Refused { term: current, next: 0 });
            }
            Message::Append { prev_index, prev_term, entries, commit, .. } => {
                if self.hear_from_leader(from) {
                    let reply = self.accept(prev_index, prev_term, entries, commit);
                    self.reply(sender, reply);
                }
            }
            Message::Install { snapshot, .. } => {
                if self.hear_from_leader(from) {
                    let index = snapshot.index;
                    if index > self.commit {
                        self.durable.install(snapshot);
                        (self.commit, self.applied) = (index, index);
                        self.snapshot_changed = true;
                        self.installed = true;
                        self.changed_from = self.changed_from.map(|from| from.max(index + 1));
                        self.update_members();
                    }
                    // What is committed here is the same everywhere.
                    self.reply(sender, Message::Accepted { term, index: self.commit });
                }
            }
            Message::Accepted { .. } | Message::Refused { .. } if !known => {}
            Message::Accepted { index, .. } => {
                let last = self.durable.last_index();
                let Some(progress) = self.progress(from, term) else { return };
                progress.matched = progress.matched.max(index);
                progress.next = progress.next.max(index + 1);
                let behind = progress.next <= last;
                if self.advance_commit() {
                    self.broadcast();
                } else if behind {
                    self.send_entries(from);
                }
            }
            Message::Refused { next, .. } => {
                let last = self.durable.last_index();
                let Some(progress) = self.progress(from, term) else { return };
                if next <= progress.matched {
                    // An old message, or it has skipped more of a term than it had to.
                    // This waits for the next heartbeat, as one that has lost its data
                    // would refuse for ever.
                    progress.next = progress.matched + 1;
                    return;
                }
                progress.next = next.min(last + 1);
                self.send_entries(from);
            }
            Message::Removed { .. } => unreachable!("dealt with above"),
        }
    }

    /// What has to be done as a result of the calls since the last time.
    pub fn ready(&mut self) -> Ready<C, S> {
        let snapshot_changed = std::mem::take(&mut self.snapshot_changed);
        let changed_from = self.changed_from.take();
        let origin_changed = std::mem::take(&mut self.origin_changed);
        let changed = std::mem::take(&mut self.state_changed)
            || snapshot_changed
            || origin_changed
            || changed_from.is_some();
        let change = changed.then(|| Change {
            term: self.durable.term,
            vote: self.durable.vote,
            snapshot: self.durable.snapshot.clone().filter(|_| snapshot_changed),
            entries: changed_from
                .map(|from| (from, self.durable.range(from, self.durable.last_index()).to_vec())),
            origin: self.durable.origin.clone().filter(|_| origin_changed),
        });
        let snapshot = self.durable.snapshot.clone().filter(|_| std::mem::take(&mut self.installed));
        let from = self.applied + 1;
        let committed = (from..).zip(self.durable.range(from, self.commit).iter().cloned()).collect();
        self.applied = self.commit;
        Ready { change, messages: std::mem::take(&mut self.messages), snapshot, committed }
    }

    fn votes(&self, node: NodeId) -> bool {
        self.members.get(&node).is_some_and(|m| m.votes && (node != self.id || m.life == self.life))
    }

    /// A leader that was removing itself may be the only one with that entry when it is
    /// interrupted. Others, whose logs are shorter, cannot win then. So it has to lead
    /// once more to complete this, though its own vote does not count.
    fn may_lead(&self) -> bool {
        self.votes(self.id) || !self.members.is_empty() && !self.members.contains_key(&self.id)
    }

    fn is_majority(&self, nodes: &BTreeSet<NodeId>) -> bool {
        let count = nodes.iter().filter(|n| self.votes(**n)).count();
        is_majority(count, self.members.values().filter(|m| m.votes).count())
    }

    /// To be called when entries were added or replaced.
    fn update_members(&mut self) {
        let last = self.durable.last_index();
        let (since, members) = self.durable.members_at(last);
        self.members_since = since;
        if *self.members == members {
            return;
        }
        if let Role::Leader(progress) = &mut self.role {
            let same = |n: &NodeId| self.members.get(n).map(|m| m.life) == members.get(n).map(|m| m.life);
            progress.retain(|n, _| same(n));
            for node in members.keys().filter(|n| **n != self.id) {
                progress.entry(*node).or_insert(Progress { matched: 0, next: last, heard: true });
            }
        }
        self.members = Arc::new(members);
    }

    fn send(&mut self, to: NodeId, message: Message<C, S>) {
        if let Some(member) = self.members.get(&to) {
            self.messages.push(((to, member.life), message));
        }
    }

    fn reply(&mut self, to: Party, message: Message<C, S>) {
        self.messages.push((to, message));
    }

    /// Of a node that answers this leader in its current term.
    fn progress(&mut self, from: NodeId, term: u64) -> Option<&mut Progress> {
        let current = self.durable.term;
        let Role::Leader(progress) = &mut self.role else { return None };
        let progress = progress.get_mut(&from).filter(|_| term == current)?;
        progress.heard = true;
        Some(progress)
    }

    fn follow(&mut self, leader: Option<NodeId>) {
        self.role = Role::Follower;
        self.leader = leader;
        self.reset_timeout();
    }

    fn reset_timeout(&mut self) {
        self.elapsed = 0;
        // SplitMix64.
        self.random = self.random.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.random;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        self.timeout = ELECTION_TICKS + (z % u64::from(ELECTION_TICKS)) as u32;
    }

    /// Stands for election or, with `trial`, asks how one would go.
    fn stand(&mut self, trial: bool) {
        self.leader = None;
        self.reset_timeout();
        let votes = BTreeSet::from([self.id]);
        // Those who cannot win still find out if they were removed.
        let trial = trial || !self.may_lead();
        let mut term = self.durable.term + 1;
        if trial {
            self.role = Role::Trial(votes);
        } else {
            self.role = Role::Candidate(votes);
            self.durable.term = term;
            self.durable.vote = Some(self.id);
            self.state_changed = true;
            term = self.durable.term;
        }
        let (last_index, last_term) = (self.durable.last_index(), self.durable.last_term());
        for to in self.others() {
            self.send(to, Message::Vote { term, trial, last_index, last_term });
        }
        self.count_votes();
    }

    fn others(&self) -> Vec<NodeId> {
        self.members.keys().copied().filter(|n| *n != self.id).collect()
    }

    fn count_votes(&mut self) {
        if !self.may_lead() {
            return;
        }
        match &self.role {
            Role::Trial(votes) if self.is_majority(votes) => self.stand(false),
            Role::Candidate(votes) if self.is_majority(votes) => {
                let next = self.durable.last_index() + 1;
                let progress = |n| (n, Progress { matched: 0, next, heard: false });
                self.role = Role::Leader(self.others().into_iter().map(progress).collect());
                self.leader = Some(self.id);
                self.elapsed = 0;
                // Entries of earlier terms can only be committed along with one of
                // this term. Without this they might wait for long.
                self.append(None, None);
            }
            _ => {}
        }
    }

    /// False if the sender cannot be the leader of this term.
    fn hear_from_leader(&mut self, from: NodeId) -> bool {
        // Two nodes have the same id, or one has lost its data.
        if self.is_leader() || self.leader.is_some_and(|l| l != from) {
            return false;
        }
        self.follow(Some(from));
        true
    }

    fn accept(
        &mut self,
        mut prev_index: u64,
        mut prev_term: u64,
        mut entries: Vec<Entry<C>>,
        commit: u64,
    ) -> Message<C, S> {
        let term = self.durable.term;
        let log = &mut self.durable;
        let end = prev_index + entries.len() as u64;
        let start = log.start();
        if prev_index < start {
            // Up to the snapshot, all is committed and therefore the same.
            if end <= start {
                return Message::Accepted { term, index: end };
            }
            entries.drain(..(start - prev_index) as usize);
            (prev_index, prev_term) = (start, log.term_at(start).expect("known from the snapshot"));
        }
        match log.term_at(prev_index) {
            None => return Message::Refused { term, next: log.last_index() + 1 },
            Some(other) if other != prev_term => {
                // Skips all of that term, instead of one entry at a time.
                let mut next = prev_index;
                while next > self.commit + 1 && log.term_at(next - 1) == Some(other) {
                    next -= 1;
                }
                return Message::Refused { term, next };
            }
            Some(_) => {}
        }
        // Only from the first difference on. The message may be an old one, and
        // what followed it must not be lost.
        let known = (prev_index + 1..).zip(&entries).take_while(|(i, e)| log.term_at(*i) == Some(e.term));
        let known = known.count();
        if known < entries.len() {
            let from = prev_index + 1 + known as u64;
            assert!(from > self.commit, "a leader contradicts what was committed");
            entries.drain(..known);
            log.replace(from, entries);
            self.changed_from = Some(self.changed_from.map_or(from, |f| f.min(from)));
            self.update_members();
        }
        self.commit = self.commit.max(commit.min(end));
        Message::Accepted { term, index: end }
    }

    fn append(&mut self, command: Option<C>, members: Option<Members>) {
        let index = self.durable.last_index() + 1;
        let changes = members.is_some();
        self.durable.entries.push(Entry { term: self.durable.term, command, members });
        self.changed_from.get_or_insert(index);
        if changes {
            self.update_members();
        }
        self.advance_commit();
        self.broadcast();
    }

    /// Commits what a majority has. This includes entries that are yet to be saved
    /// here, but `ready` reports those first, and before others can get them.
    fn advance_commit(&mut self) -> bool {
        let Role::Leader(progress) = &self.role else { return false };
        let has = |n: &NodeId| {
            if *n == self.id { self.durable.last_index() } else { progress.get(n).map_or(0, |p| p.matched) }
        };
        let mut matched: Vec<_> = self.members.iter().filter(|m| m.1.votes).map(|m| has(m.0)).collect();
        matched.sort_unstable_by(|a, b| b.cmp(a));
        let index = matched[matched.len() / 2];
        // An entry of an earlier term could still be replaced, even if a majority
        // has it (section 5.4.2 of the paper).
        let advances = index > self.commit && self.durable.term_at(index) == Some(self.durable.term);
        if advances {
            self.commit = index;
            // A leader that is to go stays until others can do without it.
            self.removed |= index >= self.members_since && !self.members.contains_key(&self.id);
        }
        advances
    }

    fn broadcast(&mut self) {
        self.since_heartbeat = 0;
        for to in self.others() {
            self.send_entries(to);
        }
    }

    /// Sends what comes next, assuming that all sent so far arrives. If it does
    /// not, the node refuses what comes after.
    fn send_entries(&mut self, to: NodeId) {
        let Role::Leader(progress) = &mut self.role else { return };
        let progress = progress.get_mut(&to).expect("a leader keeps track of every node");
        let (log, term) = (&self.durable, self.durable.term);
        let message = match (log.term_at(progress.next - 1), &log.snapshot) {
            (Some(prev_term), _) => {
                let prev_index = progress.next - 1;
                let end = log.last_index().min(prev_index + MAX_BATCH as u64);
                let entries = log.range(progress.next, end).to_vec();
                progress.next = end + 1;
                Message::Append { term, prev_index, prev_term, entries, commit: self.commit }
            }
            (None, Some(snapshot)) => {
                progress.next = snapshot.index + 1;
                Message::Install { term, snapshot: Arc::clone(snapshot) }
            }
            (None, None) => unreachable!("without a snapshot all entries are there"),
        };
        self.send(to, message);
    }
}

//! What a node knows about the copies of a partition.
//!
//! The leader appends, and followers ask it for what comes after the end of their
//! own log. That also tells the leader how far each has got. What everyone in sync
//! has is confirmed: it is below the *high watermark*, consumers may see it, and it
//! survives as long as one of these nodes does.
//!
//! Every election starts a new *epoch*, which is stored with each batch. A node that
//! comes back can have records at its end that nobody else ever got. Comparing where
//! epochs end shows where its log and the leader's part, and it drops the rest.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use crate::metadata::Placement;
use crate::raft::NodeId;

/// An epoch and the offset of its first record.
pub type EpochStart = (i32, i64);

/// The epochs of which a log has, or had, records. Epoch 0 from offset 0 is implied.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Epochs(Vec<EpochStart>);

impl Epochs {
    /// Accounts for a batch at the end of the log.
    pub fn note(&mut self, epoch: i32, offset: i64) {
        if epoch > self.last() {
            self.0.push((epoch, offset));
        }
    }

    pub fn last(&self) -> i32 {
        self.0.last().map_or(0, |e| e.0)
    }

    /// The last epoch that is not after `epoch`, and where it ends in a log that ends
    /// at `log_end`.
    pub fn end_of(&self, epoch: i32, log_end: i64) -> EpochStart {
        let after = self.0.partition_point(|e| e.0 <= epoch);
        let found = after.checked_sub(1).map_or(0, |i| self.0[i].0);
        (found, self.0.get(after).map_or(log_end, |e| e.1))
    }

    /// The epoch of the record at `offset`.
    pub fn at(&self, offset: i64) -> i32 {
        self.0.iter().rfind(|e| e.1 <= offset).map_or(0, |e| e.0)
    }

    /// Those after `epoch` that start below `offset`.
    pub fn between(&self, epoch: i32, offset: i64) -> Vec<EpochStart> {
        self.0.iter().copied().filter(|e| e.0 > epoch && e.1 < offset).collect()
    }

    /// Forgets those that start at `offset` or later. False if there are none.
    pub fn cut(&mut self, offset: i64) -> bool {
        let before = self.0.len();
        self.0.retain(|e| e.1 < offset);
        self.0.len() < before
    }
}

impl From<Vec<EpochStart>> for Epochs {
    fn from(epochs: Vec<EpochStart>) -> Self {
        Self(epochs)
    }
}

/// What a node is for a partition.
#[derive(Debug)]
pub enum Role {
    /// There is no cluster, so whatever is stored is confirmed.
    Alone,
    Leader(Leading),
    /// Also if there is no leader at the moment.
    Follower {
        epoch: i32,
        version: i32,
    },
}

#[derive(Debug)]
struct Follower {
    /// It has everything below this that the leader has. `None` until it has asked.
    matched: Option<i64>,
    /// When it last had everything that there was.
    caught_up: Instant,
    /// When it last asked, and where the log ended then.
    asked: (Instant, i64),
    /// It became a replica no later than in this version of the placement. What it said
    /// before may be about a log that it has removed since.
    since: i32,
}

/// The leader's view of the followers.
#[derive(Debug)]
pub struct Leading {
    me: NodeId,
    pub epoch: i32,
    pub version: i32,
    /// Where the log ended at the election. Until all below is confirmed, the high
    /// watermark may be lower than what the last leader told clients.
    pub start: i64,
    isr: Vec<NodeId>,
    /// Nodes that may be in sync by now, as far as this one knows. They hold back the
    /// high watermark just as if they were.
    joining: Vec<NodeId>,
    followers: BTreeMap<NodeId, Follower>,
}

impl Leading {
    pub fn new(me: NodeId, placement: &Placement, end: i64, now: Instant) -> Self {
        let new = |node: &NodeId| {
            (*node, Follower { matched: None, caught_up: now, asked: (now, end), since: placement.version })
        };
        Self {
            me,
            epoch: placement.epoch,
            version: placement.version,
            start: end,
            isr: placement.isr.clone(),
            joining: Vec::new(),
            followers: placement.replicas.iter().filter(|node| **node != me).map(new).collect(),
        }
    }

    /// Takes over a change within the same epoch.
    pub fn update(&mut self, placement: &Placement, now: Instant) {
        if placement.version == self.version {
            return;
        }
        // If this node has missed changes, any follower may have gone and come back.
        let all_new = placement.version > self.version + 1;
        self.version = placement.version;
        self.joining.clear();
        // The partition may be moving to other nodes.
        self.followers.retain(|node, _| placement.replicas.contains(node));
        for node in placement.replicas.iter().filter(|node| **node != self.me) {
            let new =
                Follower { matched: None, caught_up: now, asked: (now, self.start), since: self.version };
            self.followers.entry(*node).or_insert(new);
        }
        for (node, follower) in &mut self.followers {
            if !placement.isr.contains(node) {
                if all_new {
                    follower.since = self.version;
                }
                // It may have restarted and lost what it had.
                follower.matched = None;
            } else if !self.isr.contains(node) {
                follower.caught_up = now;
            }
        }
        self.isr.clone_from(&placement.isr);
    }

    pub fn isr_len(&self) -> usize {
        self.isr.len()
    }

    /// Whether nobody else could be the leader by now.
    pub fn is_alone(&self) -> bool {
        self.isr.iter().chain(&self.joining).all(|node| *node == self.me)
    }

    /// Whether a follower that knows only this version of the placement cannot be believed.
    pub fn is_outdated(&self, node: NodeId, version: i32) -> bool {
        self.followers.get(&node).is_none_or(|f| version < f.since)
    }

    /// A follower asks for what comes at `offset`, and has the same as the leader below.
    pub fn asked(&mut self, node: NodeId, offset: i64, end: i64, now: Instant) {
        let Some(f) = self.followers.get_mut(&node) else { return };
        if offset >= end {
            f.caught_up = now;
        } else if offset >= f.asked.1 {
            // It then had all there was when it asked before.
            f.caught_up = f.caught_up.max(f.asked.0);
        }
        f.asked = (now, end);
        f.matched = Some(offset);
    }

    /// Up to where everybody who is in sync, or may be, has the log. `None` if somebody
    /// has yet to say.
    pub fn confirmed(&self, end: i64) -> Option<i64> {
        let others = self.isr.iter().chain(&self.joining).filter(|node| **node != self.me);
        others.map(|node| self.followers.get(node)?.matched).try_fold(end, |min, m| Some(min.min(m?)))
    }

    /// Who should be in sync, if that differs from who is. After this, those who
    /// would be new count already.
    pub fn wish(
        &mut self,
        high_watermark: i64,
        end: i64,
        lag: Duration,
        now: Instant,
    ) -> Option<Vec<NodeId>> {
        let mut wish = self.isr.clone();
        wish.retain(|node| {
            let Some(f) = self.followers.get(node) else { return true };
            f.matched.is_some_and(|m| m >= end) || now.saturating_duration_since(f.caught_up) <= lag
        });
        for (node, f) in &self.followers {
            let has_all = f.matched.is_some_and(|m| m >= high_watermark.max(self.start));
            let asks = now.saturating_duration_since(f.asked.0) <= lag;
            if has_all && asks && !self.isr.contains(node) {
                wish.push(*node);
                if !self.joining.contains(node) {
                    self.joining.push(*node);
                }
            }
        }
        (wish != self.isr).then_some(wish)
    }

    /// The change asked for in `version` was carried out, or never will be.
    pub fn settled(&mut self, version: i32) {
        if self.version == version {
            self.joining.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LAG: Duration = Duration::from_secs(10);

    fn placement(isr: &[NodeId], version: i32) -> Placement {
        Placement {
            replicas: vec![1, 2, 3],
            isr: isr.to_vec(),
            leader: Some(1),
            epoch: 1,
            version,
            adding: vec![],
            removing: vec![],
        }
    }

    #[test]
    fn epochs_tell_where_logs_part() {
        let mut epochs = Epochs::default();
        assert_eq!(epochs.end_of(4, 10), (0, 10));
        for (epoch, offset) in [(0, 0), (2, 5), (2, 6), (5, 9)] {
            epochs.note(epoch, offset);
        }
        assert_eq!(epochs.0, [(2, 5), (5, 9)]);
        let ends = [(0, 5), (0, 5), (2, 9), (2, 9), (2, 9), (5, 12), (5, 12)];
        for (epoch, expected) in ends.into_iter().enumerate() {
            assert_eq!(epochs.end_of(epoch as i32, 12), expected);
        }
        assert_eq!(epochs.between(0, 9), [(2, 5)]);
        assert!(epochs.cut(9) && !epochs.cut(9));
        assert_eq!(epochs.last(), 2);
    }

    #[test]
    fn those_in_sync_confirm() {
        let now = Instant::now();
        let mut l = Leading::new(1, &placement(&[1, 2], 0), 10, now);
        assert_eq!(l.confirmed(10), None);
        l.asked(2, 7, 10, now);
        assert_eq!(l.confirmed(10), Some(7));

        // 3 may join once it has everything from before the election.
        l.asked(3, 8, 10, now);
        assert_eq!(l.wish(7, 10, LAG, now), None);
        l.asked(2, 12, 12, now);
        l.asked(3, 11, 12, now);
        assert_eq!(l.confirmed(12), Some(12));
        assert_eq!(l.wish(12, 12, LAG, now), None);
        assert_eq!(l.wish(11, 12, LAG, now), Some(vec![1, 2, 3]));
        // From now on it holds back the others, whether or not it is told.
        assert_eq!(l.confirmed(12), Some(11));
        l.settled(9);
        assert_eq!(l.confirmed(12), Some(11));
        l.settled(0);
        assert_eq!(l.confirmed(12), Some(12));

        // A new version may mean that 3 has restarted.
        l.update(&placement(&[1, 2], 1), now);
        assert_eq!(l.wish(11, 12, LAG, now), None);
        assert_eq!(l.confirmed(12), Some(12));
    }

    #[test]
    fn those_who_lag_have_to_leave() {
        let start = Instant::now();
        let at = |s: u64| start + Duration::from_secs(s);
        let mut l = Leading::new(1, &placement(&[1, 2, 3], 0), 0, start);
        // 2 is always a bit behind, but gets everything soon. 3 does not.
        for s in 1..=20 {
            let end = s as i64 * 10;
            l.asked(2, end - 10, end, at(s));
            l.asked(3, end / 2, end, at(s));
        }
        assert_eq!(l.wish(0, 200, LAG, at(20)), Some(vec![1, 2]));
        // Without anything new to get, nobody lags.
        l.asked(3, 200, 200, at(21));
        l.asked(2, 200, 200, at(21));
        assert_eq!(l.wish(200, 200, LAG, at(100)), None);
        assert_eq!(l.wish(200, 201, LAG, at(100)), Some(vec![1]));
    }
}

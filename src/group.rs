//! One consumer group: the state machine behind the "classic" group protocol.
//!
//! ```text
//! Empty --join--> Preparing --all joined, or time is up--> Completing --leader syncs--> Stable
//!                     ^                                        |                          |
//!                     +------ a member joins, leaves, expires or changes its interests ---+
//! ```
//!
//! Nothing here reads a clock, waits or does I/O. Callers pass in the time, call
//! `tick` once `next_deadline` has passed, and await the returned receivers. A
//! receiver whose sender is dropped means that the member was removed.

use std::collections::HashMap;
use std::time::Duration;

use bytes::{Buf, Bytes};
use kafka_protocol::ResponseError;
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::messages::join_group_response::JoinGroupResponseMember;
use kafka_protocol::messages::{JoinGroupRequest, JoinGroupResponse, SyncGroupRequest, SyncGroupResponse};
use kafka_protocol::protocol::StrBytes;
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot::{self, Receiver, Sender};
use tokio::time::Instant;
use uuid::Uuid;

/// How long a member may wait for its first rebalance to finish. Its client may
/// have gone away, which cannot be noticed by heartbeats at that point.
const NEW_MEMBER_TIMEOUT: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Empty,
    /// Waiting for the members to join the next generation.
    Preparing,
    /// Waiting for the leader to hand out partitions.
    Completing,
    Stable,
}

impl State {
    pub fn name(self) -> &'static str {
        match self {
            Self::Empty => "Empty",
            Self::Preparing => "PreparingRebalance",
            Self::Completing => "CompletingRebalance",
            Self::Stable => "Stable",
        }
    }
}

/// Who sent a request.
#[derive(Debug, Clone, Default)]
pub struct Client {
    pub id: StrBytes,
    pub host: String,
}

pub struct Member {
    /// Set for static members, which keep their partitions across restarts.
    pub instance: Option<StrBytes>,
    pub client: Client,
    pub assignment: Bytes,
    session: Duration,
    rebalance: Duration,
    /// Supported assignment strategies, best first, each with its metadata.
    protocols: Vec<(StrBytes, Bytes)>,
    /// When the member is given up, unless it sends something before.
    deadline: Instant,
    /// Has not been part of a generation yet.
    is_new: bool,
    synced: bool,
    joining: Option<Sender<JoinGroupResponse>>,
    syncing: Option<Sender<SyncGroupResponse>>,
}

impl Member {
    fn alive(&mut self, now: Instant) {
        self.deadline = now + self.session;
    }

    /// Clients send no heartbeats while a response is outstanding.
    fn expires(&self) -> Option<Instant> {
        let waiting = self.joining.is_some() || self.syncing.is_some();
        (self.is_new || !waiting).then_some(self.deadline)
    }

    pub fn metadata(&self, protocol: &str) -> Bytes {
        self.protocols.iter().find(|p| p.0.as_str() == protocol).map(|p| p.1.clone()).unwrap_or_default()
    }

    fn update(&mut self, r: &JoinGroupRequest) {
        self.session = millis(r.session_timeout_ms);
        self.rebalance = rebalance_timeout(r);
        self.protocols = protocols(r);
    }
}

/// The start of a group's life, when more members are likely to arrive shortly.
struct FirstJoin {
    /// How much longer the wait may be extended.
    remaining: Duration,
    someone_joined: bool,
}

pub struct Group {
    state: State,
    generation: i32,
    pub protocol_type: Option<StrBytes>,
    protocol: Option<StrBytes>,
    leader: Option<StrBytes>,
    /// In the order in which they joined.
    members: IndexMap<StrBytes, Member>,
    /// Static members by instance id.
    instances: HashMap<StrBytes, StrBytes>,
    /// Ids handed out to clients that have yet to come back with them.
    pending: HashMap<StrBytes, Instant>,
    first_join: Option<FirstJoin>,
    /// Set while Preparing.
    join_until: Option<Instant>,
    /// Members that have not fetched their assignment by then are removed.
    sync_until: Option<Instant>,
    initial_delay: Duration,
    /// Since when there have been no members.
    pub empty_since: Instant,
    /// Grows when there is something new to save.
    version: u64,
}

/// What another node needs to go on with a group without disturbing its members.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Saved {
    generation: i32,
    protocol_type: Option<String>,
    protocol: Option<String>,
    leader: Option<String>,
    members: Vec<SavedMember>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct SavedMember {
    id: String,
    instance: Option<String>,
    client_id: String,
    client_host: String,
    session_ms: u64,
    rebalance_ms: u64,
    #[serde(with = "hex_values")]
    protocols: Vec<(String, Bytes)>,
    #[serde(with = "hex")]
    assignment: Bytes,
}

/// Bytes as text, since JSON has nothing for them.
mod hex {
    use bytes::Bytes;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn encode(bytes: &[u8]) -> String {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let digits = bytes.iter().flat_map(|b| [b >> 4, b & 15]);
        digits.map(|d| char::from(DIGITS[usize::from(d)])).collect()
    }

    pub fn decode(text: &str) -> Option<Bytes> {
        let digit = |c: u8| char::from(c).to_digit(16).map(|d| d as u8);
        let pairs = text.as_bytes().chunks(2);
        let bytes = pairs.map(|p| Some(digit(p[0])? << 4 | digit(*p.get(1)?)?));
        bytes.collect::<Option<Vec<u8>>>().map(Bytes::from)
    }

    pub fn serialize<S: Serializer>(bytes: &Bytes, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Bytes, D::Error> {
        decode(&String::deserialize(d)?).ok_or_else(|| D::Error::custom("bad hexadecimal digits"))
    }
}

mod hex_values {
    use bytes::Bytes;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(values: &[(String, Bytes)], s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(values.iter().map(|(name, bytes)| (name, super::hex::encode(bytes))))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<(String, Bytes)>, D::Error> {
        let values = Vec::<(String, String)>::deserialize(d)?;
        let values = values.into_iter().map(|(name, text)| Some((name, super::hex::decode(&text)?)));
        values.collect::<Option<_>>().ok_or_else(|| D::Error::custom("bad hexadecimal digits"))
    }
}

type Outcome<T> = Result<T, ResponseError>;

impl Group {
    pub fn new(initial_delay: Duration, now: Instant) -> Self {
        Self {
            state: State::Empty,
            generation: 0,
            protocol_type: None,
            protocol: None,
            leader: None,
            members: IndexMap::new(),
            instances: HashMap::new(),
            pending: HashMap::new(),
            first_join: None,
            join_until: None,
            sync_until: None,
            initial_delay,
            empty_since: now,
            version: 0,
        }
    }

    /// Goes on where another node has left off.
    pub fn restore(saved: Saved, initial_delay: Duration, now: Instant) -> Self {
        let text = StrBytes::from_string;
        let mut group = Self::new(initial_delay, now);
        group.generation = saved.generation;
        group.protocol_type = saved.protocol_type.map(text);
        group.protocol = saved.protocol.map(text);
        group.leader = saved.leader.map(text);
        for m in saved.members {
            let (id, instance) = (text(m.id), m.instance.map(text));
            if let Some(instance) = &instance {
                group.instances.insert(instance.clone(), id.clone());
            }
            let session = Duration::from_millis(m.session_ms);
            let member = Member {
                instance,
                client: Client { id: text(m.client_id), host: m.client_host },
                assignment: m.assignment,
                session,
                rebalance: Duration::from_millis(m.rebalance_ms),
                protocols: m.protocols.into_iter().map(|(name, data)| (text(name), data)).collect(),
                // It may have been in touch with the other node until just now.
                deadline: now + session,
                is_new: false,
                synced: true,
                joining: None,
                syncing: None,
            };
            group.members.insert(id, member);
        }
        if !group.members.is_empty() {
            group.state = State::Stable;
        }
        group
    }

    /// `None` in the middle of a rebalance. What was saved before still holds then.
    pub fn save(&self) -> Option<Saved> {
        if !matches!(self.state, State::Stable | State::Empty) {
            return None;
        }
        let text = |s: &Option<StrBytes>| s.as_ref().map(|s| s.as_str().to_owned());
        let members = self.members.iter().map(|(id, m)| SavedMember {
            id: id.as_str().to_owned(),
            instance: text(&m.instance),
            client_id: m.client.id.as_str().to_owned(),
            client_host: m.client.host.clone(),
            session_ms: m.session.as_millis() as u64,
            rebalance_ms: m.rebalance.as_millis() as u64,
            protocols: m
                .protocols
                .iter()
                .map(|(name, data)| (name.as_str().to_owned(), data.clone()))
                .collect(),
            assignment: m.assignment.clone(),
        });
        Some(Saved {
            generation: self.generation,
            protocol_type: text(&self.protocol_type),
            protocol: text(&self.protocol),
            leader: text(&self.leader),
            members: members.collect(),
        })
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn state(&self) -> State {
        self.state
    }

    pub fn members(&self) -> &IndexMap<StrBytes, Member> {
        &self.members
    }

    /// The assignment strategy in use, once there is one.
    pub fn protocol(&self) -> Option<&StrBytes> {
        self.protocol.as_ref().filter(|_| self.state == State::Stable)
    }

    /// Whether nothing would be lost by forgetting this group.
    pub fn unused(&self) -> bool {
        self.state == State::Empty && self.pending.is_empty()
    }

    /// Whether some member consumes `topic`. If that is unknown, assumes so.
    pub fn is_subscribed(&self, topic: &str) -> bool {
        self.members.values().any(|m| {
            let topics = self.protocol.as_ref().and_then(|p| subscription(&m.metadata(p)));
            topics.is_none_or(|t| t.iter().any(|t| t == topic))
        })
    }

    pub fn join(
        &mut self,
        r: &JoinGroupRequest,
        version: i16,
        client: &Client,
        now: Instant,
    ) -> Receiver<JoinGroupResponse> {
        let (tx, rx) = oneshot::channel();
        let refuse = |tx: Sender<_>, error, id: &StrBytes| drop(tx.send(join_error(error, id.clone())));
        let id = &r.member_id;
        if !self.accepts(r) {
            refuse(tx, ResponseError::InconsistentGroupProtocol, id);
        } else if id.is_empty() {
            let prefix = r.group_instance_id.as_ref().unwrap_or(&client.id);
            let new_id = StrBytes::from_string(format!("{}-{}", prefix.as_str(), Uuid::new_v4()));
            if let Some(old_id) = r.group_instance_id.as_ref().and_then(|i| self.instances.get(i)).cloned() {
                self.replace_static(&old_id, new_id, r, version, client, tx, now);
            } else if r.group_instance_id.is_none() && version >= 4 {
                // Otherwise a client that loses the response and retries would
                // leave behind a member that everyone else has to wait for.
                self.pending.insert(new_id.clone(), now + millis(r.session_timeout_ms));
                refuse(tx, ResponseError::MemberIdRequired, &new_id);
            } else {
                self.add(new_id, r, client, tx, now);
            }
        } else if self.pending.remove(id).is_some() {
            self.add(id.clone(), r, client, tx, now);
        } else if let Err(error) = self.check_member(id, r.group_instance_id.as_ref()) {
            refuse(tx, error, id);
        } else {
            let member = self.members.get_mut(id).expect("checked above");
            let changed = member.protocols != protocols(r);
            let leads = self.leader.as_ref() == Some(id);
            // A leader that joins again wants to redistribute the partitions.
            let rebalance = match self.state {
                State::Preparing => true,
                State::Completing => changed,
                State::Stable => changed || leads,
                State::Empty => unreachable!("a group with members is not empty"),
            };
            if rebalance {
                member.update(r);
                member.joining = Some(tx);
                self.changed(now);
            } else {
                member.alive(now);
                let _ = tx.send(self.joined(id));
            }
        }
        rx
    }

    pub fn sync(&mut self, r: &SyncGroupRequest, now: Instant) -> Receiver<SyncGroupResponse> {
        let (tx, rx) = oneshot::channel();
        if let Err(error) = self.check_sync(r) {
            let _ = tx.send(sync_error(error));
            return rx;
        }
        let member = self.members.get_mut(&r.member_id).expect("checked above");
        member.synced = true;
        member.alive(now);
        member.syncing = Some(tx);
        if self.state == State::Completing && self.leader.as_ref() == Some(&r.member_id) {
            let mut given: HashMap<_, _> =
                r.assignments.iter().map(|a| (&a.member_id, a.assignment.clone())).collect();
            for (id, member) in &mut self.members {
                member.assignment = given.remove(id).unwrap_or_default();
            }
            self.state = State::Stable;
            self.version += 1;
        }
        if self.state == State::Stable {
            for member in self.members.values_mut() {
                if let Some(tx) = member.syncing.take() {
                    member.deadline = now + member.session;
                    let response = SyncGroupResponse::default()
                        .with_protocol_type(self.protocol_type.clone())
                        .with_protocol_name(self.protocol.clone())
                        .with_assignment(member.assignment.clone());
                    let _ = tx.send(response);
                }
            }
        }
        rx
    }

    fn check_sync(&self, r: &SyncGroupRequest) -> Outcome<()> {
        self.check_generation(&r.member_id, r.group_instance_id.as_ref(), r.generation_id)?;
        let differs = |sent: &Option<StrBytes>, ours| sent.is_some() && sent != ours;
        if differs(&r.protocol_type, &self.protocol_type) || differs(&r.protocol_name, &self.protocol) {
            return Err(ResponseError::InconsistentGroupProtocol);
        }
        if self.state == State::Preparing {
            return Err(ResponseError::RebalanceInProgress);
        }
        Ok(())
    }

    pub fn heartbeat(
        &mut self,
        id: &StrBytes,
        instance: Option<&StrBytes>,
        generation: i32,
        now: Instant,
    ) -> Outcome<()> {
        self.check_generation(id, instance, generation)?;
        self.members.get_mut(id).expect("checked above").alive(now);
        if self.state == State::Preparing { Err(ResponseError::RebalanceInProgress) } else { Ok(()) }
    }

    pub fn leave(&mut self, id: &StrBytes, instance: Option<&StrBytes>, now: Instant) -> Outcome<()> {
        // Administrators remove static members by instance id alone.
        let known = instance.and_then(|i| self.instances.get(i)).filter(|_| id.is_empty()).cloned();
        let id = known.as_ref().unwrap_or(id);
        if self.pending.remove(id).is_some() {
            self.try_complete(now);
            return Ok(());
        }
        self.check_member(id, instance)?;
        self.remove(&id.clone(), now);
        Ok(())
    }

    /// Whether this sender may commit offsets for the group.
    pub fn check_commit(
        &mut self,
        id: &StrBytes,
        instance: Option<&StrBytes>,
        generation: i32,
        now: Instant,
    ) -> Outcome<()> {
        // Consumers that pick their own partitions, and administrators.
        if generation < 0 && self.members.is_empty() {
            return Ok(());
        }
        self.check_generation(id, instance, generation)?;
        self.members.get_mut(id).expect("checked above").alive(now);
        // Partitions are changing hands: the new owner may have read an older
        // offset already. While Preparing, everyone still has their own.
        if self.state == State::Completing { Err(ResponseError::RebalanceInProgress) } else { Ok(()) }
    }

    /// Whether this sender may commit offsets for the group in a transaction. Such
    /// a commit counts even while the group rebalances: its records will.
    pub fn check_transactional_commit(
        &mut self,
        id: &StrBytes,
        instance: Option<&StrBytes>,
        generation: i32,
        now: Instant,
    ) -> Outcome<()> {
        // Older producers do not tell on whose behalf they commit.
        let unnamed = id.is_empty() && instance.is_none();
        if generation < 0 && (unnamed || self.members.is_empty()) {
            return Ok(());
        }
        self.check_generation(id, instance, generation)?;
        self.members.get_mut(id).expect("checked above").alive(now);
        Ok(())
    }

    /// The next time at which `tick` has something to do.
    pub fn next_deadline(&self) -> Option<Instant> {
        let members = self.members.values().filter_map(Member::expires);
        members.chain(self.pending.values().copied()).chain(self.join_until).chain(self.sync_until).min()
    }

    /// Acts on everything that has become due.
    pub fn tick(&mut self, now: Instant) {
        self.pending.retain(|_, deadline| *deadline > now);
        let unsynced = self.sync_until.is_some_and(|t| t <= now);
        if unsynced {
            self.sync_until = None;
        }
        let gone = self
            .members
            .iter()
            .filter(|(_, m)| m.expires().is_some_and(|t| t <= now) || (unsynced && !m.synced));
        for id in gone.map(|(id, _)| id.clone()).collect::<Vec<_>>() {
            self.remove(&id, now);
        }
        if self.join_until.is_some_and(|t| t <= now) {
            match &mut self.first_join {
                Some(first) if first.someone_joined && !first.remaining.is_zero() => {
                    let delay = self.initial_delay.min(first.remaining);
                    first.remaining -= delay;
                    first.someone_joined = false;
                    self.join_until = Some(now + delay);
                }
                _ => self.complete(now),
            }
        }
        self.try_complete(now);
    }

    fn check_member(&self, id: &StrBytes, instance: Option<&StrBytes>) -> Outcome<()> {
        if let Some(instance) = instance {
            match self.instances.get(instance) {
                Some(current) if current == id => {}
                Some(_) => return Err(ResponseError::FencedInstanceId),
                None => return Err(ResponseError::UnknownMemberId),
            }
        }
        if self.members.contains_key(id) { Ok(()) } else { Err(ResponseError::UnknownMemberId) }
    }

    fn check_generation(&self, id: &StrBytes, instance: Option<&StrBytes>, generation: i32) -> Outcome<()> {
        self.check_member(id, instance)?;
        if generation == self.generation { Ok(()) } else { Err(ResponseError::IllegalGeneration) }
    }

    /// Whether all members could still agree on a strategy.
    fn accepts(&self, r: &JoinGroupRequest) -> bool {
        if r.protocol_type.is_empty() || r.protocols.is_empty() {
            return false;
        }
        self.members.is_empty()
            || self.protocol_type.as_ref() == Some(&r.protocol_type)
                && r.protocols.iter().any(|p| self.all_support(&p.name))
    }

    fn all_support(&self, protocol: &StrBytes) -> bool {
        self.members.values().all(|m| m.protocols.iter().any(|p| p.0 == *protocol))
    }

    fn add(
        &mut self,
        id: StrBytes,
        r: &JoinGroupRequest,
        client: &Client,
        tx: Sender<JoinGroupResponse>,
        now: Instant,
    ) {
        if self.members.is_empty() {
            self.protocol_type = Some(r.protocol_type.clone());
            self.leader = Some(id.clone());
        }
        if let Some(instance) = &r.group_instance_id {
            self.instances.insert(instance.clone(), id.clone());
        }
        let member = Member {
            instance: r.group_instance_id.clone(),
            client: client.clone(),
            assignment: Bytes::new(),
            session: millis(r.session_timeout_ms),
            rebalance: rebalance_timeout(r),
            protocols: protocols(r),
            deadline: now + NEW_MEMBER_TIMEOUT,
            is_new: true,
            synced: false,
            joining: Some(tx),
            syncing: None,
        };
        self.members.insert(id, member);
        if let Some(first) = &mut self.first_join {
            first.someone_joined = true;
        }
        self.changed(now);
    }

    /// A static member has restarted: it takes over from its former self,
    /// without disturbing the others if it still wants the same.
    #[allow(clippy::too_many_arguments)]
    fn replace_static(
        &mut self,
        old_id: &StrBytes,
        id: StrBytes,
        r: &JoinGroupRequest,
        version: i16,
        client: &Client,
        tx: Sender<JoinGroupResponse>,
        now: Instant,
    ) {
        let mut member = self.members.shift_remove(old_id).expect("instances point to members");
        if let Some(tx) = member.joining.take() {
            let _ = tx.send(join_error(ResponseError::FencedInstanceId, old_id.clone()));
        }
        if let Some(tx) = member.syncing.take() {
            let _ = tx.send(sync_error(ResponseError::FencedInstanceId));
        }
        let wanted = |m: &Member| self.protocol.as_ref().and_then(|p| subscription(&m.metadata(p)));
        let before = wanted(&member);
        member.update(r);
        let same_topics = before.is_some() && before == wanted(&member);
        member.client = client.clone();
        member.alive(now);
        if let Some(instance) = &member.instance {
            self.instances.insert(instance.clone(), id.clone());
        }
        self.members.insert(id.clone(), member);
        let led = self.leader.as_ref() == Some(old_id);
        if led {
            self.leader = Some(id.clone());
        }
        if self.state == State::Stable && same_topics && self.select_protocol() == self.protocol {
            self.version += 1;
            let mut response = self.joined(&id);
            if led && version >= 9 {
                response.skip_assignment = true;
            } else if led {
                // Older clients cannot be told to skip it, so this one must not
                // learn that it is the leader.
                response.leader = old_id.clone();
                response.members.clear();
            }
            let _ = tx.send(response);
        } else {
            self.members[&id].joining = Some(tx);
            self.changed(now);
        }
    }

    fn remove(&mut self, id: &StrBytes, now: Instant) {
        self.discard(id);
        if self.state != State::Empty {
            self.changed(now);
        }
    }

    fn discard(&mut self, id: &StrBytes) {
        let Some(member) = self.members.shift_remove(id) else { return };
        if let Some(instance) = member.instance {
            self.instances.remove(&instance);
        }
        if self.leader.as_ref() == Some(id) {
            self.leader = self.members.keys().next().cloned();
        }
    }

    /// The members or their wishes changed: starts a rebalance unless one is
    /// being prepared already, and finishes it if nobody is missing.
    fn changed(&mut self, now: Instant) {
        if self.state != State::Preparing {
            for member in self.members.values_mut() {
                if let Some(tx) = member.syncing.take() {
                    member.deadline = now + member.session;
                    let _ = tx.send(sync_error(ResponseError::RebalanceInProgress));
                }
            }
            let mut wait = self.rebalance_timeout();
            if self.state == State::Empty && !self.initial_delay.is_zero() {
                let delay = self.initial_delay.min(wait);
                self.first_join = Some(FirstJoin { remaining: wait - delay, someone_joined: false });
                wait = delay;
            }
            self.state = State::Preparing;
            self.sync_until = None;
            self.join_until = Some(now + wait);
        }
        self.try_complete(now);
    }

    fn try_complete(&mut self, now: Instant) {
        if self.state == State::Preparing
            && self.first_join.is_none()
            && self.pending.is_empty()
            && self.members.values().all(|m| m.joining.is_some())
        {
            self.complete(now);
        }
    }

    /// Starts the next generation with the members that have joined.
    fn complete(&mut self, now: Instant) {
        self.first_join = None;
        // Static members may be restarting. They stay until their session ends.
        let missing = self.members.iter().filter(|(_, m)| m.joining.is_none() && m.instance.is_none());
        for id in missing.map(|(id, _)| id.clone()).collect::<Vec<_>>() {
            self.discard(&id);
        }
        let joined = |id: &StrBytes| self.members.get(id).is_some_and(|m| m.joining.is_some());
        if !self.leader.as_ref().is_some_and(joined) {
            let next = self.members.iter().find(|(_, m)| m.joining.is_some()).map(|(id, _)| id.clone());
            if next.is_none() && !self.members.is_empty() {
                // Only static members, none of them here: nobody can lead yet.
                // A second at least, since a timeout of zero would spin here.
                self.join_until = Some(now + self.rebalance_timeout().max(Duration::from_secs(1)));
                return;
            }
            self.leader = next;
        }
        self.join_until = None;
        self.generation = self.generation.checked_add(1).unwrap_or(1);
        self.protocol = self.select_protocol();
        if self.members.is_empty() {
            self.state = State::Empty;
            self.version += 1;
            self.empty_since = now;
            return;
        }
        self.state = State::Completing;
        self.sync_until = Some(now + self.rebalance_timeout());
        for i in 0..self.members.len() {
            let (id, member) = self.members.get_index_mut(i).expect("in range");
            member.synced = false;
            member.is_new = false;
            let id = id.clone();
            if let Some(tx) = member.joining.take() {
                member.alive(now);
                let _ = tx.send(self.joined(&id));
            }
        }
    }

    /// The strategy that most members like best among those that all support.
    fn select_protocol(&self) -> Option<StrBytes> {
        let mut votes: IndexMap<&StrBytes, usize> = IndexMap::new();
        for member in self.members.values() {
            let choice = member.protocols.iter().map(|p| &p.0).find(|p| self.all_support(p))?;
            *votes.entry(choice).or_default() += 1;
        }
        // `max_by_key` returns the last maximum; the earliest members decide ties.
        votes.into_iter().rev().max_by_key(|v| v.1).map(|v| v.0.clone())
    }

    fn rebalance_timeout(&self) -> Duration {
        self.members.values().map(|m| m.rebalance).max().unwrap_or_default()
    }

    /// The answer to a member that belongs to the current generation.
    fn joined(&self, id: &StrBytes) -> JoinGroupResponse {
        let mut response = JoinGroupResponse::default()
            .with_generation_id(self.generation)
            .with_protocol_type(self.protocol_type.clone())
            .with_protocol_name(self.protocol.clone())
            .with_leader(self.leader.clone().unwrap_or_default())
            .with_member_id(id.clone());
        if self.leader.as_ref() == Some(id) {
            let protocol = self.protocol.as_ref().map_or("", |p| p.as_str());
            response.members = self
                .members
                .iter()
                .map(|(id, m)| {
                    JoinGroupResponseMember::default()
                        .with_member_id(id.clone())
                        .with_group_instance_id(m.instance.clone())
                        .with_metadata(m.metadata(protocol))
                })
                .collect();
        }
        response
    }
}

pub fn join_error(error: ResponseError, member_id: StrBytes) -> JoinGroupResponse {
    JoinGroupResponse::default()
        .with_error_code(error.code())
        .with_generation_id(-1)
        .with_member_id(member_id)
}

pub fn sync_error(error: ResponseError) -> SyncGroupResponse {
    SyncGroupResponse::default().with_error_code(error.code())
}

fn millis(ms: i32) -> Duration {
    Duration::from_millis(ms.max(0) as u64)
}

fn rebalance_timeout(r: &JoinGroupRequest) -> Duration {
    // Version 0 has no such field.
    millis(if r.rebalance_timeout_ms < 0 { r.session_timeout_ms } else { r.rebalance_timeout_ms })
}

fn protocols(r: &JoinGroupRequest) -> Vec<(StrBytes, Bytes)> {
    r.protocols.iter().map(|p| (p.name.clone(), p.metadata.clone())).collect()
}

/// The topics named in a consumer's metadata. The broker is not a party to that
/// format, so anything unexpected in it just means "unknown".
fn subscription(metadata: &Bytes) -> Option<Vec<String>> {
    let mut buf = metadata.clone();
    buf.try_get_i16().ok()?;
    let count = buf.try_get_i32().ok()?;
    let mut topics = Vec::new();
    for _ in 0..count {
        let len = usize::try_from(buf.try_get_i16().ok()?).ok()?;
        if buf.remaining() < len {
            return None;
        }
        topics.push(String::from_utf8(buf.split_to(len).to_vec()).ok()?);
    }
    topics.sort();
    Some(topics)
}

#[cfg(test)]
mod tests {
    use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
    use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;

    use super::*;

    const SESSION: Duration = Duration::from_secs(10);
    const REBALANCE: Duration = Duration::from_secs(60);

    fn s(text: &str) -> StrBytes {
        StrBytes::from_string(text.to_owned())
    }

    fn metadata(topics: &[&str]) -> Bytes {
        let mut m = vec![0, 1];
        m.extend((topics.len() as i32).to_be_bytes());
        for t in topics {
            m.extend((t.len() as i16).to_be_bytes());
            m.extend(t.as_bytes());
        }
        m.extend([0xff; 4]);
        m.into()
    }

    fn request(id: &StrBytes, protocols: &[&str]) -> JoinGroupRequest {
        let protocols = protocols
            .iter()
            .map(|p| JoinGroupRequestProtocol::default().with_name(s(p)).with_metadata(metadata(&["t"])));
        JoinGroupRequest::default()
            .with_member_id(id.clone())
            .with_protocol_type(s("consumer"))
            .with_session_timeout_ms(SESSION.as_millis() as i32)
            .with_rebalance_timeout_ms(REBALANCE.as_millis() as i32)
            .with_protocols(protocols.collect())
    }

    /// A group plus a clock that only moves when told to.
    struct Fixture {
        group: Group,
        now: Instant,
    }

    impl Fixture {
        fn new(delay_secs: u64) -> Self {
            let now = Instant::now();
            Self { group: Group::new(Duration::from_secs(delay_secs), now), now }
        }

        fn join(&mut self, r: &JoinGroupRequest) -> Receiver<JoinGroupResponse> {
            self.group.join(r, 9, &Client { id: s("c"), host: String::new() }, self.now)
        }

        /// Joins as a new member would: once to get an id, once with it.
        fn join_new(&mut self, protocols: &[&str]) -> (StrBytes, Receiver<JoinGroupResponse>) {
            let first = self.join(&request(&s(""), protocols)).try_recv().unwrap();
            assert_eq!(first.error_code, ResponseError::MemberIdRequired.code());
            let rx = self.join(&request(&first.member_id, protocols));
            (first.member_id, rx)
        }

        fn sync(&mut self, id: &StrBytes, assignments: &[(&StrBytes, &str)]) -> Receiver<SyncGroupResponse> {
            let assignments = assignments.iter().map(|(id, a)| {
                SyncGroupRequestAssignment::default()
                    .with_member_id((*id).clone())
                    .with_assignment(Bytes::copy_from_slice(a.as_bytes()))
            });
            let r = SyncGroupRequest::default()
                .with_generation_id(self.group.generation)
                .with_member_id(id.clone())
                .with_assignments(assignments.collect());
            self.group.sync(&r, self.now)
        }

        fn beat(&mut self, id: &StrBytes) -> Outcome<()> {
            self.group.heartbeat(id, None, self.group.generation, self.now)
        }

        fn pass(&mut self, time: Duration) {
            self.now += time;
            self.group.tick(self.now);
            assert!(self.group.next_deadline().is_none_or(|t| t > self.now), "tick would spin");
        }

        /// A stable group of two; the first one leads.
        fn pair() -> (Self, StrBytes, StrBytes) {
            let mut f = Self::new(0);
            let (a, mut rx) = f.join_new(&["range"]);
            assert_eq!(rx.try_recv().unwrap().members.len(), 1);
            f.sync(&a, &[(&a, "all")]).try_recv().unwrap();
            let (b, mut rx_b) = f.join_new(&["range"]);
            assert_eq!(f.beat(&a), Err(ResponseError::RebalanceInProgress));
            let mut rx_a = f.join(&request(&a, &["range"]));
            let (ra, rb) = (rx_a.try_recv().unwrap(), rx_b.try_recv().unwrap());
            assert_eq!((ra.generation_id, rb.generation_id), (2, 2));
            assert_eq!((ra.members.len(), rb.members.len()), (2, 0));
            assert_eq!((&ra.leader, &rb.leader), (&a, &a));
            let mut early = f.sync(&b, &[]);
            assert!(early.try_recv().is_err(), "the leader has not decided yet");
            assert_eq!(f.sync(&a, &[(&a, "p0"), (&b, "p1")]).try_recv().unwrap().assignment, "p0");
            assert_eq!(early.try_recv().unwrap().assignment, "p1");
            assert_eq!(f.group.state, State::Stable);
            (f, a, b)
        }
    }

    #[test]
    fn leaving_and_expiring_members_are_replaced() {
        let (mut f, a, b) = Fixture::pair();
        f.group.leave(&b, None, f.now).unwrap();
        assert_eq!(f.beat(&a), Err(ResponseError::RebalanceInProgress));
        assert_eq!(f.join(&request(&a, &["range"])).try_recv().unwrap().members.len(), 1);

        let (mut f, a, b) = Fixture::pair();
        for _ in 0..3 {
            f.pass(SESSION / 2);
            let _ = f.beat(&b);
        }
        assert_eq!(f.beat(&a), Err(ResponseError::UnknownMemberId));
        let r = f.join(&request(&b, &["range"])).try_recv().unwrap();
        assert_eq!(r.leader, b, "leadership moves on");

        f.sync(&b, &[]).try_recv().unwrap();
        f.pass(SESSION);
        assert_eq!(f.group.state, State::Empty);
        assert!(f.group.unused() && f.group.next_deadline().is_none());
    }

    #[test]
    fn members_that_do_not_rejoin_in_time_are_dropped() {
        let (mut f, a, b) = Fixture::pair();
        let mut rx = f.join(&request(&a, &["range"]));
        for _ in 0..11 {
            assert!(rx.try_recv().is_err());
            f.pass(REBALANCE / 12);
            // Alive, but never joins.
            assert_eq!(f.beat(&b), Err(ResponseError::RebalanceInProgress));
        }
        f.pass(REBALANCE / 12);
        assert_eq!(rx.try_recv().unwrap().members.len(), 1);
        assert_eq!(f.beat(&b), Err(ResponseError::UnknownMemberId));
    }

    #[test]
    fn members_that_never_sync_are_dropped() {
        let mut f = Fixture::new(0);
        let (a, mut rx) = f.join_new(&["range"]);
        rx.try_recv().unwrap();
        for _ in 0..12 {
            assert_eq!(f.beat(&a), Ok(()));
            f.pass(REBALANCE / 12);
        }
        assert_eq!(f.beat(&a), Err(ResponseError::UnknownMemberId));
    }

    #[test]
    fn a_new_group_waits_a_moment_for_more_members() {
        let mut f = Fixture::new(3);
        let (_, mut a) = f.join_new(&["range"]);
        f.pass(Duration::from_secs(2));
        let (_, mut b) = f.join_new(&["range"]);
        f.pass(Duration::from_secs(1));
        assert!(a.try_recv().is_err(), "someone joined, so wait for others again");
        f.pass(Duration::from_secs(3));
        assert_eq!(a.try_recv().unwrap().members.len(), 2);
        assert_eq!(b.try_recv().unwrap().generation_id, 1);
    }

    #[test]
    fn strategies_are_negotiated() {
        let mut f = Fixture::new(3);
        let (a, mut rx) = f.join_new(&["range", "sticky"]);
        let _b = f.join_new(&["sticky", "range"]);
        let _c = f.join_new(&["odd", "sticky", "range"]);
        let refused = f.join(&request(&s(""), &["odd"])).try_recv().unwrap();
        assert_eq!(refused.error_code, ResponseError::InconsistentGroupProtocol.code());
        f.pass(Duration::from_secs(3));
        f.pass(Duration::from_secs(3));
        let r = rx.try_recv().unwrap();
        assert_eq!(r.protocol_name, Some(s("sticky")));
        assert!(f.group.is_subscribed("t") && !f.group.is_subscribed("u"));
        assert_eq!(r.leader, a);
    }

    #[test]
    fn stale_generations_and_unconfirmed_ids_are_refused() {
        let (mut f, a, _) = Fixture::pair();
        assert_eq!(f.group.heartbeat(&a, None, 1, f.now), Err(ResponseError::IllegalGeneration));
        assert_eq!(f.group.check_commit(&a, None, 1, f.now), Err(ResponseError::IllegalGeneration));
        assert_eq!(f.group.check_commit(&a, None, 2, f.now), Ok(()));
        assert_eq!(f.group.check_commit(&s(""), None, -1, f.now), Err(ResponseError::UnknownMemberId));
        // An id that was handed out but never used must not block anyone for long.
        let id = f.join(&request(&s(""), &["range"])).try_recv().unwrap().member_id;
        assert_eq!(f.beat(&id), Err(ResponseError::UnknownMemberId));
        f.group.tick(f.now + SESSION);
        assert!(f.group.pending.is_empty());
    }

    #[test]
    fn commits_wait_while_partitions_change_hands() {
        let mut f = Fixture::new(0);
        assert_eq!(f.group.check_commit(&s(""), None, -1, f.now), Ok(()));
        let (a, _rx) = f.join_new(&["range"]);
        assert_eq!(f.group.check_commit(&a, None, 1, f.now), Err(ResponseError::RebalanceInProgress));
    }

    #[test]
    fn a_restarted_static_member_keeps_its_partitions() {
        let mut f = Fixture::new(0);
        let fixed = |id: &StrBytes| request(id, &["range"]).with_group_instance_id(Some(s("i1")));
        let old = f.join(&fixed(&s(""))).try_recv().unwrap().member_id;
        f.sync(&old, &[(&old, "p0")]).try_recv().unwrap();

        let r = f.join(&fixed(&s(""))).try_recv().unwrap();
        assert_eq!((r.error_code, r.generation_id, r.skip_assignment), (0, 1, true));
        assert_ne!(r.member_id, old);
        assert_eq!(f.sync(&r.member_id, &[]).try_recv().unwrap().assignment, "p0");
        let fenced = f.group.heartbeat(&old, Some(&s("i1")), 1, f.now);
        assert_eq!(fenced, Err(ResponseError::FencedInstanceId));

        // Different topics do need a rebalance.
        let mut other = fixed(&s(""));
        other.protocols[0].metadata = metadata(&["t", "u"]);
        assert_eq!(f.join(&other).try_recv().unwrap().generation_id, 2);
        // Administrators know only the instance id.
        assert_eq!(f.group.leave(&s(""), Some(&s("i1")), f.now), Ok(()));
        assert_eq!(f.group.state, State::Empty);
    }

    #[test]
    fn absent_static_members_do_not_lead_or_block_forever() {
        let mut f = Fixture::new(0);
        let fixed = request(&s(""), &["range"]).with_group_instance_id(Some(s("i1")));
        let a = f.join(&fixed).try_recv().unwrap().member_id;
        f.sync(&a, &[]).try_recv().unwrap();
        let (b, mut rx) = f.join_new(&["range"]);
        assert!(rx.try_recv().is_err());
        f.pass(SESSION);
        assert_eq!(rx.try_recv().unwrap().leader, b);
    }

    #[test]
    fn subscriptions_with_impossible_lengths_are_unknown() {
        assert_eq!(subscription(&metadata(&["b", "a"])).unwrap(), ["a", "b"]);
        assert_eq!(subscription(&Bytes::from_static(&[0, 1, 0x7f, 0xff, 0xff, 0xff, 0, 1])), None);
        assert_eq!(subscription(&Bytes::from_static(&[0, 1, 0, 0, 0, 1, 0xff, 0xff])), None);
    }

    #[test]
    fn a_restored_group_goes_on_as_if_nothing_had_happened() {
        let (mut f, a, b) = Fixture::pair();
        let version = f.group.version();
        let saved = f.group.save().unwrap();
        let text = serde_json::to_string(&saved).unwrap();
        let saved: Saved = serde_json::from_str(&text).unwrap();
        f.now += SESSION * 10;
        f.group = Group::restore(saved.clone(), Duration::ZERO, f.now);
        assert_eq!(f.group.save(), Some(saved));
        assert_eq!((f.beat(&a), f.beat(&b)), (Ok(()), Ok(())));
        assert_eq!(f.sync(&b, &[]).try_recv().unwrap().assignment, "p1");
        assert!(f.group.is_subscribed("t") && !f.group.is_subscribed("u"));

        // Somebody new starts a rebalance, in which nothing can be saved.
        let (c, mut rx) = f.join_new(&["range"]);
        assert_eq!(f.beat(&a), Err(ResponseError::RebalanceInProgress));
        assert_eq!(f.group.save(), None);
        let _waiting = (f.join(&request(&a, &["range"])), f.join(&request(&b, &["range"])));
        assert_eq!(rx.try_recv().unwrap().generation_id, 3);
        assert_eq!(f.group.save(), None);
        f.sync(&a, &[(&a, "x"), (&c, "y")]).try_recv().unwrap();
        assert!(f.group.save().is_some() && f.group.version() != version);

        // Those that do not come back are missed after their session.
        let mut g =
            Fixture { group: Group::restore(f.group.save().unwrap(), Duration::ZERO, f.now), now: f.now };
        g.pass(SESSION + Duration::from_secs(1));
        assert_eq!(g.beat(&a), Err(ResponseError::UnknownMemberId));
        let version = g.group.version();
        g.pass(SESSION * 10);
        assert_eq!((g.group.state, g.group.version()), (State::Empty, version));
        let empty = Group::restore(g.group.save().unwrap(), Duration::ZERO, g.now);
        assert_eq!((empty.state, empty.generation), (State::Empty, g.group.generation));
    }

    #[test]
    fn bytes_survive_as_text() {
        let all: Vec<u8> = (0..=255).collect();
        assert_eq!(hex::decode(&hex::encode(&all)).unwrap(), all);
        assert_eq!((hex::decode("0"), hex::decode("0g")), (None, None));
    }
}

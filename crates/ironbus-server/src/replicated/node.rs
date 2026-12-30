// SPDX-License-Identifier: MIT OR Apache-2.0
//! One node of a cluster.
//!
//! It agrees with the others on the entries, and makes their changes in its own files. If it leads, the broker runs here, and the
//! entries come from its [`ReplicatedFs`].
//!
//! Nothing here waits, except for the disk. Whoever owns a [`Node`] gives it what comes from the other nodes and from the broker, tells
//! it about each [`TICK`] that is over, and calls [`Node::work`] after that, until there is nothing left to do.
//!
//! The nodes do not keep all entries for ever ([`Node::is_saved`]). If one was away for so long that the leader does not have those
//! any more that it lacks, the leader offers all its files instead ([`Node::take_offer`]). Whoever owns the two nodes brings the files
//! from one to the other then, while both go on.
//!
//! The list of the members can change, too ([`Node::take_in`]). A node with a newer list is always right, because the others have agreed
//! on it. So every node takes the list of another one if that is newer ([`Node::take_members`]).
//!
//! A disk can damage files. What is damaged on one node is still good on the others. So a broker does not start with damaged files as
//! long as another node can lead instead ([`Node::files_are_damaged`]).

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use ironbus_core::clock::Clock;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::replicated::{
    bytes_of_all_files, check_entry, Applier, Changed, ReplicatedFs,
};
use protobuf::Message as _;
use raft::eraftpb::{
    ConfChangeSingle, ConfChangeType, ConfChangeV2, Entry, EntryType, HardState, Message,
    MessageType,
};
use raft::{Config, RawNode, SnapshotStatus, StateRole, INVALID_ID};
use slog::{o, Discard, Logger};

use super::identity::{list, DataId, Member, Members, MOST_NODES};
use super::raft_log::{bytes_of, conf_state, EntryId, RaftLog, RaftLogConfig, RaftLogError};

/// The unit of time for [`Node::tick`].
pub const TICK: Duration = Duration::from_millis(100);

/// How many ticks are between two signs of life of the leader.
const HEARTBEAT_TICKS: usize = 3;

/// If the leader is silent for this many ticks, another node wants to lead. A leader that has heard nothing from a majority for so
/// long stops leading. A disk that takes long for a sync must not be the reason for that.
const ELECTION_TICKS: usize = 20;

/// If the broker of a node cannot work there, the node does not ask for votes for this many ticks. The others need fewer for a new
/// leader. After that, it tries again, because it may be the only one that has everything.
const YIELD_TICKS: usize = 100;

/// How many bytes of entries a message has at most, unless there is only one entry in it.
const MESSAGE_BYTES: u64 = 512 << 10;

/// How many messages with entries can be on their way to another node.
const MESSAGES_ON_THEIR_WAY: usize = 32;

/// How many bytes of entries are applied at a time. In between, the node can answer the others. In tests, they are few, so that there
/// is something in between.
const APPLY_BYTES: u64 = if cfg!(test) { 200 } else { 4 << 20 };

/// After how many bytes of entries a node saves its files. So a start does not have to make the changes of many more than these once
/// again. In tests, they are few, so that this happens often.
const SAVE_BYTES: u64 = if cfg!(test) { 2000 } else { 64 << 20 };

/// How many bytes of entries a node keeps at least, although it has saved its files. So another one that was away for a moment does not
/// need all files.
const KEEP_BYTES: u64 = if cfg!(test) { 500 } else { 64 << 20 };

/// If another node was silent for this many ticks, the leader does not keep more entries because of it.
const GONE_TICKS: u64 = if cfg!(test) { 10 } else { 600 };

/// Another node can only take the place of one that was silent for this many ticks. Otherwise, somebody has probably started a second
/// node with the same number by mistake.
const SILENT_TICKS: u64 = if cfg!(test) { 10 } else { 100 };

/// A member that has everything that the leader had this many ticks ago, or less, has nearly everything.
const NEARLY_TICKS: u64 = 20;

/// For how many ticks a leader with damaged files looks for another node that can lead. After that, its broker does with them what it
/// can, because it may be the only one that is left.
const SEARCH_TICKS: u64 = 100;

/// If another node was asked to lead so many times in a row, but its broker has never started, it is not asked again for
/// [`FAILED_TICKS`].
const MOST_ASKED: u32 = 3;
const FAILED_TICKS: u64 = 600;

/// The directory of the files that all nodes have.
pub const FILES_DIR: &str = "files";
/// The directory of the log of Raft, which each node has for itself.
pub const RAFT_DIR: &str = "raft";

/// Numbers about a node, for whoever watches the cluster.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Figures {
    /// The term of Raft. Each leader has another one.
    pub term: u64,
    /// About how many bytes of entries are in the log of Raft.
    pub log_bytes: u64,
    /// If this node leads: how many entries each of the others has not confirmed yet.
    pub missing: BTreeMap<u64, u64>,
    /// See [`Node::is_up_to_date`].
    pub is_up_to_date: bool,
}

/// Why a node cannot go on. It must not take part in the cluster any more then, not even for one message.
#[derive(Debug)]
pub enum NodeError {
    /// The log of Raft cannot be used.
    Log(RaftLogError),
    /// The changes of an entry cannot be made in the files.
    Files(io::Error),
    /// Raft has found something that does not fit.
    Raft(raft::Error),
    /// The files are there, but not the log of Raft.
    LogIsGone,
}

impl fmt::Display for NodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NodeError::Log(error) => error.fmt(f),
            NodeError::Files(error) => write!(f, "cannot change the files of this node: {error}"),
            NodeError::Raft(error) => write!(f, "Raft: {error}"),
            NodeError::LogIsGone => write!(
                f,
                "the files are there, but the log in {RAFT_DIR} is gone. Without it, this node does not know what it has promised \
                 to the others. Start it with an empty data directory and --cluster-join"
            ),
        }
    }
}

impl std::error::Error for NodeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            NodeError::Log(error) => Some(error),
            NodeError::Files(error) => Some(error),
            NodeError::Raft(error) => Some(error),
            NodeError::LogIsGone => None,
        }
    }
}

impl From<RaftLogError> for NodeError {
    fn from(error: RaftLogError) -> NodeError {
        NodeError::Log(error)
    }
}

impl From<raft::Error> for NodeError {
    fn from(error: raft::Error) -> NodeError {
        NodeError::Raft(error)
    }
}

/// What a node does in the cluster.
pub enum Role<F: Filesystem> {
    /// It leads in this term, and runs the broker on these files. They are closed when it does not lead any more.
    ///
    /// If they [must be whole](Filesystem::must_be_whole), but are not, [`Node::files_are_damaged`] has to know that. If no other node can
    /// lead, this role comes again then, with files that do not have to be whole.
    Leads(u64, ReplicatedFs<F>),
    /// It has the files of the node with this number, or of nobody at the moment.
    Follows(Option<u64>),
}

/// Takes the entries of the broker in a term, see [`Node::propose`]. It must not wait for anything.
type Propose = Arc<dyn Fn(u64, Vec<u8>) + Send + Sync>;

/// What has changed in the files of a node, see [`Node::next_save`].
pub struct Save<F> {
    saved: Saved,
    changed: Changed<F>,
    files: F,
}

/// What a [`Save`] has done.
#[derive(Clone, Copy, Debug)]
pub struct Saved {
    /// The last entry whose changes are there.
    index: u64,
    /// See [`Node::life`].
    life: u64,
    /// How many bytes all files have.
    files_bytes: u64,
}

impl<F: Filesystem> Save<F> {
    /// Makes sure that these changes are on the disk. This can take long. [`Node::is_saved`] has to know what it returns.
    ///
    /// # Errors
    /// An error of the disk. The node has to stop then, because nobody knows what the disk has.
    pub fn run(self) -> io::Result<Saved> {
        self.changed.sync()?;
        Ok(Saved {
            // If nobody knows it, all entries stay for now.
            files_bytes: bytes_of_all_files(&self.files).unwrap_or(u64::MAX),
            ..self.saved
        })
    }
}

/// What a node does with an offer of all files, see [`Node::take_offer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    /// It takes them, and has nothing any more until [`Node::end_copy`].
    Takes,
    /// It does not need them, and has told the leader why.
    HasThem,
    /// It cannot take them, for this reason.
    Refuses(&'static str),
}

/// All files that a node gets from another one.
struct Copy {
    /// Their changes are those of all entries up to this one, and of some later ones.
    last: EntryId,
    /// The members of the cluster then.
    members: Members,
}

/// What a node has while it leads, from the first entry of its own on.
struct Lead<F: Filesystem> {
    term: u64,
    /// The files of the broker.
    files: ReplicatedFs<F>,
    /// Whether the broker has started.
    has_started: bool,
    /// Since which tick it looks for another node that can lead, because its own files are damaged.
    search: Option<u64>,
}

/// Whether a node can lead, as far as it knows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ability {
    Able,
    /// Not at the moment, but its files may be good.
    NotNow,
    /// Something in its files is damaged.
    Damaged,
}

impl Ability {
    fn as_number(self) -> u64 {
        match self {
            Ability::Able => 0,
            Ability::NotNow => 1,
            Ability::Damaged => 2,
        }
    }

    fn from_number(number: u64) -> Ability {
        match number {
            0 => Ability::Able,
            2 => Ability::Damaged,
            _ => Ability::NotNow,
        }
    }
}

/// What another member has said about itself in its last answer to this leader.
struct Report {
    /// At which tick it has arrived.
    at: u64,
    /// Which list of the members it has on its disk, by [`Members::since`].
    safe_list: u64,
    ability: Ability,
}

/// When another node was asked to lead the last time, and how often in a row.
#[derive(Clone, Copy)]
struct Asked {
    at: u64,
    count: u32,
}

/// What the leader knows about another member.
struct Follower {
    /// The last entry of the leader at the tick `since`.
    goal: u64,
    since: u64,
    /// Whether it has got the goal before this one in time. So it was there, and had nearly everything.
    is_near: bool,
}

/// How far a [`Node::remove`] has come.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Removal {
    /// The node is not a member any more, and most of the others have that on their disks.
    Done,
    /// Somebody has to try it again in a moment. This is the reason.
    Waits(String),
}

/// One node of a cluster, see the [module](self).
pub struct Node<F: Filesystem + Clone, C: Clock + Clone> {
    id: u64,
    raft_dir: F,
    clock: C,
    raft: RawNode<RaftLog<F, C>>,
    files: F,
    applier: Applier<F>,
    propose: Propose,
    /// If this node leads.
    lead: Option<Lead<F>>,
    /// Up to which entry the nodes had agreed at the last tick, as far as this one knows.
    agreed: u64,
    /// For how many ticks this node has been the leader of Raft without any more agreement, although there is something to agree on.
    waits: u64,
    /// For how many more ticks it does not ask for votes.
    yields: usize,
    /// The last entry whose changes were made in the files.
    applied: u64,
    /// What the entries since the last [`Save`] count.
    unsaved_bytes: u64,
    /// Whether somebody is busy with a [`Save`].
    is_saving: bool,
    /// The copy that this node gets at the moment.
    copy: Option<Copy>,
    /// See [`Node::life`].
    life: u64,
    /// The last entry on which the others had agreed when this node came back to them, see [`Node::is_up_to_date`].
    goal: Option<u64>,
    /// How many ticks there were.
    ticks: u64,
    /// At which of them the other nodes were last heard.
    heard: BTreeMap<u64, u64>,
    /// At which of them the broker was started here the last time. Before that, the others have only talked to another leader, so nobody
    /// knows here whether one of them was silent.
    leads_since: u64,
    /// If this node leads: the other members.
    followers: BTreeMap<u64, Follower>,
    /// If this node leads: what the others have said about themselves.
    reports: BTreeMap<u64, Report>,
    /// Whether something in the files of this node is damaged, as far as it knows.
    is_damaged: bool,
    /// Which nodes were asked to lead because of that. Those whose broker has started since are not there any more.
    asked: BTreeMap<u64, Asked>,
    /// A list that is newer than the one of this node, see [`Node::take_members`].
    newer_members: Option<Members>,
}

impl<F: Filesystem + Clone, C: Clock + Clone> Node<F, C> {
    /// Opens the node `id`, which has its files in `dir`. The cluster has these `members`, as far as somebody else knows.
    ///
    /// `propose` gets the entries of the broker, and the term. They have to come back to [`Node::propose`], in the same order.
    ///
    /// # Errors
    /// If the files cannot be read, or if this node has forgotten something that it has promised to the others.
    pub fn open(
        id: u64,
        dir: &F,
        clock: C,
        members: &Members,
        propose: impl Fn(u64, Vec<u8>) + Send + Sync + 'static,
    ) -> Result<Node<F, C>, NodeError> {
        let files = dir.subdir(FILES_DIR).map_err(NodeError::Files)?;
        let raft_dir = dir.subdir(RAFT_DIR).map_err(NodeError::Files)?;
        let mut log = open_log(&raft_dir, &clock)?;
        let is_empty = |dir: &F| Ok(dir.list()?.is_empty() && dir.list_subdirs()?.is_empty());
        if log.is_new() && !is_empty(&files).map_err(NodeError::Files)? {
            begin_with_files(id, &mut log, members)?;
        } else if log.is_new() || members.since > log.state().members.since {
            log.set_members(members.clone())?;
            log.sync()?;
        }
        let applied = log.state().saved;
        Ok(Node {
            id,
            raft_dir,
            clock,
            raft: start_raft(id, log)?,
            applier: Applier::new(files.clone()),
            files,
            propose: Arc::new(propose),
            lead: None,
            agreed: 0,
            waits: 0,
            yields: 0,
            applied,
            unsaved_bytes: 0,
            is_saving: false,
            copy: None,
            life: 0,
            goal: None,
            ticks: 0,
            heard: BTreeMap::new(),
            leads_since: 0,
            followers: BTreeMap::new(),
            reports: BTreeMap::new(),
            is_damaged: false,
            asked: BTreeMap::new(),
            newer_members: None,
        })
    }

    /// What this node does now.
    #[must_use]
    pub fn role(&self) -> Role<F> {
        match &self.lead {
            Some(lead) if lead.search.is_none() => Role::Leads(lead.term, lead.files.clone()),
            // If this node leads, but does not run the broker, nobody does.
            _ => Role::Follows(
                Some(self.raft.raft.leader_id)
                    .filter(|leader| ![INVALID_ID, self.raft.raft.id].contains(leader)),
            ),
        }
    }

    /// Numbers about this node.
    #[must_use]
    pub fn figures(&self) -> Figures {
        let raft = &self.raft.raft;
        let last = raft.raft_log.last_index();
        let is_leading = raft.state == StateRole::Leader;
        let nodes = raft.prs().iter();
        let others = nodes.filter(|(node, _)| is_leading && **node != raft.id);
        Figures {
            term: raft.term,
            log_bytes: self.raft.store().entry_bytes(),
            missing: others
                .map(|(node, progress)| (*node, last.saturating_sub(progress.matched)))
                .collect(),
            is_up_to_date: self.is_up_to_date(),
        }
    }

    /// Whether this node leads, or has made all changes that it had missed when it came back to the one that leads. From then on, it only
    /// lacks what is on its way. Before that, the others should not have to count on this node. A new member must also have heard that it
    /// counts.
    #[must_use]
    pub fn is_up_to_date(&self) -> bool {
        let has_all = self.goal.is_some_and(|goal| self.applied >= goal);
        self.lead.is_some() || (self.counts() && has_all)
    }

    /// Whether this node counts for a majority. A new one does not yet, and one that was removed does not any more.
    fn counts(&self) -> bool {
        let own = self.members().nodes.get(&self.id);
        own.is_some_and(|member| member.counts)
    }

    /// The members of the cluster, as far as this node knows.
    #[must_use]
    pub fn members(&self) -> &Members {
        &self.raft.store().state().members
    }

    /// How often the files of this node were replaced by those of another one since [`Node::open`]. This changes before the first file is
    /// removed. So whoever reads the files knows from it whether they were whole all the time.
    #[must_use]
    pub fn life(&self) -> u64 {
        self.life
    }

    /// Whether this node must not lead.
    fn cannot_lead(&self) -> bool {
        self.yields > 0 || self.copy.is_some() || !self.counts()
    }

    /// Another [`TICK`] is over.
    pub fn tick(&mut self) {
        self.ticks += 1;
        self.yields = self.yields.saturating_sub(1);
        let cannot_lead = self.cannot_lead();
        let raft = &mut self.raft.raft;
        let is_due = raft.election_elapsed + 1 >= raft.randomized_election_timeout();
        if cannot_lead && is_due && raft.state != StateRole::Leader {
            // It would ask for votes now. So it only forgets who leads, and can vote for another one.
            let term = raft.term;
            raft.become_follower(term, INVALID_ID);
        } else {
            self.raft.tick();
        }
        if self.raft.raft.leader_id == INVALID_ID {
            // It can miss any number of entries until there is one again.
            self.goal = None;
        }
        let raft = &self.raft.raft;
        let agreed = raft.raft_log.committed;
        let is_waiting = agreed < raft.raft_log.last_index() && agreed == self.agreed;
        let is_stuck = is_waiting && raft.state == StateRole::Leader;
        self.waits = if is_stuck { self.waits + 1 } else { 0 };
        self.agreed = agreed;
        self.check_lead();
        self.check_followers();
        self.look_for_another_leader();
    }

    /// Decides whether other nodes that need all files can have those of this one now.
    ///
    /// Damaged ones are of no use to anybody. So they have to wait until the broker has started with them. But it can only start if enough
    /// nodes agree on what it changes. If they do not agree on anything for some time, probably so many of them need all files that it does
    /// not work without these. If this node knows that something in its own is damaged, it waits longer for that, because another one with
    /// good files may come back.
    fn check_files(&mut self) {
        let gives_files = match &self.lead {
            Some(lead) if lead.has_started => true,
            Some(lead) if lead.search.is_some() => false,
            None if self.is_damaged => self.waits >= SEARCH_TICKS,
            _ => self.waits >= ELECTION_TICKS as u64,
        };
        self.raft.mut_store().set_gives_files(gives_files);
    }

    /// Takes a message from another node, which has the files `data`. If it is damaged, that is as if it had not arrived.
    pub fn receive(&mut self, mut message: Message, data: DataId) {
        if let Err(error) = check(&message) {
            let from = message.from;
            tracing::warn!(from, %error, "dropped a message from another node");
            return;
        }
        if !self.members().has(message.from, data) {
            // Another node has taken its place, and nobody must count on what this one says. Or it is the new one, and this node does not
            // know that yet.
            return;
        }
        self.heard.insert(message.from, self.ticks);
        // `work` has put something there that is not for Raft.
        let (kind, from, term) = (message.get_msg_type(), message.from, message.term);
        let (index, has_started) = (message.index, !message.reject);
        // The leader only says that when it has heard from this node since. What it has said before a copy was complete can come later, but
        // does not count for the changes that it has made during the copy.
        let is_known = message.commit >= self.raft.store().state().start.index;
        match kind {
            // It cannot take over.
            MessageType::MsgTimeoutNow if self.cannot_lead() => return,
            // It has nothing that these entries could come after.
            MessageType::MsgAppend if self.copy.is_some() => return,
            MessageType::MsgHeartbeat => {
                // The leader may still count on entries that this node has forgotten since, see `take_offer`. That would end the program.
                let last = self.raft.raft.raft_log.last_index();
                message.commit = message.commit.min(last);
            }
            // It could have changed since another term.
            MessageType::MsgHeartbeatResponse if term == self.raft.raft.term => {
                let report = Report {
                    at: self.ticks,
                    safe_list: index,
                    ability: Ability::from_number(message.log_term),
                };
                self.reports.insert(from, report);
            }
            _ => {}
        }
        self.step(message);
        let is_from_leader = kind == MessageType::MsgHeartbeat && self.raft.raft.term == term;
        if is_from_leader && is_known && index > 0 {
            self.goal.get_or_insert(index);
        }
        if is_from_leader && has_started {
            self.asked.remove(&from);
        }
    }

    /// Gives Raft a message that was checked.
    fn step(&mut self, message: Message) {
        // Messages that do not fit are nothing special, for example those that come too late.
        if let Err(error) = self.raft.step(message) {
            tracing::debug!(%error, "Raft does not take a message");
        }
        self.check_lead();
    }

    /// Takes the offer of the leader to send all its files, because this node lacks entries that are not in its log any more. The leader
    /// has the files `data`, as in [`Node::receive`].
    ///
    /// After [`Answer::Takes`], the files of this node have to be replaced by the others, with [`Applier::remove_all`] and
    /// [`Applier::end_copy`]. [`Node::end_copy`] must hear of the end in any case.
    ///
    /// This node forgets all its entries then. That needs a reason, because it has promised to keep them. All nodes have agreed on the
    /// entry `last` of the offer, so a majority has it, and all entries before it. This node is not one of them, so nobody counts on what
    /// it has. But if it has that entry, the leader only does not know it. Then it must not forget anything, because the majority could
    /// be one that needs this node.
    ///
    /// # Errors
    /// An error of the disk. The node has to stop then.
    pub fn take_offer(&mut self, offer: Message, data: DataId) -> Result<Answer, NodeError> {
        let raft = &self.raft.raft;
        let metadata = offer.get_snapshot().get_metadata();
        let last = EntryId {
            index: metadata.index,
            term: metadata.term,
        };
        let is_leading = raft.state == StateRole::Leader;
        if self.copy.is_some() {
            return Ok(Answer::Refuses("it is getting all files already"));
        }
        if !self.members().has(offer.from, data) {
            return Ok(Answer::Refuses("it does not know the other node"));
        }
        if offer.term < raft.term || (offer.term == raft.term && is_leading) {
            return Ok(Answer::Refuses("another node leads"));
        }
        let log = &raft.raft_log;
        let does_not_fit = Ok(Answer::Refuses("they do not fit what it has"));
        // Raft takes 0 for the term of an entry that is not there.
        if last.term == 0 || last.term > offer.term {
            return does_not_fit;
        }
        if last.index < log.committed || log.match_term(last.index, last.term) {
            self.step(offer);
            return Ok(Answer::HasThem);
        }
        if last.index == log.committed {
            return does_not_fit;
        }
        let Some(members) = Members::from_bytes(&offer.get_snapshot().data) else {
            return does_not_fit;
        };
        let mut hard_state = raft.hard_state();
        if offer.term > hard_state.term {
            (hard_state.term, hard_state.vote) = (offer.term, INVALID_ID);
        }
        let members_now = self.members().clone();
        self.restart(EntryId::default(), hard_state, members_now)?;
        self.copy = Some(Copy { last, members });
        Ok(Answer::Takes)
    }

    /// The copy that this node was getting has ended. If it `is_complete`, all files are there and on the disk, and this node goes on after
    /// them. Otherwise, it has nothing, and needs another offer.
    ///
    /// # Errors
    /// An error of the disk. The node has to stop then.
    pub fn end_copy(&mut self, is_complete: bool) -> Result<(), NodeError> {
        match self.copy.take() {
            Some(Copy { last, members }) if is_complete => {
                let hard_state = self.raft.raft.hard_state();
                // It may have heard of a newer list since.
                let members_now = self.members();
                let is_newer = members.since > members_now.since;
                let members = if is_newer {
                    members
                } else {
                    members_now.clone()
                };
                self.restart(last, hard_state, members)
            }
            _ => Ok(()),
        }
    }

    /// The copy that this node has sent to another one has ended. If that one does not have all files now, it gets another offer.
    pub fn copy_was_sent(&mut self, to: u64, is_complete: bool) {
        let status = if is_complete {
            SnapshotStatus::Finish
        } else {
            SnapshotStatus::Failure
        };
        self.raft.report_snapshot(to, status);
    }

    /// Raft begins anew after the entry `start`. Nothing that this node had before counts any more. Its files come from another node, which
    /// has changed them since, or they will.
    fn restart(
        &mut self,
        start: EntryId,
        hard_state: HardState,
        members: Members,
    ) -> Result<(), NodeError> {
        (self.raft.mut_store()).restart(start, hard_state, members, true)?;
        self.raft = start_raft(self.id, open_log(&self.raft_dir, &self.clock)?)?;
        self.check_lead();
        self.applier = Applier::new(self.files.clone());
        self.applied = start.index;
        self.unsaved_bytes = 0;
        self.is_saving = false;
        self.goal = None;
        self.is_damaged = false;
        self.life += 1;
        Ok(())
    }

    /// A message to this node did not arrive.
    pub fn is_unreachable(&mut self, id: u64) {
        self.raft.report_unreachable(id);
    }

    /// Takes an entry from the broker that was started here in `term`. If that one does not run any more, the entry is dropped.
    pub fn propose(&mut self, term: u64, entry: Vec<u8>) {
        if self.lead.as_ref().map(|lead| lead.term) != Some(term) {
            return;
        }
        if let Err(error) = self.raft.propose(Vec::new(), entry) {
            tracing::warn!(%error, "Raft does not take the changes of the broker");
            // The next entry needs this one. So this broker cannot go on.
            self.resign();
        }
    }

    /// A new node with the files `data` wants to be the member with the number `id`. If this node runs the broker, it asks the others to
    /// agree. It is a learner of Raft first, and counts when it has nearly everything.
    ///
    /// If there is no such member yet, it is one more. Each of the others may lead later, and has to reach it then. So this asks for all of
    /// them whether it `knows_it`. That is `None` if this node has not heard from it since its start.
    ///
    /// If there is one, that one has lost its files, and with them what it has promised: its votes, and which entries it has. The entry
    /// about the change is only agreed on if a majority has it without the help of the new node, which nobody listens to before that.
    /// This majority has all entries before it, too. So from then on, nobody needs what was forgotten.
    ///
    /// # Errors
    /// A text for the operator, if that is not possible yet.
    pub fn take_in(
        &mut self,
        id: u64,
        data: DataId,
        knows_it: impl Fn(u64) -> Option<bool>,
    ) -> Result<(), String> {
        let members = self.members();
        if !self.can_change_members() || id == self.id || members.has(id, data) {
            return Ok(());
        }
        if !members.nodes.contains_key(&id) {
            let others = members.nodes.keys().filter(|other| **other != self.id);
            let with = |answer: Option<bool>| {
                let others = others.clone().copied();
                others
                    .filter(|other| knows_it(*other) == answer)
                    .collect::<Vec<u64>>()
            };
            let (without, silent) = (with(Some(false)), with(None));
            if !without.is_empty() {
                let nodes = list(&without);
                return Err(format!(
                    "the settings of node {nodes} do not say where it is"
                ));
            }
            if !silent.is_empty() {
                let nodes = list(&silent);
                return Err(format!(
                    "node {nodes} has to know where it is, too, but is not there"
                ));
            }
            if members.nodes.len() >= MOST_NODES {
                return Err(format!("a cluster has up to {MOST_NODES} nodes"));
            }
            self.propose_members(&[(id, ConfChangeType::AddLearnerNode)], data);
            return Ok(());
        }
        if self.silence_of(id) < SILENT_TICKS {
            let text = "the node that has this place is still there, or was a moment ago";
            return Err(text.to_owned());
        }
        let changes = [
            (id, ConfChangeType::RemoveNode),
            (id, ConfChangeType::AddLearnerNode),
        ];
        self.propose_members(&changes, data);
        Ok(())
    }

    /// For how many ticks another node has been silent. Those before the start of the broker here do not count.
    fn silence_of(&self, id: u64) -> u64 {
        let heard = self.heard.get(&id).copied().unwrap_or(0);
        self.ticks - heard.max(self.leads_since)
    }

    /// Takes the member `id` out of the cluster for good. The others have to agree, so somebody has to call this again until it is
    /// [`Removal::Done`].
    ///
    /// The members that are left have to go on alone from then on. So most of those that count must have nearly everything before that, and
    /// must have the new list on their disks after that: this node can fail in the next moment.
    ///
    /// # Errors
    /// A text for the operator, if this node cannot do that.
    pub fn remove(&mut self, id: u64) -> Result<Removal, String> {
        if self.lead.is_none() {
            return Err("this node does not serve the clients any more".to_owned());
        }
        let raft = &self.raft.raft;
        let members = self.members();
        if id == self.id {
            let what_to_do = if members.nodes.len() == 1 {
                "It is the only one of the cluster"
            } else {
                "Start it again, so that another one does that, and then try it again"
            };
            return Err(format!(
                "node {id} serves the clients at the moment. {what_to_do}"
            ));
        }
        let Some(member) = members.nodes.get(&id) else {
            let has_list = |other: u64| {
                let report = self.reports.get(&other);
                report.is_some_and(|report| report.safe_list >= members.since)
            };
            return Ok(match self.most_without(id, has_list) {
                Ok(()) => Removal::Done,
                Err(others) => Removal::Waits(format!(
                    "node {id} is removed, but these nodes do not know it yet: {others}"
                )),
            });
        };
        if raft.has_pending_conf() {
            let text = "the nodes have not agreed yet on a change of the members";
            return Ok(Removal::Waits(text.to_owned()));
        }
        let is_near = |other: u64| self.followers.get(&other).is_some_and(|it| it.is_near);
        if let Err(others) = self.most_without(id, is_near) {
            return Ok(Removal::Waits(format!(
                "without node {id}, most of the others have to be there with everything. These are not yet: {others}"
            )));
        }
        let data = member.data;
        self.propose_members(&[(id, ConfChangeType::RemoveNode)], data);
        let text = format!("the others have not agreed yet that node {id} is removed");
        Ok(Removal::Waits(text))
    }

    /// Whether this holds for most of the members that count, apart from `id`. It does for this node. Otherwise, returns the others for
    /// which it does not.
    fn most_without(&self, id: u64, holds: impl Fn(u64) -> bool) -> Result<(), String> {
        let nodes = self.members().nodes.iter();
        let nodes = nodes.filter(|(other, member)| **other != id && member.counts);
        let (with, without): (Vec<u64>, Vec<u64>) = nodes
            .map(|(other, _)| *other)
            .partition(|other| *other == self.id || holds(*other));
        if with.len() > without.len() {
            return Ok(());
        }
        Err(list(&without))
    }

    /// Whether this node runs the broker, and the last change of the members is made. There can only be one at a time.
    fn can_change_members(&self) -> bool {
        self.lead.is_some() && !self.raft.raft.has_pending_conf()
    }

    /// Looks how far the others are. New members count as soon as they have nearly everything. Before that, the others would have to wait for
    /// them.
    fn check_followers(&mut self) {
        if !self.can_change_members() {
            self.followers.clear();
            return;
        }
        let raft = &self.raft.raft;
        let (last, now) = (raft.raft_log.last_index(), self.ticks);
        let nodes = raft.raft_log.store.state().members.nodes.iter();
        for (id, member) in nodes.filter(|(id, _)| **id != self.id) {
            let begin = |is_near| Follower {
                goal: last,
                since: now,
                is_near,
            };
            let follower = self.followers.entry(*id).or_insert_with(|| begin(false));
            let is_in_time = now - follower.since <= NEARLY_TICKS;
            let has_answered = self.heard.get(id).is_some_and(|at| *at >= follower.since);
            let has = raft.prs().get(*id).map_or(0, |other| other.matched);
            if has < follower.goal || !has_answered {
                follower.is_near &= is_in_time;
                continue;
            }
            // If it has taken too long, there is much more now.
            *follower = begin(is_in_time);
            if is_in_time && !member.counts {
                let (id, data) = (*id, member.data);
                return self.propose_members(&[(id, ConfChangeType::AddNode)], data);
            }
        }
    }

    /// Asks the others to agree on changes of the list of the members. All of them are about the node with the files `data`.
    fn propose_members(&mut self, changes: &[(u64, ConfChangeType)], data: DataId) {
        let singles = changes.iter().map(|(node_id, kind)| ConfChangeSingle {
            node_id: *node_id,
            change_type: *kind,
            ..ConfChangeSingle::default()
        });
        let change = ConfChangeV2 {
            changes: singles.collect::<Vec<_>>().into(),
            ..ConfChangeV2::default()
        };
        if let Err(error) = self.raft.propose_conf_change(data.to_bytes(), change) {
            // It is tried again.
            tracing::debug!(%error, "Raft does not take a change of the members");
        }
    }

    /// Another node of the cluster has these members in its list. If it is newer than the one of this node, all nodes have agreed on it, and
    /// this one only does not know that yet. It has to know it soon, because it does not listen to the new members before that, and one
    /// of them may lead.
    ///
    /// # Errors
    /// An error of the disk. The node has to stop then.
    pub fn take_members(&mut self, members: Members) -> Result<(), NodeError> {
        let own = self.members();
        if members.cluster != own.cluster || members.since <= own.since {
            return Ok(());
        }
        if self.raft.raft.state == StateRole::Leader {
            // It makes the change itself in the next moment, or it is about to notice that another node leads. `work` tries it again.
            self.newer_members = Some(members);
            return Ok(());
        }
        let nodes = members.nodes.iter();
        let mut changes: Vec<_> = nodes
            .map(|(id, member)| {
                let kind = if member.counts {
                    ConfChangeType::AddNode
                } else {
                    ConfChangeType::AddLearnerNode
                };
                (*id, kind)
            })
            .collect();
        let gone = own.nodes.keys();
        let gone = gone.filter(|id| !members.nodes.contains_key(id));
        changes.extend(gone.map(|id| (*id, ConfChangeType::RemoveNode)));
        // Those that count come first: Raft does not take a change after which nobody counts, not even for a moment.
        changes.sort_by_key(|(_, kind)| *kind != ConfChangeType::AddNode);
        // It may have asked for votes, and would count them with the other list.
        self.resign();
        self.set_members(members, &changes)
    }

    /// From now on, the cluster has these `members`. The `changes` lead from the list before to this one.
    fn set_members(
        &mut self,
        members: Members,
        changes: &[(u64, ConfChangeType)],
    ) -> Result<(), NodeError> {
        // One of them can have another disk now, about which nobody knows anything yet.
        self.followers.clear();
        self.reports.clear();
        self.asked.clear();
        // If this node leads, it may offer all its files at once, and the list belongs to them.
        let log = self.raft.mut_store();
        log.set_members(members)?;
        // The others may count on it as soon as they hear that this node has it.
        log.sync()?;
        for (node_id, kind) in changes {
            // Raft makes only one change at a time, unless there is a time between in which it needs a majority of the old and one of the new
            // members. Here, at most one member counts less or more than before. So the two majorities have one in common anyway.
            let mut change = ConfChangeV2::default();
            change.mut_changes().push(ConfChangeSingle {
                node_id: *node_id,
                change_type: *kind,
                ..ConfChangeSingle::default()
            });
            self.raft.apply_conf_change(&change)?;
        }
        debug_assert!(self.has_right_list());
        Ok(())
    }

    /// Whether Raft has the same members as this node.
    fn has_right_list(&self) -> bool {
        let mut raft = self.raft.raft.prs().conf().to_conf_state();
        raft.voters.sort_unstable();
        raft.learners.sort_unstable();
        raft == conf_state(self.members())
    }

    /// The broker cannot work here, so another node has to lead. This one does not try it again in the next 10 seconds.
    pub fn stop_leading(&mut self) {
        self.yields = YIELD_TICKS;
        self.resign();
    }

    /// If this node leads, it asks the one that has most of the entries to do that from now on. This only takes moments, while without
    /// it, the others would first have to notice that nobody leads. The broker has to be at its end.
    pub fn hand_over(&mut self) {
        let raft = &self.raft.raft;
        if raft.state != StateRole::Leader {
            return;
        }
        let members = &self.members().nodes;
        let can_lead = |id: &u64| members.get(id).is_some_and(|member| member.counts);
        let others = raft.prs().iter();
        let others = others.filter(|(id, _)| **id != raft.id && can_lead(id));
        let is_able = |id: &u64| {
            let report = self.reports.get(id);
            report.map_or(true, |report| report.ability == Ability::Able)
        };
        // Those that have not answered lately may be gone.
        let next =
            others.max_by_key(|(id, other)| (other.recent_active, is_able(id), other.matched));
        if let Some(next) = next.map(|(id, _)| *id) {
            self.raft.transfer_leader(next);
        }
    }

    /// The broker that this node has started in `term` is ready.
    pub fn broker_has_started(&mut self, term: u64) {
        if let Some(lead) = self.lead.as_mut().filter(|lead| lead.term == term) {
            lead.has_started = true;
            // If it had to give something up, that is gone everywhere. So no other node has better files now.
            self.is_damaged = false;
            // The others should know it soon, see `asked`.
            self.raft.ping();
            self.check_files();
        }
    }

    /// The broker cannot start here in `term`, because the files of this node are damaged. They had to be whole, see [`Role::Leads`].
    ///
    /// Everything that was confirmed is still there on other nodes. So another one has to lead, if there is one that can. Only if nobody
    /// else is left, the broker here gives up what is damaged: this makes the same changes in the files of all nodes.
    pub fn files_are_damaged(&mut self, term: u64) {
        if let Some(lead) = self.lead.as_mut().filter(|lead| lead.term == term) {
            lead.search = Some(self.ticks);
            self.is_damaged = true;
            self.check_files();
            // The others answer at once, and say whether they can lead.
            self.raft.ping();
        }
    }

    /// Looks for another node that can lead, if this one leads and has damaged files. If there is none, the broker here has to do with them
    /// what it can.
    fn look_for_another_leader(&mut self) {
        let raft = &self.raft.raft;
        let Some(since) = self.lead.as_ref().and_then(|lead| lead.search) else {
            return;
        };
        if raft.lead_transferee.is_some() {
            // Raft waits some ticks for it.
            return;
        }
        let now = self.ticks;
        let has_failed = |id: &u64| {
            let asked = self.asked.get(id);
            asked.is_some_and(|it| it.count >= MOST_ASKED && now - it.at < FAILED_TICKS)
        };
        let ability = |id: &u64| {
            let report = self.reports.get(id).filter(|report| report.at >= since);
            report.map(|report| report.ability)
        };
        let members = self.members().nodes.iter();
        let others = members.filter(|(id, member)| **id != self.id && member.counts);
        let mut others = others
            .map(|(id, _)| *id)
            .filter(|id| ability(id) != Some(Ability::Damaged) && !has_failed(id))
            .peekable();
        if others.peek().is_none() || now - since >= SEARCH_TICKS {
            tracing::error!(
                "files of this node are damaged, but no other node can lead, so the broker goes on with what there is"
            );
            if let Some(lead) = &mut self.lead {
                lead.search = None;
                lead.files = lead.files.with_copies(false);
            }
            return;
        }
        // If one of them does not do it, the next one has its turn.
        let next = others
            .filter(|id| ability(id) == Some(Ability::Able))
            .min_by_key(|id| {
                let has = raft.prs().get(*id).map_or(0, |other| other.matched);
                (self.asked.get(id).map(|asked| asked.at), Reverse(has))
            });
        let Some(next) = next else {
            return;
        };
        tracing::warn!(
            node = next,
            "files of this node are damaged, so it asks another one to lead"
        );
        let last = self.asked.get(&next);
        let last = last.filter(|asked| now - asked.at < FAILED_TICKS);
        let count = last.map_or(0, |asked| asked.count) + 1;
        self.asked.insert(next, Asked { at: now, count });
        self.raft.transfer_leader(next);
    }

    /// This node does not lead any more, and does not want the votes that it may have asked for.
    fn resign(&mut self) {
        if self.raft.raft.state != StateRole::Follower {
            let term = self.raft.raft.term;
            self.raft.raft.become_follower(term, INVALID_ID);
        }
        self.check_lead();
    }

    /// Ends the broker here if this node does not lead any more in the term in which it was started.
    fn check_lead(&mut self) {
        let raft = &self.raft.raft;
        let is_leading = |term: u64| raft.state == StateRole::Leader && raft.term == term;
        if self
            .lead
            .as_ref()
            .is_some_and(|lead| !is_leading(lead.term))
        {
            if let Some(lead) = self.lead.take() {
                lead.files.close();
            }
        }
        self.check_files();
    }

    /// Does the next part of what there is to do, and gives `send` the messages to other nodes. Returns whether there is more.
    ///
    /// # Errors
    /// An error of the disk, or something that must not happen. The node has to stop then.
    pub fn work(&mut self, send: &mut dyn FnMut(Message)) -> Result<bool, NodeError> {
        if let Some(members) = self.newer_members.take() {
            self.take_members(members)?;
        }
        if !self.counts() {
            // It may have been elected before it knew that it was removed.
            self.resign();
        }
        if self.raft.store().state().is_incomplete && self.is_up_to_date() {
            self.raft.mut_store().set_complete()?;
        }
        if !self.raft.has_ready() {
            return Ok(false);
        }
        // A new leader has everything that was agreed on, but it only knows how far that goes when an entry of its own is.
        let raft = &self.raft.raft;
        let is_sure = raft.commit_to_current_term();
        let agreed = if is_sure { raft.raft_log.committed } else { 0 };
        let safe_list = self.members().since;
        let has_started = self.lead.as_ref().is_some_and(|lead| lead.has_started);
        let ability = if self.is_damaged {
            Ability::Damaged
        } else if self.cannot_lead() {
            Ability::NotNow
        } else {
            Ability::Able
        };
        let send = &mut |mut message: Message| {
            // Raft does not use these fields in these messages.
            match message.get_msg_type() {
                MessageType::MsgHeartbeat => {
                    // The other node finds out from it how much it has missed. 0 says nothing.
                    message.index = agreed;
                    message.reject = !has_started;
                }
                MessageType::MsgHeartbeatResponse => {
                    message.index = safe_list;
                    message.log_term = ability.as_number();
                }
                _ => {}
            }
            send(message);
        };
        let mut ready = self.raft.ready();
        self.check_log()?;
        ready.take_messages().into_iter().for_each(&mut *send);
        // This node has these entries on its disk already. The broker may be waiting for them.
        self.apply(ready.take_committed_entries())?;
        let log = self.raft.mut_store();
        log.append(ready.take_entries())?;
        // Otherwise, only the number of entries that are agreed on has changed. The others will tell it again.
        if ready.must_sync() {
            if let Some(hard_state) = ready.hs() {
                log.set_hard_state(hard_state.clone())?;
            }
            log.sync()?;
        }
        // They promise what is on the disk now.
        let promises = ready.take_persisted_messages();
        promises.into_iter().for_each(&mut *send);
        let mut ready = self.raft.advance_append(ready);
        self.check_log()?;
        ready.take_messages().into_iter().for_each(&mut *send);
        self.apply(ready.take_committed_entries())?;
        self.raft.advance_apply();
        Ok(self.raft.has_ready())
    }

    /// What has to be saved now, if there is enough of it. This takes a while, so another thread should do it, while this node goes on.
    pub fn next_save(&mut self) -> Option<Save<F>> {
        let is_due = !self.is_saving && self.unsaved_bytes >= SAVE_BYTES;
        is_due.then(|| self.begin_save())
    }

    fn begin_save(&mut self) -> Save<F> {
        self.is_saving = true;
        self.unsaved_bytes = 0;
        Save {
            saved: Saved {
                index: self.applied,
                life: self.life,
                files_bytes: 0,
            },
            changed: self.applier.take_changed(),
            files: self.files.clone(),
        }
    }

    /// A [`Save`] is done, and has returned `saved`. So some of the entries are not needed any more.
    ///
    /// # Errors
    /// An error of the disk. The node has to stop then.
    pub fn is_saved(&mut self, saved: Saved) -> Result<(), NodeError> {
        if saved.life != self.life {
            // These files are not there any more.
            return Ok(());
        }
        self.is_saving = false;
        self.raft.mut_store().set_saved(saved.index)?;
        self.drop_entries(saved.files_bytes)
    }

    /// Drops the entries that nobody needs any more. All files of this node together have `files_bytes` bytes.
    ///
    /// The last ones stay, as many as have an eighth of that. The leader also keeps what the others still lack, unless they are gone.
    /// But if this is more than all files, they are quicker.
    ///
    /// # Errors
    /// An error of the disk. The node has to stop then.
    fn drop_entries(&mut self, files_bytes: u64) -> Result<(), NodeError> {
        let raft = &self.raft.raft;
        let log = &raft.raft_log.store;
        let mut last = log.last_before(KEEP_BYTES.max(files_bytes / 8));
        if raft.state == StateRole::Leader {
            let at_most = log.last_before(KEEP_BYTES.max(files_bytes));
            for (id, other) in raft.prs().iter() {
                if self.silence_of(*id) < GONE_TICKS {
                    // What comes after a copy that it is getting is needed, too.
                    let has = other.matched.max(other.pending_snapshot);
                    last = last.min(has.max(at_most));
                }
            }
        }
        Ok(self.raft.mut_store().drop_up_to(last)?)
    }

    /// Saves everything at the end of this node, so that its next start has nothing to make again. If somebody is busy with that, the next
    /// start has to do more.
    ///
    /// # Errors
    /// An error of the disk.
    pub fn save_at_the_end(&mut self) -> Result<(), NodeError> {
        if self.is_saving || self.unsaved_bytes == 0 {
            return Ok(());
        }
        let saved = self.begin_save().run().map_err(NodeError::Files)?;
        self.is_saved(saved)?;
        Ok(self.raft.mut_store().sync()?)
    }

    /// Whether Raft could read all entries that it wanted.
    fn check_log(&mut self) -> Result<(), NodeError> {
        match self.raft.mut_store().take_failure() {
            Some(error) => Err(error.into()),
            None => Ok(()),
        }
    }

    /// Makes the changes of the entries that the nodes have agreed on.
    fn apply(&mut self, entries: Vec<Entry>) -> Result<(), NodeError> {
        for entry in entries {
            debug_assert_eq!(entry.index, self.applied + 1);
            if entry.get_entry_type() == EntryType::EntryNormal {
                self.apply_one(&entry)?;
            } else {
                self.change_members(&entry)?;
            }
            self.applied = entry.index;
            self.unsaved_bytes += bytes_of(&entry) as u64;
        }
        self.raft.mut_store().set_applied(self.applied);
        Ok(())
    }

    fn apply_one(&mut self, entry: &Entry) -> Result<(), NodeError> {
        let raft = &self.raft.raft;
        let is_ours = raft.state == StateRole::Leader && raft.term == entry.term;
        if entry.data.is_empty() {
            // This is the first entry of its leader. The files have all changes of the earlier ones now. One of them may have removed it.
            if is_ours && self.lead.is_none() && self.counts() {
                self.start_broker(entry.term)?;
            }
            return Ok(());
        }
        let created = self.applier.apply(&entry.data).map_err(NodeError::Files)?;
        if let Some(lead) = self.lead.as_ref().filter(|_| is_ours) {
            lead.files.applied(created);
        }
        Ok(())
    }

    /// Makes a change of the members, on which all nodes have agreed.
    fn change_members(&mut self, entry: &Entry) -> Result<(), NodeError> {
        let mut members = self.members().clone();
        if entry.index <= members.since {
            // This node has got this list from another one, or this is not its first start since.
            return Ok(());
        }
        members.since = entry.index;
        let change = ConfChangeV2::parse_from_bytes(&entry.data).map_err(raft::Error::from)?;
        let data = DataId::from_bytes(&entry.context).unwrap_or_default();
        let mut changes = Vec::new();
        for change in change.get_changes() {
            let (id, kind) = (change.node_id, change.get_change_type());
            match kind {
                ConfChangeType::RemoveNode => {
                    members.nodes.remove(&id);
                }
                ConfChangeType::AddLearnerNode => {
                    let counts = false;
                    members.nodes.insert(id, Member { data, counts });
                    tracing::info!(
                        node = id,
                        "a new node belongs to the cluster now, and gets everything"
                    );
                }
                ConfChangeType::AddNode => match members.nodes.get_mut(&id) {
                    Some(member) if member.data == data => {
                        member.counts = true;
                        tracing::info!(node = id, "the new node has everything, and counts now");
                    }
                    // Another one has taken its place meanwhile.
                    _ => return Ok(()),
                },
            }
            changes.push((id, kind));
        }
        self.set_members(members, &changes)
    }

    fn start_broker(&mut self, term: u64) -> Result<(), NodeError> {
        let propose = Arc::clone(&self.propose);
        let files = ReplicatedFs::new(self.files.clone(), move |entry| propose(term, entry));
        let files = files.map_err(NodeError::Files)?;
        let mut members = self.members().nodes.iter();
        let has_others = members.any(|(id, member)| *id != self.id && member.counts);
        self.lead = Some(Lead {
            term,
            files: files.with_copies(has_others),
            has_started: false,
            search: None,
        });
        self.leads_since = self.ticks;
        self.waits = 0;
        self.check_files();
        if self.is_damaged && has_others {
            self.files_are_damaged(term);
        }
        Ok(())
    }
}

/// The log of Raft in this directory.
pub(super) fn open_log<F: Filesystem + Clone, C: Clock + Clone>(
    dir: &F,
    clock: &C,
) -> Result<RaftLog<F, C>, RaftLogError> {
    RaftLog::open(dir.clone(), clock.clone(), RaftLogConfig::default())
}

/// A cluster begins with the files that the node `id` had before its first start. They stand for the first entry. No other node has it, so
/// they need all files.
fn begin_with_files<F: Filesystem, C: Clock>(
    id: u64,
    log: &mut RaftLog<F, C>,
    members: &Members,
) -> Result<(), NodeError> {
    if !members.begin_with_files_of(id) {
        return Err(NodeError::LogIsGone);
    }
    let hard_state = HardState {
        term: 1,
        ..HardState::default()
    };
    let first = EntryId { index: 1, term: 1 };
    Ok(log.restart(first, hard_state, members.clone(), false)?)
}

/// Starts Raft with what is in the `log`.
fn start_raft<F: Filesystem, C: Clock>(
    id: u64,
    mut log: RaftLog<F, C>,
) -> Result<RawNode<RaftLog<F, C>>, NodeError> {
    log.set_gives_files(false);
    let config = Config {
        id,
        election_tick: ELECTION_TICKS,
        heartbeat_tick: HEARTBEAT_TICKS,
        // The changes of all entries after that one may be missing in the files.
        applied: log.state().saved,
        max_size_per_msg: MESSAGE_BYTES,
        max_inflight_msgs: MESSAGES_ON_THEIR_WAY,
        max_committed_size_per_ready: APPLY_BYTES,
        check_quorum: true,
        pre_vote: true,
        ..Config::default()
    };
    Ok(RawNode::new(&config, log, &Logger::root(Discard, o!()))?)
}

impl<F: Filesystem + Clone, C: Clock + Clone> Drop for Node<F, C> {
    fn drop(&mut self) {
        // Nobody would answer the broker any more.
        if let Some(lead) = self.lead.take() {
            lead.files.close();
        }
    }
}

/// Whether a message is one that the nodes send each other, and not damaged.
fn check(message: &Message) -> io::Result<()> {
    use MessageType::{
        MsgAppend, MsgAppendResponse, MsgHeartbeat, MsgHeartbeatResponse, MsgRequestPreVote,
        MsgRequestPreVoteResponse, MsgRequestVote, MsgRequestVoteResponse, MsgTimeoutNow,
    };
    let kind = message.get_msg_type();
    let is_known = matches!(
        kind,
        MsgAppend
            | MsgAppendResponse
            | MsgHeartbeat
            | MsgHeartbeatResponse
            | MsgRequestPreVote
            | MsgRequestPreVoteResponse
            | MsgRequestVote
            | MsgRequestVoteResponse
            | MsgTimeoutNow
    );
    if !is_known {
        // An entry must not come from anywhere but the broker, for example.
        let text = format!("the nodes do not send each other a {kind:?}");
        return Err(io::Error::new(io::ErrorKind::InvalidData, text));
    }
    let has_change =
        |entry: &&Entry| entry.get_entry_type() == EntryType::EntryNormal && !entry.data.is_empty();
    let mut changes = message.entries.iter().filter(has_change);
    changes.try_for_each(|entry| check_entry(&entry.data))
}

#[cfg(test)]
mod tests;

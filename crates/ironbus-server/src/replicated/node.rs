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
//! long as another node can lead instead ([`Node::files_are_damaged`]). Meanwhile, somebody gets the good bytes from the others and puts
//! them in their place ([`Node::repair`]). If that does not help, the one that leads offers all its files, although Raft does not know why.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use ironbus_core::clock::Clock;
use ironbus_storage::check::Part;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::replicated::{
    bytes_of_all_files, check_entry, Applier, Changed, ReplicatedFs,
};
use protobuf::Message as _;
use raft::eraftpb::{
    ConfChangeSingle, ConfChangeType, ConfChangeV2, Entry, EntryType, HardState, Message,
    MessageType,
};
use raft::storage::Storage as _;
use raft::{Config, ProgressState, RawNode, SnapshotStatus, StateRole, INVALID_ID};
use slog::{o, Discard, Logger};

use super::identity::{list, DataId, Member, Members, MOST_NODES};
use super::raft_log::{bytes_of, conf_state, EntryId, RaftLog, RaftLogConfig, RaftLogError, State};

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

/// For how many ticks a leader with damaged files looks for another node that can lead. If one with good files is still getting entries
/// that it lacks, this time begins anew with each of them. After that, the broker of the leader does with its files what it can, because it
/// may be the only one that is left.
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
    /// The files of this node, if they are what they should be, apart from damage.
    pub files: Option<Files>,
}

/// The files of a node at some moment. They have all changes that they had before the last crash of the node. Before that, not all of them
/// have to be there, and those that are can be made once more ([`Applier`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Files {
    /// See [`Node::version`].
    pub version: u64,
    /// The last entry whose changes are in them.
    pub applied: u64,
    /// Whether the node waits for somebody who repairs them, see [`Node::files_were_checked`].
    pub is_in_repair: bool,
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
    /// How often the files had been replaced before.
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

/// What somebody has found who has read all files of a node, see [`Node::files_were_checked`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Checked {
    /// Something was damaged, and all of it is repaired.
    Repaired,
    /// Something is damaged, and no bytes of another node can help. For example, a file is missing.
    NeedsAll,
    /// Nothing was damaged, or not all of it is repaired yet.
    Other,
}

/// What a node knows about its files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Condition {
    /// Nobody has found anything that is wrong with them.
    Good,
    /// Something is damaged, and somebody is looking for good bytes, see [`Node::files_were_checked`].
    InRepair,
    /// Something is damaged, and that has not helped. Or not all of them are there.
    Damaged,
}

impl Condition {
    /// Files that nobody has looked at yet.
    fn at_first(needs_files: bool) -> Condition {
        if needs_files {
            Condition::Damaged
        } else {
            Condition::Good
        }
    }
}

/// What a node does with an offer of all files, see [`Node::take_offer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    /// It takes them, and has no files any more until [`Node::end_copy`].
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
    /// Whether this node has that entry. Then it only needs the files, and keeps its log.
    keeps_log: bool,
}

/// What a node has while it leads, from the first entry of its own on.
struct Lead<F: Filesystem> {
    term: u64,
    /// The files of the broker. There are none if [the node needs those of another one](super::raft_log::State::needs_files).
    files: Option<ReplicatedFs<F>>,
    /// Whether the broker has started.
    has_started: bool,
    /// Whether it looks for another node that can lead, because its own files are damaged.
    search: Option<Search>,
}

/// How a node looks for another one that can lead.
#[derive(Clone, Debug)]
struct Search {
    /// The tick in which it has begun to do that.
    since: u64,
    /// How many entries each of those with good files had at most.
    entries: BTreeMap<u64, u64>,
    /// The last tick in which one of them had more than before. The node waits for one that is still getting what it lacks.
    moved_at: u64,
}

/// Whether a node can lead, as far as it knows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ability {
    Able,
    /// Not at the moment, but its files may be good.
    NotNow,
    /// Something in its files is damaged, and somebody is trying to repair that.
    InRepair,
    /// Something in its files is damaged, and could not be repaired.
    Damaged,
    /// It has no files that a broker could use, see [`State::needs_files`].
    NeedsFiles,
    /// It is getting them, or was a moment ago.
    GetsFiles,
}

impl Ability {
    fn as_number(self) -> u64 {
        match self {
            Ability::Able => 0,
            Ability::NotNow => 1,
            Ability::Damaged => 2,
            Ability::NeedsFiles => 3,
            Ability::GetsFiles => 4,
            Ability::InRepair => 5,
        }
    }

    fn from_number(number: u64) -> Ability {
        match number {
            0 => Ability::Able,
            2 => Ability::Damaged,
            3 => Ability::NeedsFiles,
            4 => Ability::GetsFiles,
            5 => Ability::InRepair,
            _ => Ability::NotNow,
        }
    }

    /// Whether the node has files that a broker could use, even if it had to give something up.
    fn has_files(self) -> bool {
        ![Ability::NeedsFiles, Ability::GetsFiles].contains(&self)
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
    /// The last entry that this node had before its start. After a crash, its files can already have the changes of all entries up to this
    /// one, or only some of them.
    had: EntryId,
    /// What the entries since the last [`Save`] count.
    unsaved_bytes: u64,
    /// Whether somebody is busy with a [`Save`].
    is_saving: bool,
    /// The copy that this node gets at the moment.
    copy: Option<Copy>,
    /// How often its files were replaced by those of another one since [`Node::open`].
    life: u64,
    /// See [`Node::version`].
    version: u64,
    /// The last entry on which the others had agreed when this node came back to them, see [`Node::is_up_to_date`].
    goal: Option<u64>,
    /// Whether this node has been up to date with the files that it has now.
    was_up_to_date: bool,
    /// How many ticks there were.
    ticks: u64,
    /// At which of them the other nodes were last heard.
    heard: BTreeMap<u64, u64>,
    /// At which of them the broker was started here the last time. Before that, the others have only talked to another leader, so nobody
    /// knows here whether one of them was silent.
    leads_since: u64,
    /// In which term that was, and the `life` of its files.
    led: (u64, u64),
    /// If this node leads: the other members.
    followers: BTreeMap<u64, Follower>,
    /// If this node leads: what the others have said about themselves.
    reports: BTreeMap<u64, Report>,
    condition: Condition,
    /// Which node gets all files of this one because its own ones are damaged.
    offered: Option<u64>,
    /// The offer to it, if it was not sent yet.
    offer: Option<Message>,
    /// At which tick each node got such an offer the last time.
    offers: BTreeMap<u64, u64>,
    /// If this node leads: which others have got its files after it knew that something in them is damaged. They do not know that.
    got_damaged: BTreeSet<u64>,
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
        let (state, had) = (log.state(), log.last());
        let (applied, condition) = (state.saved, Condition::at_first(state.needs_files));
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
            had,
            unsaved_bytes: 0,
            is_saving: false,
            copy: None,
            life: 0,
            version: 0,
            goal: None,
            was_up_to_date: false,
            ticks: 0,
            heard: BTreeMap::new(),
            leads_since: 0,
            led: (0, 0),
            followers: BTreeMap::new(),
            reports: BTreeMap::new(),
            condition,
            offered: None,
            offer: None,
            offers: BTreeMap::new(),
            got_damaged: BTreeSet::new(),
            asked: BTreeMap::new(),
            newer_members: None,
        })
    }

    /// What this node does now.
    #[must_use]
    pub fn role(&self) -> Role<F> {
        let lead = self.lead.as_ref().filter(|lead| lead.search.is_none());
        let files = lead.and_then(|lead| Some((lead.term, lead.files.clone()?)));
        match files {
            Some((term, files)) => Role::Leads(term, files),
            // If this node leads, but does not run the broker, nobody does.
            None => Role::Follows(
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
            files: self.was_up_to_date.then_some(Files {
                version: self.version,
                applied: self.applied,
                is_in_repair: self.condition == Condition::InRepair,
            }),
        }
    }

    /// Whether this node leads, or has made all changes that it had missed when it came back to the one that leads. From then on, it only
    /// lacks what is on its way. Before that, the others should not have to count on this node. A new member must also have heard that it
    /// counts.
    #[must_use]
    pub fn is_up_to_date(&self) -> bool {
        let leads = self.lead.as_ref().is_some_and(|lead| lead.files.is_some());
        let has_all = self.goal.is_some_and(|goal| self.applied >= goal);
        leads || (self.counts() && has_all && self.files_fit())
    }

    /// Whether the files of this node fit together, as those of a broker do that has crashed.
    fn files_fit(&self) -> bool {
        !self.needs_files() && self.last_change() == self.last_applied()
    }

    /// Whether the files of this node are of no use, see [`State::needs_files`](super::raft_log::State::needs_files).
    fn needs_files(&self) -> bool {
        self.raft.store().state().needs_files
    }

    /// The last entry whose changes this node has made in its files, or had saved before its start.
    fn last_applied(&self) -> EntryId {
        // The log has all entries after the last save, and knows that one, too.
        let (index, log) = (self.applied, self.raft.store());
        let term = log.term(index).unwrap_or_default();
        EntryId { term, index }
    }

    /// The last entry whose changes can be in the files of this node. If the nodes have not agreed on that one, no change of it was made.
    #[must_use]
    pub fn last_change(&self) -> EntryId {
        let fits_at = self.raft.store().state().fits_at;
        self.last_applied().max(fits_at).max(self.had)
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

    /// Another number whenever the files of this node are replaced by those of another one, or turn out to be damaged. It changes before the
    /// first file is removed. So whoever reads all files knows from it whether they were good all the time, as far as this node knows.
    #[must_use]
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Whether this node must not lead.
    fn cannot_lead(&self) -> bool {
        self.yields > 0 || self.has_no_log() || !self.counts()
    }

    /// Whether this node has forgotten its log, because it gets all files of another one.
    fn has_no_log(&self) -> bool {
        self.copy.as_ref().is_some_and(|copy| !copy.keeps_log)
    }

    /// Whether something in the files of this node is damaged, as far as it knows, or not all of them are there.
    fn is_damaged(&self) -> bool {
        self.condition != Condition::Good
    }

    /// What this node says about itself to the one that leads.
    fn ability(&self) -> Ability {
        if self.copy.is_some() {
            Ability::GetsFiles
        } else if self.needs_files() {
            Ability::NeedsFiles
        } else if self.condition == Condition::InRepair {
            Ability::InRepair
        } else if self.is_damaged() {
            Ability::Damaged
        } else if self.cannot_lead() {
            Ability::NotNow
        } else {
            Ability::Able
        }
    }

    /// Another [`TICK`] is over.
    ///
    /// # Errors
    /// An error of the disk. The node has to stop then.
    pub fn tick(&mut self) -> Result<(), NodeError> {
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
        self.was_up_to_date |= self.is_up_to_date();
        self.check_files();
        self.check_followers();
        self.look_for_another_leader()?;
        self.offer_files();
        Ok(())
    }

    /// Decides which other nodes can have all files of this one now if they lack entries that are not in the log any more.
    ///
    /// Damaged files are of no use to anybody. So all have to wait until the broker has started with them. After that, those have to wait
    /// whose old files could still be [needed](Node::have_enough_files).
    ///
    /// But the broker can only start, and go on, if enough nodes agree on what it changes. If they do not agree on anything for some time,
    /// probably so many of them need all files that it does not work without these. If this node knows that something in its own is damaged,
    /// it waits longer for that, because another one with good files may come back.
    fn check_files(&mut self) {
        let is_known = self.lead.is_none() && self.is_damaged();
        let patience = if is_known {
            SEARCH_TICKS
        } else {
            ELECTION_TICKS as u64
        };
        let is_going_on = |search: &Search| !self.is_search_over(search);
        let gets_files = |(id, member): (&u64, &Member)| match &self.lead {
            _ if self.needs_files() => false,
            Some(lead) if lead.search.as_ref().is_some_and(is_going_on) => false,
            _ if self.waits >= patience => true,
            Some(lead) if lead.has_started => {
                let report = self.reports.get(id);
                let has_none = report.is_some_and(|report| !report.ability.has_files());
                !member.counts || has_none || self.have_enough_files(*id, true).is_some()
            }
            _ => false,
        };
        let members = self
            .members()
            .nodes
            .iter()
            .filter(|member| gets_files(*member));
        let nodes = members.map(|(id, _)| *id).collect();
        self.raft.mut_store().set_gets_files(nodes);
    }

    /// Whether enough nodes still have files if the node `without` removes its own ones to get those of this one, which leads.
    ///
    /// This node can be gone in the middle of that. Then the others have to be able to go on without it. So there must be a node with files
    /// in every majority. Something in these can be damaged, because that is still better than nothing.
    ///
    /// Returns the last entry that enough of them have, at least. The node without files has to have all entries after that, because one of
    /// the others may lack some of them. If a node has not said lately whether it has files, `if_silent` counts.
    fn have_enough_files(&self, without: u64, if_silent: bool) -> Option<u64> {
        let members = self.members().nodes.iter();
        let counting = members.filter(|(_, member)| member.counts);
        let needed = counting.clone().count().div_ceil(2);
        let prs = self.raft.raft.prs();
        let has_files = |id: u64| {
            let is_here = self.silence_of(id) < ELECTION_TICKS as u64;
            match self.reports.get(&id) {
                Some(report) if is_here || !report.ability.has_files() => {
                    report.ability.has_files()
                }
                _ => if_silent,
            }
        };
        let last = |(id, _): (&u64, &Member)| {
            let other = prs.get(*id).filter(|_| ![self.id, without].contains(id))?;
            let gets_files = other.state == ProgressState::Snapshot || self.offered == Some(*id);
            (has_files(*id) && !gets_files).then_some(other.matched)
        };
        let mut all: Vec<u64> = counting.filter_map(last).chain([self.applied]).collect();
        all.sort_unstable_by_key(|last| Reverse(*last));
        all.get(needed - 1).copied()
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
        match kind {
            // It cannot take over.
            MessageType::MsgTimeoutNow if self.cannot_lead() => return,
            // It has nothing that these entries could come after.
            MessageType::MsgAppend if self.has_no_log() => return,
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
        if is_from_leader && index > 0 {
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
    /// Most nodes that take them forget all their entries, too. That needs a reason, because they have promised to keep them. All nodes have
    /// agreed on the entry `last` of the offer, so a majority has it, and all entries before it. If this node is not one of them, nobody
    /// counts on what it has. But if it has that entry, it must not forget anything, because the majority could be one that needs this node.
    /// Then it does not take the files, because the leader only does not know that it has everything. Or its own ones are damaged, and the
    /// leader has [found out](Node::have_enough_files) that nobody needs them. Then it keeps its entries while it gets the others, and also
    /// votes.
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
        let keeps_log = last.index < log.committed || log.match_term(last.index, last.term);
        let start = log.store.state().start.index;
        // It is 0 if Raft has made the offer. That does not know that something is damaged.
        let others_have = offer.index;
        let (has_files, has_good_ones) = (!self.needs_files(), !self.is_damaged());
        if keeps_log && has_files && (has_good_ones || others_have == 0) {
            self.step(offer);
            return Ok(Answer::HasThem);
        }
        if keeps_log && has_files && others_have < start {
            // They have changes that one of the others lacks, and nobody has the entries for that any more if the leader is gone.
            return Ok(Answer::Refuses("another node may still need its files"));
        }
        if keeps_log && last.index < start {
            return Ok(Answer::Refuses(
                "this node does not have all entries after them any more",
            ));
        }
        if !keeps_log && last.index == log.committed {
            return does_not_fit;
        }
        let Some(members) = Members::from_bytes(&offer.get_snapshot().data) else {
            return does_not_fit;
        };
        if keeps_log {
            // It may not know yet that all nodes have agreed on that entry.
            self.step(offer);
            self.raft.mut_store().set_needs_files()?;
            self.files_are_others();
        } else {
            let mut hard_state = raft.hard_state();
            if offer.term > hard_state.term {
                (hard_state.term, hard_state.vote) = (offer.term, INVALID_ID);
            }
            self.restart(State {
                hard_state,
                members: self.members().clone(),
                needs_files: true,
                ..State::default()
            })?;
        }
        self.copy = Some(Copy {
            last,
            members,
            keeps_log,
        });
        Ok(Answer::Takes)
    }

    /// The copy that this node was getting has ended. If it is complete, all files are there and on the disk, and have changes of the entries
    /// up to `last_change`. This node goes on after them. Otherwise, it has no files, and needs another offer.
    ///
    /// # Errors
    /// An error of the disk. The node has to stop then.
    pub fn end_copy(&mut self, last_change: Option<EntryId>) -> Result<(), NodeError> {
        let (Some(copy), Some(fits_at)) = (self.copy.take(), last_change) else {
            return Ok(());
        };
        // It may have heard of a newer list since.
        let is_newer = copy.members.since > self.members().since;
        if copy.keeps_log {
            let log = self.raft.mut_store();
            if is_newer {
                log.set_members(copy.members)?;
            }
            log.set_files(copy.last.index, fits_at)?;
            return self.begin_again();
        }
        let members = if is_newer {
            copy.members
        } else {
            self.members().clone()
        };
        self.restart(State {
            hard_state: self.raft.raft.hard_state(),
            members,
            start: copy.last,
            fits_at,
            ..State::default()
        })
    }

    /// The copy that this node has sent to another one has ended. If that one does not have all files now, it gets another offer.
    pub fn copy_was_sent(&mut self, to: u64, is_complete: bool) {
        self.offered = self.offered.filter(|id| *id != to);
        // What that node has said about itself before does not count any more. It will soon say something new.
        if is_complete {
            self.reports.remove(&to);
            if self.is_damaged() {
                self.got_damaged.insert(to);
            }
        } else if let Some(report) = self.reports.get_mut(&to) {
            report.ability = Ability::GetsFiles;
        }
        let status = if is_complete {
            SnapshotStatus::Finish
        } else {
            SnapshotStatus::Failure
        };
        self.raft.report_snapshot(to, status);
    }

    /// Raft begins anew with this `state`. No entry that this node had before counts any more.
    fn restart(&mut self, state: State) -> Result<(), NodeError> {
        self.raft.mut_store().restart(state)?;
        self.begin_again()
    }

    /// Raft begins anew with what is in the log now, as at the start of the node.
    fn begin_again(&mut self) -> Result<(), NodeError> {
        self.raft = start_raft(self.id, open_log(&self.raft_dir, &self.clock)?)?;
        self.applied = self.raft.store().state().saved;
        self.goal = None;
        self.files_are_others();
        self.check_lead();
        Ok(())
    }

    /// The files of this node are replaced by those of another one, or were.
    fn files_are_others(&mut self) {
        self.applier = Applier::new(self.files.clone());
        self.had = EntryId::default();
        self.unsaved_bytes = 0;
        self.is_saving = false;
        self.condition = Condition::at_first(self.needs_files());
        self.was_up_to_date = false;
        self.life += 1;
        self.version += 1;
    }

    /// Nobody should get the files of this node as they are now. This is about the offers that have not gone out yet. The copies that have
    /// begun already end, because the [version](Node::version) is another one.
    fn take_back_offers(&mut self) {
        if self.offer.take().is_some() {
            self.offered = None;
        }
        let messages = std::mem::take(&mut self.raft.raft.msgs);
        let is_offer = |message: &Message| message.get_msg_type() == MessageType::MsgSnapshot;
        let (offers, others): (Vec<_>, _) = messages.into_iter().partition(is_offer);
        self.raft.raft.msgs = others;
        for offer in offers {
            // Raft makes another one later.
            let status = SnapshotStatus::Failure;
            self.raft.report_snapshot(offer.to, status);
        }
    }

    /// Offers all files of this node to one whose own ones are damaged, if the broker has started with them here. Raft does not know that it
    /// needs them. This is done for one after the other, and only if [enough others have files](Node::have_enough_files) meanwhile.
    fn offer_files(&mut self) {
        let lead = self.lead.as_ref().filter(|lead| lead.has_started);
        let Some(lead) = lead.filter(|_| self.offered.is_none()) else {
            return;
        };
        let raft = &self.raft.raft;
        let start = raft.raft_log.store.state().start.index;
        let next = self.reports.iter().filter_map(|(id, report)| {
            let is_ready = raft.prs().get(*id)?.state != ProgressState::Snapshot;
            let others_have = match report.ability {
                Ability::Damaged => {
                    let last = self.have_enough_files(*id, false)?;
                    // One of the others lacks entries that are not even here any more. So it needs all files first.
                    Some(last).filter(|last| *last >= start)?
                }
                // It has none that it could lose.
                Ability::NeedsFiles => self.applied,
                _ => return None,
            };
            let ability = Reverse(report.ability.as_number());
            is_ready.then_some((self.offers.get(id), ability, *id, others_have))
        });
        let Some((_, _, id, others_have)) = next.min() else {
            return;
        };
        let Some(files) = raft.raft_log.store.offer() else {
            return;
        };
        let mut offer = Message::default();
        offer.set_msg_type(MessageType::MsgSnapshot);
        (offer.from, offer.to, offer.term) = (self.id, id, lead.term);
        // Raft does not use this here, see `take_offer`.
        offer.index = others_have;
        offer.set_snapshot(files);
        self.offer = Some(offer);
        self.offered = Some(id);
        self.offers.insert(id, self.ticks);
        self.check_files();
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
    /// The members that are left have to go on alone from then on. So most of those that count must have files and nearly everything before
    /// that, and must have the new list on their disks after that: this node can fail in the next moment.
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
        // Damaged files are better than none. The node may only get good ones when the other one is removed.
        let has_all = |other: u64| {
            let report = self.reports.get(&other);
            let has_files = report.is_some_and(|report| report.ability.has_files());
            has_files && self.followers.get(&other).is_some_and(|it| it.is_near)
        };
        if let Err(others) = self.most_without(id, has_all) {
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
        self.offers.clear();
        let is_there = |id: &u64| {
            let old = self.members().nodes.get(id).map(|member| member.data);
            old == members.nodes.get(id).map(|member| member.data)
        };
        self.offered = self.offered.filter(is_there);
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
        if let Some((next, _)) = self.next_leader() {
            self.raft.transfer_leader(next);
        }
    }

    /// Whether another node lacks entries that are not even here any more, as far as this one knows. It has to get all files before it can
    /// lead.
    fn is_too_far_behind(&self, id: u64) -> bool {
        let raft = &self.raft.raft;
        let start = raft.raft_log.store.state().start.index;
        let other = raft.prs().get(id);
        other.is_some_and(|other| other.next_idx <= start)
    }

    /// If this node leads: which other one should do that when this one cannot, and what that one has said about itself.
    fn next_leader(&self) -> Option<(u64, Ability)> {
        let raft = &self.raft.raft;
        let members = &self.members().nodes;
        let can_lead = |id: &u64| members.get(id).is_some_and(|member| member.counts);
        let others = raft.prs().iter();
        let others = others.filter(|(id, _)| **id != raft.id && can_lead(id));
        let ability = |id: &u64| {
            let report = self.reports.get(id);
            report.map_or(Ability::Able, |report| report.ability)
        };
        // The others may be gone. Raft also knows who has answered lately, but forgets it at every election timeout.
        let is_here = |id: &u64| {
            let at = self.heard.get(id);
            at.is_some_and(|at| self.ticks - at < ELECTION_TICKS as u64)
        };
        let next = others.max_by_key(|(id, other)| {
            let least = Reverse(ability(id).as_number());
            (
                is_here(id),
                !self.is_too_far_behind(**id),
                least,
                other.matched,
            )
        });
        let (id, _) = next.filter(|_| raft.state == StateRole::Leader)?;
        Some((*id, ability(id)))
    }

    /// The broker that this node has started in `term` is ready.
    pub fn broker_has_started(&mut self, term: u64) {
        if let Some(lead) = self.lead.as_mut().filter(|lead| lead.term == term) {
            lead.has_started = true;
            // If it had to give something up, that is gone everywhere. So no other node has better files now.
            self.condition = Condition::Good;
            // The others should know it soon, see `asked`.
            self.raft.ping();
            self.check_files();
        }
    }

    /// The broker cannot start here in `term`, or had to end, because the files of this node are damaged. They had to be whole, see
    /// [`Role::Leads`].
    ///
    /// Everything that was confirmed is still there on other nodes. So another one has to lead, if there is one that can. Meanwhile, somebody
    /// repairs the files, see [`Node::files_were_checked`]. Only if that does not work, and nobody else is left, the broker here gives up
    /// what is damaged: this makes the same changes in the files of all nodes.
    pub fn files_are_damaged(&mut self, term: u64) {
        // They could be other ones by now. Or somebody is repairing them already, and does not have to begin again.
        if self.led == (term, self.life) && self.condition != Condition::InRepair {
            self.condition = if self.needs_files() {
                Condition::Damaged
            } else {
                Condition::InRepair
            };
            self.version += 1;
            self.take_back_offers();
        }
        if let Some(lead) = self.lead.as_mut().filter(|lead| lead.term == term) {
            lead.search = Some(Search {
                since: self.ticks,
                entries: BTreeMap::new(),
                moved_at: self.ticks,
            });
            lead.has_started = false;
            self.check_files();
            // The others answer at once, and say whether they can lead.
            self.raft.ping();
        }
    }

    /// Puts the `good` bytes of another node into a file of this one, see [`Applier::repair`]. If the files have another
    /// [version](Node::version) by now, this does nothing. Returns whether the good bytes are there.
    ///
    /// # Errors
    /// An error of the disk. This node can go on, because what is in this place was damaged before.
    pub fn repair(
        &mut self,
        version: u64,
        path: &str,
        part: &Part,
        good: &[u8],
    ) -> io::Result<bool> {
        if version != self.version {
            return Ok(false);
        }
        let is_done = self.applier.repair(path, part, good)?;
        // They get to the disk with the next save.
        self.unsaved_bytes += good.len() as u64;
        Ok(is_done)
    }

    /// Somebody has read all files with this [version](Node::version), and tried to get good bytes from the others for what was damaged.
    ///
    /// If this node knew that something is damaged, and nothing was repaired, its broker has found something that nobody else sees. Then
    /// only all files of another node help. Returns whether the files were damaged, and are good now.
    pub fn files_were_checked(&mut self, version: u64, result: Checked) -> bool {
        if version != self.version {
            return false;
        }
        let was_damaged = self.is_damaged();
        // If this node leads, its broker has no trouble with a file that is missing. So it goes on.
        let needs_all = result == Checked::NeedsAll && self.lead.is_none();
        let is_good = result == Checked::Repaired || !(was_damaged || needs_all);
        self.condition = Condition::at_first(!is_good);
        was_damaged && is_good
    }

    /// The other nodes that count, without those that were asked too often to lead.
    fn others_that_may_lead(&self) -> impl Iterator<Item = u64> + '_ {
        let has_failed = |id: &u64| {
            let asked = self.asked.get(id);
            asked.is_some_and(|it| it.count >= MOST_ASKED && self.ticks - it.at < FAILED_TICKS)
        };
        let members = self.members().nodes.iter();
        let others = members.filter(|(id, member)| **id != self.id && member.counts);
        others.map(|(id, _)| *id).filter(move |id| !has_failed(id))
    }

    /// What another node has said about itself in the tick `since` or later. If it has got damaged files from this one, it does not know that.
    fn ability_of(&self, id: u64, since: u64) -> Option<Ability> {
        let report = self.reports.get(&id).filter(|report| report.at >= since);
        let is_wrong = |it: Ability| it == Ability::Able && self.got_damaged.contains(&id);
        report.map(|report| match report.ability {
            it if is_wrong(it) => Ability::Damaged,
            it => it,
        })
    }

    /// Whether it makes no sense any more to look for another node that can lead.
    fn is_search_over(&self, search: &Search) -> bool {
        let is_no_help = |id: u64| {
            let has_bad_files = [Ability::Damaged, Ability::NeedsFiles];
            let ability = self.ability_of(id, search.since);
            ability.is_some_and(|it| has_bad_files.contains(&it)) || self.is_too_far_behind(id)
        };
        // Each repair ends, and then the node says something else.
        let is_in_repair = |id: u64| {
            let is_here = self.silence_of(id) < ELECTION_TICKS as u64;
            is_here && self.ability_of(id, search.since) == Some(Ability::InRepair)
        };
        if !self.is_damaged() {
            return true;
        }
        if self.condition == Condition::InRepair || self.others_that_may_lead().any(is_in_repair) {
            return false;
        }
        let is_too_long = self.ticks - search.moved_at >= SEARCH_TICKS;
        is_too_long || self.others_that_may_lead().all(is_no_help)
    }

    /// Each of the other nodes with good files, and how many entries it has. While this node looks for one that can lead, there are no new
    /// ones. So this can only grow until they have all of them.
    fn entries_of_good_nodes(&self, since: u64) -> impl Iterator<Item = (u64, u64)> + '_ {
        let others = self.others_that_may_lead();
        let others = others.filter(move |id| self.ability_of(*id, since) == Some(Ability::Able));
        let prs = self.raft.raft.prs();
        others.filter_map(|id| Some((id, prs.get(id)?.matched)))
    }

    /// Looks for another node that can lead, if this one leads and has damaged files. If there is none, the broker starts here when they are
    /// repaired. If that does not work, it has to do with them what it can. If this node has no files at all, another one with damaged files
    /// has to do that.
    fn look_for_another_leader(&mut self) -> Result<(), NodeError> {
        let raft = &self.raft.raft;
        if raft.lead_transferee.is_some() {
            // Raft waits some ticks for it.
            return Ok(());
        }
        let Some(lead) = &self.lead else {
            // Perhaps the nodes can only agree on something when another one has got all files, and this one cannot give it any.
            let is_stuck = self.needs_files() && self.waits >= ELECTION_TICKS as u64;
            let next = self.next_leader().filter(|_| is_stuck);
            if let Some((next, _)) = next.filter(|(_, ability)| ability.has_files()) {
                self.raft.transfer_leader(next);
            }
            return Ok(());
        };
        let (Some(mut search), has_files) = (lead.search.clone(), lead.files.is_some()) else {
            return Ok(());
        };
        let (now, last_entry) = (self.ticks, raft.raft_log.last_index());
        for (id, entries) in self.entries_of_good_nodes(search.since) {
            let most = search.entries.entry(id).or_default();
            if entries > *most {
                (*most, search.moved_at) = (entries, now);
            }
        }
        let is_over = self.is_search_over(&search);
        // If one of them does not do it, the next one has its turn. Raft would only wait a moment until it has all entries.
        let next = self
            .others_that_may_lead()
            .filter_map(|id| {
                let is_wanted = |it: &Ability| match it {
                    Ability::Able => true,
                    Ability::Damaged => is_over && !has_files,
                    _ => false,
                };
                let ability = self.ability_of(id, search.since).filter(is_wanted)?;
                let has_all = raft.prs().get(id)?.matched >= last_entry;
                let asked = self.asked.get(&id).map(|asked| asked.at);
                has_all.then_some((ability.as_number(), asked, id))
            })
            .min();
        // The broker that has found the damage may have changed something before that. Then the new one has to wait for it.
        if next.is_none() && is_over && has_files && self.applied == last_entry {
            let is_good = !self.is_damaged();
            if is_good {
                tracing::info!("the files of this node are repaired, so the broker starts again");
            } else {
                tracing::error!(
                    "files of this node are damaged, but no other node can lead, so the broker goes on with what there is"
                );
            }
            let term = lead.term;
            let files = Some(self.files_of_a_broker(term, is_good)?);
            self.lead = Some(Lead {
                term,
                files,
                has_started: false,
                search: None,
            });
            return Ok(());
        }
        let (since, moved_at) = (search.since, search.moved_at);
        if let Some(lead) = &mut self.lead {
            lead.search = Some(search);
        }
        let Some((_, _, next)) = next else {
            // Once is enough for each of these.
            if !is_over && now - since == SEARCH_TICKS {
                tracing::warn!(
                    "no node has good files and all changes yet, so nobody serves the clients until one of them has"
                );
            }
            if !has_files && now - moved_at == SEARCH_TICKS {
                tracing::error!(
                    "no node that is there has files, so nobody serves the clients until another one comes back"
                );
            }
            return Ok(());
        };
        tracing::warn!(
            node = next,
            "this node has no good files, so it asks another one to lead"
        );
        let last = self.asked.get(&next);
        let last = last.filter(|asked| now - asked.at < FAILED_TICKS);
        let count = last.map_or(0, |asked| asked.count) + 1;
        self.asked.insert(next, Asked { at: now, count });
        self.raft.transfer_leader(next);
        Ok(())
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
            if let Some(files) = self.lead.take().and_then(|lead| lead.files) {
                files.close();
            }
            self.check_files();
        }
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
        if let Some(offer) = self.offer.take() {
            send(offer);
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
        let ability = self.ability();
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
            if !self.needs_files() {
                self.unsaved_bytes += bytes_of(&entry) as u64;
            }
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
        if self.needs_files() {
            // The files are about to be replaced. If the new ones lack this change, it is made then.
            return Ok(());
        }
        let created = self.applier.apply(&entry.data).map_err(NodeError::Files)?;
        let lead = self.lead.as_ref().filter(|_| is_ours);
        if let Some(files) = lead.and_then(|lead| lead.files.as_ref()) {
            files.applied(created);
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

    /// The files for a broker that starts in `term`. It changes the files of all nodes.
    fn files_of_a_broker(
        &self,
        term: u64,
        must_be_whole: bool,
    ) -> Result<ReplicatedFs<F>, NodeError> {
        let propose = Arc::clone(&self.propose);
        let files = ReplicatedFs::new(self.files.clone(), move |entry| propose(term, entry));
        Ok(files.map_err(NodeError::Files)?.with_copies(must_be_whole))
    }

    fn start_broker(&mut self, term: u64) -> Result<(), NodeError> {
        let mut members = self.members().nodes.iter();
        let has_others = members.any(|(id, member)| *id != self.id && member.counts);
        let mut files = None;
        if !self.needs_files() {
            files = Some(self.files_of_a_broker(term, has_others)?);
        }
        let must_search = files.is_none() || (self.is_damaged() && has_others);
        self.lead = Some(Lead {
            term,
            files,
            has_started: false,
            search: None,
        });
        self.led = (term, self.life);
        self.leads_since = self.ticks;
        self.waits = 0;
        // They can have got other ones since.
        self.got_damaged.clear();
        self.check_files();
        if must_search {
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
    Ok(log.restart(State {
        hard_state,
        members: members.clone(),
        start: EntryId { index: 1, term: 1 },
        ..State::default()
    })?)
}

/// Starts Raft with what is in the `log`.
fn start_raft<F: Filesystem, C: Clock>(
    id: u64,
    log: RaftLog<F, C>,
) -> Result<RawNode<RaftLog<F, C>>, NodeError> {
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
        if let Some(files) = self.lead.take().and_then(|lead| lead.files) {
            files.close();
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

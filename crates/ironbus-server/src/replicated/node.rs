// SPDX-License-Identifier: MIT OR Apache-2.0
//! One node of a cluster.
//!
//! It agrees with the others on the entries, and makes their changes in its own files. If it leads, the broker runs here, and the
//! entries come from its [`ReplicatedFs`].
//!
//! Nothing here waits, except for the disk. Whoever owns a [`Node`] gives it what comes from the other nodes and from the broker, tells
//! it about each [`TICK`] that is over, and calls [`Node::work`] after that, until there is nothing left to do.

use std::fmt;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use ironbus_core::clock::Clock;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::replicated::{check_entry, Applier, ReplicatedFs};
use raft::eraftpb::{ConfState, Entry, EntryType, Message, MessageType};
use raft::{Config, RawNode, StateRole, INVALID_ID};
use slog::{o, Discard, Logger};

use super::raft_log::{RaftLog, RaftLogConfig, RaftLogError};

/// The unit of time for [`Node::tick`].
pub const TICK: Duration = Duration::from_millis(100);

/// How many ticks are between two signs of life of the leader.
const HEARTBEAT_TICKS: usize = 3;

/// If the leader is silent for this many ticks, another node wants to lead. A leader that has heard nothing from a majority for so
/// long stops leading. A disk that takes long for a sync must not be the reason for that.
const ELECTION_TICKS: usize = 20;

/// How many bytes of entries a message has at most, unless there is only one entry in it.
const MESSAGE_BYTES: u64 = 512 << 10;

/// How many messages with entries can be on their way to another node.
const MESSAGES_ON_THEIR_WAY: usize = 32;

/// How many bytes of entries are applied at a time. In between, the node can answer the others. In tests, they are few, so that there
/// is something in between.
const APPLY_BYTES: u64 = if cfg!(test) { 200 } else { 4 << 20 };

/// The directory of the files that all nodes have.
pub const FILES_DIR: &str = "files";
/// The directory of the log of Raft, which each node has for itself.
pub const RAFT_DIR: &str = "raft";

/// Why a node cannot go on. It must not take part in the cluster any more then, not even for one message.
#[derive(Debug)]
pub enum NodeError {
    /// The log of Raft cannot be used.
    Log(RaftLogError),
    /// The changes of an entry cannot be made in the files.
    Files(io::Error),
    /// Raft has found something that does not fit.
    Raft(raft::Error),
}

impl fmt::Display for NodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NodeError::Log(error) => error.fmt(f),
            NodeError::Files(error) => write!(f, "cannot change the files of this node: {error}"),
            NodeError::Raft(error) => write!(f, "Raft: {error}"),
        }
    }
}

impl std::error::Error for NodeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            NodeError::Log(error) => Some(error),
            NodeError::Files(error) => Some(error),
            NodeError::Raft(error) => Some(error),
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
    Leads(u64, ReplicatedFs<F>),
    /// It has the files of the node with this number, or of nobody at the moment.
    Follows(Option<u64>),
}

/// Takes the entries of the broker in a term, see [`Node::propose`]. It must not wait for anything.
type Propose = Arc<dyn Fn(u64, Vec<u8>) + Send + Sync>;

/// One node of a cluster, see the [module](self).
pub struct Node<F: Filesystem + Clone, C: Clock + Clone> {
    raft: RawNode<RaftLog<F, C>>,
    files: F,
    applier: Applier<F>,
    propose: Propose,
    /// The files of the broker that runs here, and the term in which it was started.
    broker: Option<(u64, ReplicatedFs<F>)>,
}

impl<F: Filesystem + Clone, C: Clock + Clone> Node<F, C> {
    /// Opens the node `id`, which has its files in `dir`. At its first start, the cluster has these `members`.
    ///
    /// `propose` gets the entries of the broker, and the term. They have to come back to [`Node::propose`], in the same order.
    ///
    /// # Errors
    /// If the files cannot be read, or if this node has forgotten something that it has promised to the others.
    pub fn open(
        id: u64,
        dir: &F,
        clock: C,
        members: &[u64],
        propose: impl Fn(u64, Vec<u8>) + Send + Sync + 'static,
    ) -> Result<Node<F, C>, NodeError> {
        let files = dir.subdir(FILES_DIR).map_err(NodeError::Files)?;
        let raft_dir = dir.subdir(RAFT_DIR).map_err(NodeError::Files)?;
        let mut log = RaftLog::open(raft_dir, clock, RaftLogConfig::default())?;
        if log.is_new() {
            log.set_members(ConfState::from((members.to_vec(), Vec::new())))?;
            log.sync()?;
        }
        let config = Config {
            id,
            election_tick: ELECTION_TICKS,
            heartbeat_tick: HEARTBEAT_TICKS,
            // The changes of all entries after that one may be missing in the files.
            applied: log.state().start.index,
            max_size_per_msg: MESSAGE_BYTES,
            max_inflight_msgs: MESSAGES_ON_THEIR_WAY,
            max_committed_size_per_ready: APPLY_BYTES,
            check_quorum: true,
            pre_vote: true,
            ..Config::default()
        };
        let raft = RawNode::new(&config, log, &Logger::root(Discard, o!()))?;
        Ok(Node {
            raft,
            applier: Applier::new(files.clone()),
            files,
            propose: Arc::new(propose),
            broker: None,
        })
    }

    /// What this node does now.
    #[must_use]
    pub fn role(&self) -> Role<F> {
        match &self.broker {
            Some((term, files)) => Role::Leads(*term, files.clone()),
            // If this node leads, but cannot run the broker yet, nobody does.
            None => Role::Follows(
                Some(self.raft.raft.leader_id)
                    .filter(|leader| ![INVALID_ID, self.raft.raft.id].contains(leader)),
            ),
        }
    }

    /// Another [`TICK`] is over.
    pub fn tick(&mut self) {
        self.raft.tick();
        self.check_lead();
    }

    /// Takes a message from another node. If it is damaged, that is as if it had not arrived.
    pub fn receive(&mut self, message: Message) {
        if let Err(error) = check(&message) {
            let from = message.from;
            tracing::warn!(from, %error, "dropped a message from another node");
            return;
        }
        // Messages that do not fit are nothing special, for example those that come too late.
        if let Err(error) = self.raft.step(message) {
            tracing::debug!(%error, "Raft does not take a message");
        }
        self.check_lead();
    }

    /// A message to this node did not arrive.
    pub fn is_unreachable(&mut self, id: u64) {
        self.raft.report_unreachable(id);
    }

    /// Takes an entry from the broker that was started here in `term`. If that one does not run any more, the entry is dropped.
    pub fn propose(&mut self, term: u64, entry: Vec<u8>) {
        if self.broker.as_ref().map(|(term, _)| *term) != Some(term) {
            return;
        }
        if let Err(error) = self.raft.propose(Vec::new(), entry) {
            tracing::warn!(%error, "Raft does not take the changes of the broker");
            // The next entry needs this one. So this broker cannot go on.
            self.stop_leading();
        }
    }

    /// This node does not want to lead any more, for example because its broker cannot start. Another one can.
    pub fn stop_leading(&mut self) {
        if self.raft.raft.state == StateRole::Leader {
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
            .broker
            .as_ref()
            .is_some_and(|(term, _)| !is_leading(*term))
        {
            if let Some((_, files)) = self.broker.take() {
                files.close();
            }
        }
    }

    /// Does the next part of what there is to do, and gives `send` the messages to other nodes. Returns whether there is more.
    ///
    /// # Errors
    /// An error of the disk, or something that must not happen. The node has to stop then.
    pub fn work(&mut self, send: &mut dyn FnMut(Message)) -> Result<bool, NodeError> {
        if !self.raft.has_ready() {
            return Ok(false);
        }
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
            let (is_ours, is_change) = {
                let raft = &self.raft.raft;
                let is_ours = raft.state == StateRole::Leader && raft.term == entry.term;
                (is_ours, entry.get_entry_type() == EntryType::EntryNormal)
            };
            if !is_change {
                continue;
            }
            if entry.data.is_empty() {
                // This is the first entry of its leader. The files have all changes of the earlier ones now.
                if is_ours {
                    self.start_broker(entry.term)?;
                }
                continue;
            }
            let created = self.applier.apply(&entry.data).map_err(NodeError::Files)?;
            if let Some((_, files)) = self.broker.as_ref().filter(|_| is_ours) {
                files.applied(created);
            }
        }
        Ok(())
    }

    fn start_broker(&mut self, term: u64) -> Result<(), NodeError> {
        let propose = Arc::clone(&self.propose);
        let files = ReplicatedFs::new(self.files.clone(), move |entry| propose(term, entry));
        self.broker = Some((term, files.map_err(NodeError::Files)?));
        Ok(())
    }
}

impl<F: Filesystem + Clone, C: Clock + Clone> Drop for Node<F, C> {
    fn drop(&mut self) {
        // Nobody would answer the broker any more.
        if let Some((_, files)) = self.broker.take() {
            files.close();
        }
    }
}

/// Whether a message is one that the nodes send each other, and not damaged.
fn check(message: &Message) -> io::Result<()> {
    use MessageType::{
        MsgAppend, MsgAppendResponse, MsgHeartbeat, MsgHeartbeatResponse, MsgRequestPreVote,
        MsgRequestPreVoteResponse, MsgRequestVote, MsgRequestVoteResponse,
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

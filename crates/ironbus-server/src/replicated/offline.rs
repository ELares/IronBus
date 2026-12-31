// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a node has on its disk, for somebody who looks at it while the node does not run.
//!
//! A node makes the changes of its log in its files, but only now and then it waits until they are safe there ([`super::node`]). So after a
//! crash, the files can lack some of them, or have only a part. The next start makes them again. Here, that happens only in memory.

use std::fmt;
use std::io;

use ironbus_storage::fs::Filesystem;
use ironbus_storage::replicated::{Applier, Overlay};
use raft::eraftpb::EntryType;

use super::identity::{read_card, Card};
use super::node::{open_log, FILES_DIR, RAFT_DIR};
use super::raft_log::{EntryId, RaftLogError};
use crate::clock::SystemClock;

/// How many bytes of the log are read at a time.
const READ_BYTES: u64 = 4 << 20;

/// What a node has.
pub struct Found<F: Filesystem> {
    /// Its files, with all changes from its log.
    pub files: Overlay<F>,
    /// The last entry of its log. `None` if it has none yet, because its files come from a [`restore`](super::restore), and it was never
    /// started.
    ///
    /// The log with the highest term is the newest one, and among several of those, the one with the highest index. The nodes go by that,
    /// too, when they elect a leader: the newest log of a majority has everything that was confirmed. With fewer of them, nobody can be
    /// sure, but it is still the best one.
    pub last: Option<EntryId>,
}

/// Why nobody can say what a node has.
#[derive(Debug)]
pub enum FilesError {
    /// The log is damaged, or it cannot be read.
    Log(RaftLogError),
    /// The files cannot be read, or an entry of the log does not fit them.
    Files(io::Error),
    /// Not all files are there, or they are from different moments, and the log does not have all changes that belong to them. See
    /// [`State::needs_files`](super::raft_log::State::needs_files) and [`State::fits_at`](super::raft_log::State::fits_at).
    Incomplete,
    /// There are files, but not the log that belongs to them.
    LogIsGone,
    /// There are no files yet.
    Nothing,
}

impl fmt::Display for FilesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FilesError::Log(error) => error.fmt(f),
            FilesError::Files(error) => write!(f, "cannot read the files of this node: {error}"),
            FilesError::Incomplete => f.write_str(
                "this node was getting all files of another one when it ended, and does not have everything yet that belongs to them. \
                 Start it again, or use another node",
            ),
            FilesError::LogIsGone => write!(
                f,
                "the log of this node in {RAFT_DIR} is gone, so nobody knows what its files lack. Use another node"
            ),
            FilesError::Nothing => f.write_str("this node has got nothing from its cluster yet"),
        }
    }
}

impl std::error::Error for FilesError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            FilesError::Log(error) => Some(error),
            FilesError::Files(error) => Some(error),
            FilesError::Incomplete | FilesError::LogIsGone | FilesError::Nothing => None,
        }
    }
}

/// Reads what the node with the data directory `dir` has. It must not run. Nothing on the disk changes, and the changes that are only in the
/// log take memory.
///
/// All entries of the log count, also the last ones, although this node may not know yet whether the others have agreed on them. If they have
/// not, nobody has got a confirmation for them. So this is what a broker would find that has crashed a moment later.
///
/// # Errors
/// If something of it is damaged or incomplete, or if there is nothing yet, or an error of the disk.
pub fn find<F: Filesystem + Clone>(dir: &F) -> Result<Found<F>, FilesError> {
    let part = |name: &str| {
        let part = dir.existing_subdir(name).map_err(FilesError::Files);
        part.map(Overlay::new)
    };
    let (files, raft) = (part(FILES_DIR)?, part(RAFT_DIR)?);
    // Opening it changes something, for example if a crash has left a part of a record at its end.
    let log = open_log(&raft, &SystemClock::new()).map_err(FilesError::Log)?;
    if !log.completes_files() {
        return Err(FilesError::Incomplete);
    }
    let last = log.last();
    let mut applier = Applier::new(files.clone());
    let (mut next, end) = (log.state().saved + 1, last.index + 1);
    while next < end {
        let entries = log.read_entries(next, end, READ_BYTES);
        for entry in entries.map_err(FilesError::Log)? {
            // The others are about the members, or the first ones of their leaders.
            if entry.get_entry_type() == EntryType::EntryNormal && !entry.data.is_empty() {
                applier.apply(&entry.data).map_err(FilesError::Files)?;
            }
            next = entry.index + 1;
        }
    }
    if is_empty(&files).map_err(FilesError::Files)? {
        return Err(FilesError::Nothing);
    }
    if !log.is_new() {
        let last = Some(last);
        return Ok(Found { files, last });
    }
    let begins = |card: Card| card.members.begin_with_files_of(card.node);
    if read_card(dir).is_some_and(begins) {
        Ok(Found { files, last: None })
    } else {
        Err(FilesError::LogIsGone)
    }
}

/// Whether the data directory `dir` still says which node it belongs to. The node does not start without that, although its files can be
/// good.
pub fn knows_its_node<F: Filesystem>(dir: &F) -> bool {
    read_card(dir).is_some()
}

fn is_empty<F: Filesystem>(dir: &F) -> io::Result<bool> {
    Ok(dir.list()?.is_empty() && dir.list_subdirs()?.is_empty())
}

#[cfg(test)]
mod tests;

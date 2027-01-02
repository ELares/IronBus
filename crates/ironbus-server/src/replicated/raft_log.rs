// SPDX-License-Identifier: MIT OR Apache-2.0
//! The log of Raft on the disk of a node.
//!
//! It is an ordinary [`Log`] in a directory of its own. Each of its records is an entry, or a [`State`], which is all that Raft has
//! to remember apart from the entries. Nothing that was synced is ever overwritten. Instead, later records replace earlier ones: only
//! the last state counts, and an entry takes the place of the one with the same index and of all after that, as Raft wants it when a
//! new leader has other ones. After a [`RaftLog::restart`], no earlier entry counts any more.
//!
//! What a node has synced, it has promised to the others: its votes, and which entries it has. If it forgot some of that, the cluster
//! could lose messages that it has confirmed. A crash takes only what was not synced yet. If more is missing, the disk has damaged
//! it, and then the node must not go on ([`RaftLogError::Damaged`]). To tell one from the other, each record says up to where the log
//! was synced when it was written. So only damage in the records of the very last sync looks like a crash.

use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::sync::OnceLock;

use bytes::Bytes;
use ironbus_core::clock::Clock;
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::fs::Filesystem;
use ironbus_storage::log::{Append, DamagedSegments, Log, LogConfig};
use ironbus_storage::segment::{OwnedRecord, StorageError};
use protobuf::ProtobufEnum as _;
use raft::eraftpb::{ConfState, Entry, EntryType, HardState, Snapshot};
use raft::storage::{GetEntriesContext, RaftState, Storage};
use raft::util::limit_size;
use raft::INVALID_ID;

use super::identity::Members;

/// The first byte of the headers of a record: what it is.
const KIND_ENTRY: u8 = 1;
/// 2 was a state without [`State::saved`], and 3 one without the ids of the members.
const KIND_STATE: u8 = 5;
/// A state, and no entry before it counts. 4 was one without the ids of the members.
const KIND_RESTART: u8 = 6;
/// This is added to the kind of a state with [`State::needs_files`].
const NEEDS_FILES: u8 = 8;
/// This is added to the kind of a state with [`State::fits_at`].
const FITS_AT: u8 = 16;

/// How many bytes of the log are read at a time.
const READ_BYTES: usize = 1 << 20;

/// How much an entry counts, however small it is. That is about what it takes in memory and in the log.
const BYTES_PER_ENTRY: usize = 128;

/// An entry is known by its index and the term of the leader that made it.
///
/// Of two entries, the one with the higher term is the later one, whatever their indexes are. The log of a leader begins with all entries on
/// which the nodes have agreed in earlier terms. So if it does not have one of those terms, they have never agreed on that one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct EntryId {
    /// The term of its leader. This has to be the first field, because of the order.
    pub term: u64,
    /// Its place in the order of all entries. The first one has 1.
    pub index: u64,
}

/// All that Raft has to remember apart from the entries.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct State {
    /// The term, the vote in it, and up to which index the entries are agreed on.
    pub hard_state: HardState,
    /// The members of the cluster.
    pub members: Members,
    /// The last entry that is not in the log any more.
    pub start: EntryId,
    /// The index of the last entry whose changes are safe in the files of the node. Those of the entries after it may be missing after a
    /// crash, so a start makes them again.
    pub saved: u64,
    /// Whether the files of the node are of no use. They were about to be replaced by those of another node, and not all of these have come
    /// yet. So this node needs them again.
    pub needs_files: bool,
    /// The files of the node only fit together when it has made the changes of all entries up to this one, or up to a [later](EntryId) one,
    /// if there is one. They have come from another node, which has changed them while they were copied. No broker starts with them before
    /// that. But whoever looks at them without the others could not know.
    pub fits_at: EntryId,
}

/// Why the log cannot be used.
#[derive(Debug)]
pub enum RaftLogError {
    /// Something that this node has promised to the others is damaged or missing.
    Damaged(String),
    /// Raft wants to store or to drop an entry that does not fit those in the log.
    DoesNotFit {
        /// The index of this entry.
        index: u64,
        /// The index of the first entry in the log.
        first: u64,
        /// The index of the last one.
        last: u64,
    },
    /// The log cannot be read or written.
    Storage(StorageError),
}

impl fmt::Display for RaftLogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RaftLogError::Damaged(what) => write!(f, "the Raft log is damaged: {what}"),
            RaftLogError::DoesNotFit { index, first, last } => write!(
                f,
                "entry {index} does not fit the Raft log, which has the entries from {first} to {last}"
            ),
            RaftLogError::Storage(error) => write!(f, "the Raft log: {error}"),
        }
    }
}

impl std::error::Error for RaftLogError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            RaftLogError::Storage(error) => Some(error),
            _ => None,
        }
    }
}

impl From<StorageError> for RaftLogError {
    fn from(error: StorageError) -> RaftLogError {
        RaftLogError::Storage(error)
    }
}

/// The sizes of a [`RaftLog`].
#[derive(Clone, Copy, Debug)]
pub struct RaftLogConfig {
    /// How large a file gets. Only whole files are deleted.
    pub segment_bytes: u64,
    /// How many bytes of the newest entries stay in memory, too. So nobody has to read them for the followers that keep up.
    pub recent_bytes: usize,
}

impl Default for RaftLogConfig {
    fn default() -> RaftLogConfig {
        RaftLogConfig {
            segment_bytes: 16 << 20,
            recent_bytes: 8 << 20,
        }
    }
}

/// Where an entry is.
#[derive(Clone, Copy, Debug)]
struct Place {
    term: u64,
    offset: Offset,
    /// What the entry counts.
    bytes: u64,
    /// Whether it changes the list of the members.
    changes_members: bool,
}

impl Place {
    fn new(entry: &Entry, offset: Offset) -> Place {
        Place {
            term: entry.term,
            offset,
            bytes: bytes_of(entry) as u64,
            changes_members: entry.get_entry_type() != EntryType::EntryNormal,
        }
    }
}

/// The members as Raft wants to have them.
pub(super) fn conf_state(members: &Members) -> ConfState {
    let of_kind = |counts: bool| {
        let nodes = members.nodes.iter();
        let nodes = nodes.filter(move |(_, member)| member.counts == counts);
        nodes.map(|(node, _)| *node).collect::<Vec<_>>()
    };
    ConfState::from((of_kind(true), of_kind(false)))
}

/// What an entry counts.
pub(super) fn bytes_of(entry: &Entry) -> usize {
    BYTES_PER_ENTRY + entry.data.len() + entry.context.len()
}

/// Where the entries are, one after the other.
#[derive(Debug, Default)]
struct Places {
    /// The index of the first one, or that of the next entry if there is none.
    first: u64,
    list: VecDeque<Place>,
    /// What all of them count.
    bytes: u64,
}

impl Places {
    /// The index that the next entry gets.
    fn end(&self) -> u64 {
        self.first + self.list.len() as u64
    }

    fn get(&self, index: u64) -> Option<&Place> {
        let position = usize::try_from(index.checked_sub(self.first)?).ok()?;
        self.list.get(position)
    }

    /// Drops the entries from `end` on.
    fn cut(&mut self, end: u64) {
        while self.end() > end {
            let Some(place) = self.list.pop_back() else {
                break;
            };
            self.bytes -= place.bytes;
        }
    }

    fn push(&mut self, place: Place) {
        self.bytes += place.bytes;
        self.list.push_back(place);
    }

    /// Drops the entries before `first`.
    fn start_at(&mut self, first: u64) {
        while self.first < first {
            let Some(place) = self.list.pop_front() else {
                break;
            };
            self.bytes -= place.bytes;
            self.first += 1;
        }
        if self.list.is_empty() {
            self.first = first;
        }
    }
}

/// The newest entries, one after the other.
#[derive(Debug, Default)]
struct Recent {
    entries: VecDeque<Entry>,
    bytes: usize,
    limit: usize,
}

impl Recent {
    /// The index of the first one.
    fn first(&self) -> Option<u64> {
        self.entries.front().map(|entry| entry.index)
    }

    /// Drops the entries from `end` on.
    fn cut(&mut self, end: u64) {
        while self.entries.back().is_some_and(|last| last.index >= end) {
            self.bytes -= self.entries.pop_back().as_ref().map_or(0, bytes_of);
        }
    }

    fn push(&mut self, entry: Entry) {
        self.bytes += bytes_of(&entry);
        self.entries.push_back(entry);
        while self.bytes > self.limit {
            self.pop_front();
        }
    }

    fn pop_front(&mut self) {
        self.bytes -= self.entries.pop_front().as_ref().map_or(0, bytes_of);
    }

    /// Drops the entries before `first`.
    fn start_at(&mut self, first: u64) {
        while self.first().is_some_and(|index| index < first) {
            self.pop_front();
        }
    }
}

/// The log of Raft on the disk of a node, see the [module](self).
///
/// If it cannot read an entry, it answers Raft as if there were none, because Raft would end the program at an error. So whoever
/// runs Raft has to look at [`RaftLog::take_failure`] after each step.
pub struct RaftLog<F: Filesystem, C: Clock> {
    log: Log<F, C>,
    state: State,
    /// The entries after [`State::start`].
    places: Places,
    recent: Recent,
    /// The last entry whose changes are in the files of the node.
    applied: u64,
    /// See [`RaftLog::set_gets_files`].
    gets_files: BTreeSet<u64>,
    failure: OnceLock<RaftLogError>,
}

impl<F: Filesystem, C: Clock> RaftLog<F, C> {
    /// Opens the log in `fs`, or starts a new one.
    ///
    /// # Errors
    /// [`RaftLogError::Damaged`] if this node has forgotten something that it has promised to the others, or an error of the disk.
    pub fn open(fs: F, clock: C, config: RaftLogConfig) -> Result<RaftLog<F, C>, RaftLogError> {
        let log_config = LogConfig {
            max_segment_bytes: config.segment_bytes,
            damaged_segments: DamagedSegments::Refuse,
            // Without space for the entries, the nodes can agree on nothing, not even on what to delete.
            min_free_bytes: Some(0),
            ..LogConfig::default()
        };
        let mut this = RaftLog {
            log: Log::open(fs, clock, log_config)?,
            state: State::default(),
            places: Places {
                first: 1,
                ..Places::default()
            },
            recent: Recent {
                limit: config.recent_bytes,
                ..Recent::default()
            },
            applied: 0,
            gets_files: BTreeSet::new(),
            failure: OnceLock::new(),
        };
        this.recover()?;
        this.applied = this.state.saved;
        Ok(this)
    }

    /// Finds out from all records what counts.
    fn recover(&mut self) -> Result<(), RaftLogError> {
        let mut next = self.log.earliest_offset();
        let mut first_lost = None;
        while next < self.log.flushed_offset() {
            let records = match self.log.read_range(next, usize::MAX, Some(READ_BYTES)) {
                Ok(records) => records,
                Err(StorageError::Damaged(range)) => {
                    first_lost.get_or_insert(range.from);
                    next = Offset::new(range.to.max(next.get() + 1));
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            for record in &records {
                let (synced, content) = decode(record)?;
                match first_lost {
                    None => self.take_in(record, content)?,
                    Some(from) if synced > from => {
                        return Err(RaftLogError::Damaged(format!(
                            "the disk has lost record {from}, although it was synced"
                        )))
                    }
                    // This one was not synced either, so it is no promise.
                    Some(_) => {}
                }
            }
            let last = records.last().map(|record| record.offset.get());
            next = Offset::new(last.map_or(next.get(), |last| last + 1));
            if last.is_none() {
                return Err(RaftLogError::Damaged(format!("record {next} is missing")));
            }
        }
        if let Some(from) = first_lost {
            self.log.truncate_to(Offset::new(from))?;
        }
        // A leader only makes an entry that changes the members if the one before was agreed on. This node may have heard of that and not
        // stored it. It must not ask for votes with a list that is older than the last but one, because its majorities could be others.
        let places = self.places.list.iter().enumerate().rev();
        let mut changes = places.filter(|(_, place)| place.changes_members);
        if let Some((at, _)) = changes.nth(1) {
            let commit = &mut self.state.hard_state.commit;
            *commit = (self.places.first + at as u64).max(*commit);
        }
        // The first entries of a term are stored before the term itself, so a power failure can leave them without it. This node has not voted in
        // that term, because it would have stored the vote. Raft ends the program if there are entries, but no term.
        let last_term = self.last().term;
        let hard_state = &mut self.state.hard_state;
        if last_term > hard_state.term {
            (hard_state.term, hard_state.vote) = (last_term, INVALID_ID);
        }
        let (first, last) = (self.places.first, self.places.end() - 1);
        let (needed, commit) = (self.state.start.index + 1, self.state.hard_state.commit);
        if first != needed || last < commit {
            return Err(RaftLogError::Damaged(format!(
                "it has the entries from {first} to {last}, but needs those from {needed} to {commit}"
            )));
        }
        let saved = self.state.saved;
        if !(needed - 1..=commit).contains(&saved) {
            return Err(RaftLogError::Damaged(format!(
                "entry {saved} is said to be saved, but the last one that all agree on is {commit}"
            )));
        }
        Ok(())
    }

    /// Takes in the next record of the log.
    fn take_in(&mut self, record: &OwnedRecord, content: Content) -> Result<(), RaftLogError> {
        let entry = match content {
            Content::State(state) => {
                self.places.start_at(state.start.index + 1);
                self.recent.start_at(state.start.index + 1);
                self.state = state;
                return Ok(());
            }
            Content::Restart(state) => {
                self.forget_all(state.start.index + 1);
                self.state = state;
                return Ok(());
            }
            Content::Entry(entry) => entry,
        };
        // The files of the entries before it can have been deleted.
        if self.places.list.is_empty() || entry.index < self.places.first {
            self.forget_all(entry.index);
        }
        self.check_next(entry.index)?;
        self.places.cut(entry.index);
        self.places.push(Place::new(&entry, record.offset));
        self.recent.cut(entry.index);
        self.recent.push(entry);
        Ok(())
    }

    /// There is no entry any more, and the next one is `first`.
    fn forget_all(&mut self, first: u64) {
        self.places.cut(0);
        self.places.first = first;
        self.recent.cut(0);
    }

    /// An entry with this index replaces one of those in `places`, or comes after the last one.
    fn check_next(&self, index: u64) -> Result<(), RaftLogError> {
        let (first, end) = (self.places.first, self.places.end());
        if (first..=end).contains(&index) {
            return Ok(());
        }
        Err(RaftLogError::DoesNotFit {
            index,
            first,
            last: end - 1,
        })
    }

    /// Whether nothing was stored here yet. Then the node has no part in any cluster, and [`RaftLog::set_members`] gives it one.
    #[must_use]
    pub fn is_new(&self) -> bool {
        self.log.next_offset() == Offset::new(0)
    }

    /// What Raft has to remember apart from the entries.
    #[must_use]
    pub fn state(&self) -> &State {
        &self.state
    }

    /// The last entry, or [`State::start`] if there is none.
    #[must_use]
    pub fn last(&self) -> EntryId {
        let last = self.places.list.back();
        last.map_or(self.state.start, |last| EntryId {
            index: self.places.end() - 1,
            term: last.term,
        })
    }

    /// Whether the files of the node fit together once the changes of all entries in the log are made in them, see [`State::fits_at`].
    #[must_use]
    pub fn completes_files(&self) -> bool {
        let State { saved, fits_at, .. } = self.state;
        // There can be another entry with this number, on which the nodes have never agreed.
        let has_it = || self.term(fits_at.index).ok() == Some(fits_at.term);
        // Or they have never agreed on this one, see `EntryId`.
        let has_later = self.last().term > fits_at.term;
        !self.state.needs_files && (fits_at.index <= saved || has_later || has_it())
    }

    /// About how much all entries take in the log.
    #[must_use]
    pub fn entry_bytes(&self) -> u64 {
        self.places.bytes
    }

    /// Why an entry could not be read.
    pub fn take_failure(&mut self) -> Option<RaftLogError> {
        self.failure.take()
    }

    /// Stores `entries`. The first one can replace one that is there, with all those after it. They are safe, and can be read, after
    /// a [`RaftLog::sync`].
    ///
    /// # Errors
    /// [`RaftLogError::DoesNotFit`] if there would be a gap, or an error of the disk.
    pub fn append(&mut self, entries: Vec<Entry>) -> Result<(), RaftLogError> {
        for entry in entries {
            self.check_next(entry.index)?;
            let mut headers = [0; ENTRY_HEADERS_LEN];
            headers[0] = KIND_ENTRY;
            headers[1..9].copy_from_slice(&self.log.synced_offset().get().to_le_bytes());
            headers[9] = u8::try_from(entry.get_entry_type().value()).unwrap_or(u8::MAX);
            headers[10..18].copy_from_slice(&entry.term.to_le_bytes());
            headers[18..26].copy_from_slice(&entry.index.to_le_bytes());
            let offset = self.write(&entry.context, &headers, &entry.data)?;
            self.places.cut(entry.index);
            self.places.push(Place::new(&entry, offset));
            self.recent.cut(entry.index);
            self.recent.push(entry);
        }
        Ok(())
    }

    fn write(
        &mut self,
        key: &[u8],
        headers: &[u8],
        payload: &[u8],
    ) -> Result<Offset, StorageError> {
        self.log.append(&Append {
            timestamp_ms: self.log.now_unix_millis(),
            flags: RecordFlags::EMPTY,
            key,
            headers,
            payload,
        })
    }

    /// Stores the term and the vote. They are safe after a [`RaftLog::sync`].
    ///
    /// # Errors
    /// An error of the disk.
    pub fn set_hard_state(&mut self, hard_state: HardState) -> Result<(), RaftLogError> {
        let state = State {
            hard_state,
            ..self.state.clone()
        };
        self.set_state(state).map(|_| ())
    }

    /// Stores who the members are. They are safe after a [`RaftLog::sync`].
    ///
    /// # Errors
    /// An error of the disk.
    pub fn set_members(&mut self, members: Members) -> Result<(), RaftLogError> {
        let state = State {
            members,
            ..self.state.clone()
        };
        self.set_state(state).map(|_| ())
    }

    /// Stores that the changes of the entries up to `index` are safe in the files of the node. If a crash takes that, they are made once
    /// more. So nobody has to wait for a [`RaftLog::sync`].
    ///
    /// # Errors
    /// An error of the disk.
    pub fn set_saved(&mut self, index: u64) -> Result<(), RaftLogError> {
        let mut state = self.state.clone();
        state.saved = index;
        // Raft needs both to fit at the next start. Only entries that all agree on are in the files.
        state.hard_state.commit = state.hard_state.commit.max(index);
        self.set_state(state).map(|_| ())
    }

    /// The changes of the entries up to `index` are in the files of the node now, whether they are safe or not.
    pub fn set_applied(&mut self, index: u64) {
        self.applied = index;
    }

    /// Which other nodes can have all files of this one now if they lack entries that are not here any more. All others have to wait.
    pub fn set_gets_files(&mut self, nodes: BTreeSet<u64>) {
        self.gets_files = nodes;
    }

    /// What Raft has to know about all files of this node: to which entry they belong, and who the members are then. There is nothing to
    /// offer before the first entry.
    #[must_use]
    pub fn offer(&self) -> Option<Snapshot> {
        let index = self.applied;
        let term = self.term(index).ok().filter(|_| index > 0)?;
        let mut snapshot = Snapshot::default();
        let metadata = snapshot.mut_metadata();
        (metadata.index, metadata.term) = (index, term);
        metadata.set_conf_state(conf_state(&self.state.members));
        // Raft does not know their ids.
        snapshot.data = self.state.members.to_bytes().into();
        Some(snapshot)
    }

    /// Stores that the files of the node are of no use any more, see [`State::needs_files`]. This is safe when it returns. The entries stay,
    /// because this node has promised to have them.
    ///
    /// # Errors
    /// An error of the disk.
    pub fn set_needs_files(&mut self) -> Result<(), RaftLogError> {
        let state = State {
            needs_files: true,
            ..self.state.clone()
        };
        self.set_state(state)?;
        self.sync()
    }

    /// Stores that all files of another node have come, see [`State::fits_at`]. They have the changes of all entries up to `saved`, and are
    /// safe. This is safe when it returns.
    ///
    /// # Errors
    /// [`RaftLogError::DoesNotFit`] if the entries after `saved` are not all there any more, or an error of the disk.
    pub fn set_files(&mut self, saved: u64, fits_at: EntryId) -> Result<(), RaftLogError> {
        let last = self.places.end() - 1;
        if !(self.state.start.index..=last).contains(&saved) {
            return Err(RaftLogError::DoesNotFit {
                index: saved,
                first: self.places.first,
                last,
            });
        }
        let mut state = State {
            saved,
            needs_files: false,
            fits_at,
            ..self.state.clone()
        };
        state.hard_state.commit = state.hard_state.commit.max(saved);
        self.set_state(state)?;
        self.sync()
    }

    /// Forgets all entries, and goes on with this `state`, after its [`State::start`]: the files of the node have the changes of all entries
    /// up to that one, and are safe. If it is the default, there is nothing. This is safe when it returns.
    ///
    /// # Errors
    /// An error of the disk.
    pub fn restart(&mut self, mut state: State) -> Result<(), RaftLogError> {
        let start = state.start.index;
        state.saved = start;
        state.hard_state.commit = start;
        let state_at = self.write_state(KIND_RESTART, state)?;
        self.sync()?;
        self.applied = start;
        self.forget_all(start + 1);
        self.delete_before(state_at);
        Ok(())
    }

    /// Stores `state` and returns where.
    fn set_state(&mut self, state: State) -> Result<Offset, RaftLogError> {
        self.write_state(KIND_STATE, state)
    }

    fn write_state(&mut self, kind: u8, state: State) -> Result<Offset, RaftLogError> {
        let mut headers = [0; STATE_HEADERS_LEN];
        headers[0] = kind;
        if state.needs_files {
            headers[0] |= NEEDS_FILES;
        }
        headers[1..9].copy_from_slice(&self.log.synced_offset().get().to_le_bytes());
        let hard_state = &state.hard_state;
        let numbers = [
            state.start.index,
            state.start.term,
            state.saved,
            hard_state.term,
            hard_state.vote,
            hard_state.commit,
        ];
        let mut payload = numbers.map(u64::to_le_bytes).concat();
        if state.fits_at != EntryId::default() {
            headers[0] |= FITS_AT;
            let fits_at = [state.fits_at.index, state.fits_at.term];
            payload.extend(fits_at.map(u64::to_le_bytes).concat());
        }
        payload.extend(state.members.to_bytes());
        let offset = self.write(b"", &headers, &payload)?;
        self.state = state;
        Ok(offset)
    }

    /// Makes everything safe that was stored so far. After an error, the log takes nothing more.
    ///
    /// # Errors
    /// An error of the disk.
    pub fn sync(&mut self) -> Result<(), RaftLogError> {
        Ok(self.log.sync()?)
    }

    /// Drops the entries up to `index`, which must be saved, see [`State::saved`].
    ///
    /// # Errors
    /// [`RaftLogError::DoesNotFit`] if there is no such entry, or if it is not saved, or an error of the disk. It is no error if the
    /// files of the log cannot be deleted. The next call tries it again.
    pub fn drop_up_to(&mut self, index: u64) -> Result<(), RaftLogError> {
        if index <= self.state.start.index {
            return Ok(());
        }
        let place = self.places.get(index).filter(|_| index <= self.state.saved);
        let Some(&Place { term, .. }) = place else {
            return Err(RaftLogError::DoesNotFit {
                index,
                first: self.places.first,
                last: self.places.end() - 1,
            });
        };
        let mut state = self.state.clone();
        state.start = EntryId { term, index };
        let state_at = self.set_state(state)?;
        self.sync()?;
        self.places.start_at(index + 1);
        self.recent.start_at(index + 1);
        let first = self.places.list.front();
        self.delete_before(first.map_or(state_at, |first| first.offset));
        Ok(())
    }

    /// Deletes the files in which there are only records before `needed`.
    fn delete_before(&mut self, needed: Offset) {
        if let Err(error) = self.log.reap_to_size(1, needed.get()) {
            tracing::warn!(%error, "cannot delete old files of the Raft log; this is tried again later");
        }
    }

    /// The last entry that is not needed if those after it are to count at least `bytes`. It is always saved, see [`State::saved`].
    #[must_use]
    pub fn last_before(&self, bytes: u64) -> u64 {
        let mut after = self.places.bytes;
        let is_too_early = |place: &&Place| {
            after -= place.bytes;
            after >= bytes
        };
        let count = self.places.list.iter().take_while(is_too_early).count();
        let last = self.state.start.index + count as u64;
        last.min(self.state.saved)
    }

    /// Reads the entries from `low` to `high`, without that one, as long as their data has at most `max` bytes. The first one can
    /// have more.
    pub(super) fn read_entries(
        &self,
        low: u64,
        high: u64,
        max: u64,
    ) -> Result<Vec<Entry>, RaftLogError> {
        let missing = |index: u64| RaftLogError::Damaged(format!("entry {index} is missing"));
        let (mut found, mut len) = (Vec::new(), 0);
        let mut next = low;
        while next < high && (found.is_empty() || len < max) {
            let place = self.places.get(next).ok_or_else(|| missing(next))?;
            let budget = usize::try_from(max - len).unwrap_or(usize::MAX);
            let budget = Some(budget.min(READ_BYTES));
            let records = self.log.read_range(place.offset, usize::MAX, budget)?;
            if records.first().map(|record| record.offset) != Some(place.offset) {
                return Err(missing(next));
            }
            for record in records {
                // There can be a state between two entries, or one that was replaced.
                let is_next = |place: &Place| place.offset == record.offset;
                if next == high || !self.places.get(next).is_some_and(is_next) {
                    continue;
                }
                let (_, Content::Entry(entry)) = decode(&record)? else {
                    return Err(missing(next));
                };
                len += entry.data.len() as u64;
                next += 1;
                found.push(entry);
            }
        }
        Ok(found)
    }
}

const STATE_HEADERS_LEN: usize = 9;
const ENTRY_HEADERS_LEN: usize = 26;

/// What is in a record.
enum Content {
    Entry(Entry),
    State(State),
    Restart(State),
}

/// The kind of a state, without what is added to it.
fn kind_of(first: u8) -> u8 {
    first & !(NEEDS_FILES | FITS_AT)
}

fn is_state(first: u8) -> bool {
    [KIND_STATE, KIND_RESTART].contains(&kind_of(first))
}

/// Up to where the log was synced when `record` was written, and what is in it.
fn decode(record: &OwnedRecord) -> Result<(u64, Content), RaftLogError> {
    let wrong = || RaftLogError::Damaged(format!("record {} is no part of it", record.offset));
    let number = |bytes: &[u8], at: usize| {
        let bytes = bytes.get(at..at + 8)?;
        Some(u64::from_le_bytes(bytes.try_into().ok()?))
    };
    let headers = &record.headers[..];
    let synced = number(headers, 1).ok_or_else(wrong)?;
    let content = match (headers[0], headers.len()) {
        (KIND_ENTRY, ENTRY_HEADERS_LEN) => {
            let entry_type = EntryType::from_i32(i32::from(headers[9])).ok_or_else(wrong)?;
            let mut entry = Entry {
                term: number(headers, 10).ok_or_else(wrong)?,
                index: number(headers, 18).ok_or_else(wrong)?,
                data: Bytes::copy_from_slice(&record.payload),
                context: Bytes::copy_from_slice(&record.key),
                ..Entry::default()
            };
            entry.set_entry_type(entry_type);
            Content::Entry(entry)
        }
        (first, STATE_HEADERS_LEN) if is_state(first) => {
            let payload = &record.payload[..];
            let field = |at: usize| number(payload, at * 8).ok_or_else(wrong);
            let start = EntryId {
                index: field(0)?,
                term: field(1)?,
            };
            let hard_state = HardState {
                term: field(3)?,
                vote: field(4)?,
                commit: field(5)?,
                ..HardState::default()
            };
            let (fits_at, rest) = if first & FITS_AT == 0 {
                (EntryId::default(), 48)
            } else {
                let (index, term) = (field(6)?, field(7)?);
                (EntryId { term, index }, 64)
            };
            let members = Members::from_bytes(&payload[rest..]).ok_or_else(wrong)?;
            let state = State {
                hard_state,
                members,
                start,
                saved: field(2)?,
                needs_files: first & NEEDS_FILES != 0,
                fits_at,
            };
            if kind_of(first) == KIND_STATE {
                Content::State(state)
            } else {
                Content::Restart(state)
            }
        }
        _ => return Err(wrong()),
    };
    Ok((synced, content))
}

impl<F: Filesystem, C: Clock> Storage for RaftLog<F, C> {
    fn initial_state(&self) -> raft::Result<RaftState> {
        Ok(RaftState {
            hard_state: self.state.hard_state.clone(),
            conf_state: conf_state(&self.state.members),
        })
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        if low < self.places.first {
            return Err(raft::StorageError::Compacted.into());
        }
        if high > self.places.end() {
            return Err(raft::StorageError::Unavailable.into());
        }
        if low >= high {
            return Ok(Vec::new());
        }
        let max_size = max_size.into();
        let max = max_size.unwrap_or(u64::MAX);
        let in_memory = self.recent.first().unwrap_or(high).clamp(low, high);
        let mut entries = match self.read_entries(low, in_memory, max) {
            Ok(entries) => entries,
            Err(error) => {
                tracing::error!(%error, "cannot read the Raft log");
                let _ = self.failure.set(error);
                return Ok(Vec::new());
            }
        };
        let recent = self.recent.entries.iter();
        let recent = recent.skip_while(|entry| entry.index < in_memory);
        let recent = recent.take_while(|entry| entry.index < high);
        let mut len = entries
            .iter()
            .map(|entry| entry.data.len() as u64)
            .sum::<u64>();
        for entry in recent {
            // If not all of those on the disk were read, there is no room for these either.
            if len >= max && !entries.is_empty() {
                break;
            }
            len += entry.data.len() as u64;
            entries.push(entry.clone());
        }
        limit_size(&mut entries, max_size);
        Ok(entries)
    }

    fn term(&self, index: u64) -> raft::Result<u64> {
        let start = self.state.start;
        if index == start.index {
            return Ok(start.term);
        }
        match self.places.get(index) {
            Some(place) => Ok(place.term),
            None if index < start.index => Err(raft::StorageError::Compacted.into()),
            None => Err(raft::StorageError::Unavailable.into()),
        }
    }

    fn first_index(&self) -> raft::Result<u64> {
        Ok(self.places.first)
    }

    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.places.end() - 1)
    }

    /// What the node `to` needs, which lacks entries that are not here any more: all files of this one. Raft tries it again later after this
    /// error, and ends the program after any other one, or if the files belong to no entry.
    fn snapshot(&self, _request_index: u64, to: u64) -> raft::Result<Snapshot> {
        let offer = self.gets_files.contains(&to).then(|| self.offer());
        let not_now = raft::StorageError::SnapshotTemporarilyUnavailable;
        offer.flatten().ok_or(not_now.into())
    }
}

#[cfg(test)]
mod tests;

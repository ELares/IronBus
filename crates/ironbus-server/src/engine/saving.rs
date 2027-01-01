// SPDX-License-Identifier: MIT OR Apache-2.0
//! How groups get to the disk: how far each one is, and how often its messages have been delivered. Both are in small files
//! next to the log that the group reads. This is the same for every kind of stream.
//!
//! What is on the disk can be older than what the engine knows. So after a crash, a group can get some messages again that
//! it has confirmed, but it misses none. If the broker is stopped, or the stream closed, it gets none again. That there is
//! such a group gets to the disk when somebody looks for messages in it for the first time. Otherwise, retention could delete
//! messages after a start that the group still needs.
//!
//! If the broker stores everything in memory, nothing is saved ([`Engine::is_in_memory`]).

use super::{
    attempts_snapshot_payload, group_attempts_name, group_checkpoint_name,
    open_or_create_checkpoint_file, Engine, EngineError, GroupRef, LogId, WorkGroup, DEFAULT_GROUP,
};
use ironbus_core::clock::Clock;
use ironbus_core::cursor::AckCursor;
use ironbus_storage::checkpoint::{AttemptsCheckpoint, Checkpoint, Written, MAX_SHORT_FORM};
use ironbus_storage::fs::Filesystem;
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::segment::StorageError;

/// How many stretches of confirmed messages after the position are in a slot of a checkpoint if they are not all in there.
const RUNS_IN_SLOT: usize = (MAX_SHORT_FORM - AckCursor::SNAPSHOT_MIN_LEN) / 16;

/// How many confirmed messages the slot of a checkpoint has of this cursor.
pub(super) fn confirmed_in_slot(cursor: &AckCursor) -> u64 {
    let runs = cursor.ahead_ranges().iter().take(RUNS_IN_SLOT);
    cursor.committed().get() + runs.map(|(from, to)| to - from).sum::<u64>()
}

/// Saves the position of a group, and what it has confirmed after that. If there is no space for all of it, only the slot has something
/// of it, and the group gets some messages again after a crash. But if the checkpoint has more confirmed messages now, `on_disk`, it
/// stays as it is.
pub(super) fn save_cursor<F: RandomAccessFile>(
    checkpoint: &mut Checkpoint<F>,
    cursor: &AckCursor,
    on_disk: u64,
) -> Result<Written, StorageError> {
    let (mut all, mut short) = (Vec::new(), Vec::new());
    cursor.encode_snapshot(&mut all);
    cursor.encode_short_snapshot(RUNS_IN_SLOT, &mut short);
    checkpoint.write_long(&all, &short, confirmed_in_slot(cursor) > on_disk)
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Saves `group`, if there is anything new about it. The server does this when a consumer leaves.
    ///
    /// # Errors
    /// A storage error from writing a file. If the group reads several logs, the files of the others are still written.
    pub fn save_group(&mut self, group: &GroupRef<'_>) -> Result<(), EngineError> {
        let mut result = Ok(());
        if self.is_in_memory() {
            return result;
        }
        for log in self.logs_of_group(group) {
            let saved = self.save(&log, group.name);
            result = result.and(self.note_failure(group.stream, group.name, saved));
        }
        result
    }

    /// Saves `group` if that is due. It is once the group has confirmed `checkpoint_interval` messages since the last
    /// time, or gets messages again: how often it got them must not be forgotten (#547). The server does this after each
    /// request of a consumer. Returns whether something was saved.
    ///
    /// # Errors
    /// As [`Engine::save_group`].
    pub fn save_group_if_due(&mut self, group: &GroupRef<'_>) -> Result<bool, EngineError> {
        let mut result = Ok(false);
        if self.is_in_memory() {
            return result;
        }
        for log in self.logs_of_group(group) {
            let saved = self.save_if_due(&log, group.name);
            let saved = self.note_failure(group.stream, group.name, saved);
            result = result.and_then(|before| saved.map(|now| before || now));
        }
        result
    }

    /// Somebody looks for messages in the group `name` of `log` for the first time ([`WorkGroup::note_use`]). The next start must know
    /// that there is such a group, so that retention keeps messages for it.
    ///
    /// The consumer gets its messages also if that fails. Then the next save tries it again. Nothing is saved about an ephemeral group.
    pub(super) fn save_first_use(&mut self, log: &LogId, name: &str) {
        if self.is_in_memory() {
            return;
        }
        let is_always_there = log.stream.is_default() && name == DEFAULT_GROUP;
        let saved = if is_always_there {
            self.save_default_position()
        } else {
            self.write_position(log, name).map(drop)
        };
        let saved = self.note_failure(log.stream.name(), name, saved);
        if let Some(group) = self.group_at_mut(log, name) {
            group.must_save |= saved.is_err();
        }
    }

    /// Saves the group `name` of `log`, if there is anything new about it.
    pub(super) fn save(&mut self, log: &LogId, name: &str) -> Result<(), EngineError> {
        if log.stream.is_default() && name == DEFAULT_GROUP {
            return self.checkpoint_cursor();
        }
        let Some(g) = self.group_to_save(log, name) else {
            return Ok(());
        };
        let has_confirmed = g.must_save || g.unsaved() > 0;
        // It can also have got some messages again.
        let has_leases = g.backlog.leases().in_flight() > 0;
        if has_confirmed {
            self.write_position(log, name)?;
        }
        if has_confirmed || has_leases {
            self.write_counts(log, name)?;
        }
        Ok(())
    }

    fn save_if_due(&mut self, log: &LogId, name: &str) -> Result<bool, EngineError> {
        if log.stream.is_default() && name == DEFAULT_GROUP {
            return self.maybe_checkpoint();
        }
        let Some(g) = self.group_to_save(log, name) else {
            return Ok(false);
        };
        let is_position_due = g.must_save || g.unsaved() >= self.checkpoint_interval.max(1);
        let is_due = is_position_due || self.attempts_flush_due(g.backlog.leases());
        if is_position_due {
            self.write_position(log, name)?;
        }
        if is_due {
            self.write_counts(log, name)?;
        }
        Ok(is_due)
    }

    /// The group `name` of `log`. `None` if it is not in memory, or if nothing about it may
    /// get to the disk: it is to be forgotten when its last consumer leaves (#771), or it has only been paused so far.
    /// After a restart, that one would keep all messages from being deleted.
    fn group_to_save(&self, log: &LogId, name: &str) -> Option<&WorkGroup> {
        let (groups, _) = self.groups_of(log)?;
        groups.get(name).filter(|g| g.touched && !g.ephemeral)
    }

    /// Writes how far the group `name` of `log` is, and what it has confirmed after that. Returns whether this is all saved
    /// ([`save_cursor`]).
    ///
    /// The file is opened each time. The group knows which of its two copies is the older one, and is to be overwritten
    /// ([`Checkpoint::open_again`]).
    pub(super) fn write_position(&mut self, log: &LogId, name: &str) -> Result<bool, EngineError> {
        let Some(g) = self.group_to_save(log, name) else {
            return Ok(true);
        };
        let (cursor, on_disk) = (g.backlog.cursor(), g.on_disk);
        let committed = cursor.committed().get();
        let known = g.position_file;
        let file = group_checkpoint_name(name);
        let written = self.in_dir_of(log, |dir| {
            let file = open_or_create_checkpoint_file(dir, &file)?;
            let mut checkpoint = Checkpoint::open_again(file, known)?;
            let written = save_cursor(&mut checkpoint, cursor, on_disk);
            Ok((written, Some(checkpoint.known())))
        })?;
        let (written, known) = written.unwrap_or((Ok(Written::All), None));
        if let Some(g) = self.group_at_mut(log, name) {
            g.position_file = known;
        }
        let written = written?;
        if let Some((groups, saved)) = self.groups_of_mut(log) {
            if written != Written::Nothing {
                saved.insert(name.to_string(), committed);
            }
            if let Some(g) = groups.get_mut(name) {
                g.note_position_saved(Some(written));
            }
        }
        Ok(written == Written::All)
    }

    /// Writes how often the messages that the group `name` of `log` works on have been delivered (#358), if the file does not say the
    /// same already. Whoever saves both writes the position first.
    pub(super) fn write_counts(&mut self, log: &LogId, name: &str) -> Result<(), EngineError> {
        let Some(g) = self.group_to_save(log, name) else {
            return Ok(());
        };
        // Also those from before a restart whose messages have not been delivered again yet (#547).
        let payload = attempts_snapshot_payload(&g.backlog.leases().all_attempt_counts());
        if !g.must_write_counts(&payload) {
            if let Some(g) = self.group_at_mut(log, name) {
                g.note_attempts_saved(&payload);
            }
            return Ok(());
        }
        let known = g.counts_file;
        let file = group_attempts_name(name);
        let written = self.in_dir_of(log, |dir| {
            let file = open_or_create_checkpoint_file(dir, &file)?;
            let mut checkpoint = AttemptsCheckpoint::open_again(file, known)?;
            let written = checkpoint.write(&payload);
            Ok((written, Some(checkpoint.known())))
        })?;
        let (written, known) = written.unwrap_or((Ok(()), None));
        if let Some(g) = self.group_at_mut(log, name) {
            (g.counts_file, g.counts_on_disk) = (known, None);
            if written.is_ok() {
                g.note_attempts_saved(&payload);
            }
        }
        Ok(written?)
    }

    /// Whether there is anything about the group `name` of `log` on the disk.
    ///
    /// # Errors
    /// An IO error.
    pub(super) fn is_saved(&self, log: &LogId, name: &str) -> Result<bool, EngineError> {
        let is_saved = self.in_dir_of(log, |dir| {
            Ok(dir.exists(&group_checkpoint_name(name))?
                || dir.exists(&group_attempts_name(name))?)
        })?;
        Ok(is_saved.unwrap_or(false))
    }

    /// Removes the ephemeral group `name` of `log`, whose last consumer has left (#771).
    ///
    /// There should be no files, because nothing about such a group is ever saved. So it is no error if one cannot be
    /// removed.
    pub(super) fn drop_ephemeral_group(&mut self, log: &LogId, name: &str) {
        let _ = self.remove_files_of(log, name);
        self.forget_for_good(log, name);
    }

    /// Removes the group `name` of `log`, from the disk first. If that fails, it stays as it is.
    ///
    /// # Errors
    /// A storage error.
    pub(super) fn remove_group(&mut self, log: &LogId, name: &str) -> Result<(), EngineError> {
        if let Some(group) = self.group_at_mut(log, name) {
            // If only a part of it can be removed, whoever saves it next has to write all of it again.
            group.must_save = true;
        }
        self.remove_files_of(log, name)?;
        self.forget_for_good(log, name);
        if name == DEFAULT_GROUP && log.stream.is_default() {
            // This one is always there. So a new one takes its place.
            let new = WorkGroup::new(self.lease_config, self.log.now_monotonic());
            self.groups.insert(name.to_string(), new);
        }
        Ok(())
    }

    /// Removes what the disk says about the group `name` of `log`.
    ///
    /// The position goes last. With delivery counts alone, a start takes a group for one that has not confirmed anything
    /// yet, and retention keeps all messages for it.
    pub(super) fn remove_files_of(&mut self, log: &LogId, name: &str) -> Result<(), EngineError> {
        if name == DEFAULT_GROUP && log.stream.is_default() {
            // These files are always there.
            self.attempts_checkpoint.clear()?;
            self.checkpoint.clear()?;
            self.last_attempts_checkpointed = 0;
            return Ok(());
        }
        self.in_dir_of(log, |dir| {
            for file in [group_attempts_name(name), group_checkpoint_name(name)] {
                if dir.exists(&file)? {
                    dir.remove(&file)?;
                    dir.sync_dir()?;
                }
            }
            Ok(())
        })?;
        Ok(())
    }

    /// The group `name` of `log` is not on the disk any more. Now the rest of the broker forgets it, too.
    fn forget_for_good(&mut self, log: &LogId, name: &str) {
        self.forget_position(log, name);
        self.forget_group(log, name);
    }

    /// The disk does not say any more how far the group `name` of `log` is.
    pub(super) fn forget_position(&mut self, log: &LogId, name: &str) {
        if let Some((_, saved)) = self.groups_of_mut(log) {
            saved.remove(name);
        }
    }
}

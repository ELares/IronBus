// SPDX-License-Identifier: MIT OR Apache-2.0
//! How groups get to the disk: how far each one is, and how often its messages have been delivered. Both are in small files
//! next to the log that the group reads. This is the same for every kind of stream.
//!
//! What is on the disk can be older than what the engine knows. So after a crash, a group can get some messages again that
//! it has confirmed, but it misses none.

use super::{
    attempts_snapshot_payload, group_attempts_name, group_checkpoint_name,
    open_or_create_checkpoint_file, snapshot_payload, Engine, EngineError, GroupRef, LogId,
    WorkGroup, DEFAULT_GROUP,
};
use ironbus_core::clock::Clock;
use ironbus_storage::checkpoint::{AttemptsCheckpoint, Checkpoint};
use ironbus_storage::fs::Filesystem;

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Saves `group`, if there is anything new about it. The server does this when a consumer leaves.
    ///
    /// # Errors
    /// A storage error from writing a file. If the group reads several logs, the files of the others are still written.
    pub fn save_group(&mut self, group: &GroupRef<'_>) -> Result<(), EngineError> {
        let mut result = Ok(());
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
        for log in self.logs_of_group(group) {
            let saved = self.save_if_due(&log, group.name);
            let saved = self.note_failure(group.stream, group.name, saved);
            result = result.and_then(|before| saved.map(|now| before || now));
        }
        result
    }

    /// Saves the group `name` of `log`, if there is anything new about it.
    pub(super) fn save(&mut self, log: &LogId, name: &str) -> Result<(), EngineError> {
        if log.stream.is_default() && name == DEFAULT_GROUP {
            return self.checkpoint_cursor();
        }
        let Some((g, saved)) = self.group_to_save(log, name) else {
            return Ok(());
        };
        let has_moved = g.must_save || g.backlog.committed().get() > saved;
        // It can also have confirmed messages after its position, or got some again.
        let has_ahead = !g.backlog.cursor().ahead_ranges().is_empty();
        let has_leases = g.backlog.leases().in_flight() > 0;
        if has_moved || has_ahead {
            self.write_position(log, name)?;
        }
        if has_moved || has_leases {
            self.write_counts(log, name)?;
        }
        Ok(())
    }

    fn save_if_due(&mut self, log: &LogId, name: &str) -> Result<bool, EngineError> {
        if log.stream.is_default() && name == DEFAULT_GROUP {
            return self.maybe_checkpoint();
        }
        let Some((g, saved)) = self.group_to_save(log, name) else {
            return Ok(false);
        };
        let moved = g.backlog.committed().get().saturating_sub(saved);
        let is_position_due = g.must_save || moved >= self.checkpoint_interval.max(1);
        let is_due = is_position_due || self.attempts_flush_due(g.backlog.leases());
        if is_position_due {
            self.write_position(log, name)?;
        }
        if is_due {
            self.write_counts(log, name)?;
        }
        Ok(is_due)
    }

    /// The group `name` of `log`, and its position on the disk. `None` if it is not in memory, or if nothing about it may
    /// get to the disk: it is to be forgotten when its last consumer leaves (#771), or it has only been paused so far.
    /// After a restart, that one would keep all messages from being deleted.
    fn group_to_save(&self, log: &LogId, name: &str) -> Option<(&WorkGroup, u64)> {
        let (groups, saved) = self.groups_of(log)?;
        let group = groups.get(name).filter(|g| g.touched && !g.ephemeral)?;
        Some((group, saved.get(name).copied().unwrap_or(0)))
    }

    /// Writes how far the group `name` of `log` is.
    ///
    /// The file is opened each time. It says itself which of its two copies is the older one, and is to be overwritten.
    pub(super) fn write_position(&mut self, log: &LogId, name: &str) -> Result<(), EngineError> {
        let Some((g, _)) = self.group_to_save(log, name) else {
            return Ok(());
        };
        let committed = g.backlog.committed().get();
        let payload = snapshot_payload(g.backlog.cursor());
        let file = group_checkpoint_name(name);
        self.in_dir_of(log, |dir| {
            let file = open_or_create_checkpoint_file(dir, &file)?;
            Ok(Checkpoint::open(file)?.0.write(&payload)?)
        })?;
        if let Some((_, saved)) = self.groups_of_mut(log) {
            saved.insert(name.to_string(), committed);
        }
        Ok(())
    }

    /// Writes how often the messages that the group `name` of `log` works on have been delivered (#358). Whoever saves
    /// both writes the position first.
    pub(super) fn write_counts(&mut self, log: &LogId, name: &str) -> Result<(), EngineError> {
        let Some((g, _)) = self.group_to_save(log, name) else {
            return Ok(());
        };
        // Also those from before a restart whose messages have not been delivered again yet (#547).
        let payload = attempts_snapshot_payload(&g.backlog.leases().all_attempt_counts());
        let file = group_attempts_name(name);
        self.in_dir_of(log, |dir| {
            let file = open_or_create_checkpoint_file(dir, &file)?;
            Ok(AttemptsCheckpoint::open(file)?.0.write(&payload)?)
        })?;
        if let Some(g) = self.group_at_mut(log, name) {
            g.note_attempts_saved();
        }
        Ok(())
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

    /// Removes the group `name` of `log` from memory and from the disk. Nobody uses it any more (#771).
    ///
    /// There should be no files, because nothing about such a group is ever saved. So it is no error if one cannot be
    /// removed.
    pub(super) fn drop_ephemeral_group(&mut self, log: &LogId, name: &str) {
        if let Some((groups, _)) = self.groups_of_mut(log) {
            groups.remove(name);
        }
        self.dead_letters.forget_group(log, name);
        self.wake(log, name);
        self.forget_in_metrics(log, name);
        let _ = self.in_dir_of(log, |dir| {
            let mut is_removed = false;
            for file in [group_checkpoint_name(name), group_attempts_name(name)] {
                is_removed |= dir.exists(&file)? && dir.remove(&file).is_ok();
            }
            if is_removed {
                dir.sync_dir()?;
            }
            Ok(())
        });
    }

    /// The group `name` of `log` is gone, and does not come back. Otherwise, its lag would grow for good, and its name would
    /// take the place of another one: the metrics only have room for so many.
    fn forget_in_metrics(&mut self, log: &LogId, name: &str) {
        if log.stream.is_default() {
            self.registry.forget_consumer_lag(name.as_bytes());
        }
        // Groups with the same name count together.
        let mut others = self.logs_with_groups().into_iter();
        if !others.any(|log| self.group_at(&log, name).is_some()) {
            self.registry.forget_group_consumed(name.as_bytes());
        }
    }
}

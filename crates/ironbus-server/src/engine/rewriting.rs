// SPDX-License-Identifier: MIT OR Apache-2.0
//! The broker writes its small files again once a day, although nothing in them is new (#1451).
//!
//! They say how far each group is, which subjects belong to which stream, and where the streams begin in the shared log. They can stay the
//! same for months, and only a start reads them. If the disk has lost something by then, a group gets all messages again, a
//! subject has no stream any more, or the broker does not start at all.
//!
//! But as long as the broker runs, it has all of this in its memory. So it need not find out whether the files are still good.

use super::{
    open_or_create_checkpoint_file, Engine, EngineError, LogId, WorkGroup, ATTEMPTS_CHECKPOINT,
    CURSOR_CHECKPOINT, DEFAULT_GROUP,
};
use crate::disk_check::warn_about_small_file;
use ironbus_core::clock::Clock;
use ironbus_storage::checkpoint::SlotCheckpoint;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::shared_wal::SharedWal;

const EVERY_NANOS: u64 = 24 * 60 * 60 * 1_000_000_000;

/// The shortest pause after each group, so that the disk has time for messages. It is longer if there are no requests, because the broker
/// only wakes up for its next round then.
const PAUSE_NANOS: u64 = 1_000_000_000;

#[derive(Debug)]
pub(super) struct Rewriting {
    /// The groups whose files are still to be written this time.
    left: Vec<(LogId, String)>,
    /// The broker does not go on with it before this, on the monotonic clock.
    next_at: u64,
}

impl Rewriting {
    /// For a start at `now`, which has just read all files.
    pub(super) fn new(now: u64) -> Rewriting {
        Rewriting {
            left: Vec::new(),
            next_at: now.saturating_add(EVERY_NANOS),
        }
    }
}

/// Whether the disk says how far the group is. Not if nobody has read it yet. If such a group got a file, the next start would keep all
/// messages for it. A broadcast group keeps them without one, because the operator has declared it, until it has confirmed something.
fn has_position(group: &WorkGroup) -> bool {
    let is_used = group.touched && !group.ephemeral;
    is_used && (group.saved > 0 || !group.broadcast)
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Does the next step if it is time for it. A failure is logged, and does no harm: the files are as good as before.
    pub(super) fn rewrite_small_files(&mut self, now: u64) {
        if now < self.rewriting.next_at || self.is_in_memory() {
            return;
        }
        if let Some((log, name)) = self.rewriting.left.pop() {
            let written = self.rewrite_group(&log, &name);
            let _ = self.note_failure(log.stream.name(), &name, written);
        } else {
            self.rewrite_tables();
            self.rewriting.left = self.groups_where(has_position);
        }
        let is_done = self.rewriting.left.is_empty();
        let pause = if is_done { EVERY_NANOS } else { PAUSE_NANOS };
        self.rewriting.next_at = now.saturating_add(pause);
    }

    fn rewrite_group(&mut self, log: &LogId, name: &str) -> Result<(), EngineError> {
        // It can be gone by now, or a new one.
        let group = self.group_at_mut(log, name);
        let Some(group) = group.filter(|group| has_position(group)) else {
            return Ok(());
        };
        group.must_save = true;
        if log.stream.is_default() && name == DEFAULT_GROUP {
            // These two files stay open. If somebody has removed them, a write would not bring them back.
            let dir = self.log.filesystem();
            let position = open_or_create_checkpoint_file(dir, CURSOR_CHECKPOINT)?;
            let counts = open_or_create_checkpoint_file(dir, ATTEMPTS_CHECKPOINT)?;
            let position = SlotCheckpoint::open_again(position, Some(self.checkpoint.known()))?;
            let known = self.attempts_checkpoint.known();
            let counts = SlotCheckpoint::open_again(counts, Some(known))?;
            (self.checkpoint, self.attempts_checkpoint) = (position, counts);
        }
        self.save(log, name)
    }

    fn rewrite_tables(&mut self) {
        if let Err(error) = self.bindings.save_again(self.log.filesystem()) {
            warn_about_small_file("subjects", &error);
        }
        if let Some(Err(error)) = self.shared_wal.as_mut().map(SharedWal::save_again) {
            warn_about_small_file("shared log", &error);
        }
    }
}

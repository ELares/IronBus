// SPDX-License-Identifier: MIT OR Apache-2.0
//! How much the broker writes to its disk, and how much it may write on one day (`--daily-write-budget-bytes`, #118).
//!
//! Flash storage, such as an SD card, only survives so many writes. With a budget, the broker takes no new messages any more
//! once it has written that much since midnight, in UTC. Everything else goes on: consumers get and confirm the messages that
//! are there, and a producer can commit a transaction, because it has done its own part already. No message is deleted because
//! of the budget. That would not take back what was written.
//!
//! What counts are the blocks of everything that goes to the data directory ([`Filesystem::bytes_written`]): the messages of all
//! streams, dead letters, transactions, the positions of groups, what a compaction writes, and in a cluster also what the
//! broker writes for that. With a budget, the count of the day is saved ([`WRITTEN_FILE`]), or the broker would get a new
//! budget with each start.

use super::{observe_checkpoint_damage, open_or_create_checkpoint, Engine, EngineError};
use ironbus_core::clock::Clock;
use ironbus_storage::checkpoint::{Checkpoint, CheckpointArtifact};
use ironbus_storage::fs::Filesystem;
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::log::Append;
use ironbus_storage::segment::StorageError;
use ironbus_storage::written::{WrittenOnDay, WRITTEN_FILE};

const MILLIS_PER_DAY: u64 = 24 * 60 * 60 * 1000;
const NANOS_PER_DAY: u64 = MILLIS_PER_DAY * 1_000_000;

/// The count is saved whenever another such part of the budget was written. After a crash, the broker can write so much more on
/// that day, and what it has written in the last seconds ([`Engine::do_what_is_due`]).
const PARTS: u64 = 32;

/// What the broker has written, and what it may write.
#[derive(Debug)]
pub(super) struct WriteBudget<File: RandomAccessFile> {
    /// How many bytes it may write on one day. 0 means any number.
    daily: u64,
    /// What its directory had counted when it started,
    at_start: u64,
    /// and when `written` was brought up to date.
    counted: u64,
    written: WrittenOnDay,
    /// Since when the broker counts for the day of `written`, in monotonic nanoseconds.
    since: u64,
    /// What `written` was when it was saved.
    saved: WrittenOnDay,
    /// Whether the last try to save it has failed.
    has_failed: bool,
    /// It is there as soon as the broker has had a budget.
    file: Option<Checkpoint<File>>,
    /// How many messages were refused because of the budget.
    refused: u64,
    /// The bytes of all messages that were stored since the start.
    stored: u64,
}

impl<File: RandomAccessFile> WriteBudget<File> {
    /// For a broker that starts `now` (monotonic nanoseconds) in `fs`, when that had counted `at_start`.
    ///
    /// # Errors
    /// An error of the disk, or [`StorageError::NotWhole`] if the files must be whole ([`Filesystem::must_be_whole`]).
    pub(super) fn open<F: Filesystem<File = File>>(
        fs: &F,
        at_start: u64,
        now: u64,
    ) -> Result<WriteBudget<File>, EngineError> {
        let mut file = None;
        let mut saved = None;
        if fs.exists(WRITTEN_FILE)? {
            let (checkpoint, state) = open_or_create_checkpoint(fs, WRITTEN_FILE)?;
            saved = observe_checkpoint_damage(state, CheckpointArtifact::Written);
            file = Some(checkpoint);
        }
        let saved = saved.and_then(|content| WrittenOnDay::decode(&content));
        let saved = saved.unwrap_or_default();
        Ok(WriteBudget {
            daily: 0,
            at_start,
            counted: at_start,
            written: saved,
            since: now,
            saved,
            has_failed: false,
            file,
            refused: 0,
            stored: 0,
        })
    }

    /// What was written on the day of `written` and is not saved.
    fn unsaved(&self) -> u64 {
        let is_same_day = self.saved.day == self.written.day;
        let saved = if is_same_day { self.saved.bytes } else { 0 };
        self.written.bytes.saturating_sub(saved)
    }
}

/// How many bytes a message has: those of its key, its headers and its payload.
pub(super) fn len(message: &Append<'_>) -> u64 {
    let len = message.key.len() + message.headers.len() + message.payload.len();
    len as u64
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Says how many bytes the broker may write to its disk on one day, in UTC. 0 means any number, as without this.
    pub fn set_daily_write_budget(&mut self, bytes: u64) {
        self.write_budget.daily = bytes;
    }

    /// Refuses a new message if the budget for today is used up.
    ///
    /// # Errors
    /// [`StorageError::DailyWriteBudgetExceeded`].
    pub(super) fn check_write_budget(&mut self) -> Result<(), StorageError> {
        let budget = self.write_budget.daily;
        // The message of a transaction was taken when that was prepared.
        if budget == 0 || self.is_committing {
            return Ok(());
        }
        self.count_written();
        let bytes_today = self.write_budget.written.bytes;
        if bytes_today < budget {
            return Ok(());
        }
        let saved = bytes_today - self.write_budget.unsaved();
        if saved < budget && !self.write_budget.has_failed {
            // Or the next start would take messages again. If this fails, the rounds go on with it.
            let _ = self.save_written();
        }
        self.write_budget.refused = self.write_budget.refused.saturating_add(1);
        Err(StorageError::DailyWriteBudgetExceeded {
            bytes_today,
            budget,
        })
    }

    /// Whether new messages are refused until the next day. Then what can wait should not write either.
    pub(crate) fn is_write_budget_used_up(&self) -> bool {
        let budget = self.write_budget.daily;
        budget != 0 && self.physical_bytes_written_today() >= budget
    }

    /// Counts a message of a producer that was stored, with so many bytes ([`len`]).
    pub(super) fn count_stored(&mut self, bytes: u64) {
        self.write_budget.stored = self.write_budget.stored.saturating_add(bytes);
    }

    /// Brings the count up to date, and saves it if a crash would lose too much of it.
    pub(super) fn look_after_written(&mut self) {
        self.count_written();
        let budget = self.write_budget.daily;
        let is_due = self.write_budget.has_failed || self.write_budget.unsaved() > budget / PARTS;
        if budget != 0 && is_due {
            let _ = self.save_written();
        }
    }

    /// Saves the count for a stop, if the broker has a budget or has had one.
    ///
    /// # Errors
    /// An error of the disk.
    pub(super) fn save_written_at_stop(&mut self) -> Result<(), EngineError> {
        if self.write_budget.daily == 0 && self.write_budget.file.is_none() {
            return Ok(());
        }
        self.count_written();
        self.save_written()
    }

    fn save_written(&mut self) -> Result<(), EngineError> {
        let budget = &mut self.write_budget;
        budget.has_failed = true;
        let file = match &mut budget.file {
            Some(file) => file,
            none => {
                let (file, _) = open_or_create_checkpoint(self.log.filesystem(), WRITTEN_FILE)?;
                none.insert(file)
            }
        };
        file.write(&budget.written.encode())?;
        budget.saved = budget.written;
        budget.has_failed = false;
        Ok(())
    }

    fn count_written(&mut self) {
        let counted = self.log.filesystem().bytes_written();
        let written = self.written_by(counted);
        if written.day != self.write_budget.written.day {
            self.write_budget.since = self.now_monotonic();
        }
        self.write_budget.written = written;
        self.write_budget.counted = counted;
    }

    /// What was written today if the directory has counted `counted` until now.
    fn written_by(&self, counted: u64) -> WrittenOnDay {
        let budget = &self.write_budget;
        let WrittenOnDay { mut day, mut bytes } = budget.written;
        let today = self.log.now_unix_millis() / MILLIS_PER_DAY;
        let is_new_day = if today < day {
            // A clock without a battery is behind after each start, until somebody sets it. That is no new day. But if it was
            // ahead before, its day does not go on for longer than any other one.
            self.now_monotonic().saturating_sub(budget.since) >= NANOS_PER_DAY
        } else {
            today > day
        };
        if is_new_day {
            // What was written since the last look counts for it.
            (day, bytes) = (today, 0);
        }
        WrittenOnDay {
            day,
            bytes: bytes.saturating_add(counted.saturating_sub(budget.counted)),
        }
    }

    /// How many bytes the messages of producers have that were stored since the start of the broker, those of all streams
    /// together: their keys, headers and payloads, after a compression. What the broker adds to them does not count.
    #[must_use]
    pub fn logical_bytes_written(&self) -> u64 {
        self.write_budget.stored
    }

    /// How many bytes the broker has written to its disk since it started.
    #[must_use]
    pub fn physical_bytes_written(&self) -> u64 {
        let counted = self.log.filesystem().bytes_written();
        counted.saturating_sub(self.write_budget.at_start)
    }

    /// How many bytes the broker has written to its disk today, in UTC. Without a budget, this can only say what it has written
    /// since it started.
    #[must_use]
    pub fn physical_bytes_written_today(&self) -> u64 {
        self.written_by(self.log.filesystem().bytes_written()).bytes
    }

    /// How many bytes the broker may write to its disk on one day ([`Engine::set_daily_write_budget`]).
    #[must_use]
    pub fn daily_physical_write_budget_bytes(&self) -> u64 {
        self.write_budget.daily
    }

    /// How many messages were refused because the budget for the day was used up.
    #[must_use]
    pub fn daily_budget_sheds(&self) -> u64 {
        self.write_budget.refused
    }
}

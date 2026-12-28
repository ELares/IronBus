// SPDX-License-Identifier: MIT OR Apache-2.0
//! What is different if the broker stores everything in memory (`--storage memory`, #443).
//!
//! All streams share a limited memory ([`EphemeralFs::with_size`](ironbus_storage::fs::EphemeralFs::with_size)), and open
//! transactions do, too. On a full disk, somebody can make room, or give it more. Here, only the broker itself can. So before
//! the memory is full, it deletes messages that all consumers have read, as far as retention allows it. They always come from
//! the log with the most messages, so the logs keep about as much as each other, and none of them can take the room of the
//! others for good.
//!
//! Nothing is there any more after the broker ([`Filesystem::is_ephemeral`]). So neither it nor the storage writes what only the
//! next one could use, such as the positions of the groups. This is also true for dead letters, which can only be read while no
//! broker is running, and for open transactions, which are in memory on a disk as well.

use super::{Engine, StoredLog};
use ironbus_core::clock::Clock;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::log::{Append, RetentionBounds};
use ironbus_storage::segment::StorageError;
use ironbus_storage::txn::TxnStore;
use std::collections::BinaryHeap;
use std::io;

/// How long to wait after a look for messages that has not found enough. A look goes through all logs.
const PAUSE_NANOS: u64 = 20_000_000;

/// A segment that is shorter is not finished early.
const SHORTEST_SEGMENT_BYTES: u64 = 64 << 10;

/// More than the frame of a message, and the header and footer of a new segment for it.
const OVERHEAD_BYTES: u64 = 1024;

/// The memory for messages.
struct Memory {
    total: u64,
    /// How much of it the messages of the open transactions take. They are in no log.
    open: u64,
    free: u64,
}

impl Memory {
    /// Whether `message` fits if the logs delete all others.
    fn can_fit(&self, message: &Append<'_>) -> bool {
        needed_for(message).saturating_add(self.open) <= self.total
    }
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Whether nothing that the engine stores is there any more after it.
    pub(super) fn is_in_memory(&self) -> bool {
        self.log.filesystem().is_ephemeral()
    }

    /// The memory for messages. `None` on a disk, or if there is no limit.
    fn memory(&self) -> Option<Memory> {
        if !self.is_in_memory() {
            return None;
        }
        let space = self.log.filesystem().disk_space()?;
        let kept = space.min_free(self.log.config().min_free_bytes);
        let open = self.txn.as_ref().map_or(0, TxnStore::message_bytes);
        Some(Memory {
            total: space.total.saturating_sub(kept),
            open,
            free: space.free.saturating_sub(kept.saturating_add(open)),
        })
    }

    /// Refuses `message` if there is no memory for it. Its log would not always do that: it only looks at what is free from
    /// time to time, and it does not know of the open transactions.
    ///
    /// # Errors
    /// [`StorageError::DiskFull`].
    pub(super) fn check_memory(&self, message: &Append<'_>) -> Result<(), StorageError> {
        let is_full = |memory: Memory| needed_for(message) > memory.free;
        // The message of a transaction has its memory since that was prepared.
        if !self.is_committing && self.memory().is_some_and(is_full) {
            return Err(StorageError::DiskFull(io::ErrorKind::OutOfMemory.into()));
        }
        Ok(())
    }

    /// Deletes messages that no consumer needs, as far as retention allows it, if less than an eighth of the memory is free,
    /// or less than `message` takes. If this only began when there is nothing left, each message that comes before the
    /// consumers have read the last ones would be refused.
    pub(super) fn keep_memory_free(&mut self, message: &Append<'_>) {
        let Some(memory) = self.memory() else {
            return;
        };
        let needed = needed_for(message);
        let least = needed.max(memory.total / 8);
        let now = self.log.now_monotonic();
        let is_useless = !memory.can_fit(message) || self.retention == RetentionBounds::default();
        if memory.free >= least || is_useless || now < self.memory_resumes_at {
            return;
        }
        // A little more, so that not every message has to look for its own.
        let enough = least + memory.total / 64;
        let mut free = memory.free;
        let mut logs = BinaryHeap::from(self.stored_logs());
        while free < enough {
            let Some(mut stored) = logs.pop() else {
                let end = self.log.now_monotonic();
                let pause = PAUSE_NANOS.max(end.saturating_sub(now).saturating_mul(10));
                self.memory_resumes_at = end.saturating_add(pause);
                return;
            };
            let deleted = self.reap_read(&stored);
            if deleted > 0 {
                free = free.saturating_add(deleted);
                stored.bytes = stored.bytes.saturating_sub(deleted);
                logs.push(stored);
            } else {
                self.finish_segment_early(&stored);
            }
        }
    }

    /// Finishes the segment that a log writes to if that is much of the log. A segment can only go as a whole, so its first
    /// messages would stay as long as consumers do not have the newest one. For a busy stream, that could be always.
    fn finish_segment_early(&mut self, stored: &StoredLog) {
        let bytes = SHORTEST_SEGMENT_BYTES.max(stored.bytes / 4);
        let finished = match self.shared_wal_of(&stored.log) {
            Some(wal) => wal.finish_active_segment(bytes),
            None => match self.log_mut(&stored.log) {
                Some(log) => log.finish_active_segment(bytes),
                None => Ok(()),
            },
        };
        if let Err(error) = finished {
            self.log_housekeeping_failure(stored.log.stream.name(), "retention", &error);
        }
        // This makes all messages visible that are in it.
        self.wake_all(&stored.log);
    }

    /// Deletes the oldest messages of the log with the most to make room for `message`, whether or not they were read, and
    /// returns how many bytes they had. `None` if this is not allowed, or if it cannot help.
    pub(super) fn drop_oldest_in_memory(
        &mut self,
        message: &Append<'_>,
    ) -> Result<Option<u64>, StorageError> {
        let can_fit = |memory: Memory| memory.can_fit(message);
        if !self.drops_oldest() || !self.memory().is_some_and(can_fit) {
            return Ok(None);
        }
        let Some(StoredLog { log, .. }) = self.stored_logs().into_iter().max() else {
            return Ok(None);
        };
        let dropped = match self.shared_wal_of(&log) {
            Some(wal) => wal.drop_oldest_segment()?,
            None => match self.log_mut(&log) {
                Some(log) => log.drop_oldest_segment()?,
                None => None,
            },
        };
        Ok(dropped.map(|dropped| self.note_dropped(log.stream.name(), dropped)))
    }

    /// Says that the memory is full if `error` says that the disk is.
    pub(super) fn about_memory(&self, error: StorageError) -> StorageError {
        match (error, self.memory()) {
            (StorageError::DiskFull(_), Some(memory)) => StorageError::AtCapacity {
                durable_bytes: memory.total - memory.free,
                cap: memory.total,
            },
            (error, _) => error,
        }
    }
}

fn needed_for(message: &Append<'_>) -> u64 {
    let len = message.key.len() + message.headers.len() + message.payload.len();
    len as u64 + OVERHEAD_BYTES
}

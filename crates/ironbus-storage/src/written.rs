// SPDX-License-Identifier: MIT OR Apache-2.0
//! Counts how much is written to a disk (#118).
//!
//! Flash storage, such as an SD card, only survives so many writes. What counts for it is not how many bytes a program writes to
//! its files, but what the disk has to write because of that, and these are always whole blocks. If a message of 100 bytes is
//! synced on its own, the disk writes 4 KiB for it.
//!
//! The count does not have what the file system writes for itself, such as its journal, or what the disk does on its own.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// Nearly every file system writes so many bytes at least.
pub(crate) const BLOCK_BYTES: u64 = 4096;

/// How many bytes were written to the files in a directory and in all directories below it. A clone is the same count.
#[derive(Clone, Debug, Default)]
pub struct WrittenBytes(Arc<AtomicU64>);

impl WrittenBytes {
    /// How many it is until now.
    #[must_use]
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    /// Adds bytes that the disk writes exactly like that.
    pub(crate) fn add(&self, bytes: u64) {
        self.0.fetch_add(bytes, Ordering::Relaxed);
    }
}

/// Counts what is written to one file.
///
/// At first, these are only the bytes themselves, because the operating system can still write them together with others. A sync
/// adds what is missing to whole blocks.
#[derive(Debug, Default)]
pub(crate) struct FileWrites {
    all: WrittenBytes,
    unsynced: Mutex<Unsynced>,
}

/// What was written since the last sync.
#[derive(Debug, Default)]
struct Unsynced {
    bytes: u64,
    /// How many blocks each write has touched, all added up.
    blocks: u64,
    /// All writes are from here
    start: u64,
    /// up to here.
    end: u64,
}

impl FileWrites {
    /// The writes to a file that count for `all`.
    pub(crate) fn of(all: &WrittenBytes) -> FileWrites {
        FileWrites {
            all: all.clone(),
            unsynced: Mutex::default(),
        }
    }

    /// Call this after `len` bytes were written at `offset`.
    pub(crate) fn has_written(&self, offset: u64, len: usize) {
        if len == 0 {
            return;
        }
        let len = len as u64;
        let end = offset.saturating_add(len);
        let mut unsynced = self.lock();
        unsynced.start = match unsynced.bytes {
            0 => offset,
            _ => unsynced.start.min(offset),
        };
        unsynced.end = unsynced.end.max(end);
        unsynced.bytes = unsynced.bytes.saturating_add(len);
        unsynced.blocks = unsynced.blocks.saturating_add(blocks_in(offset, end));
        drop(unsynced);
        self.all.add(len);
    }

    /// Call this before a sync. What is written while that goes on belongs to the next one.
    pub(crate) fn will_sync(&self) {
        let unsynced = std::mem::take(&mut *self.lock());
        // Writes that follow each other share blocks. If they are far away from each other, nothing is written between them.
        let blocks = unsynced.blocks.min(blocks_in(unsynced.start, unsynced.end));
        let bytes = blocks.saturating_mul(BLOCK_BYTES);
        self.all.add(bytes.saturating_sub(unsynced.bytes));
    }

    // The numbers fit together at any time.
    fn lock(&self) -> MutexGuard<'_, Unsynced> {
        self.unsynced.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// How many blocks have at least one of the bytes from `start` up to `end`.
fn blocks_in(start: u64, end: u64) -> u64 {
    end.div_ceil(BLOCK_BYTES) - start / BLOCK_BYTES
}

/// The file with a [`WrittenOnDay`] in the data directory of a broker that may only write so much on one day. A backup does not
/// have it, because it is about the disk and not about what is stored there.
pub const WRITTEN_FILE: &str = "written.ckpt";

/// How much was written on a certain day.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WrittenOnDay {
    /// How many days it is after 1970-01-01, in UTC.
    pub day: u64,
    /// How many bytes were written on it.
    pub bytes: u64,
}

impl WrittenOnDay {
    /// The content of [`WRITTEN_FILE`], which is a [`Checkpoint`](crate::checkpoint::Checkpoint).
    #[must_use]
    pub fn encode(self) -> [u8; 16] {
        let mut content = [0; 16];
        content[..8].copy_from_slice(&self.day.to_le_bytes());
        content[8..].copy_from_slice(&self.bytes.to_le_bytes());
        content
    }

    /// `None` if the content is anything else.
    #[must_use]
    pub fn decode(content: &[u8]) -> Option<WrittenOnDay> {
        let (day, bytes) = content.split_first_chunk()?;
        Some(WrittenOnDay {
            day: u64::from_le_bytes(*day),
            bytes: u64::from_le_bytes(bytes.try_into().ok()?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// How many bytes these writes (offset, length) are, before and after a sync.
    fn count(writes: &[(u64, usize)]) -> [u64; 2] {
        let all = WrittenBytes::default();
        let file = FileWrites::of(&all);
        for (offset, len) in writes {
            file.has_written(*offset, *len);
        }
        let unsynced = all.get();
        file.will_sync();
        let synced = all.get();
        // There is nothing new for a second one.
        file.will_sync();
        assert_eq!(all.get(), synced);
        [unsynced, synced]
    }

    #[test]
    fn a_sync_writes_whole_blocks() {
        assert_eq!(count(&[]), [0, 0]);
        assert_eq!(count(&[(0, 0)]), [0, 0]);
        assert_eq!(count(&[(0, 1)]), [1, 4096]);
        assert_eq!(count(&[(4096, 4096)]), [4096, 4096]);
        // These bytes are in two blocks.
        assert_eq!(count(&[(4095, 2)]), [2, 8192]);
        assert_eq!(count(&[(100, 10_000)]), [10_000, 12_288]);
    }

    #[test]
    fn writes_that_follow_each_other_share_blocks() {
        assert_eq!(count(&[(0, 100), (100, 100), (200, 100)]), [300, 4096]);
        assert_eq!(count(&[(4000, 90), (4090, 90)]), [180, 8192]);
        // In any order.
        assert_eq!(count(&[(200, 100), (0, 100), (100, 100)]), [300, 4096]);
        // What is between two writes is not written.
        assert_eq!(count(&[(0, 100), (1 << 30, 100)]), [200, 8192]);
    }

    /// Whoever writes the same bytes again before a sync can have written them twice, because the operating system does not wait for
    /// one.
    #[test]
    fn a_block_that_is_written_again_counts_again() {
        assert_eq!(count(&[(0, 4096), (0, 4096), (0, 4096)]), [12_288, 12_288]);
        let all = WrittenBytes::default();
        let file = FileWrites::of(&all);
        for n in 1..=5 {
            file.has_written(n * 100, 100);
            file.will_sync();
            assert_eq!(all.get(), n * 4096);
        }
    }

    #[test]
    fn all_files_count_together() {
        let all = WrittenBytes::default();
        let files = [FileWrites::of(&all), FileWrites::of(&all.clone())];
        for file in &files {
            file.has_written(0, 5);
        }
        assert_eq!(all.get(), 10);
        files[0].will_sync();
        assert_eq!(all.get(), 4096 + 5);
        files[1].will_sync();
        assert_eq!(all.get(), 2 * 4096);
        all.add(3);
        assert_eq!(all.get(), 2 * 4096 + 3);
    }

    #[test]
    fn the_content_of_the_file_is_fixed() {
        let written = WrittenOnDay {
            day: 0x0102,
            bytes: 0x0304_0506,
        };
        let content = written.encode();
        assert_eq!(content, [2, 1, 0, 0, 0, 0, 0, 0, 6, 5, 4, 3, 0, 0, 0, 0]);
        assert_eq!(WrittenOnDay::decode(&content), Some(written));
        for len in [0, 7, 8, 15] {
            assert_eq!(WrittenOnDay::decode(&content[..len]), None);
        }
        assert_eq!(WrittenOnDay::decode(&[0; 17]), None);
    }
}

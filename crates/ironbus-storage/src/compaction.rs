// SPDX-License-Identifier: MIT OR Apache-2.0
//! Compaction: of all messages with the same key, the log only keeps the last one (#337, #83).
//!
//! It is off unless the operator turns it on, because it removes messages whether or not somebody has read them.
//!
//! # What stays
//!
//! - The last message of each key.
//! - Every message without a key.
//! - For some time, also a deletion, which is a message with a key and without content
//!   ([`CompactionConfig::tombstone_ttl_ms`]). So consumers that are not always there hear of it. After that, it only goes if
//!   the log has no older message of its key any more, which would otherwise count again.
//!
//! A message keeps its offset, so a compacted segment has gaps.
//!
//! # A pass
//!
//! When enough messages are new since the last pass, the next one starts:
//!
//! 1. It reads the keys of the new messages, and remembers where the last one of each is.
//! 2. From the start of the log on, it looks at what these leave of each segment, compacted or not. Without this, what an
//!    earlier pass has kept would stay for good.
//! 3. It puts what is left of some segments next to each other together in a new one (`pass::plan`), which takes their
//!    place. If a segment loses nothing, it stays as it is. Then the pass goes on with the second step.
//!
//! It only deals with finished segments, never with the one that is being written. Damaged segments stay as they are: a new one
//! could not tell the damaged messages from the ones that were left out on purpose.
//!
//! The reading and writing is done by a thread in the background, so that the messages of a broker do not have to wait for it.
//!
//! # After a crash
//!
//! The new segment only counts once it is complete. The old ones are deleted after that. So at any time, the files have all
//! messages, and `sort_out` finds out which ones a start needs. For that, a compacted segment says at its end which offsets it
//! covers ([`CompactionMeta`](ironbus_core::segment::CompactionMeta)).

use crate::segment::{Coverage, RecoveryScan};
use std::ops::Range;

pub(crate) mod pass;

/// How long a deletion stays if nothing else is set: 24 hours, in milliseconds.
pub const DEFAULT_TOMBSTONE_TTL_MS: u64 = 24 * 60 * 60 * 1000;

/// Which part of the log has to be new before a pass starts if nothing else is set, in thousandths.
pub const DEFAULT_MIN_DIRTY_RATIO_PERMILLE: u32 = 500;

/// How many segments go into a new one at most if nothing else is set.
pub const DEFAULT_MAX_SOURCE_SEGMENTS: usize = 8;

/// How many keys a pass can remember if nothing else is set. They take 25 MiB.
pub const DEFAULT_MAX_KEYS: usize = 7 << 17;

/// How many bytes a hash table takes for each of its places. It always has places for a power of two of keys, and at least
/// an eighth of them is empty.
const PLACE_BYTES: u64 = 25;

/// What a pass needs besides the keys: the part of a segment that it reads, what it has not written yet, and the stack of its
/// thread. If a message is longer than that, it needs more.
const BUFFER_BYTES: u64 = 512 * 1024;

/// Whether and how a log is compacted. The default is not at all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompactionConfig {
    /// Whether the log is compacted.
    pub enabled: bool,
    /// A pass starts when the messages that are new since the last one take up at least this part of the finished segments, in
    /// thousandths. It reads all of them, so with a low number, the broker reads much to win little.
    pub min_dirty_ratio_permille: u32,
    /// Whether any new messages are enough for a pass if the log is at its size limit or the disk is full. Without that, a log
    /// that deletes nothing else to make room could never take another message. For one that does, this would be a pass for
    /// each segment.
    pub when_full: bool,
    /// How old a deletion has to be before it can go, in milliseconds.
    pub tombstone_ttl_ms: u64,
    /// How many segments go into a new one at most. Those of which nothing is left do not count. A pass has so many files open
    /// at the same time.
    pub max_source_segments: usize,
    /// How many different keys a pass can remember ([`CompactionConfig::keys_in`]). If there are more among the new messages,
    /// the next pass goes on where this one has to stop.
    pub max_keys: usize,
    /// How much of what the log keeps free ([`LogConfig::min_free_bytes`](crate::log::LogConfig::min_free_bytes)) the new
    /// segment can take until the old ones are gone. `None`, the default, is half of it.
    pub spare_bytes: Option<u64>,
    /// Who does what takes long.
    pub mode: CompactionMode,
    /// Whether nothing goes on for now. A pass that has begun stays, and goes on later.
    pub is_paused: bool,
}

/// How [`Log::maybe_compact`](crate::log::Log::maybe_compact) does its work.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CompactionMode {
    /// It does a whole pass, and returns when that is over.
    #[default]
    AtOnce,
    /// Each call does a step. So tests can do something else between two of them.
    InSteps,
    /// As before, but a thread in the background does the steps, and a call that comes too early returns at once.
    InBackground,
}

impl Default for CompactionConfig {
    fn default() -> CompactionConfig {
        CompactionConfig {
            enabled: false,
            min_dirty_ratio_permille: DEFAULT_MIN_DIRTY_RATIO_PERMILLE,
            when_full: true,
            tombstone_ttl_ms: DEFAULT_TOMBSTONE_TTL_MS,
            max_source_segments: DEFAULT_MAX_SOURCE_SEGMENTS,
            max_keys: DEFAULT_MAX_KEYS,
            spare_bytes: None,
            mode: CompactionMode::AtOnce,
            is_paused: false,
        }
    }
}

impl CompactionConfig {
    /// The defaults, but with compaction.
    #[must_use]
    pub fn enabled() -> CompactionConfig {
        CompactionConfig {
            enabled: true,
            ..CompactionConfig::default()
        }
    }

    /// How many keys a pass can remember in so many bytes.
    #[must_use]
    pub fn keys_in(bytes: u64) -> usize {
        let places = (bytes / PLACE_BYTES)
            .checked_ilog2()
            .map_or(0, |n| 1u64 << n);
        usize::try_from(places / 8 * 7).unwrap_or(usize::MAX)
    }

    /// How much memory the compaction needs at most, for all logs together: in the background, only one has a pass at a time.
    /// Longer messages need more ([`crate::segment`] has the limits).
    #[must_use]
    pub fn memory_bytes(&self) -> u64 {
        if !self.enabled {
            return 0;
        }
        let places = (self.max_keys as u64).max(7).div_ceil(7).saturating_mul(8);
        let places = places.checked_next_power_of_two().unwrap_or(u64::MAX);
        places
            .saturating_mul(PLACE_BYTES)
            .saturating_add(BUFFER_BYTES)
    }
}

/// What a pass has done. If all fields are 0, nothing has changed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CompactionOutcome {
    /// The last segment that it has written.
    pub compacted_segment_id: Option<u64>,
    /// How many segments were replaced by new ones.
    pub source_segments: u64,
    /// How many messages the new ones have.
    pub survivors: u64,
    /// How many messages are gone.
    pub dropped: u64,
    /// The first offset of the segments that were replaced.
    pub covered_base_offset: u64,
    /// The offset after the last one of these segments.
    pub covered_end_offset: u64,
}

/// Separates the segments of a log, as `scans` shows them by ascending id, from what an interrupted compaction has left behind.
/// Returns those of the log in the order of their records, and the ids of the other files.
///
/// A compaction writes a segment that takes the place of older ones, and deletes these when it is safe on the disk. So after a
/// crash, some of the records can be there twice:
/// - If the new segment is whole, the older ones are not needed any more.
/// - If it is not, but they still have all of its records, the compaction was interrupted before that. The new segment can also
///   have been finished and then damaged, but that makes no difference.
/// - If they do not, the new segment is damaged, and nothing else has these records.
pub(crate) fn sort_out(mut scans: Vec<RecoveryScan>) -> (Vec<RecoveryScan>, Vec<u64>) {
    let id = |scan: &RecoveryScan| scan.header.segment_id;
    let compacted = scans.iter().filter(|scan| scan.covers.is_some());
    let compacted: Vec<u64> = compacted.map(id).collect();
    let mut leftovers = Vec::new();
    if compacted.is_empty() {
        return (scans, leftovers);
    }
    // The last compaction comes first, because it can have replaced segments that were compacted before.
    for new in compacted.into_iter().rev() {
        let Some(scan) = scans.iter().find(|scan| id(scan) == new) else {
            continue; // replaced
        };
        let range = scan.offsets();
        let is_whole = scan.damaged.is_empty() && matches!(&scan.covers, Some(Coverage::Known(_)));
        let older = scans.iter().filter(|scan| id(scan) < new);
        let superfluous: Vec<u64> = if !is_whole && has_all(&range, offsets_of(older.clone())) {
            vec![new]
        } else {
            // An empty one right behind it is the one that the log writes to.
            let is_inside =
                |older: &Range<u64>| range.contains(&older.start) && older.end <= range.end;
            let inside = older.filter(|scan| is_inside(&scan.offsets()));
            inside.map(id).collect()
        };
        scans.retain(|scan| !superfluous.contains(&id(scan)));
        leftovers.extend(superfluous);
    }
    leftovers.sort_unstable();
    // One that stands for nothing comes before the one that starts at the same offset.
    scans.sort_by_key(|scan| (scan.offsets().start, scan.offsets().end));
    // Only the newest of the segments that are not compacted ends anywhere, and nothing comes after it. If something does, it is a
    // compacted one whose header and end are both damaged. Then it is not known what it has lost, unless the one after it says so.
    let ordinary = scans.iter().filter(|scan| scan.covers.is_none());
    let newest = ordinary.map(id).max();
    for i in 0..scans.len() {
        let before = i.checked_sub(1).map(|before| &scans[before]);
        let before = before.filter(|before| Some(id(before)) != newest);
        let before = before.map(|before| before.offsets().end);
        let after = scans.get(i + 1).map(|after| after.offsets().start);
        scans[i].settle_coverage(before, after);
    }
    (scans, leftovers)
}

fn offsets_of<'a>(segments: impl Iterator<Item = &'a RecoveryScan>) -> Vec<Range<u64>> {
    segments.map(RecoveryScan::offsets).collect()
}

/// Whether there is no gap in `range` where no segment has records, or has had them before a compaction. They have these `offsets`.
pub(crate) fn has_all(range: &Range<u64>, mut offsets: Vec<Range<u64>>) -> bool {
    offsets.sort_unstable_by_key(|offsets| offsets.start);
    let end = offsets.iter().fold(range.start, |end, offsets| {
        if offsets.start <= end {
            end.max(offsets.end)
        } else {
            end
        }
    });
    range.end <= end
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_of_keys_fits_into_its_memory() {
        let table = |max_keys| {
            let config = CompactionConfig {
                max_keys,
                ..CompactionConfig::enabled()
            };
            config.memory_bytes() - BUFFER_BYTES
        };
        assert_eq!(table(DEFAULT_MAX_KEYS), 25 << 20);
        assert_eq!(CompactionConfig::keys_in(25 << 20), DEFAULT_MAX_KEYS);
        for (bytes, keys) in [
            (0, 0),
            (199, 0),
            (200, 7),
            (399, 7),
            (400, 14),
            (1 << 20, 28_672),
        ] {
            assert_eq!(CompactionConfig::keys_in(bytes), keys, "{bytes}");
            assert!(bytes < 200 || table(keys) <= bytes, "{bytes}");
        }
        assert!(table(8) > table(7));
        assert_eq!(table(usize::MAX), u64::MAX - BUFFER_BYTES);
        assert_eq!(CompactionConfig::default().memory_bytes(), 0);
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! A read takes from the disk what it returns, and only a few KiB more. What it throws away costs time and memory, and a
//! single message can have many MiB.

use ironbus_core::clock::ManualClock;
use ironbus_core::format::{RECORD_HEADER_LEN, RECORD_TRAILER_LEN, SEGMENT_HEADER_LEN};
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::limited::LimitedFs;
use ironbus_storage::log::{Append, DamagedSegments, Log, LogConfig};
use ironbus_storage::naming::{segment_file_name, segment_ids};
use ironbus_storage::segment::{OwnedRecord, StorageError};
use ironbus_storage::shared_wal::SharedWal;
use ironbus_storage::sim::SplitMix64;
use ironbus_storage::streamset::StreamId;
use std::ops::Range;

/// A seek index knows where a message starts for each 4 KiB of messages, and for each message that has as many.
const STRIDE: usize = 4096;

/// The first read of a segment opens it. That takes its header, and the last bytes, which could be a footer.
const OPENING: usize = 64 + 32;

/// How much is read at a time if many messages have to be looked at.
const WINDOW: u64 = 256 * 1024;

/// The ways to read a log.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
    /// Message by message.
    Records,
    /// The bytes as they are on the disk.
    Raw,
    /// The same, for the kernel to send.
    #[cfg(unix)]
    Spliced,
    /// Without the log, message by message.
    Unlocked,
    /// Without the log, the bytes as they are on the disk.
    UnlockedRaw,
}

struct Rig<F: Filesystem> {
    log: Log<FaultFs<F>, ManualClock>,
    disk: FaultControl,
    /// How many bytes each message takes up on the disk.
    sizes: Vec<usize>,
    /// The messages in each finished segment, and in the unfinished one.
    segments: Vec<Range<usize>>,
}

fn config() -> LogConfig {
    LogConfig {
        max_segment_bytes: 1 << 30,
        ..LogConfig::default()
    }
}

fn open<F: Filesystem>(fs: F) -> (Log<FaultFs<F>, ManualClock>, FaultControl) {
    let (fs, disk) = FaultFs::new(fs);
    (Log::open(fs, ManualClock::new(), config()).unwrap(), disk)
}

fn message(payload: &[u8]) -> Append<'_> {
    Append {
        timestamp_ms: 0,
        flags: RecordFlags::EMPTY,
        key: b"",
        headers: b"",
        payload,
    }
}

impl<F: Filesystem + Clone> Rig<F> {
    /// Writes payloads with these lengths, a segment for each list.
    fn new(fs: F, segments: &[Vec<usize>]) -> Rig<F> {
        let (mut log, disk) = open(fs);
        let (mut sizes, mut ranges) = (Vec::new(), Vec::new());
        for (number, payloads) in segments.iter().enumerate() {
            if number > 0 {
                log.seal_active_segment().unwrap();
            }
            for &len in payloads {
                log.append(&message(&vec![1; len])).unwrap();
            }
            ranges.push(sizes.len()..sizes.len() + payloads.len());
            let is_long = |len: usize| len >= 64 * 1024;
            sizes.extend(
                payloads
                    .iter()
                    .map(|&len| 44 + len + usize::from(is_long(len)) * 8),
            );
        }
        log.sync().unwrap();
        Rig {
            log,
            disk,
            sizes,
            segments: ranges,
        }
    }

    /// The same messages after a restart. The indexes are made anew then.
    fn restarted(self) -> Rig<F> {
        let (log, disk) = open(self.log.filesystem().inner().clone());
        Rig { log, disk, ..self }
    }

    /// Reads from this message on. Returns how many came, and how many bytes were read from the disk.
    fn read(&self, way: Way, start: usize, max: usize, max_bytes: Option<usize>) -> (usize, usize) {
        let from = Offset::new(start as u64);
        let plane = self.log.read_plane().unwrap();
        let before = self.disk.read_bytes();
        let count = match way {
            Way::Records => self.log.read_range(from, max, max_bytes).unwrap().len(),
            Way::Raw => {
                let (run, _) = self.log.read_range_raw(from, max, max_bytes).unwrap();
                usize::try_from(run.record_count).unwrap()
            }
            #[cfg(unix)]
            Way::Spliced => {
                let (run, _) = self.log.read_range_fd_range(from, max, max_bytes).unwrap();
                run.map_or(0, |run| usize::try_from(run.record_count()).unwrap())
            }
            Way::Unlocked => plane
                .read_range(from, max, max_bytes)
                .unwrap()
                .records
                .len(),
            Way::UnlockedRaw => {
                let read = plane.read_range_raw(from, max, max_bytes).unwrap();
                usize::try_from(read.run.record_count).unwrap()
            }
        };
        let read = self.disk.read_bytes() - before;
        (count, usize::try_from(read).unwrap())
    }

    /// Which messages a read may return: the first one whatever its size, and the others as long as they fit.
    fn allowed(&self, wanted: Range<usize>, max_bytes: Option<usize>) -> Range<usize> {
        let mut left = max_bytes.unwrap_or(usize::MAX);
        let mut end = wanted.start;
        while end < wanted.end && (end == wanted.start || self.sizes[end] <= left) {
            left = left.saturating_sub(self.sizes[end]);
            end += 1;
        }
        wanted.start..end
    }

    /// How many bytes a read of these messages may take at most, without the short ones next to them. It can be unclear by one
    /// stride where the first message starts. So there can be a message in there that would fit if there was that much more
    /// room.
    fn most(&self, wanted: Range<usize>, max_bytes: Option<usize>) -> usize {
        let unclear = self.allowed(wanted, max_bytes.map(|max| max + STRIDE));
        self.sizes[unclear].iter().sum()
    }

    /// Limits for a read of these messages: none, room for none but the first one, as much as each number of them takes, and
    /// one byte less.
    fn limits(&self, messages: Range<usize>) -> Vec<Option<usize>> {
        let mut limits = vec![None, Some(0)];
        let mut sum = 0;
        for size in &self.sizes[messages] {
            sum += size;
            limits.extend([Some(sum), Some(sum - 1)]);
        }
        limits
    }

    /// Checks a read in every way that there is on this disk.
    fn check(&self, ways: &[Way], start: usize, max: usize, max_bytes: Option<usize>) {
        let unfinished = self.segments.len() - 1;
        let segment = self
            .segments
            .iter()
            .position(|range| range.contains(&start));
        let segment = segment.unwrap();
        for &way in ways {
            let case = format!("{way:?}, {start}, {max}, {max_bytes:?}");
            let (count, read) = self.read(way, start, max, max_bytes);
            let last_segment = match way {
                // One run is from one file.
                Way::Raw | Way::UnlockedRaw => segment,
                #[cfg(unix)]
                Way::Spliced => segment,
                Way::Records => unfinished,
                Way::Unlocked => unfinished.saturating_sub(1),
            };
            let is_unlocked = matches!(way, Way::Unlocked | Way::UnlockedRaw);
            if is_unlocked && segment == unfinished {
                assert_eq!((count, read), (0, 0), "{case}");
                continue;
            }
            let end = self.segments[last_segment]
                .end
                .min(start.saturating_add(max));
            let allowed = self.allowed(start..end, max_bytes);
            assert_eq!(count, allowed.len(), "{case}");

            let mut most = self.most(start..end, max_bytes);
            // In each segment, there are messages before and after those. The next one is only looked at if there is room left.
            let used: usize = self.sizes[allowed.clone()].iter().sum();
            let is_full = count == max || max_bytes.is_some_and(|max| used >= max);
            let end = allowed.end + usize::from(!is_full);
            let touched = |range: &&Range<usize>| range.start < end && range.end > start;
            let touched = self.segments.iter().filter(touched).count();
            most += touched * (3 * STRIDE + OPENING);
            // The first message of the next segment is only known when it has been read.
            if touched > 1 {
                most += self.sizes.iter().max().unwrap();
            }
            assert!(
                read <= most,
                "{case}: {read} bytes for {allowed:?}, at most {most}"
            );
        }
    }
}

const WAYS: [Way; 4] = [Way::Records, Way::Raw, Way::Unlocked, Way::UnlockedRaw];

/// Lengths of payloads: many short ones, some that have about as much as is between two positions in an index, and a few
/// long ones.
fn random_lengths(rng: &mut SplitMix64, count: usize) -> Vec<usize> {
    let mut below = |n: u64| usize::try_from(rng.next_u64() % n).unwrap();
    let mut lengths = Vec::new();
    for _ in 0..count {
        lengths.push(match below(8) {
            0 => below(30_000),
            1 => 3_950 + below(200),
            2 | 3 => below(3_000),
            _ => below(150),
        });
    }
    lengths
}

/// Three finished segments and an unfinished one, before and after a restart.
fn check_random_reads<F: Filesystem + Clone>(fs: F, seed: u64, count: usize, ways: &[Way]) {
    let rng = &mut SplitMix64::new(seed);
    let segments = [(); 4].map(|()| random_lengths(rng, count));
    let mut rig = Rig::new(fs, &segments);
    for is_restarted in [false, true] {
        if is_restarted {
            rig = rig.restarted();
        }
        let messages = rig.sizes.len();
        // An index is made when it is first needed, and that takes the whole segment.
        for range in rig.segments.clone() {
            for &way in ways {
                rig.read(way, range.start, 1, None);
            }
        }
        let mut below = |n: u64| usize::try_from(rng.next_u64() % n).unwrap();
        for _ in 0..200 {
            let start = below(messages as u64);
            let max = [1, 1 + below(20), 1_000][below(3)];
            let max_bytes = [None, Some(below(3_000)), Some(below(100_000))][below(3)];
            rig.check(ways, start, max, max_bytes);
        }
    }
}

#[test]
fn a_read_takes_little_more_from_the_disk_than_it_returns() {
    for seed in 0..40 {
        check_random_reads(InMemoryFs::new(), seed, 60, &WAYS);
    }
}

/// The kernel can only send messages from real files. The broker reads them first, to see where they start.
#[cfg(unix)]
#[test]
fn a_read_takes_little_more_from_real_files_than_it_returns() {
    for seed in 0..5 {
        let dir = tempfile::tempdir().unwrap();
        let fs = ironbus_storage::fs::StdFs::new(dir.path().to_path_buf());
        let ways = [WAYS.as_slice(), &[Way::Spliced]].concat();
        check_random_reads(fs, seed, 60, &ways);
    }
}

/// An index knows where each long message starts. So nothing of a long message is read if it does not fit into the answer.
/// Only from 8 KiB on, it is certain that there is one message between two positions, and not several.
#[test]
fn no_long_message_is_read_for_nothing() {
    let lengths = [
        100_000,
        4_052,
        5_000,
        1 << 20,
        70_000,
        4_052,
        9_000,
        300_000,
    ];
    let mut rig = Rig::new(InMemoryFs::new(), &[lengths.to_vec(), Vec::new()]);
    for is_restarted in [false, true] {
        if is_restarted {
            rig = rig.restarted();
        }
        for way in WAYS {
            rig.read(way, 0, 1, None);
            for start in 0..lengths.len() {
                for max in 1..=lengths.len() {
                    for max_bytes in rig.limits(start..lengths.len()) {
                        let (count, read) = rig.read(way, start, max, max_bytes);
                        let end = lengths.len().min(start + max);
                        let allowed = rig.allowed(start..end, max_bytes);
                        let size: usize = rig.sizes[allowed.clone()].iter().sum();
                        let case = format!("{way:?}, {start}, {max}, {max_bytes:?}");
                        assert_eq!(count, allowed.len(), "{case}");
                        let next = rig.sizes.get(allowed.end).copied().unwrap_or(0);
                        let is_short = count < max && next > 0 && next < 2 * STRIDE;
                        let more = if is_short { next } else { 1 };
                        assert!((size..size + more).contains(&read), "{case}: {read}");
                    }
                }
            }
        }
    }
}

/// The log can tell that a message is long without a look at it. It is certain about that from 8 KiB on.
#[test]
fn the_log_knows_which_messages_are_long() {
    for seed in 0..10 {
        let rng = &mut SplitMix64::new(seed);
        let mut lengths = [(); 3].map(|()| random_lengths(rng, 60));
        // The last message of a segment can be a long one, too.
        lengths
            .iter_mut()
            .step_by(2)
            .for_each(|segment| segment.push(9_000));
        let mut rig = Rig::new(InMemoryFs::new(), &lengths);
        for is_restarted in [false, true] {
            if is_restarted {
                rig = rig.restarted();
            }
            for range in rig.segments.clone() {
                rig.read(Way::Records, range.start, 1, None);
            }
            let before = rig.disk.read_bytes();
            for (number, &size) in rig.sizes.iter().enumerate() {
                for len in [0, 4_096, 8_191, 8_192, size - 1, size, usize::MAX] {
                    let is_longer = rig.log.is_longer_than(Offset::new(number as u64), len);
                    let is_known = size >= 2 * STRIDE;
                    let case = format!("{seed}, {is_restarted}, {number}: {size}, {len}");
                    assert_eq!(is_longer, is_known && size > len, "{case}");
                }
            }
            let end = rig.sizes.len() as u64;
            for number in [end, end + 1, u64::MAX] {
                assert!(!rig.log.is_longer_than(Offset::new(number), 0));
            }
            assert_eq!(rig.disk.read_bytes(), before);
        }
        // It says nothing about a message that is not there yet.
        let new = Offset::new(rig.sizes.len() as u64);
        rig.log.append(&message(&vec![1; 20_000])).unwrap();
        assert!(!rig.log.is_longer_than(new, 0), "{seed}");
        rig.log.sync().unwrap();
        rig.log.read_from(new, 1).unwrap();
        assert!(rig.log.is_longer_than(new, 20_000), "{seed}");
    }
}

#[test]
fn a_new_log_on_a_full_disk_knows_no_message() {
    let (log, _) = open(LimitedFs::new(InMemoryFs::new(), 0).0);
    assert_eq!(log.segment_count(), 0);
    for offset in [0, 1, u64::MAX] {
        assert!(!log.is_longer_than(Offset::new(offset), 0));
    }
}

/// A message keeps in memory what was read together with it, unless it is detached from that.
#[test]
fn a_detached_message_has_buffers_of_its_own() {
    let (mut log, _) = open(InMemoryFs::new());
    let message = Append {
        key: b"key",
        headers: b"headers",
        ..message(b"payload")
    };
    log.append_with_subject(&message, b"orders.eu").unwrap();
    log.append_with_stream_tag(&message, b"orders").unwrap();
    log.sync().unwrap();
    for read in log.read_range(Offset::ZERO, 10, None).unwrap() {
        let mut detached = read.clone();
        detached.detach();
        assert_eq!(detached, read);
        let [parts, own] = [read, detached]
            .map(|message| [message.key, message.headers, message.payload, message.name]);
        let is_copied = |number: usize| parts[number].as_ptr() != own[number].as_ptr();
        assert!(parts.iter().all(|part| !part.is_empty()));
        assert!((0..parts.len()).all(is_copied));
    }
}

/// A read has to step over the messages between the wanted one and the last one in the index. It does not look into them. So
/// if one of them is damaged, it takes no second read, and the damage is not reported before somebody wants that message.
#[test]
fn a_damaged_message_does_not_disturb_the_next_reads() {
    let rig = Rig::new(InMemoryFs::new(), &[vec![100; 20], Vec::new()]);
    let damaged = 4;
    let at = 64 + rig.sizes[..damaged].iter().sum::<usize>() + 50;
    let file = rig.log.filesystem().open("seg-0000000000000000.log");
    file.unwrap().write_all_at(&[0], at as u64).unwrap();
    let once = rig.sizes.iter().sum::<usize>() + OPENING;
    for start in damaged + 1..20 {
        for way in [Way::Records, Way::Raw] {
            let (count, read) = rig.read(way, start, 1, None);
            assert_eq!(count, 1, "{way:?}, {start}");
            assert!(read <= once, "{way:?}, {start}: {read}");
        }
    }
    let read = rig.log.read_range(Offset::new(damaged as u64), 1, None);
    assert!(matches!(read, Err(StorageError::Damaged(_))), "{read:?}");
}

/// Once a damaged message is known, a read ends before it and takes nothing of it from the disk. The index still knows where
/// the other long messages start.
#[test]
fn a_damaged_message_is_not_read_again() {
    let lengths = [
        100, 20_000, 100, 100, 50_000, 100, 200, 100_000, 100, 30_000,
    ];
    let rig = Rig::new(InMemoryFs::new(), &[lengths.to_vec(), Vec::new()]);
    let damaged = 4;
    let at = 64 + rig.sizes[..damaged].iter().sum::<usize>() + 1_000;
    let file = rig
        .log
        .filesystem()
        .open("seg-0000000000000000.log")
        .unwrap();
    file.write_all_at(&[0], at as u64).unwrap();
    let read = rig.log.read_range(Offset::new(damaged as u64), 1, None);
    assert!(matches!(read, Err(StorageError::Damaged(_))), "{read:?}");
    for (number, &size) in rig.sizes.iter().enumerate() {
        let is_long = rig.log.is_longer_than(Offset::new(number as u64), 10_000);
        assert_eq!(is_long, number != damaged && size > 10_000, "{number}");
    }
    for start in (0..lengths.len()).filter(|start| *start != damaged) {
        let end = if start < damaged {
            damaged
        } else {
            lengths.len()
        };
        for max in 1..=lengths.len() {
            for max_bytes in rig.limits(start..end) {
                let wanted = start..end.min(start + max);
                let expected = rig.allowed(wanted.clone(), max_bytes).len();
                // Short messages next to these can be read, too, but no long one.
                let most = rig.most(wanted, max_bytes) + 500;
                for way in [Way::Records, Way::Raw] {
                    let (count, read) = rig.read(way, start, max, max_bytes);
                    let case = format!("{way:?}, {start}, {max}, {max_bytes:?}");
                    assert_eq!(count, expected, "{case}");
                    assert!(read <= most, "{case}: {read} bytes, at most {most}");
                }
            }
        }
    }
}

/// A log with a compacted segment that has messages with these lengths, among others. Returns also what is left of them.
fn compacted(
    lengths: &[usize],
) -> (
    Log<FaultFs<InMemoryFs>, ManualClock>,
    FaultControl,
    Vec<OwnedRecord>,
) {
    let (mut log, disk) = open(InMemoryFs::new());
    for (number, &len) in lengths.iter().enumerate() {
        // Every third message has a key of its own. Of the others, only the last ones stay.
        let is_kept = number % 3 == 0;
        let key = format!("{is_kept} {}", if is_kept { number } else { number % 10 });
        let payload = vec![1; len];
        let message = Append {
            key: key.as_bytes(),
            ..message(&payload)
        };
        log.append(&message).unwrap();
        if number % 50 == 49 {
            log.seal_active_segment().unwrap();
        }
    }
    log.sync().unwrap();
    let outcome = log.maybe_compact(&CompactionConfig::enabled()).unwrap();
    assert!(outcome.dropped > 0 && log.segment_count() == 2);
    let left = log.read_range(Offset::ZERO, 1_000, None).unwrap();
    assert_eq!(left.len() as u64, outcome.survivors);
    (log, disk, left)
}

/// Nobody knows how many messages of a compacted segment there are in so many bytes. So a read goes on step by step.
#[test]
fn a_read_of_a_compacted_segment_takes_little_else() {
    for seed in 0..5 {
        let lengths = random_lengths(&mut SplitMix64::new(seed), 200);
        let (log, disk, left) = compacted(&lengths);
        let mut start = 0;
        for (first, message) in left.iter().enumerate() {
            let mut limits = vec![None, Some(0), Some(200), Some(5_000), Some(50_000)];
            // As much as a few messages take, and one byte less.
            let sizes = left[first..].iter().map(OwnedRecord::encoded_len);
            let sums = sizes.scan(0, |sum, size| {
                *sum += size;
                Some(*sum)
            });
            limits.extend(sums.take(6).flat_map(|sum| [Some(sum), Some(sum - 1)]));
            // There is nothing between the message before it and this one.
            for start in [start, message.offset.get()] {
                for max in [1, 2, 5, 1_000] {
                    for &max_bytes in &limits {
                        let before = disk.read_bytes();
                        let read = log.read_range(Offset::new(start), max, max_bytes).unwrap();
                        let taken = usize::try_from(disk.read_bytes() - before).unwrap();
                        let case = format!("{seed}, {start}, {max}, {max_bytes:?}");
                        assert_eq!(read, left[first..first + read.len()], "{case}");
                        let size: usize = read.iter().map(OwnedRecord::encoded_len).sum();
                        let is_complete = read.len() == max || first + read.len() == left.len();
                        let next = left.get(first + read.len()).map(OwnedRecord::encoded_len);
                        let is_full = max_bytes
                            .zip(next)
                            .is_some_and(|(max, next)| size + next > max);
                        assert!(is_complete || is_full, "{case}: {} messages", read.len());
                        let most = 2 * size + 4 * STRIDE;
                        assert!(taken <= most, "{case}: {taken} bytes for {size}");
                    }
                }
            }
            start = message.offset.get() + 1;
        }
    }
}

/// A consumer goes on after the last message that it has got. From there, the log can tell that the next one is long.
#[test]
fn the_log_knows_which_messages_of_a_compacted_segment_are_long() {
    for seed in 0..5 {
        let lengths = random_lengths(&mut SplitMix64::new(seed), 200);
        let (log, disk, left) = compacted(&lengths);
        let before = disk.read_bytes();
        let mut start = 0;
        for message in &left {
            let size = message.encoded_len();
            for len in [0, 4_096, 8_191, 8_192, size - 1, size, usize::MAX] {
                let case = format!("{seed}, {start}: {size}, {len}");
                let is_longer = |start| log.is_longer_than(Offset::new(start), len);
                assert_eq!(is_longer(start), size >= 2 * STRIDE && size > len, "{case}");
                for start in start + 1..=message.offset.get() {
                    assert!(!is_longer(start) || size > len, "{case}");
                }
            }
            start = message.offset.get() + 1;
        }
        assert!(!log.is_longer_than(Offset::new(start), 0));
        assert_eq!(disk.read_bytes(), before);
    }
}

/// A read finds all other messages and says what is missing. Only one of the damaged ones has a damaged header here: nobody
/// could tell where the messages between two of them are.
#[test]
fn damage_in_a_compacted_segment_costs_no_other_message() {
    for seed in 0..60 {
        let rng = &mut SplitMix64::new(seed);
        let lengths = random_lengths(rng, 200);
        let (mut log, _, left) = compacted(&lengths);
        if seed % 2 == 0 {
            // Then the index is not there yet.
            log = open(log.filesystem().inner().clone()).0;
        }
        let mut below = |n: usize| usize::try_from(rng.next_u64() % n as u64).unwrap();
        let ids = segment_ids(log.filesystem()).unwrap().into_iter();
        let files = ids.map(|id| log.filesystem().open(&segment_file_name(id)).unwrap());
        let file = files.max_by_key(|file| file.len().unwrap()).unwrap();
        // One or two pairs of messages next to each other, or with one in between.
        let mut damaged = Vec::new();
        for _ in 0..=below(2) {
            let first = below(left.len() - 2);
            damaged.extend([first, first + 1 + below(2)]);
        }
        damaged.sort_unstable();
        damaged.dedup();
        let with_header = damaged[below(damaged.len())];
        for &number in &damaged {
            let before = left[..number].iter().map(OwnedRecord::encoded_len);
            let start = SEGMENT_HEADER_LEN + before.sum::<usize>();
            let content = left[number].encoded_len() - RECORD_HEADER_LEN - RECORD_TRAILER_LEN;
            let at = if number == with_header {
                start + below(RECORD_HEADER_LEN)
            } else {
                start + RECORD_HEADER_LEN + below(content)
            };
            let mut byte = [0];
            file.read_exact_at(&mut byte, at as u64).unwrap();
            file.write_all_at(&[byte[0] ^ 0x10], at as u64).unwrap();
        }
        let is_damaged = |number: &usize| damaged.contains(number);
        let expected = (0..left.len()).filter(|number| !is_damaged(number));
        let expected: Vec<_> = expected.map(|number| left[number].clone()).collect();
        for (max, max_bytes) in [(1_000, None), (1, None), (7, Some(10_000))] {
            let (mut found, mut missing) = (Vec::new(), Vec::new());
            let mut next = 0;
            while next < 200 {
                match log.read_range(Offset::new(next), max, max_bytes) {
                    Ok(read) => {
                        found.extend(read);
                        let last: &OwnedRecord = found.last().unwrap();
                        assert!(last.offset.get() >= next, "{seed}: {next}");
                        next = last.offset.get() + 1;
                    }
                    Err(StorageError::Damaged(range)) => {
                        assert!(range.to > next, "{seed}: {next}, {range:?}");
                        next = range.to;
                        missing.push(range);
                    }
                    Err(e) => panic!("{seed}: {e}"),
                }
            }
            let offsets = |messages: &[OwnedRecord]| -> Vec<u64> {
                messages
                    .iter()
                    .map(|message| message.offset.get())
                    .collect()
            };
            assert_eq!(
                offsets(&found),
                offsets(&expected),
                "{seed}, {max}: {missing:?}"
            );
            assert!(found == expected, "{seed}, {max}");
            for &number in &damaged {
                let offset = left[number].offset.get();
                let is_told = missing.iter().any(|r| (r.from..r.to).contains(&offset));
                assert!(is_told, "{seed}, {max}: {offset}, {missing:?}");
            }
            assert_eq!(log.damaged(), missing, "{seed}, {max}");
        }
    }
}

/// A start that finds damage in a compacted segment also knows where its other messages are. So a read does not go through
/// all that come before the one that it wants.
#[test]
fn a_start_makes_the_index_of_a_damaged_compacted_segment() {
    let (log, _, left) = compacted(&[1_000; 200]);
    let ids = segment_ids(log.filesystem()).unwrap().into_iter();
    let files = ids.map(|id| log.filesystem().open(&segment_file_name(id)).unwrap());
    let file = files.max_by_key(|file| file.len().unwrap()).unwrap();
    let damaged = 5;
    let before = left[..damaged].iter().map(OwnedRecord::encoded_len);
    let at = SEGMENT_HEADER_LEN + before.sum::<usize>() + 500;
    file.write_all_at(b"!", at as u64).unwrap();
    let (fs, disk) = FaultFs::new(log.filesystem().inner().clone());
    let accept = config().with_damaged_segments(DamagedSegments::Accept);
    let log = Log::open(fs, ManualClock::new(), accept).unwrap();
    for message in &left[damaged + 1..] {
        let before = disk.read_bytes();
        let read = log.read_from(message.offset, 1).unwrap();
        assert_eq!(read, std::slice::from_ref(message));
        let taken = disk.read_bytes() - before;
        assert!(taken <= 4 * STRIDE as u64, "{:?}: {taken}", message.offset);
    }
}

/// A search by time looks at one message after the other. It stops at the one that it looks for, and does not take all of
/// them into memory at once.
#[test]
fn a_search_by_time_takes_the_messages_bit_by_bit() {
    let count = 100;
    let size = 44 + 20_000;
    let check = |log: &Log<FaultFs<InMemoryFs>, ManualClock>, disk: &FaultControl| {
        // The first search makes the index.
        assert_eq!(log.resolve_time_offset(0, true).unwrap(), Offset::ZERO);
        for time in 0..=count {
            let before = disk.read_bytes();
            let _ = disk.take_largest_read();
            // At the end, there is nothing to find.
            let found = log.resolve_time_offset(time, true).unwrap();
            assert_eq!(found, Offset::new(time));
            let needed = if time < count { (time + 1) * size } else { 0 };
            let read = disk.read_bytes() - before;
            assert!(read <= needed + WINDOW, "{time}: {read} bytes");
            let at_once = disk.take_largest_read();
            assert!(at_once <= WINDOW, "{time}: {at_once} bytes at once");
        }
    };
    let (mut log, disk) = open(InMemoryFs::new());
    let payload = vec![1; 20_000];
    for timestamp_ms in 0..count {
        let message = Append {
            timestamp_ms,
            ..message(&payload)
        };
        log.append(&message).unwrap();
    }
    log.sync().unwrap();
    check(&log, &disk);
    // After a restart, nothing is known of the times in the unfinished segment.
    let (mut log, disk) = open(log.filesystem().inner().clone());
    check(&log, &disk);
    log.seal_active_segment().unwrap();
    check(&log, &disk);
}

/// A start reads all of a shared log, to know which messages each stream has. But not all at once.
#[test]
fn the_index_of_a_shared_log_is_made_bit_by_bit() {
    let count = 100;
    let id = StreamId::named("orders").unwrap();
    let disk = InMemoryFs::new();
    let (mut wal, _) = SharedWal::open(&disk, ManualClock::new(), config()).unwrap();
    wal.declare(&id).unwrap();
    let payload = vec![1; 20_000];
    for _ in 0..count {
        wal.append_to(&id, &message(&payload)).unwrap();
    }
    wal.sync().unwrap();
    drop(wal);
    let (fs, disk) = FaultFs::new(disk);
    let (wal, _) = SharedWal::open(&fs, ManualClock::new(), config()).unwrap();
    assert_eq!(wal.stream_durable_len(&id), count);
    let at_once = disk.take_largest_read();
    assert!(at_once <= WINDOW, "{at_once} bytes at once");
}

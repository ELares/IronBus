// SPDX-License-Identifier: MIT OR Apache-2.0
//! Fuzz the start of a log whose files are all valid, but have any numbers in them (#21). Random bytes do not get past the first
//! checksum, so no other target comes to what a start makes of these numbers. This one writes the files itself. The input only
//! decides what is in them: where a file begins, how many records it has and how many its footer says, which ones it stands for.
//!
//! Nothing may panic or go on forever. What is in a log can be read, unless it is damaged. And a log that could be opened once can be
//! opened again, unless it is so wrong that nothing has to go on from there ([`can_go_on`]).
#![no_main]

use ironbus_core::clock::ManualClock;
use ironbus_core::codec::{self, RecordView};
use ironbus_core::format::SEGMENT_FLAG_COMPACTED;
use ironbus_core::segment::{CompactionMeta, SegmentFooter, SegmentHeader};
use ironbus_core::types::{Offset, RecordFlags, Seq};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::log::{Append, DamagedSegments, Log, LogConfig, RetentionBounds};
use ironbus_storage::naming::{segment_file_name, segment_ids};
use ironbus_storage::offline::OfflineReader;
use ironbus_storage::segment::{SegmentReader, StorageError};
use libfuzzer_sys::fuzz_target;

type TestLog = Log<InMemoryFs, ManualClock>;

/// An offset, and the sequence of the record there.
type Place = (u64, u64);

/// The decisions, one byte after the other. When there are no more, the others are all 0.
struct Input<'a>(&'a [u8]);

impl Input<'_> {
    fn byte(&mut self) -> u8 {
        let (&first, rest) = self.0.split_first().unwrap_or((&0, &[]));
        self.0 = rest;
        first
    }

    fn below(&mut self, end: u8) -> u8 {
        self.byte() % end
    }

    /// Mostly the `likely` number. Otherwise one that is close to it, or to the lowest or the highest one, or just a high one.
    fn number(&mut self, likely: u64) -> u64 {
        let kind = self.byte();
        if kind < 200 {
            return likely;
        }
        let by = u64::from(self.byte());
        match kind % 7 {
            0 => likely.wrapping_add(by),
            1 => likely.wrapping_sub(by),
            2 => by,
            3 => u64::MAX - by,
            4 => u64::MAX / 2 - by,
            5 => by << 56,
            _ => (1 << 20) - by,
        }
    }

    fn short_number(&mut self, likely: u8) -> u32 {
        u32::try_from(self.number(u64::from(likely))).unwrap_or(u32::MAX)
    }
}

/// Adds up to six records from the sequence `start` on, and maybe damages some. Returns how many there are, and the sequence of
/// the last one.
fn add_records(
    input: &mut Input<'_>,
    start: u64,
    is_compacted: bool,
    out: &mut Vec<u8>,
) -> (u8, u64) {
    let count = input.below(7);
    let mut last = start.wrapping_sub(1);
    for _ in 0..count {
        let gap = if is_compacted { input.below(3) } else { 0 };
        last = input.number(last.wrapping_add(1 + u64::from(gap)));
        let bytes = [7; 40];
        let record = RecordView {
            seq: Seq::new(last),
            timestamp_ms: input.number(1_000),
            flags: RecordFlags::EMPTY,
            key: &bytes[..usize::from(input.below(3))],
            headers: b"",
            payload: &bytes[..usize::from(input.below(40))],
        };
        let start = out.len();
        codec::encode(&record, out).unwrap();
        if input.below(8) == 7 {
            let at = start + usize::from(input.byte()) % (out.len() - start);
            out[at] ^= 1 << input.below(8);
        }
    }
    (count, last)
}

/// The file with this `id`. It goes on at `start`, where the one before it ends, if the input does not want something else. Returns
/// where it ends itself, too.
fn file(input: &mut Input<'_>, id: u64, start: Place) -> (Vec<u8>, Place) {
    let is_compacted = input.below(4) == 1;
    let offset = input.number(start.0);
    let distance = start.1.wrapping_sub(start.0);
    let seq = input.number(offset.wrapping_add(distance));
    let header = SegmentHeader {
        segment_id: input.number(id),
        base_seq: Seq::new(seq),
        base_offset: Offset::new(offset),
        created_unix_ms: 0,
        flags: if is_compacted {
            SEGMENT_FLAG_COMPACTED
        } else {
            0
        },
        key: None,
    };
    let mut bytes = header.encode().to_vec();
    let (count, last) = add_records(input, seq, is_compacted, &mut bytes);
    let end_seq = last.wrapping_add(1);
    let end = (offset.wrapping_add(end_seq.wrapping_sub(seq)), end_seq);
    // Not every file has an end.
    if input.below(8) != 7 {
        let footer = SegmentFooter {
            segment_id: input.number(id),
            last_seq: Seq::new(input.number(last)),
            record_count: input.short_number(count),
            damaged_records: input.short_number(0),
        };
        if is_compacted {
            let covers = CompactionMeta {
                covered_base_offset: input.number(start.0),
                covered_end_offset: input.number(end.0),
                covered_base_seq: input.number(start.1),
                covered_end_seq: input.number(end.1),
                highest_covered_source_id: input.number(id.wrapping_sub(1)),
            };
            bytes.extend(footer.encode_v2());
            bytes.extend(covers.encode());
        } else {
            bytes.extend(footer.encode());
        }
    }
    let more = usize::from(input.byte());
    match input.below(16) {
        15 => bytes.truncate(bytes.len().saturating_sub(more)),
        14 => bytes.resize(bytes.len() + more, 0),
        13 => bytes.resize(bytes.len() + more, 9),
        _ => {}
    }
    (bytes, end)
}

/// Writes up to four files, whose ids can be in any order.
fn disk(input: &mut Input<'_>) -> InMemoryFs {
    let fs = InMemoryFs::new();
    let (mut id, mut place) = (0, (0, 0));
    for _ in 0..=input.below(4) {
        id = input.number(id) % 1_000;
        let (bytes, end) = file(input, id, place);
        let Ok(file) = fs.create_new(&segment_file_name(id)) else {
            break; // it is there already
        };
        file.write_all_at(&bytes, 0).unwrap();
        file.sync_all().unwrap();
        (id, place) = (id + 1, end);
    }
    fs.sync_dir().unwrap();
    fs
}

/// Whether a log could get into this state at all. Its numbers have to be far below the highest one. And files that are not compacted
/// are written one after the other, so they have the same order by their ids as by their offsets.
fn can_go_on(fs: &InMemoryFs, log: &TestLog) -> bool {
    let mut last = 0;
    for id in segment_ids(fs).unwrap() {
        let file = SegmentReader::open(fs.open(&segment_file_name(id)).unwrap()).unwrap();
        if !file.header().is_compacted() {
            let start = file.header().base_offset.get();
            if start < last {
                return false;
            }
            last = start;
        }
    }
    log.next_offset().get().max(log.next_seq().get()) <= u64::MAX / 2 - 100
}

/// The offsets of all messages in the log that are not damaged. With `is_raw`, this takes them out of the files as they are where
/// that is possible, as the broker does.
fn offsets(log: &TestLog, is_raw: bool) -> Vec<u64> {
    let mut found = Vec::new();
    let mut read = |at: Offset| {
        if is_raw {
            let (run, _) = log.read_range_raw(at, 3, Some(200))?;
            if run.record_count > 0 {
                found.extend(run.first_offset.get()..run.next_offset.get());
                return Ok(Some(run.next_offset));
            }
        }
        let run = log.read_range(at, 3, Some(200))?;
        found.extend(run.iter().map(|message| message.offset.get()));
        Ok(run.last().map(|last| Offset::new(last.offset.get() + 1)))
    };
    let mut at = log.earliest_offset();
    while at < log.flushed_offset() {
        let next = match read(at) {
            Ok(next) => next,
            Err(StorageError::Damaged(range)) => Some(Offset::new(range.to)),
            Err(error) => panic!("cannot read {at:?}: {error}"),
        };
        // After a compaction, there can be nothing at the end.
        let Some(next) = next else { break };
        assert!(next > at, "{next:?} after {at:?}");
        at = next;
    }
    found
}

/// Reads all of the log, and looks for some times.
fn read(log: &TestLog) {
    assert_eq!(offsets(log, false), offsets(log, true));
    for time_ms in [0, 1_000, u64::MAX] {
        log.resolve_time_offset(time_ms, true).unwrap();
    }
}

/// Writes some messages, and then does something else that changes the files of the log.
fn change(input: &mut Input<'_>, log: &mut TestLog) {
    for _ in 0..input.below(8) {
        let message = Append {
            timestamp_ms: input.number(5_000),
            flags: RecordFlags::EMPTY,
            key: b"k",
            headers: b"",
            payload: b"new",
        };
        log.append(&message).and_then(|_| log.sync()).unwrap();
    }
    match input.below(7) {
        0 => {}
        1 => log.seal_active_segment().unwrap(),
        2 => drop(log.drop_oldest_segment().unwrap()),
        3 => drop(log.reap_oldest_forced().unwrap()),
        4 => {
            let end = input.number(log.next_offset().get().saturating_sub(2));
            match log.truncate_to(Offset::new(end)) {
                Ok(_) | Err(StorageError::TruncateOutOfRange { .. }) => {}
                Err(error) => panic!("cannot cut off: {error}"),
            }
        }
        5 => {
            let config = CompactionConfig {
                min_dirty_ratio_permille: 1,
                tombstone_ttl_ms: 1,
                ..CompactionConfig::enabled()
            };
            log.maybe_compact(&config).unwrap();
        }
        _ => {
            let bounds = RetentionBounds {
                max_messages: u64::from(input.byte()),
                max_bytes: 4 * u64::from(input.byte()),
                ..RetentionBounds::default()
            };
            log.reap(bounds, input.number(u64::MAX)).unwrap();
        }
    }
}

fuzz_target!(|data: &[u8]| {
    let mut input = Input(data);
    let damaged = [DamagedSegments::Refuse, DamagedSegments::Accept][usize::from(input.below(2))];
    let segment_bytes = [300, 4_000][usize::from(input.below(2))];
    let mut config = LogConfig::new(segment_bytes)
        .unwrap()
        .with_damaged_segments(damaged);
    config.cut_at_damage = input.below(8) == 7;
    let fs = disk(&mut input);
    if let Ok(reader) = OfflineReader::open(fs.clone()) {
        for &id in reader.segment_ids() {
            let _ = reader.read_segment(id);
        }
    }
    let open = || Log::open(fs.clone(), ManualClock::at_unix_millis(9_000), config);
    let Ok(mut log) = open() else {
        return;
    };
    let end = |log: &TestLog| (log.next_offset().get(), log.next_seq().get());
    read(&log);
    if !can_go_on(&fs, &log) {
        return;
    }
    change(&mut input, &mut log);
    read(&log);
    assert!(log.is_writable());
    let before = end(&log);
    drop(log);
    let log = open().expect("it was open before");
    assert_eq!(end(&log), before);
    read(&log);
});

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Files whose checksums are all right, but with numbers in them that no log has ever written. The fuzz target `crafted_log`
//! looks for more of this kind, and has found what is here.

use ironbus_core::clock::ManualClock;
use ironbus_core::codec::{self, RecordView};
use ironbus_core::format::SEGMENT_FLAG_COMPACTED;
use ironbus_core::segment::{CompactionMeta, SegmentError, SegmentFooter, SegmentHeader};
use ironbus_core::types::{Offset, RecordFlags, Seq};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::log::{DamagedSegments, Log, LogConfig};
use ironbus_storage::naming::segment_file_name;
use ironbus_storage::segment::StorageError;
use std::ops::Range;

type TestLog = Log<InMemoryFs, ManualClock>;

/// Writes a finished segment that starts at `start` and has the messages `offsets`, whose sequences are the same. If it is
/// compacted, it stands for the offsets and the sequences `covers`.
fn write(
    fs: &InMemoryFs,
    id: u64,
    start: u64,
    offsets: &[u64],
    covers: Option<(Range<u64>, Range<u64>)>,
) {
    let header = SegmentHeader {
        segment_id: id,
        base_seq: Seq::new(start),
        base_offset: Offset::new(start),
        created_unix_ms: 0,
        flags: covers.as_ref().map_or(0, |_| SEGMENT_FLAG_COMPACTED),
        key: None,
    };
    let mut bytes = header.encode().to_vec();
    for offset in offsets {
        let key = offset.to_string();
        let message = RecordView {
            seq: Seq::new(*offset),
            timestamp_ms: 1,
            flags: RecordFlags::EMPTY,
            key: key.as_bytes(),
            headers: b"",
            payload: b"content",
        };
        codec::encode(&message, &mut bytes).unwrap();
    }
    let footer = SegmentFooter {
        segment_id: id,
        last_seq: Seq::new(offsets.last().copied().unwrap_or(start)),
        record_count: u32::try_from(offsets.len()).unwrap(),
        damaged_records: 0,
    };
    if let Some((offsets, sequences)) = covers {
        bytes.extend(footer.encode_v2());
        let covers = CompactionMeta {
            covered_base_offset: offsets.start,
            covered_end_offset: offsets.end,
            covered_base_seq: sequences.start,
            covered_end_seq: sequences.end,
            highest_covered_source_id: 0,
        };
        bytes.extend(covers.encode());
    } else {
        bytes.extend(footer.encode());
    }
    let file = fs.create_new(&segment_file_name(id)).unwrap();
    file.write_all_at(&bytes, 0).unwrap();
    file.sync_all().unwrap();
    fs.sync_dir().unwrap();
}

fn open(fs: &InMemoryFs) -> Result<TestLog, StorageError> {
    let config = LogConfig::new(4_000).unwrap();
    Log::open(fs.clone(), ManualClock::at_unix_millis(2), config)
}

/// Checks that the log has messages at these `offsets` and ends at `end`, also after a compaction and another start.
fn check(fs: &InMemoryFs, offsets: &[u64], end: u64) {
    for run in 0..3 {
        let mut log = open(fs).unwrap();
        let messages = log.read_range(log.earliest_offset(), 100, None).unwrap();
        let found: Vec<u64> = messages
            .iter()
            .map(|message| message.offset.get())
            .collect();
        assert_eq!(found, offsets, "{run}");
        assert_eq!(log.next_offset().get(), end, "{run}");
        log.maybe_compact(&CompactionConfig::enabled()).unwrap();
    }
}

/// A read could not get past one, and a compaction went on forever.
#[test]
fn a_finished_file_without_messages_is_not_part_of_the_log() {
    let fs = InMemoryFs::new();
    write(&fs, 0, 0, &[0, 1, 2], None);
    write(&fs, 1, 3, &[], None);
    write(&fs, 2, 3, &[3, 4, 5], None);
    write(&fs, 3, 6, &[], None);
    check(&fs, &[0, 1, 2, 3, 4, 5], 6);
    assert!(!fs.exists(&segment_file_name(1)).unwrap());

    let fs = InMemoryFs::new();
    write(&fs, 0, 0, &[0, 1, 2, 3, 4], None);
    write(&fs, 1, 5, &[5, 6, 7], Some((5..20, 5..20)));
    write(&fs, 2, 5, &[], Some((5..5, 5..5)));
    check(&fs, &[0, 1, 2, 3, 4, 5, 6, 7], 20);

    // It says where the log goes on if there is nothing else.
    let fs = InMemoryFs::new();
    write(&fs, 4, 7, &[], None);
    for _ in 0..2 {
        assert_eq!(open(&fs).unwrap().next_offset(), Offset::new(7));
    }
}

/// Such a file was taken as it is, until a compaction made one out of it that the next start refused.
#[test]
fn offsets_and_sequences_that_do_not_fit_together_count_as_damaged() {
    for (offsets, sequences) in [(0..20, 0..9), (0..20, 1..20), (0..9, 0..20)] {
        let fs = InMemoryFs::new();
        write(&fs, 0, 0, &[0, 1, 2, 3, 4], Some((offsets, sequences)));
        check(&fs, &[0, 1, 2, 3, 4], 5);
    }

    // The first message is not one of those that the file stands for.
    let fs = InMemoryFs::new();
    write(&fs, 0, 3, &[3, 4], Some((5..8, 5..8)));
    check(&fs, &[3, 4], 5);

    // The sequences would begin below zero.
    let fs = InMemoryFs::new();
    let sequences = Range {
        start: u64::MAX - 4,
        end: 2,
    };
    write(&fs, 0, 0, &[0, 1], Some((0..7, sequences)));
    let header = SegmentHeader {
        segment_id: 0,
        base_seq: Seq::new(0),
        base_offset: Offset::new(5),
        created_unix_ms: 0,
        flags: SEGMENT_FLAG_COMPACTED,
        key: None,
    };
    let file = fs.open(&segment_file_name(0)).unwrap();
    file.write_all_at(&header.encode(), 0).unwrap();
    check(&fs, &[5, 6], 7);

    // If the header is damaged, the end is all that says where the file begins.
    let fs = InMemoryFs::new();
    let sequences = Range {
        start: u64::MAX,
        end: 0,
    };
    write(&fs, 3, 0, &[0], Some((0..1, sequences)));
    let file = fs.open(&segment_file_name(3)).unwrap();
    file.write_all_at(&[0; 64], 0).unwrap();
    let error = open(&fs).err().unwrap();
    assert!(
        matches!(error, StorageError::SegmentHeader { segment_id: 3, .. }),
        "{error:?}"
    );
}

#[test]
fn a_log_that_would_end_too_high_is_refused() {
    let highest = u64::MAX / 2;
    for end in [highest, highest + 1, u64::MAX - 1, u64::MAX] {
        let fs = InMemoryFs::new();
        write(&fs, 0, 0, &[0, 1, 2], None);
        write(&fs, 1, 3, &[3, 4], Some((3..end, 3..end)));
        if end == highest {
            check(&fs, &[0, 1, 2, 3, 4], end);
            continue;
        }
        let error = open(&fs).err().unwrap();
        let StorageError::SegmentHeader { segment_id, error } = error else {
            panic!("{error:?}");
        };
        assert_eq!((segment_id, error), (1, SegmentError::NumbersTooHigh));
    }
}

/// The log was cut off at the wrong place then, and could not be used any more.
#[test]
fn a_log_is_cut_off_at_a_gap_at_the_latest() {
    for (target, end) in [(2, 2), (3, 3), (41, 3), (42, 3), (43, 43)] {
        let fs = InMemoryFs::new();
        write(&fs, 0, 0, &[0, 1, 2, 40, 41], None);
        write(&fs, 1, 42, &[42, 43], None);
        let config = LogConfig::new(4_000).unwrap();
        let config = config.with_damaged_segments(DamagedSegments::Accept);
        let open = || Log::open(fs.clone(), ManualClock::at_unix_millis(2), config).unwrap();
        let mut log = open();
        assert_eq!(log.next_offset(), Offset::new(44));
        let cut = log.truncate_to(Offset::new(target)).unwrap();
        assert_eq!((cut.truncated_to, log.next_offset().get()), (end, end));
        drop(log);
        assert_eq!(open().next_offset(), Offset::new(end));
    }
}

/// Then it is empty, but it is still the file that the log goes on with, and not one that the compacted file before it replaces.
#[test]
fn the_file_behind_a_compacted_one_can_be_cut_off_at_its_start() {
    let fs = InMemoryFs::new();
    write(&fs, 2, 0, &[1, 4], Some((0..5, 0..5)));
    write(&fs, 1, 5, &[40, 6, 7], None);
    let config = LogConfig::new(4_000).unwrap();
    let config = config.with_damaged_segments(DamagedSegments::Accept);
    let open = || Log::open(fs.clone(), ManualClock::at_unix_millis(2), config).unwrap();
    let mut log = open();
    assert_eq!(log.next_offset(), Offset::new(8));
    let cut = log.truncate_to(Offset::new(7)).unwrap();
    assert_eq!((cut.truncated_to, log.next_offset().get()), (5, 5));
    assert!(log.is_writable());
    drop(log);
    assert_eq!(open().next_offset(), Offset::new(5));
}

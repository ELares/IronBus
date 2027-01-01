// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the header of a segment says also follows from the rest of the log. So if only a header is damaged, no
//! message is lost, and if the start of a segment is damaged, only the messages that were in that place are.

use ironbus_core::clock::ManualClock;
use ironbus_core::format::{SEGMENT_FOOTER_LEN, SEGMENT_HEADER_LEN};
use ironbus_core::segment::{SegmentError, SegmentHeader};
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::invariants::read_intact;
use ironbus_storage::io::{InMemoryFile, RandomAccessFile};
use ironbus_storage::log::{Append, DamagedSegments, Log, LogConfig, RetentionBounds};
use ironbus_storage::naming::{segment_file_name, segment_ids};
use ironbus_storage::offline::OfflineReader;
use ironbus_storage::segment::StorageError;
use std::sync::Arc;

const RECORDS: u64 = 40;
/// Each record has a payload of 8 bytes.
const RECORD_LEN: usize = 52;
/// So many of them fit into a segment, and four segments are finished.
const PER_SEGMENT: u64 = 9;
const NEWEST: u64 = RECORDS / PER_SEGMENT;
const SETTINGS: [DamagedSegments; 2] = [DamagedSegments::Refuse, DamagedSegments::Accept];

fn config(damaged_segments: DamagedSegments) -> LogConfig {
    let len = SEGMENT_HEADER_LEN + usize::try_from(PER_SEGMENT).unwrap() * RECORD_LEN;
    LogConfig::new(len as u64)
        .unwrap()
        .with_damaged_segments(damaged_segments)
}

fn open(
    fs: &InMemoryFs,
    setting: DamagedSegments,
) -> Result<Log<InMemoryFs, ManualClock>, StorageError> {
    Log::open(fs.clone(), ManualClock::new(), config(setting))
}

fn append(log: &mut Log<InMemoryFs, ManualClock>, number: u64) {
    let message = Append {
        timestamp_ms: number,
        flags: RecordFlags::EMPTY,
        key: b"",
        headers: b"",
        payload: &number.to_le_bytes(),
    };
    assert_eq!(log.append(&message).unwrap(), Offset::new(number));
}

/// A log with some finished segments and one that is not.
fn disk() -> InMemoryFs {
    let fs = InMemoryFs::new();
    let mut log = open(&fs, DamagedSegments::Refuse).unwrap();
    for number in 0..RECORDS {
        append(&mut log, number);
    }
    log.sync().unwrap();
    assert_eq!(segment_ids(&fs).unwrap(), Vec::from_iter(0..=NEWEST));
    fs
}

fn segment(fs: &InMemoryFs, id: u64) -> Arc<InMemoryFile> {
    fs.open(&segment_file_name(id)).unwrap()
}

fn header(fs: &InMemoryFs, id: u64) -> Result<SegmentHeader, SegmentError> {
    SegmentHeader::decode(&segment(fs, id).snapshot())
}

/// Overwrites the header of a segment, and `records` records behind it.
fn wipe(fs: &InMemoryFs, id: u64, records: u64) {
    let len = SEGMENT_HEADER_LEN + usize::try_from(records).unwrap() * RECORD_LEN;
    segment(fs, id).write_all_at(&vec![0xff; len], 0).unwrap();
}

/// Overwrites the footer of a segment.
fn wipe_footer(fs: &InMemoryFs, id: u64) {
    let file = segment(fs, id);
    let start = file.len().unwrap() - SEGMENT_FOOTER_LEN as u64;
    file.write_all_at(&[0; SEGMENT_FOOTER_LEN], start).unwrap();
}

/// The bytes of all segments.
fn contents(fs: &InMemoryFs) -> Vec<Vec<u8>> {
    let ids = segment_ids(fs).unwrap();
    ids.iter().map(|&id| segment(fs, id).snapshot()).collect()
}

/// Checks that the log has all messages from `first` on, except for the `lost` ones, and goes on.
fn assert_only_lost(mut log: Log<InMemoryFs, ManualClock>, first: u64, lost: std::ops::Range<u64>) {
    let fs = log.filesystem().clone();
    let expected: Vec<_> = (first..RECORDS).filter(|n| !lost.contains(n)).collect();
    let numbers = |log: &Log<InMemoryFs, ManualClock>| -> Vec<_> {
        let records = read_intact(log).unwrap();
        for record in &records {
            assert_eq!(record.payload.as_ref(), record.offset.get().to_le_bytes());
        }
        records.iter().map(|record| record.offset.get()).collect()
    };
    assert_eq!(numbers(&log), expected);
    let losses = log.loss_report().events.iter();
    let losses = losses.map(|loss| loss.records_lost_estimate).sum::<u64>();
    assert_eq!(losses, lost.end - lost.start);

    // The headers are back, and the next start has nothing to do any more.
    for id in segment_ids(&fs).unwrap() {
        let header = header(&fs, id).unwrap();
        assert_eq!(header.segment_id, id);
        let first = if id <= NEWEST {
            id * PER_SEGMENT
        } else {
            RECORDS
        };
        let start = (header.base_offset.get(), header.base_seq.get());
        assert_eq!(start, (first, first));
    }
    append(&mut log, RECORDS);
    log.sync().unwrap();
    drop(log);
    let reader = OfflineReader::open(fs.clone()).unwrap();
    assert_eq!(reader.damaged_headers().count(), 0);
    let log = open(&fs, DamagedSegments::Refuse).unwrap();
    assert!(log.loss_report().is_empty());
    assert_eq!(numbers(&log), [expected, vec![RECORDS]].concat());
}

/// Checks that the log cannot be opened because of the header of the segment `id`, and that trying it changes
/// nothing. Returns what is wrong with the header.
fn assert_refused(fs: &InMemoryFs, id: u64) -> SegmentError {
    let before = contents(fs);
    let offline = OfflineReader::open(fs.clone()).unwrap_err();
    for setting in SETTINGS {
        let error = open(fs, setting).unwrap_err();
        assert_eq!(error.to_string(), offline.to_string());
    }
    assert_eq!(contents(fs), before);
    let StorageError::SegmentHeader { segment_id, error } = offline else {
        panic!("{offline}");
    };
    assert_eq!(segment_id, id);
    error
}

#[test]
fn a_damaged_header_costs_nothing() {
    let bits = (0..SEGMENT_HEADER_LEN).flat_map(|at| (0..8).map(move |bit| (at, 1 << bit)));
    for (number, (at, bits)) in bits.chain([(SEGMENT_HEADER_LEN, 0)]).enumerate() {
        for id in [0, 2, NEWEST] {
            for setting in [SETTINGS[number % 2], SETTINGS[1 - number % 2]] {
                let fs = disk();
                let before = header(&fs, id).unwrap();
                if at == SEGMENT_HEADER_LEN {
                    wipe(&fs, id, 0);
                } else {
                    let byte = segment(&fs, id).snapshot()[at] ^ bits;
                    segment(&fs, id).write_all_at(&[byte], at as u64).unwrap();
                }
                let error = header(&fs, id).unwrap_err();
                let reader = OfflineReader::open(fs.clone()).unwrap();
                assert_eq!(reader.damaged_headers().collect::<Vec<_>>(), [id]);
                assert_eq!(reader.damaged_footers().count(), 0);
                assert!(reader.loss_report().is_empty());
                let ids = reader.segment_ids().iter();
                let records = ids.flat_map(|&id| reader.read_segment(id).unwrap());
                assert!(records.map(|r| r.offset.get()).eq(0..RECORDS));
                assert_eq!(header(&fs, id), Err(error));

                let log = open(&fs, setting).unwrap();
                assert_only_lost(log, 0, 0..0);
                let restored = header(&fs, id).unwrap();
                assert_eq!(restored.flags, before.flags);
            }
        }
    }
}

/// The checksum can also be right although the header is wrong. If its numbers are impossible, that is damage like any other.
#[test]
fn a_header_with_impossible_numbers_is_restored() {
    for id in [0, 2, NEWEST] {
        for setting in SETTINGS {
            for first in [u64::MAX - 100, u64::MAX] {
                let fs = disk();
                let wrong = SegmentHeader {
                    base_offset: Offset::new(first),
                    ..header(&fs, id).unwrap()
                };
                segment(&fs, id).write_all_at(&wrong.encode(), 0).unwrap();
                let reader = OfflineReader::open(fs.clone()).unwrap();
                assert_eq!(reader.damaged_headers().collect::<Vec<_>>(), [id]);
                assert_only_lost(open(&fs, setting).unwrap(), 0, 0..0);
            }
        }
    }
}

/// Damage seldom ends with the header. The records in the same place are damaged as in any other place.
#[test]
fn damage_at_the_start_of_a_segment_only_costs_the_records_in_it() {
    for id in [0, 2, NEWEST - 1, NEWEST] {
        for lost in [1, 3] {
            let fs = disk();
            wipe(&fs, id, lost);
            let first = id * PER_SEGMENT;
            if id != NEWEST {
                let before = contents(&fs);
                let error = open(&fs, DamagedSegments::Refuse).unwrap_err();
                let StorageError::Damaged(range) = error else {
                    panic!("{error}");
                };
                assert_eq!((range.from, range.to), (first, first + lost));
                assert_eq!(contents(&fs), before);
            }
            let setting = SETTINGS[usize::from(id != NEWEST)];
            assert_only_lost(open(&fs, setting).unwrap(), 0, first..first + lost);
        }
    }
}

/// The oldest segments can have been deleted, and then there is no segment before it that tells where it starts.
#[test]
fn a_header_is_restored_without_the_segment_before_it() {
    for id in [2, NEWEST] {
        for lost in [0, 1] {
            let fs = disk();
            for older in 0..id {
                fs.remove(&segment_file_name(older)).unwrap();
            }
            wipe(&fs, id, lost);
            if id == NEWEST && lost > 0 {
                // It has no footer either, and its first record does not tell any more.
                assert_eq!(assert_refused(&fs, id), SegmentError::BadMagic);
                continue;
            }
            let first = id * PER_SEGMENT;
            let log = open(&fs, DamagedSegments::Accept).unwrap();
            assert_only_lost(log, first, first..first + lost);
        }
    }
}

/// A crash can cut off the last message, and the header can be damaged as well.
#[test]
fn a_damaged_header_does_not_change_where_the_log_ends() {
    for setting in SETTINGS {
        let fs = disk();
        wipe(&fs, NEWEST, 0);
        let file = segment(&fs, NEWEST);
        let end = file.len().unwrap();
        let started = &file.snapshot()[SEGMENT_HEADER_LEN..][..RECORD_LEN / 2];
        file.write_all_at(started, end).unwrap();
        file.set_len(end + 1_000).unwrap(); // space for more messages
        let log = open(&fs, setting).unwrap();
        assert_eq!(log.loss_report().data_loss_bytes(), 0);
        assert!(log.recovered_truncated_bytes() > 0);
        assert_eq!(file.len().unwrap(), end);
        assert_eq!(log.next_offset(), Offset::new(RECORDS));
        assert!(header(&fs, NEWEST).is_ok());
    }
}

#[test]
fn a_header_and_a_footer_can_both_be_damaged() {
    // The next segment tells how many records there were, and the one before it or the first record, where they
    // start.
    let fs = disk();
    wipe(&fs, 2, 0);
    wipe_footer(&fs, 2);
    let reader = OfflineReader::open(fs.clone()).unwrap();
    assert_eq!(reader.damaged_headers().collect::<Vec<_>>(), [2]);
    assert_eq!(reader.damaged_footers().collect::<Vec<_>>(), [2]);
    assert_only_lost(open(&fs, DamagedSegments::Refuse).unwrap(), 0, 0..0);
}

/// Without a record that fits, nothing says that the segment is really this one.
#[test]
fn a_header_is_only_restored_if_a_record_fits() {
    // Nothing in the segment can be read.
    for id in [0, 2, NEWEST] {
        let fs = disk();
        wipe(
            &fs,
            id,
            if id == NEWEST {
                RECORDS - id * PER_SEGMENT
            } else {
                PER_SEGMENT
            },
        );
        assert_eq!(assert_refused(&fs, id), SegmentError::BadMagic);
    }
    // It is another segment, whose records come from another place in the log.
    for (id, other) in [(2, 1), (2, 3), (NEWEST, 0)] {
        let fs = disk();
        let bytes = segment(&fs, other).snapshot();
        segment(&fs, id).set_len(0).unwrap();
        segment(&fs, id).write_all_at(&bytes, 0).unwrap();
        wipe(&fs, id, 0);
        assert_eq!(assert_refused(&fs, id), SegmentError::BadMagic);
    }
    // Only a part of the header is left.
    let fs = disk();
    segment(&fs, 2).set_len(40).unwrap();
    assert_eq!(assert_refused(&fs, 2), SegmentError::Truncated);
}

/// If the disk fails while the log looks for what was in the header, that is the error. Another start can work.
#[test]
fn a_failing_disk_does_not_make_a_header_irreparable() {
    let start = |fail: fn(&FaultControl, u64), ordinal: u64| {
        let fs = disk();
        wipe(&fs, 2, 1);
        wipe_footer(&fs, 2);
        let (fs, faults) = FaultFs::new(fs);
        fail(&faults, ordinal);
        let log = Log::open(fs, ManualClock::new(), config(DamagedSegments::Accept));
        match &log {
            Ok(log) => assert_eq!(log.next_offset(), Offset::new(RECORDS)),
            Err(error) => assert!(!error.is_damage(), "{ordinal}: {error}"),
        }
        (log.is_err(), faults.is_failure_pending())
    };
    // The segments are read at the same time, so it is luck which one a failure hits. Hence several rounds.
    for round in 0..20 {
        let fail = [FaultControl::fail_open_on, FaultControl::fail_read_on][round % 2];
        let mut failed = 0;
        let end = (1..1_000).find(|&ordinal| {
            let (is_err, is_pending) = start(fail, ordinal);
            failed += u64::from(is_err);
            is_pending // it has worked without that many
        });
        assert!(end.is_some() && failed > NEWEST, "{end:?} {failed}");
    }
}

/// A compacted segment has a higher number than the ones after it. It does not say where the one with the next number
/// starts. If its own header is damaged, see `damaged_compacted.rs`.
#[test]
fn a_header_next_to_a_compacted_segment_is_restored() {
    let fs = InMemoryFs::new();
    let mut log = open(&fs, DamagedSegments::Refuse).unwrap();
    let publish = |log: &mut Log<_, _>, numbers: std::ops::Range<u64>| {
        for number in numbers {
            let message = Append {
                timestamp_ms: number,
                flags: RecordFlags::EMPTY,
                key: &[u8::from(number % 2 == 0)],
                headers: b"",
                payload: b"payload",
            };
            log.append(&message).unwrap();
        }
        log.sync().unwrap();
    };
    publish(&mut log, 0..RECORDS);
    let outcome = log.maybe_compact(&CompactionConfig::enabled()).unwrap();
    let compacted = outcome.compacted_segment_id.unwrap();
    drop(log);

    // A write to the newest one was interrupted. It is still the newest one if the header of the compacted one is damaged.
    let newest = segment(&fs, NEWEST);
    newest
        .write_all_at(&[7; 100], newest.len().unwrap())
        .unwrap();
    wipe(&fs, compacted, 0);
    log = open(&fs, DamagedSegments::Refuse).unwrap();
    assert_eq!(log.next_offset(), Offset::new(RECORDS));

    publish(&mut log, RECORDS..RECORDS + PER_SEGMENT);
    drop(log);
    assert_eq!(
        segment_ids(&fs).unwrap(),
        [NEWEST, compacted, compacted + 1]
    );
    for id in [NEWEST, compacted + 1] {
        let intact = segment(&fs, id).snapshot();
        for damaged in [&[id][..], &[id, compacted]] {
            for &id in damaged {
                wipe(&fs, id, 0);
            }
            let log = open(&fs, DamagedSegments::Refuse).unwrap();
            assert_eq!(log.next_offset(), Offset::new(RECORDS + PER_SEGMENT));
            let restored = header(&fs, id).unwrap();
            let intact = SegmentHeader::decode(&intact).unwrap();
            assert_eq!(restored.base_offset, intact.base_offset);
            assert_eq!(restored.base_seq, intact.base_seq);
        }
    }
}

/// The header of an encrypted segment says which key it needs.
#[cfg(feature = "encryption")]
#[test]
fn the_header_of_an_encrypted_segment_is_not_restored() {
    let key = ironbus_storage::crypto::AeadKey::from_bytes([3; 32]);
    let at_rest = ironbus_storage::log::AtRestCrypto::with_key(7, key);
    for id in [0, 2, NEWEST] {
        let fs = InMemoryFs::new();
        let open = |setting| {
            let (config, at_rest) = (config(setting), at_rest.clone());
            Log::open_with_at_rest(fs.clone(), ManualClock::new(), config, at_rest)
        };
        let mut log = open(DamagedSegments::Refuse).unwrap();
        for number in 0..RECORDS {
            append(&mut log, number);
        }
        log.sync().unwrap();
        drop(log);
        wipe(&fs, id, 0);
        let before = contents(&fs);
        for setting in SETTINGS {
            let error = open(setting).unwrap_err();
            let is_header =
                matches!(error, StorageError::SegmentHeader { segment_id, .. } if segment_id == id);
            assert!(is_header, "{error}");
        }
        assert_eq!(contents(&fs), before);
    }
}

/// A header can also be damaged after the start. The log still knows what was in it.
#[test]
fn a_header_that_is_damaged_later_does_not_matter_either() {
    let fs = disk();
    let mut log = open(&fs, DamagedSegments::Refuse).unwrap();
    for id in 0..=NEWEST {
        wipe(&fs, id, 0);
    }
    assert_eq!(read_intact(&log).unwrap().len() as u64, RECORDS);
    append(&mut log, RECORDS);
    log.sync().unwrap();
    assert_eq!(read_intact(&log).unwrap().len() as u64, RECORDS + 1);

    // Old messages can still be deleted, and the newest ones be cut off.
    let bounds = RetentionBounds {
        max_messages: 2 * PER_SEGMENT,
        ..RetentionBounds::default()
    };
    let reaped = log.reap(bounds, RECORDS).unwrap();
    assert_eq!(reaped.segments_reaped, 3);
    for end in [RECORDS - 1, RECORDS - PER_SEGMENT] {
        assert_eq!(log.truncate_to(Offset::new(end)).unwrap().truncated_to, end);
        let records = read_intact(&log).unwrap();
        let offsets = records.iter().map(|record| record.offset.get());
        assert!(offsets.eq(3 * PER_SEGMENT..end));
    }
}

/// If the disk does not take the header, the broker works without it, and its next start tries it again.
#[test]
fn a_header_that_cannot_be_written_does_not_matter_either() {
    let fs = disk();
    wipe(&fs, 2, 0);
    let (disk, faults) = FaultFs::new(fs.clone());
    faults.set_fail_write(true);
    let log = Log::open(disk, ManualClock::new(), config(DamagedSegments::Refuse)).unwrap();
    assert_eq!(read_intact(&log).unwrap().len() as u64, RECORDS);
    drop(log);
    assert_eq!(header(&fs, 2), Err(SegmentError::BadMagic));
    assert_only_lost(open(&fs, DamagedSegments::Refuse).unwrap(), 0, 0..0);
}

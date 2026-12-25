// SPDX-License-Identifier: MIT OR Apache-2.0
//! A log at its size limit ([`LogConfig::max_total_bytes`]) must take messages again as soon as those in it may
//! be deleted, however large its segments and messages are.

use ironbus_core::clock::{Clock, ManualClock};
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::fault::FaultFs;
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::log::{
    Append, Housekeeping, Log, LogConfig, RetentionBounds, HOUSEKEEPING_PAUSE_NANOS,
};
use ironbus_storage::naming::{segment_file_name, segment_ids};
use ironbus_storage::segment::StorageError;
use proptest::prelude::*;
use std::sync::Arc;

type TestLog = Log<InMemoryFs, ManualClock>;

/// More messages than any log here has room for. No loop goes further, so that no test can run forever.
const MANY: u64 = 2_000;

fn open(fs: InMemoryFs, config: LogConfig) -> TestLog {
    Log::open(fs, ManualClock::new(), config).unwrap()
}

fn record(payload: &[u8]) -> Append<'_> {
    Append {
        timestamp_ms: 0,
        flags: RecordFlags::EMPTY,
        key: b"",
        headers: b"",
        payload,
    }
}

fn append<F: Filesystem, C: Clock>(
    log: &mut Log<F, C>,
    payload: &[u8],
) -> Result<Offset, StorageError> {
    log.append(&record(payload))
}

/// Appends until a message is refused.
fn fill(log: &mut TestLog, payload: &[u8]) {
    let refused = (0..MANY).find_map(|_| append(log, payload).err());
    assert!(refused.expect("the log has no limit").is_at_capacity());
    log.sync().unwrap();
}

fn at_most(max_bytes: u64) -> RetentionBounds {
    RetentionBounds {
        max_bytes,
        ..RetentionBounds::default()
    }
}

/// Deletes what `bounds` do not keep, except the messages from `protect_below` on.
fn retain(log: &mut TestLog, bounds: RetentionBounds, protect_below: Offset) -> Housekeeping {
    let done = log.housekeep(bounds, protect_below.get(), &CompactionConfig::default());
    assert!(done.failed.is_none(), "{done:?}");
    done
}

/// Only finished segments can be deleted, so the messages must not all be in the one that is being written.
#[test]
fn a_segment_takes_up_to_a_quarter_of_the_limit() {
    let config = LogConfig::default().with_max_total_bytes(400_000);
    let mut log = open(InMemoryFs::new(), config);
    fill(&mut log, &vec![7; 30_000]);
    let ids = segment_ids(log.filesystem()).unwrap();
    assert_eq!(ids.len(), 4);
    for id in &ids[..3] {
        let file = log.filesystem().open(&segment_file_name(*id)).unwrap();
        let len = file.snapshot().len();
        assert!((100_000..130_000).contains(&len), "{id}: {len}");
    }
    retain(&mut log, at_most(1), Offset::ZERO);
    assert_eq!(log.segment_count(), 4, "the last one has less than that");
}

/// Geo-replication finishes the segments itself, with a record of its own at the end.
#[test]
fn whoever_finishes_the_segments_is_told_the_same_size() {
    let config = LogConfig::default().with_max_total_bytes(400_000);
    let mut log = open(InMemoryFs::new(), config);
    let is_due = (0..MANY).any(|_| {
        log.append_without_roll(&record(&[7; 1_000])).unwrap();
        log.active_segment_at_or_over_cap().unwrap()
    });
    assert!(is_due);
    let bytes = log.durable_record_bytes();
    assert!((99_000..101_200).contains(&bytes), "{bytes}");
}

/// It has to be if everything is in the segment that is being written, but only then.
#[test]
fn a_large_segment_is_finished_once_the_log_is_full() {
    let config = LogConfig::default().with_max_total_bytes(100_000);
    let mut log = open(InMemoryFs::new(), config);
    for expected in [1, 2, 4] {
        append(&mut log, &vec![7; 40_000]).unwrap();
        for _ in 0..2 {
            retain(&mut log, at_most(1), Offset::ZERO);
            assert_eq!(log.segment_count(), expected);
        }
    }
}

/// A size bound says how much may stay, but a log that is exactly that full has no room.
#[test]
fn a_size_bound_can_be_as_high_as_the_limit() {
    let mut probe = open(InMemoryFs::new(), LogConfig::default());
    append(&mut probe, b"message").unwrap();
    let limit = 3 * probe.durable_record_bytes();
    let mut log = open(
        InMemoryFs::new(),
        LogConfig::default().with_max_total_bytes(limit),
    );
    fill(&mut log, b"message");
    assert_eq!(log.durable_record_bytes(), limit);
    let head = log.next_offset();
    retain(&mut log, at_most(limit + 1), head);
    assert!(append(&mut log, b"message").is_err());
    retain(&mut log, at_most(limit), head);
    append(&mut log, b"message").unwrap();

    // Without a limit, there is no need to delete anything at that point.
    let config = LogConfig::new(LogConfig::MIN_MAX_SEGMENT_BYTES).unwrap();
    let mut log = open(InMemoryFs::new(), config);
    for _ in 0..9 {
        append(&mut log, b"message").unwrap();
    }
    log.sync().unwrap();
    let (bytes, head) = (log.durable_record_bytes(), log.next_offset());
    assert_eq!(
        retain(&mut log, at_most(bytes), head).reaped.bytes_reaped,
        0
    );
    let done = retain(&mut log, at_most(bytes - 1), head);
    assert_eq!(done.reaped.segments_reaped, 1);
}

/// The disk refuses a new file at the moment when the full log finishes its only segment.
#[test]
fn a_full_log_goes_on_after_a_failure() {
    let (fs, control) = FaultFs::new(InMemoryFs::new());
    let clock = Arc::new(ManualClock::new());
    let config = LogConfig::default().with_max_total_bytes(100);
    let mut log = Log::open(fs, Arc::clone(&clock), config).unwrap();
    append(&mut log, &[7; 100]).unwrap();
    log.sync().unwrap();

    control.fail_create_new(1);
    let mut retain = || {
        let head = log.next_offset().get();
        let done = log.housekeep(at_most(10), head, &CompactionConfig::default());
        (done, append(&mut log, b"next"))
    };
    let (done, appended) = retain();
    assert!(done.failed.is_some());
    assert!(appended.unwrap_err().is_at_capacity());
    clock.advance_monotonic_nanos(HOUSEKEEPING_PAUSE_NANOS);
    let (done, appended) = retain();
    assert!(done.failed.is_none(), "{done:?}");
    assert_eq!(appended.unwrap(), Offset::new(1));
}

/// It does not get going again by deleting any.
#[test]
fn a_log_that_stops_while_it_makes_room_keeps_its_messages() {
    let inner = InMemoryFs::new();
    let mut log = open(inner.clone(), LogConfig::new(30_000).unwrap());
    for _ in 0..2 {
        append(&mut log, &vec![7; 40_000]).unwrap();
    }
    log.sync().unwrap();
    drop(log);

    let (fs, control) = FaultFs::new(inner);
    let config = LogConfig::default().with_max_total_bytes(60_000);
    let mut log = Log::open(fs, ManualClock::new(), config).unwrap();
    assert!(append(&mut log, b"next").unwrap_err().is_at_capacity());
    control.set_fail_sync(true);
    assert!(log.drop_oldest(&record(b"next")).is_err());
    let error = append(&mut log, b"next").unwrap_err();
    assert!(matches!(error, StorageError::WriterFrozen), "{error:?}");
    assert_eq!(log.segment_count(), 2);
    assert_eq!(log.earliest_offset(), Offset::ZERO);
}

proptest! {
    #[test]
    fn a_full_log_has_room_as_soon_as_its_messages_may_be_deleted(
        limit in 1u64..40_000,
        kept in 1u64..=1_000,
        max_segment_bytes in prop_oneof![
            Just(LogConfig::DEFAULT_MAX_SEGMENT_BYTES),
            LogConfig::MIN_MAX_SEGMENT_BYTES..20_000,
        ],
        len in 0usize..3_000,
        // How many messages are written before the log gets its limit.
        before in 0u8..60,
    ) {
        let payload = vec![7; len];
        let config = LogConfig::new(max_segment_bytes).unwrap();
        let mut log = open(InMemoryFs::new(), config);
        for _ in 0..before {
            append(&mut log, &payload).unwrap();
        }
        log.sync().unwrap();
        let config = config.with_max_total_bytes(limit);
        let mut log = open(log.into_filesystem(), config);
        fill(&mut log, &payload);

        // Nobody has read them.
        let bounds = at_most((limit * kept / 1_000).max(1));
        let total = log.durable_record_bytes();
        retain(&mut log, bounds, Offset::ZERO);
        let segments = log.segment_count();
        for _ in 0..3 {
            prop_assert!(append(&mut log, &payload).unwrap_err().is_at_capacity());
            retain(&mut log, bounds, Offset::ZERO);
        }
        prop_assert_eq!(log.durable_record_bytes(), total);
        prop_assert_eq!(log.segment_count(), segments, "it must not get a new segment each time");

        let head = log.next_offset();
        retain(&mut log, bounds, head);
        prop_assert_eq!(append(&mut log, &payload).unwrap(), head);
        log.sync().unwrap();
        let earliest = log.earliest_offset();
        prop_assert!(earliest > Offset::ZERO);
        let records = log.read_from(earliest, usize::try_from(MANY).unwrap()).unwrap();
        prop_assert_eq!(records.len() as u64, head.get() + 1 - earliest.get());
        prop_assert!(records.iter().all(|r| r.payload == payload));
    }
}

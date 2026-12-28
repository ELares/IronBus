// SPDX-License-Identifier: MIT OR Apache-2.0
//! [`Log::housekeep`] with a disk that fails in the middle of it, or a process that is killed there. That must
//! cost no message, the log must go on taking new ones, and what could not be done must be made up for.

use ironbus_core::clock::ManualClock;
use ironbus_core::format::{COMPACTION_META_LEN, SEGMENT_HEADER_LEN};
use ironbus_core::segment::CompactionMeta;
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::cold::{ColdStorageConfig, FsColdStore};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::log::{
    Append, Housekeeping, Log, LogConfig, RetentionBounds, HOUSEKEEPING_PAUSE_NANOS,
};
use ironbus_storage::naming::{segment_file_name, segment_ids};
use ironbus_storage::segment::{OwnedRecord, SegmentReader, StorageError};
use std::sync::Arc;

type TestLog = Log<FaultFs<InMemoryFs>, Arc<ManualClock>>;

/// More than anything here has steps. No loop goes further, so that no test can run forever.
const MANY: u64 = 200;

fn config() -> LogConfig {
    LogConfig {
        max_segment_bytes: 200,
        ..LogConfig::default()
    }
}

fn open(fs: FaultFs<InMemoryFs>) -> (TestLog, Arc<ManualClock>) {
    let clock = Arc::new(ManualClock::new());
    let log = Log::open(fs, Arc::clone(&clock), config()).unwrap();
    (log, clock)
}

fn append(log: &mut TestLog, key: &[u8], payload: &[u8]) {
    append_at(log, 0, key, payload);
}

fn append_at(log: &mut TestLog, timestamp_ms: u64, key: &[u8], payload: &[u8]) {
    let record = Append {
        timestamp_ms,
        flags: RecordFlags::EMPTY,
        key,
        headers: b"",
        payload,
    };
    log.append(&record).unwrap();
    log.sync().unwrap();
}

/// The disk of a log with several finished segments, in which retention and compaction both find work.
fn disk() -> InMemoryFs {
    let (mut log, _clock) = open(FaultFs::new(InMemoryFs::new()).0);
    for version in 0..7 {
        append(&mut log, b"alpha", &[version; 12]);
        append(&mut log, b"beta", &[version + 100; 12]);
    }
    append(&mut log, b"", b"keyless");
    log.into_filesystem().into_inner()
}

/// A pass reads the whole log, which is far too much to do for every message.
#[test]
fn a_log_is_only_read_again_for_a_reason() {
    let (fs, control) = FaultFs::new(InMemoryFs::new());
    let (mut log, _clock) = open(fs);
    let config = CompactionConfig::enabled();
    let is_read_with = |log: &mut TestLog, config: &CompactionConfig| {
        let before = control.open_count();
        assert_eq!(log.maybe_compact(config).unwrap().dropped, 0);
        control.open_count() > before
    };
    let is_read = |log: &mut TestLog| is_read_with(log, &config);
    let append_keys = |log: &mut TestLog, keys: std::ops::Range<u8>| {
        for key in keys {
            append(log, &[key], &[key; 12]);
        }
    };
    append_keys(&mut log, 0..10);
    assert!(is_read(&mut log));
    assert!(!is_read(&mut log));
    append_keys(&mut log, 10..16);
    assert!(!is_read(&mut log), "most of it is not new");
    let eager = CompactionConfig {
        min_dirty_ratio_permille: 200,
        ..config
    };
    assert!(is_read_with(&mut log, &eager), "that is enough now");
    assert!(!is_read_with(&mut log, &eager));
    append_keys(&mut log, 16..36);
    assert!(is_read(&mut log), "half of it is new");
    assert!(!is_read(&mut log));
    assert_eq!(log.durable_record_count(), 36);

    // A restart does not forget that.
    let (mut log, _clock) = open(log.into_filesystem());
    assert!(!is_read(&mut log));
}

/// A message without content deletes its key. As long as an older message of the key is there, the deletion has to stay, too,
/// or whoever reads the log would take the older one for the current one.
#[test]
fn a_deleted_key_does_not_come_back() {
    let (mut log, clock) = open(FaultFs::new(InMemoryFs::new()).0);
    let config = CompactionConfig::enabled();
    let of_alpha = |log: &TestLog| {
        let records = records(log).into_iter();
        let records = records.filter(|record| record.key == b"alpha"[..]);
        let payloads = records.map(|record| record.payload.to_vec());
        payloads.collect::<Vec<_>>()
    };
    let append_others = |log: &mut TestLog| {
        for version in 0..16 {
            append(log, b"other", &[version; 12]);
        }
    };
    append(&mut log, b"alpha", b"secret");
    append_others(&mut log);
    assert!(log.maybe_compact(&config).unwrap().dropped > 0);
    assert_eq!(of_alpha(&log), [b"secret"]);
    append(&mut log, b"alpha", b"");
    append_others(&mut log);
    assert!(log.maybe_compact(&config).unwrap().dropped > 0);
    assert_eq!(of_alpha(&log), [b""], "it is still too young");
    clock.advance_millis(config.tombstone_ttl_ms + 1);
    append_others(&mut log);
    append_others(&mut log);
    assert!(log.maybe_compact(&config).unwrap().dropped > 0);
    assert!(of_alpha(&log).is_empty());
}

/// The segment behind the one to be deleted may begin with messages that compaction has dropped.
#[test]
fn a_consumer_that_has_read_all_of_a_segment_does_not_need_it() {
    let (mut log, _clock) = open(FaultFs::new(InMemoryFs::new()).0);
    for keys in [["alpha", "last"], ["last", "beta"], ["last", "gamma"]] {
        for key in keys {
            append(&mut log, key.as_bytes(), b"content");
        }
        log.seal_active_segment().unwrap();
    }
    let config = CompactionConfig {
        max_source_segments: 1,
        ..CompactionConfig::enabled()
    };
    assert_eq!(log.maybe_compact(&config).unwrap().dropped, 2);
    assert_eq!(records(&log)[1].offset, Offset::new(3));
    let mut retain = |read: u64| {
        let done = log.housekeep(at_most(1), read, &CompactionConfig::default());
        done.reaped.segments_reaped
    };
    assert_eq!(retain(1), 0);
    assert_eq!(retain(2), 1);
}

/// The timestamps come from the clients.
#[test]
fn a_message_is_only_deleted_once_it_is_older_than_the_bound() {
    for (timestamp_ms, now_ms, is_kept) in [
        (100, 150, true),
        (100, 151, false),
        (u64::MAX, 151, true),
        (0, 50, true),
        (0, 51, false),
    ] {
        let clock = Arc::new(ManualClock::new());
        clock.advance_millis(now_ms);
        let mut log = Log::open(InMemoryFs::new(), clock, config()).unwrap();
        for _ in 0..4 {
            log.append(&Append {
                timestamp_ms,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload: &[7; 12],
            })
            .unwrap();
        }
        log.sync().unwrap();
        let bounds = RetentionBounds {
            max_age_ms: 50,
            ..RetentionBounds::default()
        };
        let done = log.housekeep(bounds, 4, &CompactionConfig::default());
        let expected = u64::from(!is_kept);
        assert_eq!(
            done.reaped.segments_reaped, expected,
            "{timestamp_ms} {now_ms}"
        );
    }
}

fn at_most(max_messages: u64) -> RetentionBounds {
    RetentionBounds {
        max_messages,
        ..RetentionBounds::default()
    }
}

/// Has the two kinds of work done, or only compaction.
fn housekeep(log: &mut TestLog, retention: bool) -> Housekeeping {
    let bounds = at_most(if retention { 10 } else { 0 });
    let head = log.flushed_offset().get();
    log.housekeep(bounds, head, &CompactionConfig::enabled())
}

fn records(log: &TestLog) -> Vec<OwnedRecord> {
    let count = usize::try_from(log.flushed_offset().get()).unwrap();
    log.read_from(log.earliest_offset(), count).unwrap()
}

/// The records of [`disk`] before [`housekeep`] and after it.
fn before_and_after(retention: bool) -> (Vec<OwnedRecord>, Vec<OwnedRecord>) {
    let (mut log, _clock) = open(FaultFs::new(disk()).0);
    let before = records(&log);
    let done = housekeep(&mut log, retention);
    assert!(done.failed.is_none(), "{done:?}");
    assert_eq!(done.reaped.segments_reaped > 0, retention, "{done:?}");
    let after = records(&log);
    assert!(after.len() + 5 < before.len(), "{after:?}");
    (before, after)
}

/// Asserts that a log that has got stuck somewhere between `before` and `after` has nothing else, and lacks
/// nothing.
fn assert_between(log: &TestLog, before: &[OwnedRecord], after: &[OwnedRecord], context: &str) {
    let now = records(log);
    let is_part_of = |part: &[OwnedRecord], whole: &[OwnedRecord]| {
        let mut whole = whole.iter();
        part.iter().all(|r| whole.any(|w| w == r))
    };
    assert!(is_part_of(after, &now), "{context}: something is missing");
    assert!(is_part_of(&now, before), "{context}: {now:?}");
    let losses = &log.loss_report().events;
    assert!(
        losses.iter().all(|loss| loss.bytes_skipped == 0),
        "{context}: {losses:?}"
    );
}

/// How many segments, records and bytes the log says it has.
fn totals(log: &TestLog) -> (usize, u64, u64) {
    (
        log.segment_count(),
        log.durable_record_count(),
        log.durable_record_bytes(),
    )
}

/// Asserts that the log has exactly the messages `expected`, that there are no other files than those of its
/// segments, and that a power loss changes nothing.
fn assert_settled(log: TestLog, expected: &[OwnedRecord], context: &str) {
    assert_eq!(records(&log), expected, "{context}");
    let totals_before = totals(&log);
    let fs = log.into_filesystem();
    let files = segment_ids(&fs).unwrap();
    assert_eq!(files.len(), totals_before.0, "{context}: {files:?}");
    fs.inner().simulate_power_loss();
    let (log, _clock) = open(fs);
    assert_eq!(records(&log), expected, "{context}: after a power loss");
    assert_eq!(totals(&log), totals_before, "{context}: after a power loss");
    assert_eq!(segment_ids(&log.into_filesystem()).unwrap(), files);
}

fn compacted_segments(fs: &InMemoryFs) -> usize {
    let is_compacted = |&id: &u64| {
        let file = fs.open(&segment_file_name(id)).unwrap();
        SegmentReader::open(file).is_ok_and(|segment| segment.header().is_compacted())
    };
    segment_ids(fs)
        .unwrap()
        .iter()
        .filter(|id| is_compacted(id))
        .count()
}

#[test]
fn whatever_fails_is_made_up_for_after_a_pause() {
    type FailOn = fn(&FaultControl, u64);
    let kinds: [(&str, FailOn); 3] = [
        ("change", FaultControl::fail_change_on),
        ("open", FaultControl::fail_open_on),
        ("read", FaultControl::fail_read_on),
    ];
    let (before, after) = before_and_after(true);
    for (kind, fail_on) in kinds {
        let (mut failed, mut tolerated) = (0, 0);
        for ordinal in 1..=MANY {
            let (fs, control) = FaultFs::new(disk());
            let (mut log, clock) = open(fs);
            fail_on(&control, ordinal);
            let done = housekeep(&mut log, true);
            if control.is_failure_pending() {
                break;
            }
            let context = format!("{kind} {ordinal}: {:?}", done.failed);
            if done.failed.is_none() {
                // It could do without that, as without the space that a checkpoint reserves.
                tolerated += 1;
                assert_settled(log, &after, &context);
                continue;
            }
            failed += 1;
            assert_between(&log, &before, &after, &context);
            assert!(log.is_writable(), "{context}");

            let changes = control.change_count();
            clock.advance_monotonic_nanos(HOUSEKEEPING_PAUSE_NANOS - 1);
            assert!(housekeep(&mut log, true).failed.is_none(), "{context}");
            assert_eq!(control.change_count(), changes, "{context}: no pause");

            clock.advance_monotonic_nanos(1);
            let done = housekeep(&mut log, true);
            assert!(done.failed.is_none(), "{context}, then {done:?}");
            assert_settled(log, &after, &context);
        }
        assert!((5..MANY).contains(&failed), "{kind}: {failed}");
        assert!(tolerated <= 1, "{kind}: {tolerated}");
    }
}

#[test]
fn retention_reports_what_it_deleted_before_it_failed() {
    let (fs, control) = FaultFs::new(disk());
    let (mut log, _clock) = open(fs);
    control.fail_remove_on(2);
    let done = housekeep(&mut log, true);
    assert!(done.failed.is_some());
    assert_eq!(done.reaped.segments_reaped, 1);
    assert_eq!(log.earliest_offset(), Offset::new(3));
}

#[test]
fn deleting_a_segment_takes_no_file_handle() {
    let (fs, control) = FaultFs::new(disk());
    let (mut log, _clock) = open(fs);
    control.fail_open_on(1);
    let done = log.housekeep(at_most(10), 15, &CompactionConfig::default());
    assert!(done.failed.is_none(), "{done:?}");
    assert_eq!(done.reaped.segments_reaped, 2);
    assert!(control.is_failure_pending(), "a file has been opened");
}

/// After a restart, too, a deleted segment takes off the totals what it had added to them.
#[test]
fn deleting_a_compacted_segment_after_a_restart_keeps_the_totals_right() {
    let (mut log, _clock) = open(FaultFs::new(disk()).0);
    assert!(housekeep(&mut log, false).failed.is_none());
    for number in 0..10 {
        append(&mut log, b"", &[number; 12]);
    }
    let (mut log, _clock) = open(log.into_filesystem());
    assert_eq!(log.earliest_offset(), Offset::ZERO);
    let head = log.flushed_offset().get();
    log.reap(at_most(8), head).unwrap();
    assert!(log.earliest_offset() > Offset::new(12));
    let expected = records(&log);
    assert_settled(log, &expected, "");
}

/// The first pass after a start makes the deletions of the last run durable.
fn finish_last_run(log: &mut TestLog) {
    let done = log.housekeep(RetentionBounds::default(), 0, &CompactionConfig::default());
    assert!(done.failed.is_none(), "{done:?}");
}

/// A crash that undoes the first of two deletions but not the second leaves a hole in the log.
#[test]
fn every_deletion_is_durable_before_the_next_one() {
    let (fs, control) = FaultFs::new(disk());
    let (mut log, _clock) = open(fs);
    finish_last_run(&mut log);
    let syncs = control.sync_dir_count();
    let reaped = log.reap(at_most(10), 15).unwrap();
    assert_eq!(reaped.segments_reaped, 2);
    assert_eq!(control.sync_dir_count(), syncs + 2);
}

#[test]
fn a_deletion_that_a_crash_could_undo_is_made_certain_later() {
    let (fs, control) = FaultFs::new(disk());
    let (mut log, clock) = open(fs);
    finish_last_run(&mut log);
    let mut reap_one = || log.housekeep(at_most(12), 15, &CompactionConfig::default());
    control.set_fail_sync_dir(true);
    let done = reap_one();
    assert!(done.failed.is_some());
    assert_eq!(done.reaped.segments_reaped, 1);

    control.set_fail_sync_dir(false);
    clock.advance_monotonic_nanos(HOUSEKEEPING_PAUSE_NANOS);
    let done = reap_one();
    assert!(done.failed.is_none(), "{done:?}");
    assert_eq!(done.reaped.segments_reaped, 0);
    let expected = records(&log);
    assert_settled(log, &expected, "");
}

/// Readers on other threads must not look for a segment that is gone.
#[test]
fn the_read_plane_knows_what_was_deleted_before_a_failure() {
    let (fs, control) = FaultFs::new(disk());
    let (mut log, _clock) = open(fs);
    let plane = log.read_plane().unwrap();
    assert_eq!(plane.read_one(Offset::ZERO).unwrap().records.len(), 1);
    control.fail_remove_on(2);
    assert!(housekeep(&mut log, true).failed.is_some());
    let gone = plane.read_one(Offset::ZERO);
    assert!(
        matches!(gone, Err(StorageError::OffsetOutOfRange { .. })),
        "{gone:?}"
    );
    let kept = plane.read_one(log.earliest_offset()).unwrap();
    assert_eq!(kept.records.len(), 1);
}

/// Whether the segment has the block that a compaction writes at the end.
fn ends_as_a_compacted_one(fs: &InMemoryFs, id: u64) -> bool {
    let file = fs.open(&segment_file_name(id)).unwrap();
    let Some(start) = file.len().unwrap().checked_sub(COMPACTION_META_LEN as u64) else {
        return false;
    };
    let mut block = [0; COMPACTION_META_LEN];
    file.read_exact_at(&mut block, start).unwrap();
    CompactionMeta::decode(&block).is_ok()
}

/// Logs in which a compaction has failed and has left its result behind, complete or not.
fn with_leftovers(mut check: impl FnMut(TestLog, &FaultControl, &ManualClock, &str)) {
    let mut complete = 0;
    for ordinal in 1..=MANY {
        let disk = disk();
        let (fs, control) = FaultFs::new(disk.clone());
        let (mut log, clock) = open(fs);
        control.fail_change_on(ordinal);
        control.fail_remove_on(1);
        let removals = control.remove_count();
        let done = housekeep(&mut log, false);
        let context = format!("change {ordinal}: {:?}", done.failed);
        assert!(done.failed.is_some(), "{context}");
        if control.remove_count() == removals {
            // There was no result yet.
            continue;
        }
        if log.durable_record_count() < 15 {
            // From now on, it is part of the log.
            assert!(ordinal > 5 && complete > 0, "{ordinal}, {complete}");
            return;
        }
        complete += segment_ids(&disk)
            .unwrap()
            .iter()
            .filter(|&&id| ends_as_a_compacted_one(&disk, id))
            .count();
        check(log, &control, &clock, &context);
    }
    panic!("a pass has too many steps");
}

/// Without the segments whose messages it has too, a file that was left behind would count after a restart.
#[test]
fn nothing_else_is_taken_out_of_the_log_before_what_was_left_behind() {
    type Operation = fn(&mut TestLog) -> Result<(), StorageError>;
    let operations: [(&str, Operation); 5] = [
        ("reap", |log| log.reap(at_most(10), 15).map(drop)),
        ("forced reap", |log| log.reap_oldest_forced().map(drop)),
        ("truncation", |log| {
            log.truncate_to(Offset::new(3)).map(drop)
        }),
        ("compaction", |log| {
            log.maybe_compact(&CompactionConfig::enabled()).map(drop)
        }),
        ("offload", |log| log.offload_cold_segments().map(drop)),
    ];
    let (before, _) = before_and_after(false);
    for (name, operation) in operations {
        with_leftovers(|mut log, control, _clock, context| {
            let context = format!("{name}, {context}");
            let store = FsColdStore::new(InMemoryFs::new());
            log.set_cold_store(Arc::new(store), ColdStorageConfig::enabled(1));
            control.fail_remove_on(1);
            assert!(operation(&mut log).is_err(), "{context}");
            assert_eq!(records(&log), before, "{context}");

            operation(&mut log).unwrap();
            let local = log.segment_count() - log.cold_offloaded_count();
            let files = segment_ids(&log.into_filesystem()).unwrap();
            assert_eq!(files.len(), local, "{context}: {files:?}");
        });
    }
}

#[test]
fn deleting_what_was_left_behind_does_not_hit_a_new_segment() {
    let (before, _) = before_and_after(false);
    with_leftovers(|mut log, _control, clock, context| {
        for number in 0..10 {
            append(&mut log, b"", &[number; 12]);
        }
        let expected = records(&log);
        assert_eq!(expected.len(), before.len() + 10, "{context}");
        assert_eq!(expected[..before.len()], before, "{context}");

        clock.advance_monotonic_nanos(HOUSEKEEPING_PAUSE_NANOS);
        let head = log.flushed_offset().get();
        let done = log.housekeep(
            RetentionBounds::default(),
            head,
            &CompactionConfig::default(),
        );
        assert!(done.failed.is_none(), "{context}, then {done:?}");
        assert_settled(log, &expected, context);
    });
}

#[test]
fn messages_that_were_cut_off_do_not_come_back() {
    let (before, _) = before_and_after(false);
    with_leftovers(|mut log, control, _clock, context| {
        let syncs = control.sync_dir_count();
        log.truncate_to(Offset::new(3)).unwrap();
        // What was left behind is gone for good before anything is cut off.
        assert_eq!(control.sync_dir_count(), syncs + 2, "{context}");
        assert_settled(log, &before[..3], context);
    });
}

/// The disk of a broker that was killed after the first `changes` changes of a pass, or `None` if the pass has
/// no more than that.
fn killed_after(changes: u64) -> Option<InMemoryFs> {
    let disk = disk();
    let (fs, control) = FaultFs::new(disk.clone());
    let (mut log, _clock) = open(fs);
    control.stop_after(control.change_count() + changes);
    let is_complete = housekeep(&mut log, true).failed.is_none();
    assert!(!is_complete || changes > 10, "{changes}");
    (!is_complete).then_some(disk)
}

#[test]
fn a_restart_after_a_kill_completes_the_pass() {
    let (before, after) = before_and_after(true);
    for changes in 0..MANY {
        let Some(disk) = killed_after(changes) else {
            return;
        };
        let context = format!("killed after {changes} changes");
        let (mut log, _clock) = open(FaultFs::new(disk).0);
        assert_between(&log, &before, &after, &context);
        let done = housekeep(&mut log, true);
        assert!(done.failed.is_none(), "{context}, then {done:?}");
        assert_settled(log, &after, &context);
    }
    panic!("a pass has too many steps");
}

/// A power loss can leave any part of what is not synced. A file with messages but without a header would keep the log from
/// being opened, because nobody could tell that it is not finished.
#[test]
fn a_compacted_segment_has_its_header_before_anything_else() {
    let mut unfinished = 0;
    for changes in 0..MANY {
        let Some(disk) = killed_after(changes) else {
            assert!(unfinished > 1, "{unfinished}");
            return;
        };
        let newest = segment_file_name(segment_ids(&disk).unwrap().pop().unwrap());
        let len = disk.open(&newest).unwrap().len().unwrap();
        disk.simulate_power_loss_with(u64::MAX);
        let kept = disk.open(&newest).unwrap().len().unwrap();
        let header = SEGMENT_HEADER_LEN as u64;
        assert!(
            kept >= len.min(header) || len <= header,
            "{changes}: {kept} of {len}"
        );
        unfinished += u64::from(kept < len);
    }
    panic!("a pass has too many steps");
}

/// Whatever step a power loss interrupts, and whatever the disk has written without a sync, a restart can go on from
/// there.
#[test]
fn a_restart_after_a_power_loss_completes_the_pass() {
    let (before, after) = before_and_after(true);
    for changes in 0..MANY {
        for written in 0..8 {
            let Some(disk) = killed_after(changes) else {
                return;
            };
            disk.simulate_power_loss_with(written);
            let context = format!("power lost after {changes} changes, {written:b} written");
            let (mut log, _clock) = open(FaultFs::new(disk).0);
            assert_between(&log, &before, &after, &context);
            let done = housekeep(&mut log, true);
            assert!(done.failed.is_none(), "{context}, then {done:?}");
            assert_settled(log, &after, &context);
        }
    }
    panic!("a pass has too many steps");
}

/// A restarted broker deletes what a finished compaction has replaced. If the one before it was killed, that
/// may not have been durable yet.
#[test]
fn a_power_loss_during_a_restart_after_a_kill_loses_nothing() {
    let (before, after) = before_and_after(true);
    for changes in 0..MANY {
        for restart_changes in 0..MANY {
            let Some(disk) = killed_after(changes) else {
                return;
            };
            let context = format!("killed after {changes} changes, then {restart_changes}");
            let (fs, control) = FaultFs::new(disk.clone());
            control.stop_after(restart_changes);
            let _ = Log::open(fs, ManualClock::new(), config());
            let is_complete = control.change_count() <= restart_changes;
            disk.simulate_power_loss();

            let (log, _clock) = open(FaultFs::new(disk).0);
            assert_between(&log, &before, &after, &context);
            if is_complete {
                break;
            }
            assert!(restart_changes + 1 < MANY, "{context}");
        }
    }
    panic!("a pass has too many steps");
}

/// Restarted logs in which the segments that a compaction has replaced are still there, because they cannot be
/// deleted. The broker before that was killed.
fn restarted_with_leftovers(mut check: impl FnMut(TestLog, &InMemoryFs, &str)) {
    let mut starts = 0;
    for changes in 0..MANY {
        let Some(disk) = killed_after(changes) else {
            assert!(starts > 5, "{starts}");
            return;
        };
        if compacted_segments(&disk) == 0 {
            continue;
        }
        let (fs, control) = FaultFs::new(disk.clone());
        control.fail_remove_on(1);
        let (log, _clock) = open(fs);
        if control.remove_count() == 0 {
            // Everything had been deleted, and only the last step was missing.
            continue;
        }
        starts += 1;
        check(log, &disk, &format!("killed after {changes} changes"));
    }
    panic!("a pass has too many steps");
}

#[test]
fn a_start_does_not_fail_because_of_a_file_that_is_no_longer_needed() {
    let (before, after) = before_and_after(true);
    restarted_with_leftovers(|mut log, _disk, context| {
        assert_between(&log, &before, &after, context);
        let done = housekeep(&mut log, true);
        assert!(done.failed.is_none(), "{context}, then {done:?}");
        assert_settled(log, &after, context);
    });
}

/// What a start finds must be certain before it deletes anything. A later start could find something else.
#[test]
fn a_power_loss_after_a_restart_with_leftovers_changes_nothing() {
    restarted_with_leftovers(|log, disk, context| {
        let found = records(&log);
        disk.simulate_power_loss();
        let (log, _clock) = open(FaultFs::new(disk.clone()).0);
        assert_eq!(records(&log), found, "{context}");
    });
}

/// A log with six messages of the same size: two in each of two finished segments, and two in the active one.
fn six_messages() -> (TestLog, FaultControl, Arc<ManualClock>) {
    let (fs, control) = FaultFs::new(InMemoryFs::new());
    let (mut log, clock) = open(fs);
    for _ in 0..6 {
        append(&mut log, b"", &[7; 30]);
    }
    assert_eq!(log.segment_count(), 3);
    clock.set_unix_millis(900);
    (log, control, clock)
}

/// Several logs can share a limit, and then all messages can be in active segments when it is reached.
#[test]
fn the_active_segment_is_deleted_too_if_nothing_keeps_it() {
    let none = RetentionBounds::default();
    let size = |max_bytes| RetentionBounds { max_bytes, ..none };
    let age = |max_age_ms| RetentionBounds { max_age_ms, ..none };
    let one = six_messages().0.durable_record_bytes() / 6;
    for (bounds, protect_below, left) in [
        (none, 6, 6),
        (at_most(6), 6, 6),
        (at_most(5), 6, 4),
        (at_most(3), 6, 2),
        (at_most(2), 6, 2),
        (at_most(1), 6, 0),
        (at_most(1), 5, 2),
        (at_most(1), 3, 4),
        (at_most(1), 0, 6),
        (size(6 * one), 6, 6),
        (size(2 * one), 6, 2),
        (size(2 * one - 1), 6, 0),
        (age(900), 6, 6),
        (age(899), 6, 0),
        (age(899), 5, 2),
    ] {
        let context = format!("{bounds:?} {protect_below}");
        let (mut log, control, _clock) = six_messages();
        let active = log.active_segment_id();
        let done = log.reap_with_active(bounds, protect_below);
        assert!(done.failed.is_none(), "{context}: {done:?}");
        assert_eq!(done.reaped.bytes_reaped, (6 - left) * one, "{context}");
        assert_eq!(log.durable_record_count(), left, "{context}");
        assert_eq!(log.active_segment_id() != active, left == 0, "{context}");
        // Once more has nothing to do, also with an active segment that is empty.
        let changes = control.change_count();
        let done = log.reap_with_active(bounds, protect_below);
        assert_eq!(done.reaped.segments_reaped, 0, "{context}");
        assert_eq!(control.change_count(), changes, "{context}");
        append(&mut log, b"", b"new");
        let expected = records(&log);
        assert_eq!(expected.len() as u64, left + 1, "{context}");
        assert_settled(log, &expected, &context);
    }
}

/// The newest message decides, as with any other segment, also after a restart. The active segment is not even
/// finished for a message that is too young.
#[test]
fn the_active_segment_has_an_age_of_its_own() {
    for (max_age_ms, left) in [(900, 6), (899, 2), (400, 2), (399, 0)] {
        for restarts in [false, true] {
            let context = format!("{max_age_ms} {restarts}");
            let (mut log, mut clock) = open(FaultFs::new(InMemoryFs::new()).0);
            for timestamp_ms in [0, 0, 0, 0, 500, 0] {
                append_at(&mut log, timestamp_ms, b"", &[7; 30]);
            }
            assert_eq!(log.segment_count(), 3);
            if restarts {
                (log, clock) = open(log.into_filesystem());
            }
            clock.set_unix_millis(900);
            let bounds = RetentionBounds {
                max_age_ms,
                ..RetentionBounds::default()
            };
            let active = log.active_segment_id();
            let done = log.reap_with_active(bounds, 6);
            assert!(done.failed.is_none(), "{context}: {done:?}");
            assert_eq!(log.durable_record_count(), left, "{context}");
            assert_eq!(log.active_segment_id() != active, left == 0, "{context}");
        }
    }
}

/// A segment goes when its newest message is too old. So a log with few messages must not put the next ones into the
/// same segment for too long. It takes another one after an eighth of the time that messages are kept, or after a second
/// if that is longer.
#[test]
fn the_active_segment_is_finished_after_a_part_of_the_time_that_messages_are_kept() {
    for (max_age_ms, limit) in [
        (1, 1_000),
        (8_000, 1_000),
        (8_008, 1_001),
        (80_000, 10_000),
        (0, u64::MAX),
    ] {
        for restarts in [false, true] {
            let context = format!("{max_age_ms} {restarts}");
            let (mut log, mut clock) = open(FaultFs::new(InMemoryFs::new()).0);
            // The second segment is started later than the first one. Its message is not too old for long.
            append_at(&mut log, 100_000, b"", b"message");
            clock.set_unix_millis(5);
            log.seal_active_segment().unwrap();
            append_at(&mut log, 100_000, b"", b"message");
            let active = log.active_segment_id();
            if restarts {
                (log, clock) = open(log.into_filesystem());
            }
            let bounds = RetentionBounds {
                max_age_ms,
                ..RetentionBounds::default()
            };
            for passed in [limit.min(50_000) - 1, limit.min(50_000)] {
                clock.set_unix_millis(5 + passed);
                let done = log.housekeep(bounds, 2, &CompactionConfig::default());
                assert!(done.failed.is_none(), "{context}: {done:?}");
                let is_finished = log.active_segment_id() != active;
                assert_eq!(is_finished, passed == limit, "{context}, {passed}");
            }
            assert_eq!(log.durable_record_count(), 2, "{context}");
        }
    }
}

/// A look for something to delete can go through very many logs.
#[test]
fn a_log_with_nothing_to_delete_is_left_alone() {
    let (log, control, _clock) = six_messages();
    // The first commit after a start syncs the directory.
    let (mut log, _clock) = open(log.into_filesystem());
    let changes = control.change_count();
    for (bounds, protect_below) in [(at_most(6), 6), (at_most(1), 1)] {
        let done = log.reap_with_active(bounds, protect_below);
        assert!(done.failed.is_none(), "{done:?}");
        assert_eq!(control.change_count(), changes);
    }
}

/// As with all housekeeping: a failure is not tried again at once, and nothing is forgotten.
#[test]
fn a_failure_with_the_active_segment_is_made_up_for_after_a_pause() {
    let (mut failed, mut frozen) = (0, 0);
    for ordinal in 1..=MANY {
        let (mut log, control, clock) = six_messages();
        let before = records(&log);
        control.fail_change_on(ordinal);
        let done = log.reap_with_active(at_most(1), 6);
        if control.is_failure_pending() {
            break;
        }
        let context = format!("{ordinal}: {:?}", done.failed);
        if !log.is_writable() {
            // As always if the end of a segment cannot be written. Nothing is deleted then.
            frozen += 1;
            assert_eq!(records(&log), before, "{context}");
            let (log, _clock) = open(log.into_filesystem());
            assert_eq!(records(&log), before, "{context}");
            continue;
        }
        if done.failed.is_some() {
            failed += 1;
            let changes = control.change_count();
            clock.advance_monotonic_nanos(HOUSEKEEPING_PAUSE_NANOS - 1);
            let done = log.reap_with_active(at_most(1), 6);
            assert!(done.failed.is_none(), "{context}");
            assert_eq!(control.change_count(), changes, "{context}: no pause");
            clock.advance_monotonic_nanos(1);
            let done = log.reap_with_active(at_most(1), 6);
            assert!(done.failed.is_none(), "{context}, then {done:?}");
        }
        assert_eq!(log.durable_record_count(), 0, "{context}");
        append(&mut log, b"", b"new");
        // This comes after every commit. It makes up for a sync that has failed.
        let done = housekeep(&mut log, false);
        assert!(done.failed.is_none(), "{context}, then {done:?}");
        let expected = records(&log);
        assert_eq!(expected.len(), 1, "{context}");
        assert_settled(log, &expected, &context);
    }
    assert!(failed > 3 && frozen > 0, "{failed} {frozen}");
}

/// Several logs can share a limit, so none of them may have most of it in a segment that is still being written.
#[test]
fn segments_can_be_limited_later() {
    let count = |limit: Option<u64>, config: LogConfig| {
        let mut log = Log::open(InMemoryFs::new(), ManualClock::new(), config).unwrap();
        if let Some(limit) = limit {
            log.limit_segments(limit);
        }
        let record = Append {
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload: &[7; 456],
        };
        for _ in 0..80 {
            log.append(&record).unwrap();
            log.sync().unwrap();
        }
        (log.segment_count(), log.config().max_segment_bytes)
    };
    let large = LogConfig::default();
    let small = LogConfig::new(5000).unwrap();
    // A message takes up 500 bytes, and a segment ends with the one that reaches the size.
    for (limit, config, expected) in [
        (None, large, (1, large.max_segment_bytes)),
        (Some(20_000), large, (2, 20_000)),
        (Some(8_000), large, (5, 8_000)),
        // Smaller ones would be mostly overhead.
        (Some(1), large, (9, 4_096)),
        // This never makes them larger.
        (Some(20_000), small, (8, 5_000)),
        (Some(4_096), small, (9, 4_096)),
    ] {
        assert_eq!(count(limit, config), expected, "{limit:?}");
    }
}

#[test]
fn a_frozen_log_is_left_alone() {
    let (fs, control) = FaultFs::new(disk());
    let (mut log, _clock) = open(fs);
    log.freeze_after_external_failure("flushing", &"injected");
    let changes = control.change_count();
    let done = housekeep(&mut log, true);
    assert!(done.failed.is_none(), "{done:?}");
    let done = log.reap_with_active(at_most(1), 15);
    assert!(done.failed.is_none(), "{done:?}");
    assert_eq!(control.change_count(), changes);
}

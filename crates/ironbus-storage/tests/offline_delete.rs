// SPDX-License-Identifier: MIT OR Apache-2.0
//! What is left of a stream or a group after an offline command has deleted it, or only its messages (#586).

use ironbus_core::clock::ManualClock;
use ironbus_core::format::{RECORD_HEADER_LEN, SEGMENT_HEADER_LEN};
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::admin::{
    cursors_of, drop_group, purge_log, remove_stream, reset_consumer, LogPurgeOutcome, ResetTarget,
};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::fault::FaultFs;
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::layout::{SHARED_WAL_SUBDIR, STREAMS_SUBDIR};
use ironbus_storage::limited::LimitedFs;
use ironbus_storage::log::{Append, AtRestCrypto, Log, LogConfig};
use ironbus_storage::naming::{
    attempts_checkpoint_name, cursor_checkpoint_name, parse_segment_file_name, segment_file_name,
    segment_ids, stream_subdir_name,
};
use ironbus_storage::quarantine::QUARANTINE_SUBDIR;
use ironbus_storage::segment::StorageError;
use ironbus_storage::stream_logs::{LogRange, StreamLog};

const STREAM: &str = "orders";
/// Enough for several segments.
const RECORDS: u64 = 8;
/// The file with the position of a consumer.
const POSITION: &str = "cursor.ckpt";

/// The segments are as small as they can be.
fn config() -> LogConfig {
    LogConfig::new(LogConfig::MIN_MAX_SEGMENT_BYTES).unwrap()
}

/// The directory of the stream.
fn dir_of<F: Filesystem>(fs: &F) -> F {
    let streams = fs.subdir(STREAMS_SUBDIR).unwrap();
    streams.subdir(&stream_subdir_name(STREAM)).unwrap()
}

/// Opens the log of the stream.
fn open<F: Filesystem>(fs: &F) -> Log<F, ManualClock> {
    Log::open(dir_of(fs), ManualClock::new(), config()).unwrap()
}

/// Appends a record that must get the offset `number`.
fn append<F: Filesystem>(log: &mut Log<F, ManualClock>, number: u64) {
    let record = Append {
        timestamp_ms: 0,
        flags: RecordFlags::EMPTY,
        key: b"key",
        headers: b"",
        payload: &number.to_le_bytes(),
    };
    assert_eq!(log.append(&record).unwrap().get(), number);
    log.sync().unwrap();
}

fn write_file<F: Filesystem>(dir: &F, name: &str) {
    let file = dir.create_new(name).unwrap();
    file.write_all_at(name.as_bytes(), 0).unwrap();
    file.sync_all().unwrap();
    dir.sync_dir().unwrap();
}

/// Creates the stream with `records` messages, dead letters, and a consumer that has confirmed all messages.
fn create_stream<F: Filesystem>(fs: &F, records: u64) {
    fill(&mut open(fs), records);
}

/// Appends `records` messages to a new log, and creates dead letters and a consumer that has confirmed all messages.
fn fill<F: Filesystem>(log: &mut Log<F, ManualClock>, records: u64) {
    for number in 0..records {
        append(log, number);
    }
    let dir = log.filesystem();
    write_file(dir, POSITION);
    write_file(&dir.subdir("dlq").unwrap(), &segment_file_name(0));
}

fn purge<F: Filesystem + Clone>(fs: &F) -> Result<LogPurgeOutcome, StorageError> {
    purge_log(
        fs,
        ManualClock::new(),
        &StreamLog::Named(STREAM.to_string()),
    )
}

/// Checks that the stream has no messages, and that the next one gets the offset `next`.
fn assert_empty<F: Filesystem>(log: &mut Log<F, ManualClock>, next: u64) {
    assert!(log.loss_report().is_empty());
    assert_eq!(log.earliest_offset().get(), next);
    append(log, next);
    let records = log.read_range(Offset::new(next), 10, None).unwrap();
    let [record] = records.as_slice() else {
        panic!("{} records", records.len());
    };
    assert_eq!((record.offset.get(), record.seq.get()), (next, next));
    assert_eq!(record.payload[..], next.to_le_bytes());
}

#[test]
fn a_purged_stream_goes_on_with_the_next_offset() {
    // The newest segment can have some records, or none.
    for records in 0..RECORDS {
        let fs = InMemoryFs::new();
        create_stream(&fs, records);
        let dir = dir_of(&fs);
        let others = || {
            let names = dir.list().unwrap().into_iter();
            let names = names.filter(|name| parse_segment_file_name(name).is_none());
            let files = names.map(|name| (dir.open(&name).unwrap().snapshot(), name));
            let mut files: Vec<_> = files.collect();
            let dead_letters = dir.subdir("dlq").unwrap();
            let file = dead_letters.open(&segment_file_name(0)).unwrap();
            files.push((file.snapshot(), "dlq".into()));
            files
        };
        let before = others();
        assert!(before.len() > 2);
        let segments = segment_ids(&dir).unwrap();

        let purged = purge(&fs).unwrap();
        assert_eq!(purged.records, records);
        let left = segment_ids(&dir).unwrap();
        assert_eq!(left.len(), 1);
        let removed = segments.iter().filter(|id| !left.contains(id)).count();
        assert_eq!(purged.segments_removed, removed as u64);
        assert_eq!(others(), before);
        assert_empty(&mut open(&fs), records);
        // There is nothing more to delete.
        let again = purge(&fs).unwrap();
        assert_eq!(again.records, 1);
        assert_empty(&mut open(&fs), records + 1);
    }
}

/// Only a position past the end of the log is a sign of damage.
#[test]
fn a_purge_may_delete_what_a_group_has_not_confirmed() {
    let fs = InMemoryFs::new();
    create_stream(&fs, RECORDS);
    let log = StreamLog::Named(STREAM.to_string());
    let range = || LogRange::read(dir_of(&fs)).unwrap();
    for (group, position) in [("behind", RECORDS - 1), ("done", RECORDS)] {
        let target = ResetTarget::Offset(position);
        reset_consumer(&fs, &log, &range(), group, target).unwrap();
    }
    purge(&fs).unwrap();

    let cursors = cursors_of(&dir_of(&fs), &range()).unwrap();
    let found = cursors
        .iter()
        .map(|c| (&*c.group, c.in_range, c.is_past_end));
    let expected = [("behind", false, false), ("done", true, false)];
    assert_eq!(found.collect::<Vec<_>>(), expected);
}

/// A stream whose creation was interrupted has no segment.
#[test]
fn a_stream_without_a_log_can_be_purged() {
    let fs = InMemoryFs::new();
    write_file(&dir_of(&fs), "file");
    let purged = purge(&fs).unwrap();
    assert_eq!((purged.records, purged.segments_removed), (0, 0));
    assert_empty(&mut open(&fs), 0);
}

/// Neither a kill nor a power cut may set the offsets back, because the positions of consumers stay.
#[test]
fn an_interrupted_purge_keeps_the_offsets() {
    for power_fails in [false, true] {
        for step in 0..100 {
            let fs = InMemoryFs::new();
            create_stream(&fs, RECORDS);
            let (faulty, control) = FaultFs::new(fs.clone());
            control.stop_after(step);
            let purged = purge(&faulty);
            if power_fails {
                fs.simulate_power_loss();
            }
            let log = open(&fs);
            assert_eq!(log.loss_report().data_loss_bytes(), 0, "step {step}");
            assert_eq!(log.next_offset().get(), RECORDS, "step {step}");
            if purged.is_ok() {
                assert_eq!(log.earliest_offset().get(), RECORDS);
            }
            drop(log);
            purge(&fs).unwrap();
            assert_empty(&mut open(&fs), RECORDS);
            if purged.is_ok() {
                assert!(step > 10, "{step} steps are too few");
                break;
            }
            assert!(step < 99, "a purge takes too many steps");
        }
    }
}

/// What is to be deleted need not be intact, and it is not copied anywhere.
#[test]
fn damaged_messages_can_be_purged() {
    let fs = InMemoryFs::new();
    create_stream(&fs, RECORDS);
    let dir = dir_of(&fs);
    let segments = segment_ids(&dir).unwrap();
    assert!(segments.len() > 2);
    for id in [segments[1], segments[segments.len() - 1]] {
        let file = dir.open(&segment_file_name(id)).unwrap();
        let first_key = SEGMENT_HEADER_LEN + RECORD_HEADER_LEN;
        file.write_all_at(b"?", first_key as u64).unwrap();
        file.sync_all().unwrap();
    }
    let refused = Log::open(dir.clone(), ManualClock::new(), config());
    assert!(refused.is_err_and(|error| error.is_damage()));

    assert_eq!(purge(&fs).unwrap().records, RECORDS - 2);
    let copies = dir.existing_subdir(QUARANTINE_SUBDIR).unwrap();
    assert!(copies.map_or(true, |copies| copies.list().unwrap().is_empty()));
    assert_empty(&mut open(&fs), RECORDS);
}

#[test]
fn a_compacted_stream_can_be_purged() {
    let fs = InMemoryFs::new();
    create_stream(&fs, RECORDS);
    let compacted = open(&fs).maybe_compact(&CompactionConfig::enabled());
    assert!(compacted.unwrap().compacted_segment_id.is_some());
    let records = purge(&fs).unwrap().records;
    assert!((1..RECORDS).contains(&records), "{records}");
    assert_empty(&mut open(&fs), RECORDS);
}

/// Whoever deletes messages need not be able to read them.
#[cfg(feature = "encryption")]
#[test]
fn an_encrypted_stream_can_be_purged_without_its_key() {
    let key = ironbus_storage::crypto::AeadKey::from_bytes([3; 32]);
    let at_rest = ironbus_storage::log::AtRestCrypto::with_key(7, key);
    let open = |fs: &InMemoryFs| {
        let (dir, at_rest) = (dir_of(fs), at_rest.clone());
        Log::open_with_at_rest(dir, ManualClock::new(), config(), at_rest).unwrap()
    };
    for (records, is_interrupted) in [(0, false), (1, false), (RECORDS, false), (RECORDS, true)] {
        let fs = InMemoryFs::new();
        let mut log = open(&fs);
        for number in 0..records {
            append(&mut log, number);
        }
        drop(log);
        let dir = dir_of(&fs);
        if is_interrupted {
            // The broker was killed when it had just created the next segment.
            let newest = segment_ids(&dir).unwrap().pop().unwrap();
            dir.create_new(&segment_file_name(newest + 1)).unwrap();
        }
        assert_eq!(purge(&fs).unwrap().records, records);
        assert_empty(&mut open(&fs), records);
    }
}

/// A new segment needs a little space. Without it, a stream that has only one keeps its messages.
#[test]
fn a_purge_makes_room_on_a_full_disk() {
    const PLENTY: u64 = 1 << 20;
    for records in [1, RECORDS] {
        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), PLENTY);
        create_stream(&fs, records);
        disk.set_free(0);
        let purged = purge(&fs);
        if records == 1 {
            assert!(matches!(purged, Err(StorageError::DiskFull(_))));
            disk.set_free(PLENTY);
            assert_eq!(
                open(&fs).read_range(Offset::ZERO, 10, None).unwrap().len(),
                1
            );
            purge(&fs).unwrap();
        } else {
            assert_eq!(purged.unwrap().records, records);
            assert!(disk.free() > 0);
            disk.set_free(PLENTY);
        }
        assert_empty(&mut open(&fs), records);
    }
}

/// The broker leaves some space free, so that there is something left for this.
#[test]
fn a_purge_may_use_the_space_that_the_broker_leaves_free() {
    const PLENTY: u64 = 1 << 20;
    let (fs, disk) = LimitedFs::new(InMemoryFs::new(), PLENTY);
    create_stream(&fs, 1);
    disk.set_total(PLENTY);
    disk.set_free(1000);
    let refused = open(&fs).append(&Append {
        timestamp_ms: 0,
        flags: RecordFlags::EMPTY,
        key: b"",
        headers: b"",
        payload: b"",
    });
    assert!(matches!(refused, Err(StorageError::DiskFull(_))));
    purge(&fs).unwrap();
    disk.set_free(PLENTY);
    assert_empty(&mut open(&fs), 1);
}

/// All streams have one log then, and what is in the directory of a stream does not tell where its messages are.
#[test]
fn a_stream_in_a_shared_log_cannot_be_deleted() {
    let fs = InMemoryFs::new();
    write_file(&dir_of(&fs), POSITION);
    write_file(
        &fs.subdir(SHARED_WAL_SUBDIR).unwrap(),
        &segment_file_name(0),
    );
    let is_refused =
        |error| matches!(error, StorageError::Io(e) if e.kind() == std::io::ErrorKind::Unsupported);
    assert!(purge(&fs).is_err_and(is_refused));
    assert!(remove_stream(&fs, STREAM).is_err_and(is_refused));
    assert_eq!(dir_of(&fs).list().unwrap(), [POSITION]);
}

/// The logs of the stream if it is an ordinary one, a partitioned one, and one with priority levels.
fn kinds() -> [Vec<StreamLog>; 3] {
    let name = || STREAM.to_string();
    [
        vec![StreamLog::Named(name())],
        (0..3).map(|i| StreamLog::Partition(name(), i)).collect(),
        (0..3).map(|i| StreamLog::Level(name(), i)).collect(),
    ]
}

/// The logs of the stream that the broker would find.
fn logs_in<F: Filesystem>(fs: &F) -> Vec<StreamLog> {
    let logs = StreamLog::all(fs).unwrap().into_iter();
    logs.filter(|log| log.stream() == STREAM).collect()
}

/// Opens a log, and creates it if there is none.
fn open_log<F: Filesystem + Clone>(fs: &F, log: &StreamLog) -> Log<F, ManualClock> {
    let path = log.path();
    let mut names = path.split('/');
    let dir = names.try_fold(fs.clone(), |dir, name| dir.subdir(name));
    Log::open(dir.unwrap(), ManualClock::new(), config()).unwrap()
}

/// Interrupts the removal of a stream with `records` messages in each log at every step.
fn check_interrupted_removal<F: Filesystem + Clone>(
    logs: &[StreamLog],
    records: u64,
    disk: impl Fn() -> F,
    crash: impl Fn(&F),
) {
    for step in 0..200 {
        let fs = disk();
        // One for each segment, two for the position and the dead letters, one for the directory of the log, and one for
        // that of a stream with several logs.
        let mut syncs = u64::from(logs.len() > 1);
        for log in logs {
            let mut log = open_log(&fs, log);
            fill(&mut log, records);
            syncs += log.segment_count() as u64 + 3;
        }
        let (faulty, control) = FaultFs::new(fs.clone());
        control.stop_after(step);
        let removed = remove_stream(&faulty, STREAM);
        crash(&fs);

        let left = logs_in(&fs);
        if removed.is_ok() {
            assert_eq!(left, []);
            assert!(step > 10 * logs.len() as u64, "{step} steps are too few");
            // The disk may write changes in any order, except across these.
            assert_eq!(control.sync_dir_count(), syncs);
            return;
        }
        // The broker knows from the last partition how many there are.
        assert!(left.is_empty() || left.last() == logs.last(), "step {step}");
        for log in &left {
            // The log is empty and new, or it ends where it did. If its last messages were gone, others could get their
            // offsets. A consumer starts anew, or its position is right.
            let log = open_log(&fs, log);
            let has_position = log.filesystem().exists(POSITION).unwrap();
            let next = log.next_offset().get();
            let is_new = next == 0 && !has_position;
            assert!(is_new || next == records, "step {step}: {next}");
        }
        if !left.is_empty() {
            remove_stream(&fs, STREAM).unwrap();
            assert_eq!(logs_in(&fs), []);
        }
    }
    panic!("removing a stream takes too many steps");
}

#[test]
fn an_interrupted_removal_can_be_finished() {
    for logs in kinds() {
        check_interrupted_removal(&logs, RECORDS, InMemoryFs::new, |_| {});
        // The disk may have written some of the changes, and in any order.
        for written in 0..8 {
            let crash = |fs: &InMemoryFs| fs.simulate_power_loss_with(written);
            check_interrupted_removal(&logs, RECORDS, InMemoryFs::new, crash);
        }
    }
}

/// Each partition and each level is a log with offsets of its own.
#[test]
fn a_partition_can_be_purged_alone() {
    for logs in &kinds()[1..] {
        let fs = InMemoryFs::new();
        for (records, log) in (1..).zip(logs) {
            fill(&mut open_log(&fs, log), records);
        }
        let purged = purge_log(&fs, ManualClock::new(), &logs[1]).unwrap();
        assert_eq!(purged.records, 2);
        let ranges =
            StreamLog::with_ranges(&fs, &AtRestCrypto::default(), Some(STREAM), None).unwrap();
        let ranges = ranges.into_iter().map(|(_, range)| range.unwrap());
        let ranges = ranges.map(|range| (range.earliest_retained, range.durable_head));
        assert_eq!(ranges.collect::<Vec<_>>(), [(0, 1), (2, 2), (0, 3)]);
        assert_empty(&mut open_log(&fs, &logs[1]), 2);

        let removed = remove_stream(&fs, STREAM).unwrap();
        assert_eq!(removed.records.unwrap(), 5);
        assert_no_streams(&fs);
    }
}

/// The directories that streams of some kind are in can stay there.
fn assert_no_streams(fs: &InMemoryFs) {
    for kind in fs.list_subdirs().unwrap() {
        let streams = fs.subdir(&kind).unwrap().list_subdirs().unwrap();
        assert_eq!(streams, [""; 0], "{kind}");
    }
}

/// Real directories do not vanish with the last file in them. Real disks are slow, so this has only two segments in each
/// log, and at most two partitions. Levels are like partitions.
#[cfg(unix)]
#[test]
fn an_interrupted_removal_of_real_files_can_be_finished() {
    use ironbus_storage::fs::StdFs;
    let dir = tempfile::tempdir().unwrap();
    let number = std::cell::Cell::new(0);
    let disk = || {
        number.set(number.get() + 1);
        let disk = dir.path().join(number.get().to_string());
        std::fs::create_dir(&disk).unwrap();
        StdFs::new(disk)
    };
    let [plain, partitions, _] = kinds();
    for logs in [&plain[..], &partitions[..2]] {
        check_interrupted_removal(logs, 4, disk, |_| {});
    }
}

/// The broker cannot open it, so there is no other way to get rid of it.
#[test]
fn a_stream_that_cannot_be_read_can_be_removed() {
    let fs = InMemoryFs::new();
    create_stream(&fs, RECORDS);
    let dir = dir_of(&fs);
    dir.remove(&segment_file_name(1)).unwrap();
    let segments = segment_ids(&dir).unwrap();
    assert!(purge(&fs).is_err_and(|error| error.is_damage()));
    assert_eq!(segment_ids(&dir).unwrap(), segments);

    let removed = remove_stream(&fs, STREAM).unwrap();
    assert!(removed.records.is_err_and(|error| error.is_damage()));
    assert_eq!(removed.segments_removed, segments.len() as u64);
    assert_no_streams(&fs);
}

/// The files of the group `workers`: its position and its delivery counts.
fn group_files() -> [String; 2] {
    let name = "workers";
    [cursor_checkpoint_name(name), attempts_checkpoint_name(name)]
}

/// If only the delivery counts are left, the broker takes the group for one that has not confirmed anything, and
/// keeps all messages for it.
#[test]
fn a_removed_group_does_not_come_back() {
    let files = group_files();
    for power_fails in [false, true] {
        for step in 0..10 {
            let fs = InMemoryFs::new();
            for name in &files {
                write_file(&fs, name);
            }
            write_file(&fs, "file");
            let (faulty, control) = FaultFs::new(fs.clone());
            control.stop_after(step);
            let dropped = drop_group(&faulty, "workers");
            if power_fails {
                fs.simulate_power_loss();
            }
            let left = files.each_ref().map(|name| fs.exists(name).unwrap());
            assert_ne!(left, [false, true], "step {step}");
            let has_any = left.contains(&true);
            assert_eq!(drop_group(&fs, "workers").unwrap().existed, has_any);
            assert_eq!(fs.list().unwrap(), ["file"]);
            if let Ok(dropped) = dropped {
                assert!(dropped.existed && !has_any);
                assert!(step > 2, "{step} steps are too few");
                break;
            }
            assert!(step < 9, "removing a group takes too many steps");
        }
    }
    let fs = InMemoryFs::new();
    write_file(&fs, &files[1]);
    assert!(drop_group(&fs, "workers").unwrap().existed);
    assert_eq!(fs.list().unwrap(), [""; 0]);
}

/// A group that gets messages again must not lose them because of what happened the first time.
#[test]
fn a_reset_group_forgets_how_often_it_got_a_message() {
    let config = config();
    let mut log = Log::open(InMemoryFs::new(), ManualClock::new(), config).unwrap();
    append(&mut log, 0);
    let fs = log.into_filesystem();
    let [position, counts] = group_files();
    write_file(&fs, &counts);
    let range = LogRange::read(fs.clone()).unwrap();
    let target = ResetTarget::Earliest;
    let reset = reset_consumer(&fs, &StreamLog::Default, &range, "workers", target).unwrap();
    assert_eq!(reset.committed, 0);
    assert!(fs.exists(&position).unwrap());
    assert!(!fs.exists(&counts).unwrap());
}

/// The files of a directory and all below it, with what is in them.
#[cfg(unix)]
fn all_files<F: Filesystem>(
    fs: &F,
    path: &str,
    files: &mut std::collections::BTreeMap<String, Vec<u8>>,
) {
    for name in fs.list().unwrap() {
        let file = fs.open(&name).unwrap();
        let mut bytes = vec![0; usize::try_from(file.len().unwrap()).unwrap()];
        file.read_exact_at(&mut bytes, 0).unwrap();
        files.insert(format!("{path}{name}"), bytes);
    }
    for dir in fs.list_subdirs().unwrap() {
        files.insert(format!("{path}{dir}/"), Vec::new());
        all_files(&fs.subdir(&dir).unwrap(), &format!("{path}{dir}/"), files);
    }
}

/// The broker takes every directory of a stream for a stream, also if it is empty.
#[cfg(unix)]
#[test]
fn a_restore_leaves_no_other_streams() {
    use ironbus_storage::admin::{restore_data_dir, snapshot_data_dir};
    use ironbus_storage::fs::StdFs;
    use std::collections::BTreeMap;
    let dir = tempfile::tempdir().unwrap();
    let [source, backup, target] = ["source", "backup", "target"].map(|name| {
        let path = dir.path().join(name);
        std::fs::create_dir(&path).unwrap();
        StdFs::new(path)
    });
    let mut log = Log::open(source.clone(), ManualClock::new(), config()).unwrap();
    append(&mut log, 0);
    snapshot_data_dir(&source, &backup).unwrap();
    create_stream(&target, 1);
    write_file(&target, "LOCK");
    restore_data_dir(&backup, &target, true).unwrap();

    let [mut expected, mut restored] = [BTreeMap::new(), BTreeMap::new()];
    all_files(&source, "", &mut expected);
    expected.insert("LOCK".to_string(), b"LOCK".to_vec());
    all_files(&target, "", &mut restored);
    assert_eq!(restored, expected);
}

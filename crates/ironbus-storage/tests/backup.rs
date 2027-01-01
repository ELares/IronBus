// SPDX-License-Identifier: MIT OR Apache-2.0
//! Backups of large data directories, and what is left of a backup or a restore that did not get to its end (#607).

use ironbus_core::clock::ManualClock;
use ironbus_core::types::RecordFlags;
use ironbus_storage::admin::{
    reset_consumer, restore_data_dir, snapshot_data_dir, BackupError, ResetTarget,
    BACKUP_DATA_SUBDIR, BACKUP_MANIFEST_FILE,
};
use ironbus_storage::checkpoint::Checkpoint;
use ironbus_storage::fault::FaultFs;
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::invariants::read_intact;
use ironbus_storage::io::{InMemoryFile, RandomAccessFile};
use ironbus_storage::layout::{check_layout_marker, LAYOUT_VERSION, UNFINISHED_RESTORE};
use ironbus_storage::limited::LimitedFs;
use ironbus_storage::log::{Append, Log, LogConfig};
use ironbus_storage::naming::{segment_file_name, segment_ids};
use ironbus_storage::segment::StorageError;
use ironbus_storage::sim::{seeds, SplitMix64};
use ironbus_storage::stream_logs::{LogRange, StreamLog};
use std::collections::BTreeMap;

/// More than anything here has steps. No loop goes further, so that no test can run forever.
const MANY: u64 = 1_000;

/// The file that says which version has written a data directory, or that a restore has not finished it.
const MARKER: &str = "layout.meta";

type Files = BTreeMap<String, Vec<u8>>;

/// Appends messages with these payloads to the log in `dir`.
fn write_log(dir: &InMemoryFs, max_segment_bytes: u64, payloads: &[Vec<u8>]) {
    let config = LogConfig::new(max_segment_bytes).unwrap();
    let mut log = Log::open(dir.clone(), ManualClock::new(), config).unwrap();
    for payload in payloads {
        let record = Append {
            timestamp_ms: 1,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload,
        };
        log.append(&record).unwrap();
    }
    log.sync().unwrap();
}

/// A data directory with some streams, with dead letters, and with the position of a group.
fn data(messages: u8) -> InMemoryFs {
    let fs = InMemoryFs::new();
    let streams = fs.subdir("streams").unwrap();
    let dirs = [
        fs.clone(),
        fs.subdir("dlq").unwrap(),
        streams.subdir("61").unwrap(),
        streams.subdir("62").unwrap(),
    ];
    for (dir, number) in dirs.iter().zip(1..) {
        let payloads: Vec<_> = (0..messages).map(|n| vec![n, number]).collect();
        write_log(dir, 200, &payloads);
    }
    let range = LogRange::read(fs.clone()).unwrap();
    reset_consumer(&fs, &StreamLog::Default, &range, "g", ResetTarget::Latest).unwrap();
    fs
}

fn collect(fs: &InMemoryFs, path: &str, found: &mut Files) {
    for name in fs.list().unwrap() {
        let content = fs.open(&name).unwrap().snapshot();
        found.insert(format!("{path}{name}"), content);
    }
    for dir in fs.list_subdirs().unwrap() {
        collect(&fs.subdir(&dir).unwrap(), &format!("{path}{dir}/"), found);
    }
}

/// All files below `fs`, and what is in them.
fn files(fs: &InMemoryFs) -> Files {
    let mut found = Files::new();
    collect(fs, "", &mut found);
    found
}

fn without_marker(mut files: Files) -> Files {
    files.remove(MARKER);
    files
}

/// Whether the broker refuses the data directory because a restore has not finished it.
fn is_unfinished(fs: &InMemoryFs) -> bool {
    let result = check_layout_marker(fs);
    assert!(result.is_ok() || refuses_unfinished(&result));
    result.is_err()
}

fn refuses_unfinished<T>(result: &Result<T, StorageError>) -> bool {
    matches!(
        result,
        Err(StorageError::IncompatibleLayoutVersion {
            found: UNFINISHED_RESTORE,
            supported: LAYOUT_VERSION,
        })
    )
}

/// The memory only has a piece of a file at a time, and no list of all dead letters.
#[test]
fn files_are_copied_in_pieces() {
    const PIECE: u64 = 1 << 20;
    let source = InMemoryFs::new();
    let payloads = vec![vec![7; 100_000]; 50];
    write_log(&source, 64 << 20, &payloads);
    write_log(&source.subdir("dlq").unwrap(), 64 << 20, &payloads);

    let (from, reads) = FaultFs::new(source.clone());
    let (backup, reads_of_backup) = FaultFs::new(InMemoryFs::new());
    let taken = snapshot_data_dir(&from, &backup).unwrap();
    assert_eq!((taken.durable_head, taken.dlq_records), (50, 50));
    assert!(taken.bytes > 9 * PIECE, "{taken:?}");
    assert_eq!(reads.take_largest_read(), PIECE);

    let restored = InMemoryFs::new();
    restore_data_dir(&backup, &restored, false).unwrap();
    assert_eq!(reads_of_backup.take_largest_read(), PIECE);
    assert!(files(&restored) == files(&source), "a file is different");
}

/// A log reserves space for its next records, up to the size of a segment. A backup only has a little of it, and always all of
/// the last record, although that ends with zeros, too.
#[test]
fn reserved_space_is_left_out() {
    // The last bytes of a record are its length, which has fewer zeros from 256 bytes on.
    for len in [0, 1, 211, 212, 70_000] {
        for reserved in [0, 1, 4_095, 4_096, 4_097, 3 << 20] {
            let context = format!("{len} bytes, then {reserved} reserved ones");
            let source = InMemoryFs::new();
            write_log(&source, 1 << 20, &[vec![1; 10], vec![2; len]]);
            let file = source.open(&segment_file_name(0)).unwrap();
            let end = file.len().unwrap();
            file.set_len(end + reserved).unwrap();
            // The broker was stopped before it wrote anything to its next segment.
            let next = source.create_new(&segment_file_name(1)).unwrap();
            next.set_len(reserved).unwrap();

            let backup = InMemoryFs::new();
            let taken = snapshot_data_dir(&source, &backup).unwrap();
            let captured = backup.subdir(BACKUP_DATA_SUBDIR).unwrap();
            let copy = captured.open(&segment_file_name(0)).unwrap();
            let copied = copy.len().unwrap();
            assert!(copied <= end + 4_096, "{copied}, {context}");
            assert!(copied >= end.min(end + reserved), "{copied}, {context}");
            let all: usize = files(&captured).values().map(Vec::len).sum();
            assert_eq!(taken.bytes, all as u64, "{context}");

            let restored = InMemoryFs::new();
            restore_data_dir(&backup, &restored, false).unwrap();
            let open = |fs| Log::open(fs, ManualClock::new(), LogConfig::default()).unwrap();
            let (log, expected) = (open(restored), open(source));
            assert_eq!(log.next_offset().get(), 2, "{context}");
            assert_eq!(read_intact(&log).unwrap(), read_intact(&expected).unwrap());
        }
    }
}

/// Whatever interrupts a restore, and whatever a power loss leaves of it, no broker starts with a part of the data. Running it
/// again completes it.
#[test]
fn an_interrupted_restore_is_noticed() {
    let source = files(&data(7));
    let backup = InMemoryFs::new();
    snapshot_data_dir(&data(7), &backup).unwrap();
    let mut random = SplitMix64::new(seeds(1..2).start);
    let without_data = InMemoryFs::new;
    let with_data = || data(40);
    // As a very old version has left it.
    let with_data_only = || {
        let fs = data(40);
        fs.remove(MARKER).unwrap();
        fs.sync_dir().unwrap();
        fs
    };
    let targets: [(&str, &dyn Fn() -> InMemoryFs); 3] = [
        ("empty", &without_data),
        ("with data", &with_data),
        ("with data, but without a marker", &with_data_only),
    ];
    for (kind, new_target) in targets {
        let mut unfinished = 0;
        let mut is_done = false;
        for changes in 0..MANY {
            let disk = new_target();
            let before = without_marker(files(&disk));
            let (target, control) = FaultFs::new(disk.clone());
            control.stop_after(changes);
            is_done = restore_data_dir(&backup, &target, !before.is_empty()).is_ok();
            for loses_power in [false, true] {
                let context = format!("{kind}, {changes} changes, {loses_power}");
                if loses_power {
                    disk.simulate_power_loss_with(random.next_u64());
                }
                let now = files(&disk);
                if is_done {
                    assert!(now == source, "{context}");
                } else if is_unfinished(&disk) {
                    let opened = Log::open(disk.clone(), ManualClock::new(), LogConfig::default());
                    assert!(refuses_unfinished(&opened), "{context}");
                    assert!(files(&disk) == now, "{context}");
                    unfinished += 1;
                } else {
                    let now = without_marker(now);
                    let is_complete = now == without_marker(source.clone());
                    assert!(is_complete || now == before, "{context}");
                }
            }
            restore_data_dir(&backup, &disk, true).unwrap();
            assert!(files(&disk) == source, "{kind}, {changes} changes");
            if is_done {
                break;
            }
        }
        assert!(is_done, "a restore has too many steps");
        assert!(unfinished > 50, "{unfinished}");
    }
}

/// A backup that was interrupted has no manifest, so nobody restores it, and nobody mistakes it for a place for the next one.
#[test]
fn an_interrupted_backup_is_no_backup() {
    let source = data(7);
    let mut random = SplitMix64::new(seeds(2..3).start);
    let mut refused = 0;
    for changes in 0..MANY {
        let disk = InMemoryFs::new();
        let (to, control) = FaultFs::new(disk.clone());
        control.stop_after(changes);
        let is_done = snapshot_data_dir(&source, &to).is_ok();
        disk.simulate_power_loss_with(random.next_u64());
        let left = files(&disk);
        // It begins with the directory for the files.
        let has_begun = !disk.list_subdirs().unwrap().is_empty();
        let restored = InMemoryFs::new();
        match restore_data_dir(&disk, &restored, false) {
            Ok(_) => assert!(files(&restored) == files(&source), "{changes}"),
            Err(error) => {
                let has_no_manifest = matches!(error, BackupError::InvalidManifest(_));
                assert!(has_no_manifest && !is_done, "{changes}: {error}");
                assert!(files(&restored).is_empty(), "{changes}");
                refused += 1;
            }
        }
        let again = snapshot_data_dir(&source, &disk);
        if has_begun {
            let is_refused = matches!(again, Err(BackupError::BackupExists));
            assert!(is_refused, "{changes}: {again:?}");
            assert!(files(&disk) == left, "{changes}");
        } else {
            assert!(again.is_ok(), "{changes}: {again:?}");
        }
        if is_done {
            assert!(refused > 50, "{refused}");
            return;
        }
    }
    panic!("a backup has too many steps");
}

/// An error says on which side it was, because these are often two disks.
#[test]
fn a_full_disk_is_the_one_that_is_written_to() {
    let source = data(7);
    let (small, _) = LimitedFs::new(InMemoryFs::new(), 1_000);
    let taken = snapshot_data_dir(&source, &small);
    assert!(matches!(taken, Err(BackupError::Write(_))), "{taken:?}");

    let backup = InMemoryFs::new();
    snapshot_data_dir(&source, &backup).unwrap();
    let disk = InMemoryFs::new();
    let (small, _) = LimitedFs::new(disk.clone(), 2_000);
    let restored = restore_data_dir(&backup, &small, false);
    assert!(
        matches!(restored, Err(BackupError::Write(_))),
        "{restored:?}"
    );
    assert!(is_unfinished(&disk));

    // Such a directory is not backed up either.
    let to = InMemoryFs::new();
    match snapshot_data_dir(&disk, &to) {
        Err(BackupError::Storage(error)) => assert!(refuses_unfinished::<()>(&Err(error))),
        other => panic!("{other:?}"),
    }
    assert!(files(&to).is_empty());
}

/// This version could do nothing with the data of a newer one, so it keeps what is there.
#[test]
fn a_backup_of_a_newer_version_is_refused() {
    let backup = InMemoryFs::new();
    snapshot_data_dir(&data(7), &backup).unwrap();
    let captured = backup.subdir(BACKUP_DATA_SUBDIR).unwrap();
    let marker = captured.open(MARKER).unwrap();
    let line_of = |marker: &InMemoryFile| {
        let bytes = marker.snapshot();
        format!("\n{} {} {MARKER}\n", crc32c::crc32c(&bytes), bytes.len())
    };
    let old = line_of(&marker);
    let (mut checkpoint, _) = Checkpoint::open(marker.clone()).unwrap();
    let version = LAYOUT_VERSION + 1;
    let payload = [&b"IBDD"[..], &version.to_le_bytes()].concat();
    checkpoint.write(&payload).unwrap();
    let new = line_of(&marker);
    let manifest = backup.open(BACKUP_MANIFEST_FILE).unwrap();
    let text = String::from_utf8(manifest.snapshot()).unwrap();
    assert_eq!(text.matches(&old).count(), 1);
    let text = text.replace(&old, &new);
    manifest.set_len(0).unwrap();
    manifest.write_all_at(text.as_bytes(), 0).unwrap();

    let target = data(40);
    let before = files(&target);
    let restored = restore_data_dir(&backup, &target, true);
    assert!(
        matches!(
            restored,
            Err(BackupError::Storage(
                StorageError::IncompatibleLayoutVersion { found, .. }
            )) if found == version
        ),
        "{restored:?}"
    );
    assert!(files(&target) == before, "a file has changed");
    assert!(segment_ids(&target).unwrap().len() > 1);
}

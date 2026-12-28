// SPDX-License-Identifier: MIT OR Apache-2.0
//! How many segments stay open after a read. The limit is for a whole process, so this test has one of its own.

use ironbus_core::clock::ManualClock;
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::fs::{Filesystem as _, InMemoryFs};
use ironbus_storage::limited::{Disk, LimitedFs};
use ironbus_storage::log::{Append, Log, LogConfig};
use ironbus_storage::open_segments::set_max_kept_open;

const RECORDS: u64 = 40;

type LimitedLog = Log<LimitedFs<InMemoryFs>, ManualClock>;

/// Several logs with the same records, and their disk.
fn logs(count: usize) -> (Vec<LimitedLog>, Disk) {
    let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 1 << 20);
    let logs = (0..count).map(|log| {
        let dir = fs.subdir(&format!("log{log}")).unwrap();
        let config = LogConfig::new(LogConfig::MIN_MAX_SEGMENT_BYTES).unwrap();
        let mut log = Log::open(dir, ManualClock::new(), config).unwrap();
        for number in 0..RECORDS {
            let record = Append {
                timestamp_ms: 0,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload: &number.to_le_bytes(),
            };
            log.append(&record).unwrap();
        }
        log.sync().unwrap();
        log
    });
    (logs.collect(), disk)
}

/// Reads every record of a log on its own.
fn read(log: &LimitedLog) {
    for number in 0..RECORDS {
        let records = log.read_range(Offset::new(number), 1, None).unwrap();
        assert_eq!(*records[0].payload, number.to_le_bytes());
    }
}

/// The same with the reader that connections use, which knows only the finished segments.
fn read_beside(log: &LimitedLog) {
    let plane = log.read_plane().unwrap();
    for number in 0..RECORDS {
        let read = plane.read_range(Offset::new(number), 1, None).unwrap();
        match read.records.first() {
            Some(record) => assert_eq!(*record.payload, number.to_le_bytes()),
            None => assert_eq!(read.fallback_from, Some(number)),
        }
    }
}

#[test]
fn all_logs_together_keep_only_so_many_segments_open() {
    let finished = |logs: &[LimitedLog]| {
        let ids = logs.iter().map(LimitedLog::active_segment_id);
        usize::try_from(ids.sum::<u64>()).unwrap()
    };
    // Without a limit, all of them stay open, once for each kind of reader. Only the first kind reads the newest segments.
    let (some, disk) = logs(3);
    let written = disk.open_files();
    some.iter().for_each(read);
    assert_eq!(disk.open_files() - written, finished(&some) + 3);
    some.iter().for_each(read_beside);
    assert_eq!(disk.open_files() - written, 2 * finished(&some) + 3);
    assert!(finished(&some) > 30, "{}", finished(&some));
    drop(some);
    assert_eq!(disk.open_files(), 0);

    set_max_kept_open(5);
    let (some, disk) = logs(3);
    let written = disk.open_files();
    // A log that finds no room can keep a finished one, but only for the first kind of reader.
    some.iter().for_each(read_beside);
    assert_eq!(disk.open_files() - written, 5);
    some.iter().for_each(read);
    assert_eq!(disk.open_files() - written, 5 + 3);
    // What one log gives back is there for the others. Here, the first of them takes all of it.
    let mut some = some.into_iter();
    drop(some.next());
    let others: Vec<LimitedLog> = some.collect();
    others.iter().for_each(read);
    assert_eq!(disk.open_files(), 2 + 5 + 1);
    drop(others);
    assert_eq!(disk.open_files(), 0);
}

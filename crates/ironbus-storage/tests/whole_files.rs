// SPDX-License-Identifier: MIT OR Apache-2.0
//! If files must be whole ([`Filesystem::must_be_whole`]), whatever opens them refuses all damage, and leaves them as they are. What a
//! broker leaves behind when it ends in the middle of its work is no damage.

use ironbus_core::clock::ManualClock;
use ironbus_core::crc::crc32c;
use ironbus_core::format::SEGMENT_HEADER_LEN;
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::bindings::Bindings;
use ironbus_storage::fault::FaultFs;
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::invariants::read_intact;
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::log::{Append, AtRestCrypto, DamagedSegments, Log, LogConfig};
use ironbus_storage::naming::segment_file_name;
use ironbus_storage::replicated::{Applier, ReplicatedFs};
use ironbus_storage::segment::StorageError;
use ironbus_storage::shared_wal::SharedWal;
use ironbus_storage::streamset::{StreamId, StreamSet};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::sync::mpsc::{channel, Sender};

type Disk = FaultFs<InMemoryFs>;

/// Each record of [`log`] has a payload of 8 bytes.
const RECORD_LEN: usize = 52;
/// So many of them fit into a segment.
const PER_SEGMENT: usize = 3;

fn config() -> LogConfig {
    LogConfig::new((SEGMENT_HEADER_LEN + PER_SEGMENT * RECORD_LEN) as u64).unwrap()
}

fn message(number: &[u8; 8]) -> Append<'_> {
    Append {
        timestamp_ms: 1,
        flags: RecordFlags::EMPTY,
        key: b"",
        headers: b"",
        payload: number,
    }
}

/// What all files below a directory have in them, by their paths.
fn content(dir: &InMemoryFs) -> BTreeMap<String, Vec<u8>> {
    let mut files = BTreeMap::new();
    for name in dir.list().unwrap() {
        files.insert(name.clone(), dir.open(&name).unwrap().snapshot());
    }
    for name in dir.list_subdirs().unwrap() {
        for (path, bytes) in content(&dir.subdir(&name).unwrap()) {
            files.insert(format!("{name}/{path}"), bytes);
        }
    }
    files
}

/// A disk with these files that must be whole, or not.
fn disk_with(files: &BTreeMap<String, Vec<u8>>, must_be_whole: bool) -> Disk {
    let root = InMemoryFs::new();
    for (path, bytes) in files {
        let mut names: Vec<_> = path.split('/').collect();
        let name = names.pop().unwrap();
        let dir = names
            .iter()
            .fold(root.clone(), |dir, name| dir.subdir(name).unwrap());
        let file = dir.create_new(name).unwrap();
        file.write_all_at(bytes, 0).unwrap();
    }
    let (disk, control) = FaultFs::new(root);
    control.set_must_be_whole(must_be_whole);
    disk
}

/// Changes one byte of these files after the other, and lets `read` open them. If they must be whole, it finds the same as without
/// the damage, or it refuses them, and they are as before. Otherwise, it would sometimes find something else, which must happen
/// `different` times at least, so that this test means something.
fn check_each_byte<T: PartialEq + Debug>(
    files: &BTreeMap<String, Vec<u8>>,
    different: usize,
    read: impl Fn(&Disk) -> Result<T, StorageError>,
) {
    let expected = read(&disk_with(files, true)).unwrap();
    let (mut refused, mut others) = (0, 0);
    for (path, bytes) in files {
        // Most of a file can be zeros that say nothing.
        let places = (0..bytes.len()).filter(|&at| bytes[at] != 0 || at % 1000 == 1);
        for at in places {
            let mut files = files.clone();
            files.get_mut(path).unwrap()[at] ^= 0x41;
            let disk = disk_with(&files, true);
            match read(&disk) {
                Ok(found) => assert_eq!(found, expected, "{path}, byte {at}"),
                Err(error) => {
                    assert!(error.is_damage(), "{path}, byte {at}: {error}");
                    assert_eq!(content(disk.inner()), files, "{path}, byte {at}: {error}");
                    refused += 1;
                }
            }
            if !read(&disk_with(&files, false)).is_ok_and(|found| found == expected) {
                others += 1;
            }
        }
    }
    assert!(refused >= others, "{refused} and {others}");
    assert!(others >= different, "{others}");
}

/// The files of a log with two finished segments and one that is not. It has the numbers from 0 on in its records.
fn log() -> BTreeMap<String, Vec<u8>> {
    let disk = disk_with(&BTreeMap::new(), false);
    let mut log = Log::open(disk.clone(), ManualClock::new(), config()).unwrap();
    for number in 0..PER_SEGMENT * 3 - 1 {
        let number = (number as u64 + 1).to_le_bytes();
        log.append(&message(&number)).unwrap();
    }
    log.sync().unwrap();
    content(disk.inner())
}

/// Opens a log, and returns what its records have in them.
fn read_log(disk: &Disk) -> Result<Vec<Vec<u8>>, StorageError> {
    read_log_with(disk, DamagedSegments::Refuse)
}

fn read_log_with(disk: &Disk, damaged: DamagedSegments) -> Result<Vec<Vec<u8>>, StorageError> {
    let config = config().with_damaged_segments(damaged);
    let log = Log::open(disk.clone(), ManualClock::new(), config)?;
    let records = read_intact(&log)?;
    Ok(records.iter().map(|r| r.payload.to_vec()).collect())
}

#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn no_damaged_byte_costs_a_record() {
    check_each_byte(&log(), 60, read_log);
}

/// An operator has accepted the loss of damaged segments. But if another node has the files, there is no need for that.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn no_damaged_byte_costs_a_record_if_losses_are_accepted() {
    let accept = |disk: &Disk| read_log_with(disk, DamagedSegments::Accept);
    check_each_byte(&log(), 60, accept);
}

/// A write of many bytes consists of several parts, and a broker can end between two of them.
#[test]
fn the_beginning_of_a_record_is_no_damage() {
    let files = log();
    let all = read_log(&disk_with(&files, true)).unwrap();
    let newest = segment_file_name(2);
    let end = SEGMENT_HEADER_LEN + 2 * RECORD_LEN;
    for missing in 1..=RECORD_LEN {
        for is_reserved in [false, true] {
            let mut files = files.clone();
            let bytes = files.get_mut(&newest).unwrap();
            bytes.truncate(end - missing);
            if is_reserved {
                bytes.resize(end + 100, 0);
            }
            let disk = disk_with(&files, true);
            let found = read_log(&disk).unwrap();
            // The last bytes of a record are the upper ones of its length, which is less than 256.
            let is_complete = is_reserved && missing < 4;
            let count = all.len() - usize::from(!is_complete);
            assert_eq!(found, all[..count], "{missing} bytes are missing");
        }
    }
}

/// A new segment gets its header with the first write. So a broker can only leave an empty file behind.
#[test]
fn an_empty_newest_segment_is_no_damage_but_one_without_a_header_is() {
    // The newest one of a log, and the only one.
    for (id, mut files) in [(3, log()), (0, BTreeMap::new())] {
        let expected = if id == 0 {
            Vec::new()
        } else {
            read_log(&disk_with(&files, true)).unwrap()
        };
        let name = segment_file_name(id);
        files.insert(name.clone(), Vec::new());
        assert_eq!(read_log(&disk_with(&files, true)).unwrap(), expected);

        files.insert(name, vec![0xff; SEGMENT_HEADER_LEN]);
        assert_eq!(read_log(&disk_with(&files, false)).unwrap(), expected);
        let disk = disk_with(&files, true);
        let error = read_log(&disk).unwrap_err();
        assert!(matches!(error, StorageError::NotWhole(_)), "{error}");
        let text = format!("the header of segment {id} in memory is damaged");
        assert_eq!(error.to_string(), text);
    }
}

/// Without this, the log ends at the damage, and all later messages of all streams in it are lost.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn no_damaged_byte_costs_a_record_in_the_log_that_streams_share() {
    let streams = ["a", "b"].map(|name| StreamId::named(name).unwrap());
    let read = |disk: &Disk| {
        let mut shared = SharedWal::open(disk, ManualClock::new(), config())?.0;
        let mut found = Vec::new();
        for id in &streams {
            shared.declare(id).unwrap();
            let records = shared.read_stream(id, 0, 100)?;
            found.push(
                records
                    .iter()
                    .map(|r| r.payload.to_vec())
                    .collect::<Vec<_>>(),
            );
        }
        Ok(found)
    };
    let disk = disk_with(&BTreeMap::new(), false);
    let mut shared = SharedWal::open(&disk, ManualClock::new(), config())
        .unwrap()
        .0;
    for id in &streams {
        shared.declare(id).unwrap();
    }
    for number in 0..8_u64 {
        let id = &streams[usize::try_from(number % 2).unwrap()];
        let number = (number + 1).to_le_bytes();
        shared.append_to(id, &message(&number)).unwrap();
    }
    shared.sync().unwrap();
    check_each_byte(&content(disk.inner()), 60, read);
}

/// The first message of each stream that the shared log on this disk still has, and how many there have been. The messages must say the
/// same.
fn positions(
    disk: &Disk,
    config: LogConfig,
    streams: &[StreamId],
) -> Result<Vec<(u64, u64)>, StorageError> {
    let mut shared = SharedWal::open(disk, ManualClock::new(), config)?.0;
    let mut found = Vec::new();
    for id in streams {
        shared.declare(id).unwrap();
        let (first, end) = (shared.stream_earliest(id), shared.stream_durable_len(id));
        let records = shared.read_stream(id, first, 100)?;
        let numbers: Vec<_> = records.iter().map(|r| r.payload.to_vec()).collect();
        let expected: Vec<_> = (first..end).map(|n| n.to_le_bytes().to_vec()).collect();
        assert_eq!(numbers, expected, "{id:?}");
        found.push((first, end));
    }
    Ok(found)
}

/// What the shared log says about deleted messages goes into two files that take turns. If one of them is damaged, the other one can be
/// too old.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn no_damaged_byte_moves_the_positions_in_the_log_that_streams_share() {
    let streams = ["a", "b"].map(|name| StreamId::named(name).unwrap());
    let config = LogConfig::new(600).unwrap();
    let disk = disk_with(&BTreeMap::new(), false);
    let mut shared = SharedWal::open(&disk, ManualClock::new(), config)
        .unwrap()
        .0;
    for id in &streams {
        shared.declare(id).unwrap();
    }
    for number in 0..20_u64 {
        for id in &streams {
            shared
                .append_to(id, &message(&number.to_le_bytes()))
                .unwrap();
        }
    }
    shared.sync().unwrap();
    for _ in 0..2 {
        shared.drop_oldest_segment().unwrap().unwrap();
    }
    let files = content(disk.inner());
    let expected = positions(&disk_with(&files, true), config, &streams).unwrap();
    assert!(expected.iter().all(|&(first, end)| first > 3 && end == 20));
    check_each_byte(&files, 60, |disk| positions(disk, config, &streams));
}

/// If a stream is damaged, the broker serves the other ones. But nobody does without it if another node has it.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn no_damaged_byte_makes_a_stream_unavailable() {
    let id = StreamId::named("orders").unwrap();
    let read = |disk: &Disk| {
        let (clock, at_rest) = (ManualClock::new(), AtRestCrypto::default());
        let opened = StreamSet::open_named(disk, clock, config(), at_rest, 0, |_| true)?;
        let ((streams, _), _damaged) = opened;
        let log = streams.get(&id);
        let records = log.map(read_intact).transpose()?.unwrap_or_default();
        Ok(records
            .iter()
            .map(|r| r.payload.to_vec())
            .collect::<Vec<_>>())
    };
    let disk = disk_with(&BTreeMap::new(), false);
    let mut streams = StreamSet::empty(disk.clone(), ManualClock::new(), config());
    streams.declare(&id).unwrap();
    for number in 1..8_u64 {
        let number = number.to_le_bytes();
        streams.append_to(&id, &message(&number)).unwrap();
    }
    streams.sync_stream(&id).unwrap();
    check_each_byte(&content(disk.inner()), 60, read);
}

/// If one of its two copies is damaged, the other one can be older. Then a binding that a client was told about is not in it.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn no_damaged_byte_costs_a_binding() {
    let read = |disk: &Disk| Ok(Bindings::open(disk)?.0.entries().to_vec());
    let disk = disk_with(&BTreeMap::new(), false);
    let (mut bindings, _) = Bindings::open(&disk).unwrap();
    for pattern in ["orders.>", "news.*", "sport.tennis"] {
        let id = StreamId::named("a").unwrap();
        assert!(bindings.bind(&disk, pattern, id).unwrap());
    }
    check_each_byte(&content(disk.inner()), 20, read);
}

/// The next record gets the offset of the one that is not complete.
#[test]
fn a_log_that_must_be_whole_goes_on_as_any_other() {
    let mut files = log();
    let bytes = files.get_mut(&segment_file_name(2)).unwrap();
    bytes.truncate(SEGMENT_HEADER_LEN + RECORD_LEN + 10);
    let disk = disk_with(&files, true);
    let mut log = Log::open(disk.clone(), ManualClock::new(), config()).unwrap();
    let number = [9; 8];
    assert_eq!(log.append(&message(&number)).unwrap(), Offset::new(7));
    log.sync().unwrap();
    drop(log);
    let found = read_log(&disk).unwrap();
    assert_eq!((found.len(), found[7].as_slice()), (8, &number[..]));
}

/// Tells the node that no more entries come, also if a test fails.
struct End(Sender<Vec<u8>>);

impl Drop for End {
    fn drop(&mut self) {
        let _ = self.0.send(Vec::new());
    }
}

/// Lets `work` use a disk that is on several nodes. Returns the entries that each of them gets.
fn entries_of(work: impl FnOnce(&ReplicatedFs<InMemoryFs>)) -> Vec<Vec<u8>> {
    let (to_node, proposed) = channel::<Vec<u8>>();
    let (root, propose) = (InMemoryFs::new(), to_node.clone());
    let mut applier = Applier::new(root.clone());
    let disk = ReplicatedFs::new(root, move |entry| propose.send(entry).unwrap()).unwrap();
    std::thread::scope(|threads| {
        let end = End(to_node);
        let disk = &disk;
        let node = threads.spawn(move || {
            let mut entries = Vec::new();
            for entry in proposed.iter().take_while(|entry| !entry.is_empty()) {
                disk.applied(applier.apply(&entry).unwrap());
                entries.push(entry);
            }
            entries
        });
        work(disk);
        drop(end);
        node.join().unwrap()
    })
}

/// A long message needs several entries, and a node can have only the first ones when it takes over. That is the same as if a single broker
/// had crashed: nobody was told that the message is stored. So it is no damage.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn a_message_of_which_only_the_beginning_is_there_is_no_damage() {
    let config = || LogConfig::new(4 << 20).unwrap();
    // An entry has at most 256 KiB of a write.
    let large = vec![0xA5; 600 << 10];
    let entries = entries_of(|disk| {
        let mut log = Log::open(disk.clone(), ManualClock::new(), config()).unwrap();
        for payload in [&[1; 8], &large[..], &[2; 8]] {
            let message = Append {
                payload,
                ..message(&[0; 8])
            };
            log.append(&message).unwrap();
            log.sync().unwrap();
        }
    });
    let root = InMemoryFs::new();
    let mut applier = Applier::new(root.clone());
    let mut counts = Vec::new();
    for entry in &entries {
        applier.apply(entry).unwrap();
        let disk = disk_with(&content(&root), true);
        let log = Log::open(disk, ManualClock::new(), config()).unwrap();
        counts.push(log.flushed_offset().get());
    }
    // The third entry has the first message. The long one needs three more.
    assert_eq!(counts, [0, 0, 1, 1, 1, 2, 3]);
}

/// With very many streams, what the shared log says about deleted messages needs several entries, too. A node that has only the first ones
/// has not deleted anything because of it, so what the other file says is right.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn positions_of_which_only_the_beginning_is_there_are_no_damage() {
    // A segment has all first messages, so what is said about them takes more than 256 KiB from the first time on.
    let config = LogConfig::new(512 << 10).unwrap();
    let streams: Vec<_> = (0..2_500)
        .map(|number| StreamId::named(&format!("{number:0>127}")).unwrap())
        .collect();
    let entries = entries_of(|disk| {
        let mut shared = SharedWal::open(disk, ManualClock::new(), config).unwrap().0;
        for id in &streams {
            shared.declare(id).unwrap();
        }
        for number in 0..3_u64 {
            let number = number.to_le_bytes();
            for id in &streams {
                shared.append_to(id, &message(&number)).unwrap();
            }
            shared.sync().unwrap();
        }
        for _ in 0..2 {
            shared.drop_oldest_segment().unwrap().unwrap();
        }
    });
    let is_interrupted = |bytes: &[u8]| {
        let len = bytes
            .get(8..12)
            .map_or([0; 4], |len| len.try_into().unwrap());
        let end = 12 + u32::from_le_bytes(len) as usize;
        let sum = bytes.get(end..end + 4);
        end > 12 && sum.map_or(true, |sum| crc32c(&bytes[..end]).to_le_bytes() != sum)
    };
    let root = InMemoryFs::new();
    let mut applier = Applier::new(root.clone());
    let mut interrupted = BTreeSet::new();
    let mut last = Vec::new();
    for entry in &entries {
        applier.apply(entry).unwrap();
        let files = content(&root);
        let names = files.iter().filter(|(name, _)| name.contains("/reap-"));
        let names = names.filter(|(_, bytes)| is_interrupted(bytes));
        interrupted.extend(names.map(|(name, _)| name.clone()));
        last = positions(&disk_with(&files, true), config, &streams).unwrap();
    }
    assert!(last.iter().all(|&(first, end)| first > 0 && end == 3));
    assert_eq!(interrupted.len(), 2, "{interrupted:?}");
}

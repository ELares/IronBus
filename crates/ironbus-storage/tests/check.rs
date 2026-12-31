// SPDX-License-Identifier: MIT OR Apache-2.0
//! Damage in the files of a log is found, wherever it is, and the bytes of a good copy make the files what they were.

use ironbus_core::clock::ManualClock;
use ironbus_core::codec::{self, RecordView};
use ironbus_core::format::{SEGMENT_FOOTER_LEN, SEGMENT_HEADER_LEN};
use ironbus_core::segment::SegmentHeader;
use ironbus_core::types::{RecordFlags, Seq};
use ironbus_storage::check::{good_bytes, Damage, Extent, GoodBytes, LogCheck, Step, PART_BYTES};
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::log::{Append, DamagedSegments, Log, LogConfig};
use ironbus_storage::naming::{parse_segment_file_name, segment_file_name};
use ironbus_storage::replicated::Applier;
use ironbus_storage::segment::{SegmentReader, SegmentWriter, StorageError};
use std::collections::BTreeMap;
use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

mod compacted;

type Disk = FaultFs<InMemoryFs>;
/// What all segments of a log have in them, by the names of their files.
type Files = BTreeMap<String, Vec<u8>>;

/// What a record has besides its content.
const OVERHEAD: usize = 44;

fn content(dir: &InMemoryFs) -> Files {
    let mut names = dir.list().unwrap();
    names.retain(|name| parse_segment_file_name(name).is_some());
    let bytes = |name: &String| dir.open(name).unwrap().snapshot();
    let files = names.into_iter().map(|name| (name.clone(), bytes(&name)));
    files.collect()
}

fn disk_with(files: &Files) -> (Disk, FaultControl) {
    let dir = InMemoryFs::new();
    for (name, bytes) in files {
        let file = dir.create_new(name).unwrap();
        file.write_all_at(bytes, 0).unwrap();
    }
    FaultFs::new(dir)
}

/// The files of a log whose messages have these sizes, with segments of at most `segment` bytes. The last one has space for more.
fn log(sizes: &[usize], segment: usize) -> Files {
    let (disk, _) = disk_with(&Files::new());
    let config = LogConfig::new(segment as u64).unwrap();
    let mut log = Log::open(disk.clone(), ManualClock::new(), config).unwrap();
    for (number, &size) in sizes.iter().enumerate() {
        let byte = |at: usize| (at * 7 + number).to_le_bytes()[0];
        let payload: Vec<u8> = (0..size).map(byte).collect();
        let message = Append {
            timestamp_ms: 1,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload: &payload,
        };
        log.append(&message).unwrap();
    }
    log.sync().unwrap();
    let mut files = content(disk.inner());
    files.last_entry().unwrap().get_mut().resize(segment, 0);
    files
}

/// Two finished segments with three messages each, and one that is not finished, with two messages and space for more.
fn small_log() -> Files {
    let files = log(&[8; 8], SEGMENT_HEADER_LEN + 3 * (OVERHEAD + 8));
    let lens: Vec<_> = files.values().map(Vec::len).collect();
    assert_eq!(lens, [252, 252, 220]);
    files
}

/// Segments of about five blocks, with messages that are smaller and larger than a block. In the last one, more than two blocks are free.
fn log_with_blocks() -> Files {
    let sizes = [900, 5000, 30, 4000, 9000, 100, 0, 1500, 20, 8100, 60, 3000];
    let sizes: Vec<usize> = sizes.iter().copied().cycle().take(26).collect();
    let files = log(&sizes, 20_000);
    assert!(files.len() > 3, "{}", files.len());
    let ends = ends_of_messages(&files[newest(&files)]);
    assert!(ends[ends.len() - 1] < 20_000 - 3 * 4096, "{ends:?}");
    files
}

/// The segments that were compacted in [`compacted_log`], and the ones that take their place.
const COMPACTED: [([u64; 2], u64); 2] = [([0, 1], 6), ([3, 4], 7)];

/// Two compacted segments with an ordinary one between them, and one that is not finished.
fn compacted_log() -> Files {
    let mut files = log_in_compaction();
    for id in COMPACTED.iter().flat_map(|(sources, _)| sources) {
        files.remove(&segment_file_name(*id)).unwrap();
    }
    files
}

/// The same, but the old segments are still there.
fn log_in_compaction() -> Files {
    let dir = InMemoryFs::new();
    let config = LogConfig::new((SEGMENT_HEADER_LEN + 3 * (OVERHEAD + 9)) as u64).unwrap();
    let mut log = Log::open(dir.clone(), ManualClock::new(), config).unwrap();
    for number in 0..17_u64 {
        let message = Append {
            timestamp_ms: 1,
            flags: RecordFlags::EMPTY,
            key: &[b'a' + (number % 5) as u8],
            headers: b"",
            payload: &(number + 1).to_le_bytes(),
        };
        log.append(&message).unwrap();
    }
    log.sync().unwrap();
    drop(log);
    for (sources, id) in COMPACTED {
        compacted::compact(&dir, &sources, id, 0);
    }
    content(&dir)
}

fn at_once() -> Step {
    Arc::new(|_| Ok(()))
}

fn check(dir: &Disk) -> LogCheck<Disk> {
    LogCheck::new(dir.clone(), at_once()).unwrap()
}

/// What a check finds until it has looked at everything.
fn all_damage(dir: &Disk) -> Vec<Damage> {
    let mut check = check(dir);
    let mut all = Vec::new();
    // Each segment has its turn once, and then all of them together.
    for _ in 0..=dir.list().unwrap().len() + 1 {
        let damage = check.next_damage().unwrap();
        if damage.is_empty() {
            return all;
        }
        all.extend(damage);
    }
    panic!("it finds more and more: {all:?}");
}

fn good(dir: &Disk, damage: &Damage) -> Result<GoodBytes<impl RandomAccessFile>, &'static str> {
    let extent = damage.extent;
    let extent = extent.unwrap_or_else(|| panic!("which bytes? {damage:?}"));
    good_bytes(dir, damage.segment_id, extent, at_once()).unwrap()
}

/// Repairs all damage in `dir` with the bytes of `other`, and returns how often it has found some.
fn repair(dir: &Disk, other: &Disk) -> usize {
    let mut applier = Applier::new(dir.clone());
    let mut check = check(dir);
    let mut count = 0;
    for _ in 0..20 {
        let damage = check.next_damage().unwrap();
        if damage.is_empty() {
            return count;
        }
        for it in &damage {
            let good = good(other, it).unwrap_or_else(|why| panic!("{it:?}: {why}"));
            assert!(it.is_same_segment(&good.header().unwrap()), "{it:?}");
            let name = segment_file_name(it.segment_id);
            let mut parts = 0;
            while let Some(bytes) = good.part(parts).unwrap() {
                let part = it.part(parts).unwrap();
                let is_done = applier.repair(&name, &part, &bytes).unwrap();
                assert!(is_done, "part {parts} of {it:?}");
                parts += 1;
            }
            assert!(parts > 0, "{it:?}");
        }
        count += damage.len();
        check.again();
    }
    panic!("it still finds something");
}

/// Where the messages of a segment end, after the beginning and the end of its header.
fn ends_of_messages(bytes: &[u8]) -> Vec<usize> {
    let mut ends = vec![0, SEGMENT_HEADER_LEN];
    let mut at = SEGMENT_HEADER_LEN;
    while let Ok((_, len)) = codec::decode(&bytes[at..]) {
        at += len;
        ends.push(at);
    }
    ends
}

/// The name of the segment that is not finished.
fn newest(files: &Files) -> &String {
    let is_ordinary = |bytes: &[u8]| !SegmentHeader::decode(bytes).unwrap().is_compacted();
    let mut newest = files.iter().rev().filter(|(_, bytes)| is_ordinary(bytes));
    newest.next().unwrap().0
}

/// The files are `files` again after a repair. If nothing was found, the end of the log is missing without a trace: there are only zeros
/// from the end of one of its messages on, or nothing at all.
fn is_repaired(damaged: &Files, files: &Files) -> bool {
    let (disk, _) = disk_with(damaged);
    let (other, _) = disk_with(files);
    if repair(&disk, &other) > 0 {
        let now = content(disk.inner());
        for (name, bytes) in files {
            assert!(now[name] == *bytes, "{name} is not what it was");
        }
        return true;
    }
    let last = newest(files);
    for (name, bytes) in files {
        assert!(name == last || damaged[name] == *bytes, "not found: {name}");
    }
    let (now, before) = (&damaged[last], &files[last]);
    let same = now.iter().zip(before).take_while(|(a, b)| a == b).count();
    assert!(now[same..].iter().all(|byte| *byte == 0), "not found");
    let ends = ends_of_messages(before);
    let is_end = ends.contains(&same) || same >= ends[ends.len() - 1];
    assert!(is_end, "not found: the last segment from byte {same} on");
    false
}

/// Whatever byte is another one: it is found, and gets back its value. That also goes for the space that nobody has used yet.
#[test]
fn each_byte_counts() {
    for files in [small_log(), compacted_log()] {
        for (name, bytes) in &files {
            for at in 0..bytes.len() {
                for change in [0x01, 0x80] {
                    let mut damaged = files.clone();
                    damaged.get_mut(name).unwrap()[at] ^= change;
                    assert!(is_repaired(&damaged, &files), "{name}, byte {at}");
                }
            }
        }
        let (disk, _) = disk_with(&files);
        assert_eq!(all_damage(&disk), []);
    }
}

/// Disks do not lose single bytes, but blocks: they have something else in them, or zeros, or the disk cannot read them any more.
#[test]
fn blocks_of_a_disk_are_repaired() {
    let files = log_with_blocks();
    for (name, bytes) in &files {
        for size in [512, 4096, 8192] {
            for start in (0..bytes.len()).step_by(size) {
                let block = start..bytes.len().min(start + size);
                for other in [0xA5, 0] {
                    let mut damaged = files.clone();
                    damaged.get_mut(name).unwrap()[block.clone()].fill(other);
                    let is_found = is_repaired(&damaged, &files);
                    assert!(is_found || other == 0, "{name}, {block:?}");
                }
            }
        }
    }
}

/// Damage can make a header look as if a newer version had written it.
/// The system may still have in its memory what was written, while the disk has lost it.
#[test]
fn only_what_the_disk_has_counts() {
    let files = small_log();
    let mut damaged = files.clone();
    for bytes in damaged.values_mut() {
        bytes[SEGMENT_HEADER_LEN + OVERHEAD - 3] ^= 1;
    }
    let (disk, control) = disk_with(&damaged);
    for (name, bytes) in &files {
        control.set_cached(name, bytes.clone());
        let file = disk.open(name).unwrap();
        let mut read = vec![0; bytes.len()];
        file.read_exact_at(&mut read, 0).unwrap();
        assert!(read == *bytes);
        // The next one is one byte after the end.
        assert_eq!(file.read_at(&mut read, bytes.len() as u64).unwrap(), 0);
    }
    let found = all_damage(&disk);
    let segments: Vec<u64> = found.iter().map(|it| it.segment_id).collect();
    assert_eq!(segments, [0, 1, 2]);
}

#[test]
fn a_damaged_header_can_look_newer() {
    for files in [small_log(), compacted_log()] {
        for (name, bytes) in &files {
            let mut damaged = files.clone();
            let header = &mut damaged.get_mut(name).unwrap()[..SEGMENT_HEADER_LEN];
            header[8..].fill(0xA7);
            assert!(!SegmentHeader::decode(header).unwrap_err().is_damage());
            assert!(is_repaired(&damaged, &files), "{name}: {}", bytes.len());
        }
    }
}

#[cfg(unix)]
#[test]
fn a_disk_that_cannot_read_a_block_gets_it_as_a_whole() {
    let files = log_with_blocks();
    let (other, _) = disk_with(&files);
    for (name, bytes) in &files {
        for size in [4096, 8192] {
            for start in (0..bytes.len()).step_by(size) {
                let block = start..bytes.len().min(start + size);
                let mut damaged = files.clone();
                damaged.get_mut(name).unwrap()[block.clone()].fill(0);
                let (disk, control) = disk_with(&damaged);
                let bytes = block.start as u64..block.end as u64;
                control.set_unreadable_bytes(name, bytes.clone());
                assert!(repair(&disk, &other) > 0, "{name}, {block:?}");
                assert_eq!(content(disk.inner()), files, "{name}, {block:?}");
            }
        }
    }
}

/// A file that has lost its end gets it back.
#[test]
fn a_file_can_be_too_short() {
    for files in [small_log(), compacted_log()] {
        let last = newest(&files);
        for (name, bytes) in &files {
            let mut found = 0;
            for len in 1..bytes.len() {
                let mut damaged = files.clone();
                damaged.get_mut(name).unwrap().truncate(len);
                found += usize::from(is_repaired(&damaged, &files));
            }
            // In the last one, the space for more messages can be missing, and everything from the end of a message on.
            let is_all = found == bytes.len() - 1;
            assert!(is_all || name == last, "{name}: {found}");
            assert!(found > 2 * OVERHEAD, "{name}: {found}");
        }
        // The last file is as good as missing if it is empty.
        for name in files.keys() {
            let mut damaged = files.clone();
            damaged.get_mut(name).unwrap().clear();
            if Some(name) != files.keys().last() {
                assert!(is_repaired(&damaged, &files), "{name}");
                continue;
            }
            let (disk, _) = disk_with(&damaged);
            let found = all_damage(&disk);
            assert_eq!(found.len(), usize::from(name != last), "{name}");
            assert!(found.iter().all(|it| it.extent.is_none()), "{found:?}");
        }
    }
}

/// A compaction deletes the old segments when the new one is finished. Until then, a start would delete the new one if it was not whole.
#[test]
fn a_new_segment_counts_when_the_old_ones_are_gone() {
    let files = log_in_compaction();
    for (sources, id) in COMPACTED {
        let name = segment_file_name(id);
        let whole = files[&name].len();
        for len in SEGMENT_HEADER_LEN..=whole {
            let mut now = files.clone();
            now.get_mut(&name).unwrap().truncate(len);
            assert_eq!(all_damage(&disk_with(&now).0), [], "{id}, {len} bytes");
            for source in sources {
                now.remove(&segment_file_name(source)).unwrap();
            }
            let damage = all_damage(&disk_with(&now).0);
            assert_eq!(damage.is_empty(), len == whole, "{id}, {len}: {damage:?}");
            assert!(damage.iter().all(|it| it.segment_id == id), "{damage:?}");
        }
    }

    // If it could not be deleted after a failure, another compaction can have replaced the old ones.
    let mut now = files.clone();
    let mut left_behind = now.remove(&segment_file_name(6)).unwrap();
    left_behind.truncate(SEGMENT_HEADER_LEN + 20);
    let dir = disk_with(&now).0.inner().clone();
    compacted::compact(&dir, &[0, 1, 2], 8, 0);
    let mut now = content(&dir);
    now.insert(segment_file_name(6), left_behind);
    for id in [0, 1, 2] {
        now.remove(&segment_file_name(id)).unwrap();
    }
    assert_eq!(all_damage(&disk_with(&now).0), []);

    // What the others have says their end. If that is damaged, too, both count, as soon as the new one has one of these messages.
    let mut both = 0;
    for len in SEGMENT_HEADER_LEN..files[&segment_file_name(6)].len() {
        let mut now = files.clone();
        for (id, len) in [(1, 100), (6, len)] {
            now.get_mut(&segment_file_name(id)).unwrap().truncate(len);
        }
        let damage = all_damage(&disk_with(&now).0);
        let ids: Vec<u64> = damage.iter().map(|it| it.segment_id).collect();
        both += usize::from(ids.len() == 2);
        assert_eq!(
            ids,
            [1, 6][..if both > 0 { 2 } else { 1 }],
            "{len}: {damage:?}"
        );
    }
    assert!(both > 100, "{both}");
}

/// If nobody has good bytes, the damage stays. It is only found once, and so is what comes after it.
#[test]
fn damage_can_stay() {
    let files = small_log();
    let [first, second] = [0, 1].map(segment_file_name);
    let len = files[&first].len();
    let flips = (0..len).map(|at| (at, len));
    for (at, len) in flips.chain((1..len).map(|len| (0, len))) {
        let mut damaged = files.clone();
        let bytes = damaged.get_mut(&first).unwrap();
        bytes[at] ^= u8::from(len == bytes.len());
        bytes.truncate(len);
        damaged.get_mut(&second).unwrap()[100] ^= 1;
        let (disk, _) = disk_with(&damaged);
        let found = all_damage(&disk);
        let ids: Vec<u64> = found.iter().map(|it| it.segment_id).collect();
        assert_eq!(ids, [0, 1], "byte {at} of {len}: {found:?}");
        assert!(found.iter().all(|it| it.extent.is_some()), "{found:?}");
    }
}

/// Somebody can look at the same segment again and again.
#[test]
fn one_segment_can_be_looked_at() {
    let files = small_log();
    let mut damaged = files.clone();
    for id in [0, 1] {
        damaged.get_mut(&segment_file_name(id)).unwrap()[100] ^= 1;
    }
    let (disk, _) = disk_with(&damaged);
    let mut check = check(&disk);
    let found = check.next_damage().unwrap();
    assert_eq!(found[0].segment_id, 0);
    assert_eq!(check.damage_in(0).unwrap(), found);
    assert_eq!(check.damage_in(1).unwrap()[0].segment_id, 1);
    assert_eq!(check.damage_in(2).unwrap(), []);
    // Nobody has repaired it yet.
    check.again();
    assert_eq!(check.next_damage().unwrap(), found);

    let file = disk.open(&segment_file_name(0)).unwrap();
    file.write_all_at(&files[&segment_file_name(0)], 0).unwrap();
    assert_eq!(check.damage_in(0).unwrap(), []);
    disk.remove(&segment_file_name(1)).unwrap();
    assert_eq!(check.damage_in(1).unwrap(), []);
}

/// There can be damage in several places, also in the same segment.
#[test]
fn all_damage_is_repaired() {
    let files = log_with_blocks();
    let mut damaged = files.clone();
    for bytes in damaged.values_mut() {
        for at in [10, 70, 5000, 14_000] {
            if at < bytes.len() {
                bytes[at] ^= 1;
            }
        }
    }
    let (disk, _) = disk_with(&damaged);
    let found = all_damage(&disk);
    let of = |id| found.iter().filter(|it| it.segment_id == id).count();
    // The header and the first messages lie side by side.
    assert_eq!((of(0), of(1)), (2, 2), "{found:?}");
    assert!(is_repaired(&damaged, &files));
}

/// A large message has several parts. Each ends where a block of the disk ends.
#[test]
fn large_damage_has_parts() {
    let part = usize::try_from(PART_BYTES).unwrap();
    let files = log(&[100, 3 * part, 200], 8 * part);
    let name = segment_file_name(0);
    let ends = ends_of_messages(&files[&name]);
    let (start, end) = (ends[2], ends[3]);
    let mut damaged = files.clone();
    damaged.get_mut(&name).unwrap()[start + 50..end - 50].fill(0xA5);
    assert!(is_repaired(&damaged, &files));

    let (disk, _) = disk_with(&damaged);
    let (other, _) = disk_with(&files);
    let found = all_damage(&disk);
    let expected = Extent {
        start: start as u64,
        end: Some(end as u64),
    };
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].extent, Some(expected));
    let good = good(&other, &found[0]).unwrap();
    let parts: Vec<_> = (0..5)
        .map(|index| good.part(index).unwrap().map(|bytes| bytes.len()))
        .collect();
    let last = end - 3 * part;
    assert_eq!(
        parts,
        [Some(part - start), Some(part), Some(part), Some(last), None]
    );
    assert!(found[0].part(3).is_some() && found[0].part(4).is_none());

    // The file has lost its end, and with it some of the parts.
    for len in [part / 2, part, 2 * part, 2 * part + 1] {
        let mut damaged = files.clone();
        damaged.get_mut(&name).unwrap().truncate(len);
        assert!(is_repaired(&damaged, &files), "{len}");
    }
}

/// Each look at the newest segment can find a message that is only half there yet. If the next look finds another one, neither is damaged.
#[test]
fn messages_can_be_half_there() {
    let files = log_with_blocks();
    let name = newest(&files);
    let id = parse_segment_file_name(name).unwrap();
    let ends = ends_of_messages(&files[name]);
    let end = |from_last: usize| ends[ends.len() - 1 - from_last];
    let steps = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&steps);
    let step: Step = Arc::new(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        Ok(())
    });
    let mut check = LogCheck::new(disk_with(&files).0, step).unwrap();
    assert_eq!(check.damage_in(id).unwrap(), []);
    let one_look = steps.load(Ordering::SeqCst);
    // The last message but one is complete after `first` steps, and the last one after `second`.
    for first in 0..one_look {
        for second in first + 1..first + 2 * one_look {
            // The last bytes of a message are still missing, and everything after it. It ends with its length, so with zeros.
            let [before, between] = [end(1), end(0)].map(|end| {
                let mut bytes = files[name].clone();
                bytes[end - 10..].fill(0);
                bytes
            });
            let mut beginning = files.clone();
            beginning.insert(name.clone(), before);
            let (disk, _) = disk_with(&beginning);
            let file = disk.inner().open(name).unwrap();
            let (count, whole) = (AtomicU64::new(0), files[name].clone());
            let step: Step = Arc::new(move |_| match count.fetch_add(1, Ordering::SeqCst) {
                now if now == first => file.write_all_at(&between, 0),
                now if now == second => file.write_all_at(&whole, 0),
                _ => Ok(()),
            });
            let mut check = LogCheck::new(disk, step).unwrap();
            let found = check.damage_in(id).unwrap();
            // Two looks in a row can only see the same half message if it takes so long until the rest is there.
            let is_last = |it: &Damage| it.extent.map(|it| it.start) == Some(end(1) as u64);
            let is_right = found.is_empty() || (second > one_look && found.iter().all(is_last));
            assert!(is_right, "steps {first} and {second}: {found:?}");
        }
    }
}

/// A broker makes the newest file shorter and longer again, for example when it starts. That is no damage, and what somebody reads in the
/// meantime says nothing.
#[test]
fn a_file_can_be_cut_during_the_check() {
    let files = log_with_blocks();
    let name = newest(&files);
    let ends = ends_of_messages(&files[name]);
    let (short, long) = (ends[ends.len() - 1] as u64, files[name].len() as u64);
    for first in 0..40 {
        for second in first + 1..40 {
            let (disk, _) = disk_with(&files);
            let file = disk.inner().open(name).unwrap();
            let count = AtomicU64::new(0);
            let step: Step = Arc::new(move |_| {
                let now = count.fetch_add(1, Ordering::SeqCst);
                let is_cut = [first, second].contains(&now);
                file.set_len(if is_cut { short } else { long })
            });
            let mut check = LogCheck::new(disk, step).unwrap();
            let id = parse_segment_file_name(name).unwrap();
            let found = check.damage_in(id).unwrap();
            assert_eq!(found, [], "steps {first} and {second}");
        }
    }
}

/// A whole segment is missing, or belongs to another log. Nobody can say which bytes would help.
#[test]
fn segments_that_do_not_fit_together_are_found() {
    let files = log(&[8; 11], SEGMENT_HEADER_LEN + 3 * (OVERHEAD + 8));
    for missing in [1, 2] {
        let mut damaged = files.clone();
        damaged.remove(&segment_file_name(missing)).unwrap();
        let (disk, _) = disk_with(&damaged);
        let found = all_damage(&disk);
        assert_eq!(found.len(), 1, "{found:?}");
        assert_eq!((found[0].segment_id, found[0].extent), (missing + 1, None));
        assert!(found[0].part(0).is_none());
    }
    // The first ones can be deleted, and nothing says that there was one more.
    for missing in [0, 3] {
        let mut damaged = files.clone();
        damaged.remove(&segment_file_name(missing)).unwrap();
        let (disk, _) = disk_with(&damaged);
        assert_eq!(all_damage(&disk), []);
    }

    // It is also found after the repair of another one.
    let mut damaged = files.clone();
    damaged.remove(&segment_file_name(1)).unwrap();
    damaged.get_mut(&segment_file_name(2)).unwrap()[100] ^= 1;
    let (disk, _) = disk_with(&damaged);
    let mut check = check(&disk);
    assert_eq!(check.next_damage().unwrap()[0].segment_id, 2);
    let file = disk.open(&segment_file_name(2)).unwrap();
    file.write_all_at(&files[&segment_file_name(2)], 0).unwrap();
    check.again();
    assert_eq!(check.next_damage().unwrap()[0].extent, None);

    // The file of another segment is replaced as a whole.
    let mut damaged = files.clone();
    let other = files[&segment_file_name(2)].clone();
    damaged.insert(segment_file_name(1), other);
    assert!(is_repaired(&damaged, &files));

    // One of another log can have the right offsets, but not the right sequences.
    let (disk, _) = disk_with(&files);
    let file = disk.open(&segment_file_name(1)).unwrap();
    let messages = SegmentReader::open(file).unwrap().scan().unwrap().records;
    let mut writer: Option<SegmentWriter<_>> = None;
    for message in &messages {
        let seq = Seq::new(message.seq.get() + 1);
        let writer = writer.get_or_insert_with(|| {
            let header = SegmentHeader {
                segment_id: 1,
                base_seq: seq,
                base_offset: message.offset,
                created_unix_ms: 0,
                flags: 0,
                key: None,
            };
            disk.remove(&segment_file_name(1)).unwrap();
            let file = disk.create_new(&segment_file_name(1)).unwrap();
            SegmentWriter::create(file, header).unwrap()
        });
        let view = RecordView {
            seq,
            timestamp_ms: message.timestamp_ms,
            flags: message.flags,
            key: &message.key,
            headers: &message.headers,
            payload: &message.payload,
        };
        writer.append(&view).unwrap();
    }
    writer.unwrap().seal().unwrap();
    let found = all_damage(&disk);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!((found[0].segment_id, found[0].extent), (1, None));
}

/// If the header or the end of a segment is damaged, it can be the one that seems to be missing. When it is good again, that is certain.
#[test]
fn a_damaged_segment_is_not_missing() {
    let files = log(&[8; 11], SEGMENT_HEADER_LEN + 3 * (OVERHEAD + 8));
    for (damaged, missing, is_elsewhere) in
        [(0, 1, false), (0, 2, true), (1, 2, false), (2, 1, false)]
    {
        let name = segment_file_name(damaged);
        for (at, says_its_start) in [(10, false), (files[&name].len() - 10, true)] {
            let mut now = files.clone();
            now.remove(&segment_file_name(missing)).unwrap();
            now.get_mut(&name).unwrap()[at] ^= 1;
            let (disk, _) = disk_with(&now);
            let mut check = check(&disk);
            let context = format!("{damaged} at {at}, without {missing}");
            assert_eq!(check.next_damage().unwrap()[0].segment_id, damaged);
            let is_certain = !check.next_damage().unwrap().is_empty();
            assert_eq!(is_certain, is_elsewhere && says_its_start, "{context}");

            let file = disk.open(&name).unwrap();
            file.write_all_at(&files[&name], 0).unwrap();
            check.again();
            let found = check.next_damage().unwrap();
            assert_eq!(found[0].segment_id, missing + 1, "{context}");
            assert_eq!(check.next_damage().unwrap(), [], "{context}");
        }
    }

    // One with the end of another one does not say how many messages it has.
    let mut files = log(&[8, 8, 100, 8, 8, 8, 8, 8], SEGMENT_HEADER_LEN + 180);
    let end = files[&segment_file_name(1)].clone();
    let first = files.get_mut(&segment_file_name(0)).unwrap();
    assert_ne!(first.len(), end.len());
    let start = first.len() - SEGMENT_FOOTER_LEN;
    first[start..].copy_from_slice(&end[end.len() - SEGMENT_FOOTER_LEN..]);
    let damage = all_damage(&disk_with(&files).0);
    let ids: Vec<u64> = damage.iter().map(|it| it.segment_id).collect();
    assert_eq!(ids, [0], "{damage:?}");
}

/// After a compaction, the ids of the segments say nothing about their order any more. One that is missing is found nevertheless, but only
/// if no other one has its messages.
#[test]
fn a_compacted_segment_can_be_missing() {
    let found = |files: &Files| {
        let damage = all_damage(&disk_with(files).0);
        let ids = damage.iter().map(|it| (it.segment_id, it.extent.is_some()));
        ids.collect::<Vec<_>>()
    };
    let missing = |files: &Files, id: u64| {
        let mut files = files.clone();
        files.remove(&segment_file_name(id)).unwrap();
        files
    };
    let files = compacted_log();
    // Nothing says that there was one before the first one, or after the last one.
    for (id, expected) in [(6, None), (2, Some(7)), (7, Some(5)), (5, None)] {
        let expected: Vec<_> = expected.map(|next| (next, false)).into_iter().collect();
        assert_eq!(found(&missing(&files, id)), expected, "{id}");
    }

    let files = log_in_compaction();
    for id in 0..8 {
        let expected: &[_] = if id == 2 { &[(7, false)] } else { &[] };
        assert_eq!(found(&missing(&files, id)), expected, "{id}");
    }
    // A compaction of one segment has the same range, and the old one is there for a moment longer.
    let dir = disk_with(&files).0.inner().clone();
    compacted::compact(&dir, &[2], 8, 0);
    compacted::compact(&dir, &[8], 9, 0);
    let again = missing(&content(&dir), 2);
    assert_eq!(found(&again), []);
    assert_eq!(found(&missing(&again, 8)), []);
    assert_eq!(found(&missing(&again, 9)), []);

    // If the new segment is not finished, the old ones have to be there. It says where it begins, but that is not where one is missing.
    let mut files = missing(&files, 1);
    files
        .get_mut(&segment_file_name(6))
        .unwrap()
        .truncate(SEGMENT_HEADER_LEN + 10);
    assert_eq!(found(&files), [(2, false)]);
}

/// Somebody removes the log during the check, and can make a new one with the same name. That is no damage.
#[test]
fn a_log_can_be_removed_and_made_again() {
    let files = log(&[8; 11], SEGMENT_HEADER_LEN + 3 * (OVERHEAD + 8));
    let others = [
        Files::new(),
        log(&[9; 5], SEGMENT_HEADER_LEN + 3 * (OVERHEAD + 9)),
        log(&[20; 20], SEGMENT_HEADER_LEN + 4 * (OVERHEAD + 20)),
    ];
    for other in &others {
        let mut steps = 0;
        // Later and later, until the check has ended before that.
        for at in 0..1000 {
            let (disk, _) = disk_with(&files);
            let count = AtomicU64::new(0);
            let (dir, other) = (disk.inner().clone(), other.clone());
            let step: Step = Arc::new(move |_| {
                if count.fetch_add(1, Ordering::SeqCst) == at {
                    for name in dir.list()? {
                        dir.remove(&name)?;
                    }
                    for (name, bytes) in &other {
                        dir.create_new(name)?.write_all_at(bytes, 0)?;
                    }
                }
                Ok(())
            });
            let mut check = LogCheck::new(disk.clone(), step).unwrap();
            assert_eq!(check.next_damage().unwrap(), [], "step {at}");
            if content(disk.inner()) == files {
                steps = at;
                break;
            }
        }
        assert!(steps > 10, "{steps}");
    }
}

/// Messages that were given up are no news. But more damage is.
#[test]
fn what_was_given_up_does_not_count() {
    let files = small_log();
    let name = segment_file_name(0);
    let mut damaged = files.clone();
    let message = |number: usize| SEGMENT_HEADER_LEN + number * (OVERHEAD + 8) + 45;
    damaged.get_mut(&name).unwrap()[message(1)] ^= 1;
    let (disk, _) = disk_with(&damaged);
    assert_eq!(all_damage(&disk).len(), 1);

    let config = LogConfig::new(220).unwrap();
    let config = config.with_damaged_segments(DamagedSegments::Accept);
    drop(Log::open(disk.clone(), ManualClock::new(), config).unwrap());
    assert_eq!(all_damage(&disk), []);

    let file = disk.inner().open(&name).unwrap();
    let mut byte = [0];
    file.read_exact_at(&mut byte, message(2) as u64).unwrap();
    file.write_all_at(&[byte[0] ^ 1], message(2) as u64)
        .unwrap();
    assert!(!all_damage(&disk).is_empty());
}

/// Whoever has damage in the same place, or not as much in the file, does not give anything.
#[test]
fn only_good_bytes_are_given() {
    let files = small_log();
    let message = |number: usize| {
        let start = SEGMENT_HEADER_LEN + number * (OVERHEAD + 8);
        start..start + OVERHEAD + 8
    };
    let damage = |segment: u64, at: usize| {
        let mut damaged = files.clone();
        damaged.get_mut(&segment_file_name(segment)).unwrap()[at] ^= 1;
        let (disk, _) = disk_with(&damaged);
        let mut found = all_damage(&disk);
        assert_eq!(found.len(), 1, "{found:?}");
        (disk, found.remove(0))
    };
    let refused = Err("its own copy is damaged there, too");
    let answer = |disk: &Disk, wanted: &Damage| good(disk, wanted).map(drop);

    let (disk, second) = damage(0, message(1).start + 45);
    assert_eq!(answer(&disk, &second), refused);
    // This message is good there, although others are not. But then everything from the last one on is wanted.
    let (_, first) = damage(0, message(0).start + 45);
    let (_, last) = damage(0, message(2).start + 45);
    let (_, footer) = damage(0, message(2).end + 1);
    assert_eq!(answer(&disk, &first), Ok(()));
    assert_eq!(answer(&disk, &last), refused);
    assert_eq!(answer(&disk, &footer), refused);
    let (disk, _) = damage(0, message(2).start + 45);
    assert_eq!(answer(&disk, &second), Ok(()));
    assert_eq!(answer(&disk, &footer), refused);
    // The header says to which log the segment belongs.
    let (disk, _) = damage(0, 10);
    assert_eq!(answer(&disk, &second), refused);

    // The one that is not finished.
    let (_, newest) = damage(2, message(0).start + 45);
    let (disk, end) = damage(2, message(1).end + 7);
    assert_eq!(answer(&disk, &newest), Ok(()));
    assert_eq!(answer(&disk, &end), refused);
    let (disk, _) = damage(2, message(1).start + 45);
    assert_eq!(answer(&disk, &newest), Ok(()));
    assert_eq!(answer(&disk, &end), refused);

    // Another one that has not come so far yet, or has no such segment any more.
    let mut earlier = files.clone();
    let bytes = earlier.get_mut(&segment_file_name(2)).unwrap();
    bytes[message(0).start..].fill(0);
    let (disk, _) = disk_with(&earlier);
    let behind = Err("it does not have all of these bytes");
    assert_eq!(answer(&disk, &newest), behind);
    assert_eq!(answer(&disk, &end), behind);
    earlier.remove(&segment_file_name(2)).unwrap();
    let (disk, _) = disk_with(&earlier);
    assert_eq!(answer(&disk, &newest), Err("it does not have this segment"));
    // Only its header is left.
    let mut damaged = files.clone();
    damaged.get_mut(&segment_file_name(0)).unwrap()[..200].fill(9);
    damaged.get_mut(&segment_file_name(1)).unwrap()[..200].fill(9);
    let (disk, _) = disk_with(&damaged);
    assert!(answer(&disk, &second).is_err());
}

/// Two files can have the same name, and be from different logs, or from different times of the same one.
#[test]
fn a_copy_has_the_same_header() {
    let files = small_log();
    let damaged = |segment: u64, bytes: Range<usize>| {
        let mut damaged = files.clone();
        damaged.get_mut(&segment_file_name(segment)).unwrap()[bytes].fill(0x5A);
        let (disk, _) = disk_with(&damaged);
        let mut found = all_damage(&disk);
        assert_eq!(found.len(), 1, "{found:?}");
        found.remove(0)
    };
    let header = |segment: u64| &files[&segment_file_name(segment)][..SEGMENT_HEADER_LEN];
    // The same place in a log that was made at another time.
    let clock = ManualClock::at_unix_millis(77);
    let dir = InMemoryFs::new();
    let config = LogConfig::new((SEGMENT_HEADER_LEN + 3 * (OVERHEAD + 8)) as u64).unwrap();
    drop(Log::open(dir.clone(), clock, config).unwrap());
    let other = &content(&dir)[&segment_file_name(0)][..SEGMENT_HEADER_LEN];

    let record = damaged(0, 100..110);
    assert!(record.is_same_segment(header(0)));
    assert!(!record.is_same_segment(header(1)));
    assert!(!record.is_same_segment(other));
    assert!(!record.is_same_segment(&header(0)[..60]));
    assert!(!record.is_same_segment(&[0; SEGMENT_HEADER_LEN]));
    // If the own header is damaged, the messages say where the segment belongs.
    let without_header = damaged(1, 0..10);
    assert!(without_header.is_same_segment(header(1)));
    assert!(!without_header.is_same_segment(header(0)));
    // Nothing is left that says it.
    let nothing = damaged(2, 0..220);
    assert!(nothing.is_same_segment(header(2)));
    assert!(!nothing.is_same_segment(header(1)));
}

type Work<'a> = &'a dyn Fn(Step) -> Result<(), StorageError>;

/// Whoever looks can take its time, and stop at any time.
#[test]
fn each_read_is_a_step() {
    let mut damaged = small_log();
    damaged.get_mut(&segment_file_name(0)).unwrap()[100] ^= 1;
    let (disk, _) = disk_with(&damaged);
    let (other, _) = disk_with(&small_log());
    let steps_until = |last: u64| {
        let count = Arc::new((AtomicU64::new(0), AtomicU64::new(0)));
        let counted = Arc::clone(&count);
        let step: Step = Arc::new(move |bytes| {
            counted.1.fetch_add(bytes, Ordering::SeqCst);
            if counted.0.fetch_add(1, Ordering::SeqCst) == last {
                return Err(io::ErrorKind::Interrupted.into());
            }
            Ok(())
        });
        (step, count)
    };
    let is_stopped = |error: &StorageError| matches!(error, StorageError::Io(e) if e.kind() == io::ErrorKind::Interrupted);
    let look = |step: Step| -> Result<(), StorageError> {
        let mut check = LogCheck::new(disk.clone(), step)?;
        while !check.next_damage()?.is_empty() {}
        Ok(())
    };
    let extent = all_damage(&disk)[0].extent.unwrap();
    let give = |step: Step| -> Result<(), StorageError> {
        let given = good_bytes(&other, 0, extent, step)?;
        assert!(given.is_ok());
        Ok(())
    };
    let works: [(Work, u64); 2] = [(&look, 724), (&give, 252)];
    for (work, bytes) in works {
        let (step, count) = steps_until(u64::MAX);
        work(step).unwrap();
        let steps = count.0.load(Ordering::SeqCst);
        assert!(count.1.load(Ordering::SeqCst) >= bytes);
        for last in 0..steps {
            let (step, count) = steps_until(last);
            let error = work(step).unwrap_err();
            assert!(is_stopped(&error), "{last}: {error}");
            assert_eq!(count.0.load(Ordering::SeqCst), last + 1);
        }
    }

    // If there is damage, the segment is read twice, and the damaged message once more.
    let bytes_of = |work: Work| {
        let (step, count) = steps_until(u64::MAX);
        work(step).unwrap();
        count.1.load(Ordering::SeqCst)
    };
    let look_at_other = |step: Step| -> Result<(), StorageError> {
        let mut check = LogCheck::new(other.clone(), step)?;
        assert_eq!(check.next_damage()?, []);
        Ok(())
    };
    let read_damaged = |step: Step| -> Result<(), StorageError> {
        assert!(good_bytes(&disk, 0, extent, step)?.is_err());
        Ok(())
    };
    let message = OVERHEAD as u64 + 8;
    let others = bytes_of(&look_at_other) - bytes_of(&give);
    assert_eq!(
        bytes_of(&look),
        others + 2 * bytes_of(&read_damaged) + message
    );
}

/// An error that says nothing about the files is no damage.
#[test]
fn other_errors_are_no_damage() {
    let (disk, control) = disk_with(&small_log());
    control.set_fail_read(true);
    let error = check(&disk).next_damage().unwrap_err();
    assert!(matches!(error, StorageError::Io(_)) && !error.is_damage());
    control.set_fail_read(false);
    assert_eq!(all_damage(&disk), []);
    // There is not even a directory, or it is empty.
    let (empty, _) = disk_with(&Files::new());
    assert_eq!(all_damage(&empty), []);
}

/// A segment can be so new that not even its header is there. That is no damage, and says nothing about the ones before it.
#[test]
fn a_new_segment_is_empty_at_first() {
    let mut files = small_log();
    files.insert(segment_file_name(2), Vec::new());
    let (disk, _) = disk_with(&files);
    assert_eq!(all_damage(&disk), []);
    let first = Files::from([(segment_file_name(0), Vec::new())]);
    let (disk, _) = disk_with(&first);
    assert_eq!(all_damage(&disk), []);

    let mut files = log(&[8; 11], SEGMENT_HEADER_LEN + 3 * (OVERHEAD + 8));
    files.insert(segment_file_name(3), Vec::new());
    files.remove(&segment_file_name(1));
    let (disk, _) = disk_with(&files);
    assert_eq!(all_damage(&disk).len(), 1);
}

#[test]
fn it_only_reads() {
    let mut damaged = small_log();
    damaged.get_mut(&segment_file_name(1)).unwrap()[10] ^= 1;
    let (disk, control) = disk_with(&damaged);
    let before = control.change_count();
    assert_eq!(all_damage(&disk).len(), 1);
    assert_eq!(control.change_count(), before);
    assert_eq!(content(disk.inner()), damaged);
}

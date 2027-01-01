// SPDX-License-Identifier: MIT OR Apache-2.0
//! Damage in a segment that a compaction has written. It has taken the place of others, so nothing else has its
//! messages, and only itself says which ones it should have. Still, a damaged message costs no other one, a damaged
//! header or end costs nothing, and nothing is given up before the operator agrees to it.

use ironbus_core::clock::ManualClock;
use ironbus_core::codec;
use ironbus_core::format::{COMPACTION_META_LEN, SEGMENT_FOOTER_LEN, SEGMENT_HEADER_LEN};
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::damage::DamagedRange;
use ironbus_storage::fault::FaultFs;
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::io::{InMemoryFile, RandomAccessFile};
use ironbus_storage::log::{Append, DamagedSegments, Log, LogConfig};
use ironbus_storage::naming::{segment_file_name, segment_ids};
use ironbus_storage::offline::OfflineReader;
use ironbus_storage::segment::{OwnedRecord, StorageError};
use ironbus_storage::sim::{seeds, SplitMix64};
use std::ops::Range;
use std::sync::Arc;

mod compacted;

type TestLog = Log<InMemoryFs, ManualClock>;

/// How many messages there were before the compaction. Each segment had the same number of them.
const MESSAGES: u64 = 50;
const PER_SEGMENT: u64 = 7;
const MESSAGE_LEN: u64 = 58;
/// What a compacted segment has after its messages.
const END_LEN: u64 = (SEGMENT_FOOTER_LEN + COMPACTION_META_LEN) as u64;
/// Messages without content that are older than this are gone after a compaction.
const NOW: u64 = 100_000_000;

/// Which segments are put together: from the first number to the one before the second. In some logs, there is an ordinary one before the compacted one, or two compacted
/// ones follow each other, or all but the newest are compacted.
const RUNS: [&[(u64, u64)]; 4] = [&[(0, 3)], &[(1, 4)], &[(0, 2), (2, 5)], &[(0, 7)]];

fn open(fs: &InMemoryFs, damaged_segments: DamagedSegments) -> Result<TestLog, StorageError> {
    let len = SEGMENT_HEADER_LEN as u64 + PER_SEGMENT * MESSAGE_LEN;
    let config = LogConfig::new(len).unwrap();
    let config = config.with_damaged_segments(damaged_segments);
    Log::open(fs.clone(), ManualClock::at_unix_millis(NOW), config)
}

fn append(log: &mut TestLog) {
    let number = log.next_offset().get();
    // The last message of a segment is sometimes one that is gone afterwards, and so is the first one.
    let is_deletion = number % 12 == 6;
    let content = format!("content {number:02}");
    let key = format!("k{:03}", number * number % 13);
    let message = Append {
        timestamp_ms: number,
        flags: RecordFlags::EMPTY,
        key: key.as_bytes(),
        headers: if is_deletion { content.as_bytes() } else { b"" },
        payload: if is_deletion { b"" } else { content.as_bytes() },
    };
    log.append(&message).unwrap();
}

/// A log with compacted segments.
struct Compacted {
    fs: InMemoryFs,
    /// The ids of these segments.
    ids: Vec<u64>,
    /// All messages of the log.
    messages: Vec<OwnedRecord>,
}

impl Compacted {
    fn new(runs: &[(u64, u64)]) -> Compacted {
        let fs = InMemoryFs::new();
        let mut log = open(&fs, DamagedSegments::Refuse).unwrap();
        for _ in 0..MESSAGES {
            append(&mut log);
        }
        log.sync().unwrap();
        drop(log);
        assert_eq!(segment_ids(&fs).unwrap(), Vec::from_iter(0..=7));
        let mut ids = Vec::new();
        for (&(first, end), id) in runs.iter().zip(8..) {
            let run: Vec<u64> = (first..end).collect();
            compacted::compact(&fs, &run, id, NOW);
            for id in run {
                fs.remove(&segment_file_name(id)).unwrap();
            }
            fs.sync_dir().unwrap();
            ids.push(id);
        }
        let (messages, lost) = read(&open(&fs, DamagedSegments::Refuse).unwrap(), 1_000);
        assert!(lost.is_empty() && messages.len() < 45, "{}", messages.len());
        Compacted { fs, ids, messages }
    }

    /// Has `check` look at every log with a compacted segment, and at each such segment in it.
    fn for_each(mut check: impl FnMut(&Compacted, u64)) {
        for runs in RUNS {
            let log = Compacted::new(runs);
            for &id in &log.ids {
                check(&log, id);
            }
        }
    }

    /// The offsets of the messages in the segment `id`, and where they are in its file.
    fn frames(&self, id: u64) -> Vec<(u64, Range<u64>)> {
        let bytes = segment(&self.fs, id).snapshot();
        let mut frames = Vec::new();
        let mut at = SEGMENT_HEADER_LEN;
        while let Ok((record, len)) = codec::decode(&bytes[at..]) {
            frames.push((record.seq.get(), at as u64..(at + len) as u64));
            at += len;
        }
        assert_eq!(at as u64 + END_LEN, bytes.len() as u64);
        frames
    }

    /// The ids of the other segments, which are all older.
    fn older(&self) -> impl Iterator<Item = u64> + '_ {
        let ids = segment_ids(&self.fs).unwrap().into_iter();
        ids.filter(|id| !self.ids.contains(id))
    }

    /// The messages for which `is_kept` returns `true`.
    fn only(&self, is_kept: impl Fn(u64) -> bool) -> Vec<OwnedRecord> {
        let messages = self.messages.iter();
        let kept = messages.filter(|message| is_kept(message.offset.get()));
        kept.cloned().collect()
    }
}

fn segment(fs: &InMemoryFs, id: u64) -> Arc<InMemoryFile> {
    fs.open(&segment_file_name(id)).unwrap()
}

/// All files and what is in them.
fn files(fs: &InMemoryFs) -> Vec<(String, Vec<u8>)> {
    let names = fs.list().unwrap();
    let files = names
        .into_iter()
        .map(|name| (name.clone(), fs.open(&name).unwrap().snapshot()));
    files.collect()
}

/// Whether the files are the ones in `before`.
fn is_as_before(fs: &InMemoryFs, before: &[(String, Vec<u8>)]) -> bool {
    files(fs) == before
}

/// The same files on a disk of their own.
fn copy(fs: &InMemoryFs) -> InMemoryFs {
    let copy = InMemoryFs::new();
    for (name, bytes) in files(fs) {
        let file = copy.create_new(&name).unwrap();
        file.write_all_at(&bytes, 0).unwrap();
        file.sync_all().unwrap();
    }
    copy.sync_dir().unwrap();
    copy
}

/// Gives the segment `id` the content that it has in another log.
fn restore(fs: &InMemoryFs, id: u64, other: &Compacted) {
    let bytes = segment(&other.fs, id).snapshot();
    let file = segment(fs, id);
    file.set_len(0).unwrap();
    file.write_all_at(&bytes, 0).unwrap();
}

fn flip(fs: &InMemoryFs, id: u64, byte: u64, bit: u64) {
    let file = segment(fs, id);
    let mut one = [0];
    file.read_exact_at(&mut one, byte).unwrap();
    file.write_all_at(&[one[0] ^ 1 << bit], byte).unwrap();
}

/// Reads the whole log, at most `max` messages at a time. Returns them and the damaged ones that it was told about.
fn read(log: &TestLog, max: usize) -> (Vec<OwnedRecord>, Vec<DamagedRange>) {
    let (mut messages, mut lost) = (Vec::new(), Vec::new());
    let mut next = log.earliest_offset().get();
    while next < log.flushed_offset().get() {
        let from = next;
        match log.read_range(Offset::new(next), max, None) {
            Ok(found) if found.is_empty() => break,
            Ok(mut found) => {
                messages.append(&mut found);
                next = messages.last().unwrap().offset.get() + 1;
            }
            Err(StorageError::Damaged(range)) => {
                next = range.to;
                lost.push(range);
            }
            Err(e) => panic!("reading at {next}: {e}"),
        }
        assert!(next > from, "{next} after {from}");
    }
    (messages, lost)
}

/// Checks that a log has these messages, that it says so of the others, and that it can go on.
fn check_log(mut log: TestLog, messages: &[OwnedRecord], lost: &[DamagedRange], context: &str) {
    assert_eq!(log.damaged(), lost, "{context}");
    for max in [1, 3, 1_000] {
        let found = read(&log, max);
        assert!(found.0 == messages, "{context}: {:?}", offsets(&found.0));
        assert_eq!(found.1, lost, "{context}");
    }
    let fs = log.filesystem().clone();
    drop(log);

    // The next start has nothing to do any more, and tells its readers the same.
    let before = files(&fs);
    log = open(&fs, DamagedSegments::Refuse).unwrap();
    assert!(log.loss_report().is_empty(), "{context}");
    assert!(is_as_before(&fs, &before), "{context}");
    let found = read(&log, 1_000);
    assert!(found.0 == messages && found.1 == lost, "{context}");
    let offset = log.next_offset();
    append(&mut log);
    log.sync().unwrap();
    assert_eq!(read(&log, 1_000).0.last().unwrap().offset, offset);
}

fn offsets(messages: &[OwnedRecord]) -> Vec<u64> {
    messages.iter().map(|record| record.offset.get()).collect()
}

/// Checks that a log with damage has only these messages, whoever looks at it, and that the broker asks before it gives
/// up others. Returns the damage.
fn check_start(fs: &InMemoryFs, messages: &[OwnedRecord], context: &str) -> Vec<DamagedRange> {
    let before = files(fs);
    let reader = OfflineReader::open(fs.clone()).unwrap();
    let ids = reader.segment_ids().iter();
    let found = ids.flat_map(|&id| reader.read_segment(id).unwrap());
    let found: Vec<_> = found.collect();
    assert!(found == messages, "{context}: {:?}", offsets(&found));
    assert_eq!(reader.intact_records(), messages.len() as u64, "{context}");
    let lost: Vec<_> = reader.damaged().map(|(range, _)| *range).collect();
    assert!(reader.damaged().all(|(_, is_refused)| is_refused));

    let mut opened = open(fs, DamagedSegments::Refuse);
    if let Some(first) = lost.first() {
        let Err(StorageError::Damaged(range)) = &opened else {
            panic!("{context}: not refused");
        };
        assert_eq!(range, first, "{context}");
        assert!(is_as_before(fs, &before), "{context}: changed");
        opened = open(fs, DamagedSegments::Accept);
    }
    let log = opened.unwrap();
    assert_eq!(log.loss_report(), reader.loss_report(), "{context}");
    let bytes = lost.iter().map(DamagedRange::bytes).sum::<u64>();
    assert_eq!(log.quarantined_bytes(), bytes, "{context}");
    check_log(log, messages, &lost, context);
    lost
}

/// Checks that nothing opens the log, whatever the setting is, and that it stays as it is.
fn check_refused(fs: &InMemoryFs, context: &str) {
    let before = files(fs);
    assert!(OfflineReader::open(fs.clone()).is_err(), "{context}");
    for setting in [DamagedSegments::Refuse, DamagedSegments::Accept] {
        let result = open(fs, setting);
        assert!(result.is_err_and(|error| error.is_damage()), "{context}");
    }
    assert!(is_as_before(fs, &before), "{context}");
}

#[test]
fn a_flipped_bit_costs_no_more_than_the_message_that_it_is_in() {
    Compacted::for_each(|log, id| {
        let frames = log.frames(id);
        for byte in 0..segment(&log.fs, id).len().unwrap() {
            let fs = copy(&log.fs);
            flip(&fs, id, byte, byte * 5 % 8);
            let hit = frames.iter().find(|(_, bytes)| bytes.contains(&byte));
            let offset = hit.map(|(offset, _)| *offset);
            let context = format!("byte {byte} of segment {id}, message {offset:?}");
            let intact = log.only(|message| Some(message) != offset);
            let lost = check_start(&fs, &intact, &context);
            assert_eq!(lost.len(), usize::from(hit.is_some()), "{context}");
            if let Some((offset, bytes)) = hit {
                let range = lost[0];
                assert!((range.from..range.to).contains(offset), "{range:?}");
                assert_eq!(range.start_byte..range.end_byte, *bytes);
                assert_eq!((range.segment_id, range.records), (id, 1));
                // It does not say that others were there.
                let others = frames.iter().filter(|(other, _)| other != offset);
                let mut others = others.map(|(other, _)| other);
                assert!(!others.any(|other| (range.from..range.to).contains(other)));
            }
        }
    });
}

/// Without its header, or without its end, a segment still says what it was. Each of them says enough.
#[test]
fn a_lost_header_or_end_costs_nothing() {
    Compacted::for_each(|log, id| {
        let len = segment(&log.fs, id).len().unwrap();
        let header = 0..SEGMENT_HEADER_LEN as u64;
        let end = len - END_LEN..len;
        let footer = len - END_LEN..len - COMPACTION_META_LEN as u64;
        let meta = footer.end..len;
        for lost in [&header, &footer, &meta] {
            for byte in [0, 0xff] {
                let fs = copy(&log.fs);
                let bytes = vec![byte; usize::try_from(lost.end - lost.start).unwrap()];
                segment(&fs, id).write_all_at(&bytes, lost.start).unwrap();
                let context = format!("bytes {lost:?} of segment {id}");
                assert_eq!(check_start(&fs, &log.messages, &context), []);
            }
        }

        // Without its end, nobody knows whether something else was there if the last offsets have no message.
        let fs = copy(&log.fs);
        let bytes = [0; SEGMENT_FOOTER_LEN + COMPACTION_META_LEN];
        segment(&fs, id).write_all_at(&bytes, end.start).unwrap();
        let context = format!("the end of segment {id}");
        let lost = check_start(&fs, &log.messages, &context);
        let newest = log.frames(id).last().unwrap().0;
        let next = log.messages.iter().map(|message| message.offset.get());
        let next = next.filter(|&next| next > newest).min().unwrap();
        assert!(lost.len() <= 1, "{lost:?}");
        for range in lost {
            assert_eq!(
                (range.from, range.bytes(), range.records),
                (newest + 1, 0, 1)
            );
            assert!(range.to <= next && next > newest + 1, "{range:?}, {next}");
        }

        // If both are lost, nothing is certain any more.
        let fs = copy(&log.fs);
        for (lost, other) in [(&header, &meta), (&header, &footer)] {
            for lost in [lost, other] {
                let bytes = vec![0xff; usize::try_from(lost.end - lost.start).unwrap()];
                segment(&fs, id).write_all_at(&bytes, lost.start).unwrap();
            }
            let before = files(&fs);
            for setting in [DamagedSegments::Refuse, DamagedSegments::Accept] {
                assert!(open(&fs, setting).is_err_and(|error| error.is_damage()));
            }
            assert!(is_as_before(&fs, &before));
        }
    });
}

/// Such a segment looks like the newest one of the log, which ends anywhere. But an older ordinary one comes after it. If those have
/// lost their headers, too, it is only known what it has lost if the one after it says where it starts. A compacted one does that
/// at its end, which can be damaged as well.
#[test]
fn a_segment_without_header_and_end_is_not_taken_for_the_newest() {
    let log = Compacted::new(RUNS[2]);
    let (first, second) = (log.ids[0], log.ids[1]);
    let frames = log.frames(first);
    assert_eq!((frames.len(), frames.last().unwrap().0), (7, 13));
    let mut accepted = 0;
    for (count, (_, last)) in (1..).zip(&frames) {
        for (offset, damaged) in &frames[..count] {
            for case in 0..8 {
                let len = last.end - case % 2;
                let (is_known, are_older_whole) = (case & 2 != 0, case & 4 != 0);
                let fs = copy(&log.fs);
                for older in log.older().filter(|_| !are_older_whole) {
                    flip(&fs, older, 0, 0);
                }
                flip(&fs, first, 0, 0);
                segment(&fs, first).set_len(len).unwrap();
                flip(&fs, first, damaged.end - 2, 0);
                if !is_known {
                    let len = segment(&fs, second).len().unwrap();
                    flip(&fs, second, len - 1, 0);
                }
                let context = format!("{len}, {offset}, {is_known}, {are_older_whole}");
                if !are_older_whole && is_known && len == frames[6].1.end {
                    let intact = log.only(|message| message != *offset);
                    let lost = check_start(&fs, &intact, &context);
                    assert_eq!((lost.len(), lost[0].from), (1, *offset), "{context}");
                    assert_eq!(lost[0].to, offset + 1, "{context}");
                    accepted += 1;
                    continue;
                }
                check_refused(&fs, &context);
            }
        }
    }
    assert_eq!(accepted, 7);
}

/// If it was cut off right after its footer, such a segment looks like an ordinary one that has lost its first messages. But either
/// these still have other numbers, or an older ordinary segment comes after it.
#[test]
fn a_segment_without_header_and_coverage_is_not_taken_for_an_ordinary_one() {
    let mut refused = [0, 0];
    Compacted::for_each(|log, id| {
        let frames = log.frames(id);
        for damaged in 0..frames.len() {
            let left = &frames[damaged..];
            let has_gap = left.last().unwrap().0 - left[0].0 >= left.len() as u64;
            for (are_older_whole, are_others_whole) in
                [(true, true), (true, false), (false, true), (false, false)]
            {
                if !are_older_whole && !has_gap {
                    continue; // Nothing speaks against it.
                }
                let fs = copy(&log.fs);
                flip(&fs, id, 0, 0);
                let file = segment(&fs, id);
                let len = file.len().unwrap() - COMPACTION_META_LEN as u64;
                file.set_len(len).unwrap();
                for (_, bytes) in &frames[..damaged] {
                    flip(&fs, id, bytes.end - 2, 0);
                }
                for older in log.older().filter(|_| !are_older_whole) {
                    flip(&fs, older, 0, 0);
                }
                for &other in log.ids.iter().filter(|&&other| other != id) {
                    if !are_others_whole {
                        let len = segment(&fs, other).len().unwrap();
                        flip(&fs, other, len - 1, 0);
                    }
                }
                let context =
                    format!("segment {id}, {damaged}, {are_older_whole}, {are_others_whole}");
                check_refused(&fs, &context);
                refused[usize::from(are_older_whole)] += 1;
            }
        }
    });
    assert!(refused.iter().all(|&count| count > 20), "{refused:?}");
}

/// A file that is too short has lost its last messages, and nobody is told that they were never there.
#[test]
fn a_file_that_was_cut_off_keeps_what_is_left() {
    Compacted::for_each(|log, id| {
        let frames = log.frames(id);
        let (newest, end) = (frames.last().unwrap().0, frames.last().unwrap().1.end);
        for len in SEGMENT_HEADER_LEN as u64..segment(&log.fs, id).len().unwrap() {
            let fs = copy(&log.fs);
            segment(&fs, id).set_len(len).unwrap();
            let context = format!("segment {id} with {len} of {end} bytes");
            let gone = frames.iter().filter(|(_, bytes)| bytes.end > len);
            let gone: Vec<u64> = gone.map(|(offset, _)| *offset).collect();
            let intact = log.only(|message| !gone.contains(&message));
            let lost = check_start(&fs, &intact, &context);
            let is_told = |offset: &u64| {
                let mut lost = lost.iter();
                lost.any(|range| (range.from..range.to).contains(offset))
            };
            assert!(gone.iter().all(is_told), "{context}: {lost:?}");
            assert!(lost.iter().all(|range| range.records == 1), "{context}");
            // The last offsets can have no message. That could also be because it was cut off.
            assert!(lost.len() <= 1 && (len < end || !is_told(&newest)));
        }
    });
}

/// Whatever happens to a file, each message is delivered as it was, or somebody is told that it is missing. If the start is
/// refused, the disk is as it was before.
#[test]
fn no_loss_is_silent() {
    let (mut refused, mut opened) = (0, 0);
    for seed in seeds(0..3_000) {
        let mut rng = SplitMix64::new(seed);
        let mut below = |limit: u64| rng.next_u64() % limit;
        let log = Compacted::new(RUNS[usize::try_from(seed % 4).unwrap()]);
        let fs = &log.fs;
        for _ in 0..2 + below(3) {
            let id = log.ids[usize::try_from(below(log.ids.len() as u64)).unwrap()];
            let file = segment(fs, id);
            let len = file.len().unwrap();
            if len < 200 {
                continue; // cut off already
            }
            let at = SEGMENT_HEADER_LEN as u64 + below(len - SEGMENT_HEADER_LEN as u64);
            match below(8) {
                0 => file.set_len(at).unwrap(),
                1 => file.write_all_at(&[0; 90], at.min(len - 90)).unwrap(),
                2 => flip(fs, id, below(SEGMENT_HEADER_LEN as u64), below(8)),
                3 => flip(fs, id, len - 1 - below(END_LEN), below(8)),
                _ => flip(fs, id, at, below(8)),
            }
        }

        // A file with nothing in it looks like one that was never finished.
        let is_empty = |&id: &u64| {
            segment(fs, id).snapshot()[SEGMENT_HEADER_LEN..]
                .iter()
                .all(|&byte| byte == 0)
        };
        if log.ids.iter().any(is_empty) {
            continue;
        }

        let before = files(fs);
        let reader = OfflineReader::open(fs.clone());
        let first = open(fs, DamagedSegments::Refuse);
        if let Ok(log_without_loss) = &first {
            assert!(log_without_loss.loss_report().is_empty(), "seed {seed}");
        } else {
            assert!(is_as_before(fs, &before), "seed {seed}");
        }
        drop(first);
        let accepted = match open(fs, DamagedSegments::Accept) {
            Ok(accepted) => accepted,
            Err(error) => {
                assert!(reader.is_err(), "seed {seed}: {error}");
                assert!(is_as_before(fs, &before), "seed {seed}");
                refused += 1;
                continue;
            }
        };
        let (found, lost) = read(&accepted, 1_000);
        let is_told = |offset: u64| {
            let mut lost = lost.iter();
            lost.any(|range| (range.from..range.to).contains(&offset))
        };
        let mut intact = found.iter().peekable();
        for message in &log.messages {
            if intact.next_if_eq(&message).is_none() {
                assert!(is_told(message.offset.get()), "seed {seed}: {message:?}");
            }
        }
        assert_eq!(intact.next(), None, "seed {seed}");
        assert_eq!(reader.unwrap().intact_records(), found.len() as u64);
        check_log(accepted, &found, &lost, &format!("seed {seed}"));
        opened += 1;
    }
    assert!(refused > 100 && opened > 1_000, "{refused} {opened}");
}

/// A power loss can leave any part of a file that a compaction has not finished. The segments that it was to replace are still
/// there, so it is not needed.
#[test]
fn an_unfinished_segment_is_no_damage() {
    let after = Compacted::new(&[(0, 3)]);
    let finished = segment(&after.fs, 8).snapshot();
    let mut whole = 0;
    let seeds = seeds(0..2_000);
    let count = seeds.end - seeds.start;
    for seed in seeds {
        let fs = InMemoryFs::new();
        let mut log = open(&fs, DamagedSegments::Refuse).unwrap();
        for _ in 0..MESSAGES {
            append(&mut log);
        }
        log.sync().unwrap();
        let before = read(&log, 1_000).0;
        drop(log);

        let mut rng = SplitMix64::new(seed);
        let mut bytes = finished.clone();
        for _ in 0..seed % 3 {
            let len = bytes.len() - SEGMENT_HEADER_LEN;
            let from = usize::try_from(rng.next_u64()).unwrap() % len + SEGMENT_HEADER_LEN;
            let to = usize::try_from(rng.next_u64()).unwrap() % len + SEGMENT_HEADER_LEN;
            bytes[from.min(to)..from.max(to)].fill(0);
        }
        if seed % 5 == 1 {
            let len = usize::try_from(rng.next_u64()).unwrap() % bytes.len();
            bytes.truncate(len.max(SEGMENT_HEADER_LEN));
        }
        let file = fs.create_new(&segment_file_name(8)).unwrap();
        file.write_all_at(&bytes, 0).unwrap();

        let reader = OfflineReader::open(fs.clone()).unwrap();
        assert!(reader.loss_report().is_empty(), "seed {seed}");
        let log = open(&fs, DamagedSegments::Refuse).unwrap();
        assert!(log.loss_report().is_empty(), "seed {seed}");
        let found = read(&log, 1_000);
        let is_whole = found.0 == after.messages;
        assert!(is_whole || found.0 == before, "seed {seed}");
        assert_eq!(found.1, [], "seed {seed}");
        assert_eq!(is_whole, segment_ids(&fs).unwrap() == [3, 4, 5, 6, 7, 8]);
        whole += u64::from(is_whole);
        check_log(log, &found.0, &[], &format!("seed {seed}"));
    }
    assert!(
        (count / 4..count * 7 / 20).contains(&whole),
        "{whole} of {count}"
    );
}

/// A file with nothing in it can be what is left of the last compaction. It only goes if the log is complete without it.
#[test]
fn an_empty_file_is_kept_if_something_is_missing() {
    for len in [0, 10, SEGMENT_HEADER_LEN as u64, 500] {
        let log = Compacted::new(&[(1, 4)]);
        let file = segment(&log.fs, 8);
        file.set_len(0).unwrap();
        file.set_len(len).unwrap();
        let before = files(&log.fs);
        assert!(OfflineReader::open(log.fs.clone()).is_err_and(|error| error.is_damage()));
        for setting in [DamagedSegments::Refuse, DamagedSegments::Accept] {
            assert!(open(&log.fs, setting).is_err_and(|error| error.is_damage()));
        }
        assert!(is_as_before(&log.fs, &before));

        let other = log.fs.create_new(&segment_file_name(9)).unwrap();
        other.set_len(len).unwrap();
        restore(&log.fs, 8, &Compacted::new(&[(1, 4)]));
        let opened = open(&log.fs, DamagedSegments::Refuse).unwrap();
        assert!(!log.fs.exists(&segment_file_name(9)).unwrap());
        check_log(opened, &log.messages, &[], &format!("{len} bytes"));
    }
}

/// A crash can leave an empty file behind, which the next start deletes. But if that is refused, nothing changes.
#[test]
fn a_refused_start_keeps_an_empty_file() {
    Compacted::for_each(|log, id| {
        let fs = copy(&log.fs);
        let (offset, bytes) = log.frames(id).swap_remove(0);
        flip(&fs, id, bytes.start + 45, 0);
        fs.create_new(&segment_file_name(20)).unwrap();
        let before = files(&fs);
        assert!(open(&fs, DamagedSegments::Refuse).is_err_and(|error| error.is_damage()));
        assert!(is_as_before(&fs, &before));
        let opened = open(&fs, DamagedSegments::Accept).unwrap();
        let (found, lost) = read(&opened, 1_000);
        assert_eq!(found, log.only(|message| message != offset));
        assert_eq!(lost.len(), 1);
    });
}

/// The broker was killed when it had finished a segment and had not started the next one yet. Then the compacted segment has
/// the highest number, but the log goes on after the last ordinary one.
#[test]
fn a_log_goes_on_after_a_compaction_and_an_interrupted_roll() {
    for runs in RUNS {
        let log = Compacted::new(runs);
        let (fs, control) = FaultFs::new(log.fs.clone());
        let len = SEGMENT_HEADER_LEN as u64 + PER_SEGMENT * MESSAGE_LEN;
        let clock = ManualClock::at_unix_millis(NOW);
        let mut faulty = Log::open(fs, clock, LogConfig::new(len).unwrap()).unwrap();
        control.fail_create_new(1);
        let message = Append {
            timestamp_ms: NOW,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload: b"0123456789abcd",
        };
        let mut appended = 0;
        while faulty.append(&message).is_ok() && faulty.sync().is_ok() {
            appended += 1;
            assert!(appended <= PER_SEGMENT, "it never started another segment");
        }
        let head = faulty.flushed_offset();
        drop(faulty);
        assert!(head.get() > MESSAGES);

        let mut reopened = open(&log.fs, DamagedSegments::Refuse).unwrap();
        assert_eq!(
            (reopened.flushed_offset(), reopened.next_offset()),
            (head, head)
        );
        append(&mut reopened);
        reopened.sync().unwrap();
        let found = read(&reopened, 1_000).0;
        assert_eq!(found[..log.messages.len()], log.messages);
        assert_eq!(found.last().unwrap().offset, head);
    }
}

/// If the damage comes later, a read finds it. Everything else can still be read.
#[test]
fn a_read_finds_damage_that_came_after_the_start() {
    Compacted::for_each(|log, id| {
        for (offset, bytes) in log.frames(id) {
            for (byte, is_read_before) in [(10, true), (50, true), (10, false), (50, false)] {
                let fs = copy(&log.fs);
                let opened = open(&fs, DamagedSegments::Refuse).unwrap();
                if is_read_before {
                    read(&opened, 1_000);
                }
                flip(&fs, id, bytes.start + byte, 3);
                for max in [1_000, 1, 3] {
                    let (found, lost) = read(&opened, max);
                    assert_eq!(found, log.only(|message| message != offset));
                    assert_eq!(lost.len(), 1);
                    assert!((lost[0].from..lost[0].to).contains(&offset));
                    assert_eq!(lost[0].start_byte..lost[0].end_byte, bytes);
                }
            }
        }
        // The log knows what its header said.
        let fs = copy(&log.fs);
        let opened = open(&fs, DamagedSegments::Refuse).unwrap();
        let header = vec![0xff; SEGMENT_HEADER_LEN];
        segment(&fs, id).write_all_at(&header, 0).unwrap();
        assert_eq!(read(&opened, 1_000).0, log.messages);
    });
}

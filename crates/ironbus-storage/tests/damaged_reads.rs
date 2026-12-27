// SPDX-License-Identifier: MIT OR Apache-2.0
//! Records that go bad on the disk while the log is open. A read returns the messages before a damaged
//! one and stops. The next one starts at the damage and reports which offsets are lost, and the one after
//! that goes on behind them. So every offset is either delivered as it was written or reported, exactly
//! once, whichever way the log is read. The same holds after a restart that has given the damaged records up.

use ironbus_core::clock::ManualClock;
use ironbus_core::codec;
use ironbus_core::format::SEGMENT_HEADER_LEN;
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::damage::DamagedRange;
use ironbus_storage::fault::FaultFs;
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::log::{Append, DamagedSegments, Log, LogConfig};
use ironbus_storage::loss::LossReport;
use ironbus_storage::naming::segment_file_name;
use ironbus_storage::offline::OfflineReader;
use ironbus_storage::read_plane::ReadPlane;
use ironbus_storage::segment::StorageError;
use ironbus_storage::sim::SplitMix64;
use std::ops::Range;

/// Where one record is on the disk.
#[derive(Clone, Debug)]
struct Frame {
    seq: u64,
    file: String,
    bytes: Range<u64>,
}

/// A log, and what was written to it.
struct Fixture<F: Filesystem> {
    log: Log<F, ManualClock>,
    /// The payload of the record at each offset.
    written: Vec<Vec<u8>>,
}

impl<F: Filesystem> Fixture<F> {
    fn new(fs: F, max_segment_bytes: u64) -> Fixture<F> {
        let config = LogConfig {
            max_segment_bytes,
            max_total_bytes: 0,
            ..LogConfig::default()
        };
        Fixture {
            log: Log::open(fs, ManualClock::new(), config).unwrap(),
            written: Vec::new(),
        }
    }

    fn append(&mut self, len: usize) {
        let offset = self.written.len() as u64;
        let mut payload = format!("message {offset} ").into_bytes();
        payload.resize(payload.len() + len, b'.');
        let record = Append {
            timestamp_ms: 1_000 + offset,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload: &payload,
        };
        assert_eq!(self.log.append(&record).unwrap(), Offset::new(offset));
        self.written.push(payload);
    }

    /// Where the records are that a reader can see, in the order of their offsets.
    fn frames(&self) -> Vec<Frame> {
        let mut frames = Vec::new();
        let fs = self.log.filesystem();
        for file in fs.list().unwrap() {
            if !file.starts_with("seg-") {
                continue;
            }
            let handle = fs.open(&file).unwrap();
            let mut bytes = vec![0; usize::try_from(handle.len().unwrap()).unwrap()];
            handle.read_exact_at(&mut bytes, 0).unwrap();
            let mut at = SEGMENT_HEADER_LEN;
            while let Ok((record, len)) = codec::decode(&bytes[at..]) {
                frames.push(Frame {
                    seq: record.seq.get(),
                    file: file.clone(),
                    bytes: at as u64..(at + len) as u64,
                });
                at += len;
            }
        }
        // A compacted segment has a higher number than those behind it.
        frames.sort_unstable_by_key(|frame| frame.seq);
        frames.truncate(usize::try_from(self.log.flushed_offset().get()).unwrap());
        frames
    }

    fn flip(&self, frame: &Frame, byte: u64, bit: u64) {
        let at = frame.bytes.start + byte;
        assert!(frame.bytes.contains(&at));
        let file = self.log.filesystem().open(&frame.file).unwrap();
        let mut one = [0];
        file.read_exact_at(&mut one, at).unwrap();
        file.write_all_at(&[one[0] ^ 1 << bit], at).unwrap();
    }

    /// Reads the whole log with `read`, which returns the messages it gets from an offset on, with their
    /// offsets. Checks that they are the ones that were written and that no offset is left out, and returns
    /// those reported as lost.
    fn drain(
        &self,
        mut read: impl FnMut(&Log<F, ManualClock>, Offset) -> Result<Vec<(u64, Vec<u8>)>, StorageError>,
    ) -> Vec<u64> {
        let mut lost = Vec::new();
        let mut next = 0;
        while next < self.log.flushed_offset().get() {
            match read(&self.log, Offset::new(next)) {
                Ok(records) => {
                    assert!(
                        !records.is_empty(),
                        "nothing at {next} and no word about it"
                    );
                    for (offset, payload) in records {
                        assert_eq!(offset, next, "an offset was skipped or repeated");
                        assert_eq!(payload, self.written[usize::try_from(offset).unwrap()]);
                        next += 1;
                    }
                }
                Err(StorageError::Damaged(range)) => {
                    assert!(
                        (range.from..range.to).contains(&next),
                        "{range:?} at {next}"
                    );
                    lost.extend(next..range.to);
                    next = range.to;
                }
                Err(e) => panic!("reading at {next}: {e}"),
            }
        }
        assert_eq!(next, self.log.flushed_offset().get());
        lost
    }
}

/// Reads records one by one or in batches.
fn records<F: Filesystem>(
    log: &Log<F, ManualClock>,
    from: Offset,
    max: usize,
    max_bytes: Option<usize>,
) -> Result<Vec<(u64, Vec<u8>)>, StorageError> {
    let records = log.read_range(from, max, max_bytes)?;
    Ok(records
        .into_iter()
        .map(|record| (record.offset.get(), record.payload.to_vec()))
        .collect())
}

/// The messages in a run of raw frames, up to the first that is damaged: the frames ship unchecked, but a
/// reader checks every one of them.
fn decode_run(mut bytes: &[u8], first: Offset, count: u64) -> Vec<(u64, Vec<u8>)> {
    let mut out = Vec::new();
    for offset in (first.get()..).take(usize::try_from(count).unwrap()) {
        let Ok((record, len)) = codec::decode(bytes) else {
            assert!(!out.is_empty(), "a run never starts with a damaged record");
            break;
        };
        out.push((offset, record.payload.to_vec()));
        bytes = &bytes[len..];
    }
    out
}

/// Reads raw frames, and goes on with records if they end with their segment, like a streaming fetch.
fn raw<F: Filesystem>(
    log: &Log<F, ManualClock>,
    from: Offset,
    max: usize,
    max_bytes: Option<usize>,
) -> Result<Vec<(u64, Vec<u8>)>, StorageError> {
    let (run, tail) = log.read_range_raw(from, max, max_bytes)?;
    let count = run.record_count;
    let mut out = decode_run(&run.bytes, run.first_offset, count);
    if out.len() as u64 == count {
        if let Some(tail) = tail {
            let left = max_bytes.map(|max| max.saturating_sub(run.bytes.len()));
            match records(log, tail, max - out.len(), left) {
                Ok(records) => out.extend(records),
                Err(StorageError::Damaged(_)) if !out.is_empty() => {}
                Err(e) => return Err(e),
            }
        }
    }
    Ok(out)
}

/// Reads the finished segments without the log, and the rest with it.
fn lock_free<F: Filesystem>(
    plane: &ReadPlane<F>,
    log: &Log<F, ManualClock>,
    from: Offset,
    max: usize,
    max_bytes: Option<usize>,
) -> Result<Vec<(u64, Vec<u8>)>, StorageError> {
    let read = plane.read_range(from, max, max_bytes)?;
    let mut out: Vec<_> = read
        .records
        .into_iter()
        .map(|record| (record.offset.get(), record.payload.to_vec()))
        .collect();
    if let Some(rest) = read.fallback_from {
        match records(log, Offset::new(rest), max - out.len(), max_bytes) {
            Ok(records) => out.extend(records),
            Err(StorageError::Damaged(_)) if !out.is_empty() => {}
            Err(e) => return Err(e),
        }
    }
    Ok(out)
}

/// The same with raw frames. Nobody checks these, not even the first one. So a reader that cannot use it asks the log.
fn lock_free_raw<F: Filesystem>(
    plane: &ReadPlane<F>,
    log: &Log<F, ManualClock>,
    from: Offset,
    max: usize,
    max_bytes: Option<usize>,
) -> Result<Vec<(u64, Vec<u8>)>, StorageError> {
    let read = plane.read_range_raw(from, max, max_bytes)?;
    if read.run.record_count == 0 {
        // There is something, so this is not the end.
        assert_eq!(read.fallback_from, Some(from.get()));
    }
    if codec::decode(&read.run.bytes).is_err() {
        return raw(log, from, max, max_bytes);
    }
    let first = read.run.first_offset;
    Ok(decode_run(&read.run.bytes, first, read.run.record_count))
}

/// Checks that every way to read the log reports the same records as lost, now and when it is read again.
fn check_every_read<F: Filesystem + Clone>(
    fixture: &Fixture<F>,
    rng: &mut SplitMix64,
    lost: &[u64],
) {
    let mut below = |n: u64| usize::try_from(rng.next_u64() % n).unwrap();
    // A read can have a few messages, or a part of a long one.
    let longest = fixture.written.iter().map(Vec::len).max().unwrap();
    let limit = 4 * longest as u64;
    let plane = &fixture.log.read_plane().unwrap();
    for _ in 0..2 {
        assert_eq!(
            fixture.drain(|log, from| lock_free(plane, log, from, 1_000, None)),
            lost
        );
        assert_eq!(
            fixture.drain(|log, from| lock_free(
                plane,
                log,
                from,
                1 + below(9),
                Some(below(limit))
            )),
            lost
        );
        assert_eq!(
            fixture.drain(|log, from| lock_free_raw(
                plane,
                log,
                from,
                1 + below(9),
                Some(below(limit))
            )),
            lost
        );
        assert_eq!(fixture.drain(|log, from| records(log, from, 1, None)), lost);
        assert_eq!(
            fixture.drain(|log, from| records(log, from, 1_000, None)),
            lost
        );
        assert_eq!(fixture.drain(|log, from| raw(log, from, 1_000, None)), lost);
        assert_eq!(
            fixture.drain(|log, from| records(log, from, 1 + below(20), Some(below(limit)))),
            lost
        );
        assert_eq!(
            fixture.drain(|log, from| raw(log, from, 1 + below(20), Some(below(limit)))),
            lost
        );
    }
}

fn check_random_damage(seed: u64, has_long_messages: bool) {
    let mut rng = SplitMix64::new(seed);
    let mut below = |n: u64| rng.next_u64() % n;
    let max_segment_bytes = if has_long_messages { 100_000 } else { 3_000 };
    let mut fixture = Fixture::new(InMemoryFs::new(), 200 + below(max_segment_bytes));
    for _ in 0..10 + below(80) {
        let len = match below(4) {
            // The seek index has a place for each message with 4 KiB or more.
            0 if has_long_messages => below(20_000),
            1 if has_long_messages => 3_950 + below(200),
            _ => below(150),
        };
        fixture.append(usize::try_from(len).unwrap());
    }
    fixture.log.sync().unwrap();
    for _ in 0..below(4) {
        // Not on the disk yet, so nobody may see these.
        fixture.append(5);
    }
    if seed % 2 == 0 {
        // The seek indexes exist before the damage does.
        fixture.log.read_plane().unwrap();
        assert_eq!(fixture.drain(|log, from| records(log, from, 7, None)), []);
    }
    // One flipped bit each in some segments: every one costs exactly the record it is in.
    let frames = fixture.frames();
    let mut lost = Vec::new();
    let mut hit = Vec::new();
    for _ in 0..=below(3) {
        let record = below(frames.len() as u64);
        let frame = &frames[usize::try_from(record).unwrap()];
        if !hit.contains(&&frame.file) {
            hit.push(&frame.file);
            lost.push(record);
            let byte = below(frame.bytes.end - frame.bytes.start);
            fixture.flip(frame, byte, below(8));
        }
    }
    lost.sort_unstable();
    check_every_read(&fixture, &mut rng, &lost);
}

#[test]
fn every_offset_is_delivered_or_reported_exactly_once() {
    for seed in 0..150 {
        check_random_damage(seed, false);
    }
}

#[test]
fn every_offset_is_delivered_or_reported_exactly_once_among_long_messages() {
    for seed in 0..100 {
        check_random_damage(seed, true);
    }
}

#[test]
fn several_damaged_records_in_one_segment_cost_no_more_than_the_ones_between_them() {
    for seed in 0..150 {
        let mut rng = SplitMix64::new(seed);
        let mut below = |n: u64| rng.next_u64() % n;
        let mut fixture = Fixture::new(InMemoryFs::new(), 1 << 20);
        for _ in 0..200 {
            let len = below(300);
            fixture.append(usize::try_from(len).unwrap());
        }
        fixture.log.sync().unwrap();
        if seed % 2 == 0 {
            fixture.log.seal_active_segment().unwrap();
            fixture.append(1);
            fixture.log.sync().unwrap();
        }
        let frames = fixture.frames();
        let mut hit: Vec<u64> = (0..2 + below(3)).map(|_| below(200)).collect();
        hit.sort_unstable();
        hit.dedup();
        for &record in &hit {
            let frame = &frames[usize::try_from(record).unwrap()];
            let byte = below(frame.bytes.end - frame.bytes.start);
            fixture.flip(frame, byte, below(8));
        }
        let lost = fixture.drain(|log, from| records(log, from, 50, None));
        assert!(hit.iter().all(|record| lost.contains(record)));
        assert!(lost
            .iter()
            .all(|record| (hit[0]..=hit[hit.len() - 1]).contains(record)));
        check_every_read(&fixture, &mut rng, &lost);
    }
}

/// Damage in the segment that is being written to. New records go in behind it, and stay readable when the
/// segment is finished.
#[test]
fn damage_in_the_active_segment_leaves_new_records_alone() {
    let mut rng = SplitMix64::new(1);
    let mut fixture = Fixture::new(InMemoryFs::new(), 1 << 20);
    for _ in 0..50 {
        fixture.append(20);
    }
    fixture.log.sync().unwrap();
    let frames = fixture.frames();
    fixture.flip(&frames[20], 5, 0);
    fixture.flip(&frames[49], 60, 0);
    check_every_read(&fixture, &mut rng, &[20, 49]);
    for _ in 0..200 {
        fixture.append(20);
    }
    check_every_read(&fixture, &mut rng, &[20, 49]);
    fixture.log.sync().unwrap();
    check_every_read(&fixture, &mut rng, &[20, 49]);
    fixture.log.seal_active_segment().unwrap();
    fixture.append(3);
    fixture.log.sync().unwrap();
    check_every_read(&fixture, &mut rng, &[20, 49]);
}

/// The range says where the damage is, for the operator and for the count of lost bytes.
#[test]
fn the_report_names_the_segment_the_records_and_the_bytes() {
    let mut fixture = Fixture::new(InMemoryFs::new(), 400);
    for _ in 0..30 {
        fixture.append(30);
    }
    fixture.log.sync().unwrap();
    let frames = fixture.frames();
    let frame = &frames[10];
    fixture.flip(frame, 50, 1);
    let Err(StorageError::Damaged(range)) = fixture.log.read_range(Offset::new(10), 5, None) else {
        panic!("the record is damaged");
    };
    let DamagedRange {
        segment_id,
        from,
        to,
        start_byte,
        end_byte,
        reason,
    } = range;
    assert!(frame.file.contains(&segment_id.to_string()));
    assert_eq!((from, to), (10, 11));
    assert_eq!(start_byte..end_byte, frame.bytes);
    assert_eq!(reason.metric_label(), "corrupt_record_body");
    assert_eq!(
        (range.records(), range.bytes()),
        (1, frame.bytes.end - frame.bytes.start)
    );
    assert_eq!(
        StorageError::Damaged(range).to_string(),
        format!(
            "damaged records at offsets 10 to 10 (segment {segment_id}, bytes {start_byte} to \
             {end_byte}, corrupt_record_body)"
        )
    );
}

/// Reads everything, in batches of up to `max` records and `max_bytes`.
fn drain(
    fixture: &Fixture<InMemoryFs>,
    max: usize,
    max_bytes: Option<usize>,
) -> (Vec<u64>, Vec<(u64, u64)>) {
    let (mut delivered, mut lost) = (Vec::new(), Vec::new());
    let mut next = 0;
    while next < fixture.log.flushed_offset().get() {
        match records(&fixture.log, Offset::new(next), max, max_bytes) {
            Ok(records) => {
                assert!(!records.is_empty());
                for (offset, payload) in records {
                    assert!(offset >= next);
                    assert_eq!(payload, fixture.written[usize::try_from(offset).unwrap()]);
                    delivered.push(offset);
                    next = offset + 1;
                }
            }
            Err(StorageError::Damaged(range)) => {
                assert!(range.to > next);
                lost.push((range.from, range.to));
                next = range.to;
            }
            Err(e) => panic!("reading at {next}: {e}"),
        }
    }
    (delivered, lost)
}

/// A log whose oldest segment is a compacted one.
fn compacted() -> Fixture<InMemoryFs> {
    let mut fixture = Fixture::new(InMemoryFs::new(), 400);
    for i in 0..40u64 {
        let payload = format!("message {i}").into_bytes();
        let key = format!("key {}", i * i % 13);
        let record = Append {
            timestamp_ms: i,
            flags: RecordFlags::EMPTY,
            key: key.as_bytes(),
            headers: b"",
            payload: &payload,
        };
        fixture.log.append(&record).unwrap();
        fixture.written.push(payload);
    }
    fixture.log.sync().unwrap();
    let outcome = fixture
        .log
        .maybe_compact(&CompactionConfig::enabled())
        .unwrap();
    assert!(outcome.compacted_segment_id.is_some());
    fixture
}

/// A compacted segment has gaps where older versions of a key were dropped. A damaged record in it is
/// reported all the same, and only that one.
#[test]
fn a_damaged_record_in_a_compacted_segment_is_reported() {
    let intact = compacted();
    let (kept, lost) = drain(&intact, 1_000, None);
    assert_eq!(lost, []);
    assert!(kept.len() < 40, "some versions must be gone");
    // A byte limit that ends a read inside the compacted segment must not send it on to the next one.
    for max_bytes in [0, 60, 100, 150, 400] {
        assert_eq!(drain(&intact, 1_000, Some(max_bytes)).0, kept);
    }

    let frames = intact.frames();
    for (frame, &offset) in frames.iter().zip(&kept) {
        for (byte, read_before) in [(10, true), (50, true), (50, false)] {
            let fixture = compacted();
            if read_before {
                drain(&fixture, 1_000, None);
            }
            fixture.flip(frame, byte, 2);
            for (max, max_bytes) in [(1, None), (1_000, None), (1_000, Some(150)), (3, None)] {
                let (delivered, lost) = drain(&fixture, max, max_bytes);
                assert!(!delivered.contains(&offset));
                if read_before {
                    assert_eq!(lost, [(offset, offset + 1)]);
                    assert_eq!(delivered.len(), kept.len() - 1);
                } else {
                    // Without a seek index there is no telling which records a damaged compacted segment
                    // had, so all of it counts as lost. But that is said, and the rest is still there.
                    assert_eq!(lost.len(), 1);
                    let rest = kept
                        .iter()
                        .filter(|kept| !(lost[0].0..lost[0].1).contains(kept));
                    assert_eq!(delivered, rest.copied().collect::<Vec<_>>());
                }
            }
        }
    }
}

/// The time of a damaged record is unknown. A search by time passes it over and finds the one behind it.
#[test]
fn a_search_by_time_goes_on_behind_a_damaged_record() {
    for damaged in [&[5u64][..], &[5, 6], &[0], &[29], &[4, 5, 6, 7, 8]] {
        for read_before in [false, true] {
            let config = LogConfig {
                max_segment_bytes: 600,
                max_total_bytes: 0,
                ..LogConfig::default()
            }
            .with_tindex_stride_records(3);
            let mut fixture = Fixture {
                log: Log::open(InMemoryFs::new(), ManualClock::new(), config).unwrap(),
                written: Vec::new(),
            };
            for _ in 0..30 {
                fixture.append(10);
            }
            fixture.log.sync().unwrap();
            let search = |fixture: &Fixture<InMemoryFs>, time| {
                fixture.log.resolve_time_offset(time, true).unwrap().get()
            };
            if read_before {
                assert_eq!(search(&fixture, 1_005), 5);
            }
            let frames = fixture.frames();
            for &record in damaged {
                let frame = &frames[usize::try_from(record).unwrap()];
                fixture.flip(frame, 45, 0);
            }
            for offset in 0..30 {
                let intact = (offset..30).find(|offset| !damaged.contains(offset));
                // Without a match the search ends at the end of the log.
                let expected = intact.unwrap_or(30);
                assert_eq!(search(&fixture, 1_000 + offset), expected, "{damaged:?}");
            }
        }
    }
}

/// Retention keeps running totals of what is stored. Deleting a damaged segment takes off what it added.
#[test]
fn deleting_a_damaged_segment_leaves_the_totals_right() {
    let totals = |damage: bool| {
        let mut fixture = Fixture::new(InMemoryFs::new(), 400);
        for _ in 0..60 {
            fixture.append(20);
        }
        fixture.log.sync().unwrap();
        if damage {
            for frame in fixture.frames().iter().step_by(4) {
                fixture.flip(frame, 7, 1);
            }
        }
        let mut totals = Vec::new();
        while fixture.log.reap_oldest_forced().unwrap().is_some() {
            totals.push((
                fixture.log.durable_record_bytes(),
                fixture.log.durable_record_count(),
            ));
        }
        assert!(totals.len() > 5);
        totals
    };
    assert_eq!(totals(true), totals(false));
}

/// The same for a compacted segment, which holds more than its records.
#[test]
fn deleting_a_compacted_segment_takes_off_what_it_added() {
    let mut fixture = compacted();
    // A total that is too low stops at zero. It only shows if other finished segments are left.
    for _ in 0..40 {
        fixture.append(20);
    }
    let mut log = fixture.log;
    log.sync().unwrap();
    while log.reap_oldest_forced().unwrap().is_some() {
        let recounted = Log::open(
            log.filesystem().clone(),
            ManualClock::new(),
            LogConfig {
                max_segment_bytes: 400,
                max_total_bytes: 0,
                ..LogConfig::default()
            },
        )
        .unwrap();
        assert_eq!(
            (log.durable_record_bytes(), log.durable_record_count()),
            (
                recounted.durable_record_bytes(),
                recounted.durable_record_count()
            )
        );
    }
}

/// The way of a streaming fetch on Linux: the bytes go from the file to the socket without a copy.
#[cfg(unix)]
mod splice {
    use super::*;
    use ironbus_storage::fs::StdFs;

    fn spliced(
        log: &Log<StdFs, ManualClock>,
        from: Offset,
        max: usize,
        max_bytes: Option<usize>,
    ) -> Result<Vec<(u64, Vec<u8>)>, StorageError> {
        let (run, tail) = log.read_range_fd_range(from, max, max_bytes)?;
        let (mut out, mut len) = (Vec::new(), 0);
        let mut whole = true;
        if let Some(run) = run {
            let bytes = run.read_bytes().unwrap();
            len = bytes.len();
            out = decode_run(&bytes, run.first_offset(), run.record_count());
            whole = out.len() as u64 == run.record_count();
        }
        if let (true, Some(tail)) = (whole, tail) {
            let left = max_bytes.map(|max| max.saturating_sub(len));
            match records(log, tail, max - out.len(), left) {
                Ok(records) => out.extend(records),
                Err(StorageError::Damaged(_)) if !out.is_empty() => {}
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }

    #[test]
    fn every_offset_is_delivered_or_reported_exactly_once_from_real_files() {
        for seed in 0..60 {
            let dir = tempfile::tempdir().unwrap();
            let fs = StdFs::new(dir.path().to_path_buf());
            let mut rng = SplitMix64::new(seed);
            let mut below = |n: u64| rng.next_u64() % n;
            let mut fixture = Fixture::new(fs, 300 + below(3_000));
            for _ in 0..40 {
                let len = below(150);
                fixture.append(usize::try_from(len).unwrap());
            }
            fixture.log.sync().unwrap();
            if seed % 2 == 0 {
                assert_eq!(fixture.drain(|log, from| spliced(log, from, 9, None)), []);
            }
            let frames = fixture.frames();
            let record = below(40);
            let frame = &frames[usize::try_from(record).unwrap()];
            let byte = below(frame.bytes.end - frame.bytes.start);
            fixture.flip(frame, byte, below(8));
            for _ in 0..2 {
                for (max, max_bytes) in [(1, None), (1_000, None), (12, Some(400)), (5, Some(0))] {
                    let lost = fixture.drain(|log, from| spliced(log, from, max, max_bytes));
                    assert_eq!(lost, [record]);
                }
            }
            check_every_read(&fixture, &mut rng, &[record]);
        }
    }
}

/// What a restart does about damage in finished segments: it refuses to open the log and leaves the files as they
/// are, or it gives the damaged records up, once.
mod restart {
    use super::*;
    use std::collections::BTreeSet;

    /// The name and the content of every file.
    fn files(fs: &InMemoryFs) -> Vec<(String, Vec<u8>)> {
        let mut files = Vec::new();
        for name in fs.list().unwrap() {
            files.push((name.clone(), fs.open(&name).unwrap().snapshot()));
        }
        for dir in fs.list_subdirs().unwrap() {
            for (name, bytes) in self::files(&fs.subdir(&dir).unwrap()) {
                files.push((format!("{dir}/{name}"), bytes));
            }
        }
        files
    }

    fn segments(fs: &InMemoryFs) -> Vec<(String, Vec<u8>)> {
        let mut files = files(fs);
        files.retain(|(name, _)| name.starts_with("seg-"));
        files
    }

    fn open(
        fs: &InMemoryFs,
        damaged_segments: DamagedSegments,
    ) -> Result<Log<InMemoryFs, ManualClock>, StorageError> {
        let config = LogConfig::default().with_damaged_segments(damaged_segments);
        Log::open(fs.clone(), ManualClock::new(), config)
    }

    /// Reads the log the way the offline tools do, which must change nothing, and must show every record but the
    /// ones in `lost`. Returns what the tools say that a start has to give up.
    fn check_offline(fixture: &Fixture<InMemoryFs>, lost: &[u64]) -> LossReport {
        let fs = fixture.log.filesystem();
        let before = files(fs);
        let reader = OfflineReader::open(fs.clone()).unwrap();
        assert_eq!(reader.durable_head(), fixture.log.next_offset());
        let damaged = reader.damaged().flat_map(|(range, _)| range.from..range.to);
        assert!(damaged.eq(lost.iter().copied()));
        let mut expected = (0..fixture.written.len() as u64).filter(|n| !lost.contains(n));
        for &id in reader.segment_ids() {
            for record in reader.read_segment(id).unwrap() {
                let offset = record.offset.get();
                assert_eq!(expected.next(), Some(offset));
                let written = &fixture.written[usize::try_from(offset).unwrap()];
                assert_eq!(record.payload, written[..]);
            }
        }
        assert_eq!(expected.next(), None);
        assert_eq!(files(fs), before);
        reader.loss_report().clone()
    }

    /// Restarts a log in which the records `lost` are damaged, `new` of them since it was last opened.
    /// `is_refused` says whether some of those are in a finished segment.
    fn check_restart(
        fixture: &mut Fixture<InMemoryFs>,
        rng: &mut SplitMix64,
        lost: &[u64],
        new: &[u64],
        is_refused: bool,
    ) {
        let fs = fixture.log.filesystem().clone();
        let head = fixture.log.next_offset();
        let before = files(&fs);
        let expected = check_offline(fixture, lost);
        let mut setting = DamagedSegments::Refuse;
        if is_refused {
            let Err(StorageError::Damaged(range)) = open(&fs, setting) else {
                panic!("the damage must be refused");
            };
            assert!((range.from..range.to).all(|record| lost.contains(&record)));
            assert_eq!(files(&fs), before, "a refusal must not change anything");
            setting = DamagedSegments::Accept;
        }
        fixture.log = open(&fs, setting).unwrap();
        let report = fixture.log.loss_report();
        assert_eq!(*report, expected);
        if let Some(last) = new.last() {
            assert!(report.total_records_lost_estimate() >= new.len() as u64);
            assert!(report.total_records_lost_estimate() <= lost.len() as u64);
            assert!(fixture.log.loss_end().unwrap().get() > *last);
        } else {
            assert!(report.is_empty());
            assert_eq!(fixture.log.loss_end(), None);
        }
        assert_eq!(fixture.log.recovered_truncated_bytes(), 0);
        assert_eq!(fixture.log.next_offset(), head);
        assert_eq!(fixture.log.durable_record_count(), head.get());
        check_every_read(fixture, rng, lost);
    }

    /// Damages a finished segment in one of the ways that cost exactly the records in `lost`, or nothing.
    fn damage(fixture: &Fixture<InMemoryFs>, frame: &Frame, rng: &mut SplitMix64) -> Range<u64> {
        let mut below = |n: u64| rng.next_u64() % n;
        let file = fixture.log.filesystem().open(&frame.file).unwrap();
        let frames = fixture.frames();
        let last = frames.iter().rev().find(|f| f.file == frame.file).unwrap();
        match below(4) {
            // The end of the file is gone.
            0 => {
                let len = frame.bytes.end - frame.bytes.start;
                file.set_len(frame.bytes.start + below(len)).unwrap();
                frame.seq..last.seq + 1
            }
            // Only the footer is.
            1 => {
                file.set_len(last.bytes.end + below(32)).unwrap();
                0..0
            }
            2 => {
                file.write_all_at(&[0; 32], last.bytes.end).unwrap();
                0..0
            }
            _ => {
                let byte = below(frame.bytes.end - frame.bytes.start);
                fixture.flip(frame, byte, below(8));
                frame.seq..frame.seq + 1
            }
        }
    }

    #[test]
    fn damage_is_refused_or_given_up_once() {
        for seed in 0..100 {
            let rng = &mut SplitMix64::new(seed);
            let mut fixture = Fixture::new(InMemoryFs::new(), 200 + rng.next_u64() % 3_000);
            let mut lost = Vec::new();
            let mut hit = BTreeSet::new();
            for _ in 0..3 {
                // Opened with the larger limits, the log only starts a new segment when it is told to.
                for i in 0..30 + rng.next_u64() % 80 {
                    let len = rng.next_u64() % 150;
                    fixture.append(usize::try_from(len).unwrap());
                    if i % 20 == 0 {
                        fixture.log.seal_active_segment().unwrap();
                    }
                }
                fixture.log.sync().unwrap();
                let frames = fixture.frames();
                // It can still be empty.
                let active = segment_file_name(fixture.log.active_segment_id());
                let mut new = Vec::new();
                let mut in_active = 0;
                for _ in 0..rng.next_u64() % 4 {
                    let random = rng.next_u64() % frames.len() as u64;
                    let frame = &frames[usize::try_from(random).unwrap()];
                    if !hit.insert(frame.file.clone()) {
                        continue;
                    }
                    if frame.file == active {
                        // Nothing says that it was finished, so what is gone at its end was never there.
                        let len = frame.bytes.end - frame.bytes.start;
                        fixture.flip(frame, rng.next_u64() % len, rng.next_u64() % 8);
                        new.push(frame.seq);
                        in_active += 1;
                    } else {
                        new.extend(damage(&fixture, frame, rng));
                    }
                }
                new.sort_unstable();
                lost.extend(&new);
                lost.sort_unstable();
                let is_refused = new.len() > in_active;
                check_restart(&mut fixture, rng, &lost, &new, is_refused);
                // What it wrote down about the damage survives a power loss.
                fixture.log.filesystem().simulate_power_loss();
                check_restart(&mut fixture, rng, &lost, &[], false);
            }
        }
    }

    /// However much of the finished segments is damaged, every record is delivered or reported, and nothing is
    /// lost at the next restart that was not lost before.
    #[test]
    fn heavy_damage_is_refused_or_given_up_once() {
        for seed in 0..120 {
            let rng = &mut SplitMix64::new(seed);
            let mut below = |n: u64| rng.next_u64() % n;
            let mut fixture = Fixture::new(InMemoryFs::new(), 1_000 + below(5_000));
            for _ in 0..150 {
                let len = below(150);
                fixture.append(usize::try_from(len).unwrap());
            }
            fixture.log.sync().unwrap();
            let fs = fixture.log.filesystem().clone();
            let names = fs.list().unwrap();
            let names: Vec<_> = names.iter().filter(|n| n.starts_with("seg-")).collect();
            for _ in 0..=below(8) {
                let name = names[usize::try_from(below(names.len() as u64 - 1)).unwrap()];
                let file = fs.open(name).unwrap();
                let header = SEGMENT_HEADER_LEN as u64;
                let at = header + below(file.len().unwrap() + 1 - header);
                let len = usize::try_from((file.len().unwrap() - at).min(below(700))).unwrap();
                match below(8) {
                    0 => file.set_len(at).unwrap(),
                    1..=3 => file.write_all_at(&vec![0; len], at).unwrap(),
                    _ if len > 0 => {
                        let mut byte = [0];
                        file.read_exact_at(&mut byte, at).unwrap();
                        file.write_all_at(&[byte[0] ^ 1 << below(8)], at).unwrap();
                    }
                    _ => {}
                }
            }

            let before = files(&fs);
            let refused = match open(&fs, DamagedSegments::Refuse) {
                Ok(log) => {
                    assert!(log.loss_report().is_empty());
                    false
                }
                Err(StorageError::Damaged(_)) => {
                    assert_eq!(files(&fs), before);
                    true
                }
                Err(e) => panic!("seed {seed}: {e}"),
            };
            let offline = OfflineReader::open(fs.clone()).unwrap();
            fixture.log = open(&fs, DamagedSegments::Accept).unwrap();
            assert_eq!(fixture.log.loss_report(), offline.loss_report());
            let count = fixture.log.loss_report().total_records_lost_estimate();
            assert_eq!(refused, count > 0);
            let lost = fixture.drain(|log, from| records(log, from, 1_000, None));
            assert_eq!(lost.len() as u64, count);
            assert!(check_offline(&fixture, &lost).is_empty());
            check_every_read(&fixture, rng, &lost);

            fixture.log = open(&fs, DamagedSegments::Refuse).unwrap();
            assert!(fixture.log.loss_report().is_empty());
            check_every_read(&fixture, rng, &lost);
        }
    }

    /// The newest segment can also end in the middle of a record, and nothing says where it ended before. The log
    /// is only cut off where nothing certain comes behind the damage, and goes on from there.
    #[test]
    fn heavy_damage_in_the_newest_segment_costs_no_more_than_it_must() {
        let mut cut_off = 0;
        for seed in 0..200 {
            let rng = &mut SplitMix64::new(seed);
            let mut below = |n: u64| rng.next_u64() % n;
            let mut fixture = Fixture::new(InMemoryFs::new(), 1 << 20);
            for _ in 0..60 {
                let len = below(150);
                fixture.append(usize::try_from(len).unwrap());
            }
            fixture.log.sync().unwrap();
            let fs = fixture.log.filesystem().clone();
            let frames = fixture.frames();
            let last_bytes = &frames[59].bytes;
            let file = fs.open(&frames[0].file).unwrap();
            if below(2) == 0 {
                // Room for more records.
                file.set_len(last_bytes.end + below(5_000)).unwrap();
            }
            let before = file.snapshot();
            for _ in 0..=below(3) {
                let header = SEGMENT_HEADER_LEN as u64;
                let at = header + below(last_bytes.end - header);
                let len = usize::try_from((last_bytes.end - at).min(below(500))).unwrap();
                match below(8) {
                    0 => file.set_len(at.max(last_bytes.start)).unwrap(),
                    1..=3 => file.write_all_at(&vec![0; len], at).unwrap(),
                    _ => file
                        .write_all_at(&[before[usize::try_from(at).unwrap()] ^ 1], at)
                        .unwrap(),
                }
            }
            let after = file.snapshot();
            let last_bytes = usize::try_from(last_bytes.start).unwrap()
                ..usize::try_from(last_bytes.end).unwrap();
            let is_last_intact = after.get(last_bytes.clone()) == Some(&before[last_bytes]);

            let offline = OfflineReader::open(fs.clone()).unwrap();
            fixture.log = open(&fs, DamagedSegments::Refuse).unwrap();
            assert_eq!(fixture.log.loss_report(), offline.loss_report());
            let head = fixture.log.next_offset().get();
            assert_eq!(head, offline.durable_head().get());
            if head < 60 {
                assert!(!is_last_intact, "seed {seed}: cut off at {head}");
                cut_off += 1;
            }
            let end = frames.get(usize::try_from(head).unwrap());
            let end = end.map_or(after.len(), |frame| {
                usize::try_from(frame.bytes.start).unwrap()
            });
            let is_anything_left = after[end..].iter().any(|&byte| byte != 0);
            assert_eq!(
                fixture.log.recovered_truncated_bytes() > 0,
                is_anything_left
            );
            fixture.written.truncate(usize::try_from(head).unwrap());
            let lost = fixture.drain(|log, from| records(log, from, 1_000, None));
            for _ in 0..20 {
                fixture.append(10);
            }
            fixture.log.sync().unwrap();
            check_every_read(&fixture, rng, &lost);
            check_restart(&mut fixture, rng, &lost, &[], false);
        }
        assert!((20..100).contains(&cut_off), "{cut_off} of 200");
    }

    /// A log that means nothing without one of its records ends in front of it.
    #[test]
    fn a_log_that_is_cut_at_damage_loses_what_is_behind_it() {
        let mut fixture = Fixture::new(InMemoryFs::new(), 1 << 20);
        for _ in 0..30 {
            fixture.append(20);
        }
        fixture.log.sync().unwrap();
        let frames = fixture.frames();
        for damaged in [12, 20] {
            fixture.flip(&frames[damaged], 50, 0);
        }
        let fs = fixture.log.filesystem().clone();
        let offline = OfflineReader::open_as(fs.clone(), true).unwrap();
        let config = LogConfig {
            cut_at_damage: true,
            ..LogConfig::default()
        };
        fixture.log = Log::open(fs.clone(), ManualClock::new(), config).unwrap();
        let report = fixture.log.loss_report();
        assert_eq!(report, offline.loss_report());
        assert_eq!(report.events.len(), 1);
        assert_eq!(report.total_records_lost_estimate(), 18);
        assert_eq!(report.data_loss_bytes(), fixture.log.quarantined_bytes());
        assert_eq!(fixture.log.next_offset(), Offset::new(12));
        let file = fs.open(&frames[12].file).unwrap();
        assert_eq!(file.len().unwrap(), frames[12].bytes.start);

        fixture.written.truncate(12);
        fixture.append(7);
        fixture.log.sync().unwrap();
        check_restart(&mut fixture, &mut SplitMix64::new(1), &[], &[], false);
    }

    /// The segment with the damage is finished before the next one is there. A crash in between loses nothing.
    #[test]
    fn a_start_that_fails_behind_the_damage_can_be_repeated() {
        // The 13th byte of the footer is not zero. Zeros at the end would not be counted as written.
        for footer_bytes in [None, Some(0), Some(13)] {
            let mut fixture = Fixture::new(InMemoryFs::new(), 1 << 20);
            for _ in 0..30 {
                fixture.append(20);
            }
            fixture.log.sync().unwrap();
            let damaged = &fixture.frames()[12];
            fixture.flip(damaged, 50, 0);
            let damaged_bytes = damaged.bytes.end - damaged.bytes.start;
            let fs = fixture.log.filesystem().clone();
            let (faulty, control) = FaultFs::new(fs.clone());
            // The first new file is the copy of the damaged record, which is not needed for the start.
            if let Some(bytes) = footer_bytes {
                control.fail_create_new(1);
                control.arm_torn_write(bytes);
            } else {
                control.fail_create_new(2);
            }
            let config = LogConfig::default();
            Log::open(faulty, ManualClock::new(), config).unwrap_err();
            // Only a complete footer says that the record was given up already.
            let expected = match footer_bytes {
                None => {
                    fs.simulate_power_loss();
                    vec![]
                }
                Some(0) => vec![damaged_bytes],
                Some(bytes) => vec![damaged_bytes, bytes],
            };
            let log = open(&fs, DamagedSegments::Refuse).unwrap();
            let losses = log.loss_report().events.iter();
            let losses: Vec<_> = losses.map(|loss| loss.bytes_skipped).collect();
            assert_eq!(losses, expected, "{footer_bytes:?}");
            check_restart(&mut fixture, &mut SplitMix64::new(1), &[12], &[], false);
            assert_eq!(fixture.log.segment_count(), 2);
        }
    }

    /// A footer holds nothing that cannot be told from the records before it and the segment behind it.
    #[test]
    fn a_lost_footer_costs_nothing() {
        let mut fixture = Fixture::new(InMemoryFs::new(), 400);
        for _ in 0..30 {
            fixture.append(20);
        }
        fixture.log.sync().unwrap();
        let fs = fixture.log.filesystem().clone();
        let intact = segments(&fs);
        assert!(intact.len() > 5);
        for (i, (name, bytes)) in intact[..intact.len() - 1].iter().enumerate() {
            let file = fs.open(name).unwrap();
            let footer = bytes.len() as u64 - 32;
            match i % 3 {
                0 => file.set_len(footer).unwrap(),
                1 => file.write_all_at(&[0; 32], footer).unwrap(),
                // The file was never cut to its final length.
                _ => file.write_all_at(&[0; 5_000], footer).unwrap(),
            }
        }
        fixture.log = open(&fs, DamagedSegments::Refuse).unwrap();
        assert!(fixture.log.loss_report().is_empty());
        assert_eq!(segments(&fs), intact);
        check_every_read(&fixture, &mut SplitMix64::new(1), &[]);
    }

    /// A large message makes its segment longer than configured. It can be lost like any other, whether a crash cuts
    /// it off or the disk damages it, and that must not keep the log from starting.
    #[test]
    fn a_large_message_can_be_lost_from_a_small_segment() {
        let open = |fs: &InMemoryFs, damaged_segments| {
            let mut config = LogConfig::default().with_damaged_segments(damaged_segments);
            config.max_segment_bytes = 400;
            Log::open(fs.clone(), ManualClock::new(), config)
        };
        let written = |sizes: &[usize]| {
            let mut fixture = Fixture::new(InMemoryFs::new(), 400);
            for &len in sizes {
                fixture.append(len);
            }
            fixture.log.sync().unwrap();
            let fs = fixture.log.filesystem().clone();
            let large = fixture.frames().swap_remove(2);
            (fixture, fs, large)
        };
        let rng = &mut SplitMix64::new(1);

        for len in (1..5_000).step_by(70) {
            let (mut fixture, fs, large) = written(&[20, 20, 5_000]);
            let file = fs.open(&large.file).unwrap();
            file.set_len(large.bytes.start + len).unwrap();
            file.set_len(large.bytes.end + 1_000).unwrap();
            fixture.log = open(&fs, DamagedSegments::Refuse).unwrap();
            fixture.written.truncate(2);
            fixture.append(5_000);
            fixture.append(20);
            fixture.log.sync().unwrap();
            check_every_read(&fixture, rng, &[]);
        }

        let (mut fixture, fs, large) = written(&[20, 20, 5_000]);
        fixture.flip(&large, 100, 0);
        fixture.log = open(&fs, DamagedSegments::Refuse).unwrap();
        fixture.append(20);
        fixture.log.sync().unwrap();
        check_every_read(&fixture, rng, &[2]);

        let (mut fixture, fs, large) = written(&[20, 20, 5_000, 20]);
        fixture.flip(&large, 100, 0);
        let error = open(&fs, DamagedSegments::Refuse).unwrap_err();
        assert!(matches!(error, StorageError::Damaged(_)), "{error}");
        fixture.log = open(&fs, DamagedSegments::Accept).unwrap();
        check_every_read(&fixture, rng, &[2]);
    }

    /// The caps are there to stop at an amount of loss that nobody can have meant to accept.
    #[test]
    fn a_loss_above_the_caps_is_refused_all_the_same() {
        let mut fixture = Fixture::new(InMemoryFs::new(), 400);
        for _ in 0..6 {
            fixture.append(15 << 20);
        }
        fixture.log.sync().unwrap();
        let frames = fixture.frames();
        for frame in &frames[..5] {
            fixture.flip(frame, 50, 0);
        }
        let fs = fixture.log.filesystem().clone();
        let before = segments(&fs);
        let Err(error) = open(&fs, DamagedSegments::Accept) else {
            panic!("the loss must be refused");
        };
        assert!(
            matches!(error, StorageError::ExcessiveRecoveryLoss(_)),
            "{error}"
        );
        assert!(
            segments(&fs) == before,
            "a refusal must not change anything"
        );

        fixture.flip(&frames[0], 50, 0);
        open(&fs, DamagedSegments::Accept).unwrap();
    }

    /// The copies in `quarantine/` are for whoever wants to find out what happened, or save what is left.
    #[test]
    fn the_damaged_bytes_are_kept_for_later() {
        let mut fixture = Fixture::new(InMemoryFs::new(), 400);
        for _ in 0..30 {
            fixture.append(20);
        }
        fixture.log.sync().unwrap();
        let frame = &fixture.frames()[7];
        fixture.flip(frame, 50, 3);
        let fs = fixture.log.filesystem().clone();
        let file = fs.open(&frame.file).unwrap();
        let mut damaged = vec![0; usize::try_from(frame.bytes.end - frame.bytes.start).unwrap()];
        file.read_exact_at(&mut damaged, frame.bytes.start).unwrap();

        open(&fs, DamagedSegments::Refuse).unwrap_err();
        assert!(!fs.subdir_exists("quarantine").unwrap());
        let log = open(&fs, DamagedSegments::Accept).unwrap();
        assert_eq!(log.quarantined_bytes(), damaged.len() as u64);
        let kept = files(&fs.subdir("quarantine").unwrap());
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].1, damaged);
    }

    /// Compacted segments have a recovery of their own. Damage in the others next to them is handled the same way,
    /// and compaction leaves the damaged ones alone.
    #[test]
    fn damage_next_to_a_compacted_segment_is_given_up_once() {
        let mut fixture = compacted();
        for i in 0..60u64 {
            let payload = format!("later message {i}").into_bytes();
            let key = format!("key {}", i * i % 13);
            let record = Append {
                timestamp_ms: 100 + i,
                flags: RecordFlags::EMPTY,
                key: key.as_bytes(),
                headers: b"",
                payload: &payload,
            };
            fixture.log.append(&record).unwrap();
            fixture.written.push(payload);
        }
        fixture.log.sync().unwrap();
        let kept = drain(&fixture, 1_000, None).0;
        let offset = 70;
        let frames = fixture.frames();
        let frame = frames.iter().find(|frame| frame.seq == offset).unwrap();
        fixture.flip(frame, 50, 0);

        let fs = fixture.log.filesystem().clone();
        let before = files(&fs);
        let Err(StorageError::Damaged(range)) = open(&fs, DamagedSegments::Refuse) else {
            panic!("the damage must be refused");
        };
        assert_eq!((range.from, range.to), (offset, offset + 1));
        assert_eq!(files(&fs), before);

        for setting in [DamagedSegments::Accept, DamagedSegments::Refuse] {
            fixture.log = open(&fs, setting).unwrap();
            let (delivered, lost) = drain(&fixture, 1_000, None);
            assert_eq!(lost, [(offset, offset + 1)]);
            let rest = kept.iter().copied().filter(|&kept| kept != offset);
            assert_eq!(delivered, rest.collect::<Vec<_>>());
        }

        let compact = |_| {
            let outcome = fixture.log.maybe_compact(&CompactionConfig::enabled());
            outcome.unwrap().compacted_segment_id.is_some()
        };
        assert_eq!((0..20).map(compact).last(), Some(false));
        for _ in 0..2 {
            let (delivered, lost) = drain(&fixture, 1_000, None);
            assert_eq!(lost, [(offset, offset + 1)]);
            assert!(delivered.len() < kept.len() - 1, "nothing was compacted");
            assert!(delivered.iter().all(|offset| kept.contains(offset)));
            fixture.log = open(&fs, DamagedSegments::Refuse).unwrap();
        }
    }

    /// A replica cuts its log back to where it agrees with the new leader. Damage before that place does not
    /// stop it. In the segment that is written to next, though, nothing can be kept behind damage.
    #[test]
    fn a_log_with_damage_can_be_cut_back() {
        for target in 0..60 {
            let mut fixture = Fixture::new(InMemoryFs::new(), 600);
            for _ in 0..60 {
                fixture.append(20);
            }
            fixture.log.sync().unwrap();
            let frames = fixture.frames();
            for damaged in [10, 30] {
                fixture.flip(&frames[damaged], 5, 0);
            }
            let fs = fixture.log.filesystem().clone();
            fixture.log = open(&fs, DamagedSegments::Accept).unwrap();

            let outcome = fixture.log.truncate_to(Offset::new(target)).unwrap();
            let kept = usize::try_from(target).unwrap().saturating_sub(1);
            let in_the_way = [10, 30]
                .into_iter()
                .find(|&damaged| damaged <= kept && frames[damaged].file == frames[kept].file);
            let end = in_the_way.map_or(target, |damaged| damaged as u64);
            assert_eq!(outcome.truncated_to, end);
            assert_eq!(fixture.log.next_offset(), Offset::new(end));

            fixture.written.truncate(usize::try_from(end).unwrap());
            for _ in 0..50 {
                fixture.append(7);
            }
            fixture.log.sync().unwrap();
            let lost: Vec<u64> = [10, 30].into_iter().filter(|&n| n < end).collect();
            let rng = &mut SplitMix64::new(target);
            check_every_read(&fixture, rng, &lost);
            check_restart(&mut fixture, rng, &lost, &[], false);
        }
    }
}

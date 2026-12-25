// SPDX-License-Identifier: MIT OR Apache-2.0
//! Records that go bad on the disk while the log is open. A read returns the messages before a damaged
//! one and stops. The next one starts at the damage and reports which offsets are lost, and the one after
//! that goes on behind them. So every offset is either delivered as it was written or reported, exactly
//! once, whichever way the log is read.

use ironbus_core::clock::ManualClock;
use ironbus_core::codec;
use ironbus_core::format::SEGMENT_HEADER_LEN;
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::damage::DamagedRange;
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::log::{Append, Log, LogConfig};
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

/// Reads raw frames where it can and the rest as records, like a streaming fetch.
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
            match records(log, tail, max - out.len(), max_bytes) {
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

/// Checks that every way to read the log reports the same records as lost, now and when it is read again.
fn check_every_read<F: Filesystem + Clone>(
    fixture: &Fixture<F>,
    rng: &mut SplitMix64,
    lost: &[u64],
) {
    let mut below = |n: u64| usize::try_from(rng.next_u64() % n).unwrap();
    let plane = &fixture.log.read_plane().unwrap();
    for _ in 0..2 {
        assert_eq!(
            fixture.drain(|log, from| lock_free(plane, log, from, 1_000, None)),
            lost
        );
        assert_eq!(
            fixture.drain(|log, from| lock_free(plane, log, from, 1 + below(9), Some(below(900)))),
            lost
        );
        assert_eq!(fixture.drain(|log, from| records(log, from, 1, None)), lost);
        assert_eq!(
            fixture.drain(|log, from| records(log, from, 1_000, None)),
            lost
        );
        assert_eq!(fixture.drain(|log, from| raw(log, from, 1_000, None)), lost);
        assert_eq!(
            fixture.drain(|log, from| records(log, from, 1 + below(20), Some(below(900)))),
            lost
        );
        assert_eq!(
            fixture.drain(|log, from| raw(log, from, 1 + below(20), Some(below(900)))),
            lost
        );
    }
}

fn check_random_damage(seed: u64) {
    let mut rng = SplitMix64::new(seed);
    let mut below = |n: u64| rng.next_u64() % n;
    let mut fixture = Fixture::new(InMemoryFs::new(), 200 + below(3_000));
    for _ in 0..10 + below(80) {
        let len = below(150);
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
        check_random_damage(seed);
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
        let mut out = Vec::new();
        let mut whole = true;
        if let Some(run) = run {
            let bytes = run.read_bytes().unwrap();
            out = decode_run(&bytes, run.first_offset(), run.record_count());
            whole = out.len() as u64 == run.record_count();
        }
        if let (true, Some(tail)) = (whole, tail) {
            match records(log, tail, max - out.len(), max_bytes) {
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

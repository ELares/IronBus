// SPDX-License-Identifier: MIT OR Apache-2.0
//! Compaction, compared with a model that knows all messages that were ever published: whatever happens before, during and
//! after a pass, the log has the last message of each key, all messages without a key, and no deleted key comes back.

use ironbus_core::clock::ManualClock;
use ironbus_core::format::COMPACTION_META_LEN;
use ironbus_core::segment::{CompactionMeta, SegmentHeader};
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::check::{LogCheck, Step};
use ironbus_storage::compaction::{CompactionConfig, CompactionMode, CompactionOutcome};
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::limited::LimitedFs;
use ironbus_storage::log::{Append, DamagedSegments, Log, LogConfig, RetentionBounds};
use ironbus_storage::naming::{parse_segment_tindex_name, segment_file_name, segment_ids};
use ironbus_storage::segment::{OwnedRecord, StorageError};
use ironbus_storage::sim::{seeds, SplitMix64};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

mod compacted;

/// How long deletions stay.
const TTL_MS: u64 = 1_000;

/// When the clock starts.
const START_MS: u64 = 1_000_000;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Message {
    key: Vec<u8>,
    payload: Vec<u8>,
    timestamp_ms: u64,
}

/// A log, and all messages that were published to it, by their offsets.
struct Rig<F: Filesystem> {
    log: Log<F, Arc<ManualClock>>,
    clock: Arc<ManualClock>,
    published: Vec<Message>,
    /// How many of these are safe.
    synced: usize,
    /// The offsets of others that a power failure has taken, although the disk had written a later one.
    lost: HashSet<u64>,
    /// How [`Rig::act`] compacts the log.
    compaction: CompactionConfig,
}

/// Small segments, which take about ten of the messages of these tests.
fn small() -> LogConfig {
    LogConfig {
        max_segment_bytes: 700,
        ..LogConfig::default()
    }
}

/// Every new segment is a reason for a pass, and each call does one step of it.
fn eager() -> CompactionConfig {
    CompactionConfig {
        min_dirty_ratio_permille: 0,
        tombstone_ttl_ms: TTL_MS,
        mode: CompactionMode::InSteps,
        ..CompactionConfig::enabled()
    }
}

fn at_once() -> CompactionConfig {
    CompactionConfig {
        mode: CompactionMode::AtOnce,
        ..eager()
    }
}

impl<F: Filesystem> Rig<F> {
    fn open(fs: F, config: LogConfig) -> Result<Rig<F>, StorageError> {
        let clock = Arc::new(ManualClock::at_unix_millis(START_MS));
        Ok(Rig {
            log: Log::open(fs, Arc::clone(&clock), config)?,
            clock,
            published: Vec::new(),
            synced: 0,
            lost: HashSet::new(),
            compaction: eager(),
        })
    }

    fn restart(self, config: LogConfig) -> Result<Rig<F>, StorageError> {
        let Rig {
            log,
            clock,
            mut published,
            synced,
            lost,
            compaction,
        } = self;
        let log = Log::open(log.into_filesystem(), Arc::clone(&clock), config)?;
        let end = usize::try_from(log.next_offset().get()).unwrap();
        assert!(end >= synced, "{end} of {synced}");
        published.truncate(end);
        Ok(Rig {
            log,
            clock,
            synced: published.len(),
            published,
            lost,
            compaction,
        })
    }

    fn publish(&mut self, key: &[u8], payload: &[u8]) -> Result<(), StorageError> {
        let message = Message {
            key: key.to_vec(),
            payload: payload.to_vec(),
            timestamp_ms: self.log.now_unix_millis(),
        };
        self.published.push(message);
        let offset = self.log.append(&Append {
            timestamp_ms: self.log.now_unix_millis(),
            flags: RecordFlags::EMPTY,
            key,
            headers: b"",
            payload,
        });
        if offset.is_err() {
            self.published.pop();
        }
        assert_eq!(offset?.get() + 1, self.published.len() as u64);
        Ok(())
    }

    fn sync(&mut self) -> Result<(), StorageError> {
        self.log.sync()?;
        self.synced = self.published.len();
        Ok(())
    }

    /// Publishes `count` messages with the keys `key-0` to `key-<keys - 1>` in turn.
    fn publish_many(&mut self, count: usize, keys: usize) {
        for i in 0..count {
            let payload = format!("content {:04}", self.published.len());
            self.publish(format!("key-{}", i % keys).as_bytes(), payload.as_bytes())
                .unwrap();
        }
        self.sync().unwrap();
    }

    /// Publishes `count` messages with a key of their own each. A pass that only looks at the keys of these finds nothing that
    /// can go before them.
    fn publish_unique(&mut self, count: usize) {
        for _ in 0..count {
            let key = format!("unique-{}", self.published.len());
            self.publish(key.as_bytes(), b"content").unwrap();
        }
        self.sync().unwrap();
    }

    /// One call of the housekeeping. Returns whether a pass is going on after it.
    fn keep_house(
        &mut self,
        bounds: RetentionBounds,
        compaction: &CompactionConfig,
    ) -> Result<bool, StorageError> {
        let done = self.log.housekeep(bounds, u64::MAX, compaction);
        match done.failed {
            None => Ok(done.is_busy),
            Some((_, error)) => Err(error),
        }
    }

    /// Finishes the segment that is being written, and compacts the log until there is nothing left to do.
    fn compact_all(&mut self, config: &CompactionConfig) {
        self.log.seal_active_segment().unwrap();
        // How many passes that takes depends on how many keys one can remember.
        let mut unchanged = 0;
        for _ in 0..1_000 {
            let outcome = self.log.maybe_compact(config).unwrap();
            unchanged += 1;
            if outcome.compacted_segment_id.is_some() {
                unchanged = 0;
            } else if unchanged == 50 {
                return;
            }
        }
        panic!("the compaction does not come to an end");
    }

    fn read(&self) -> Vec<OwnedRecord> {
        let mut records = Vec::new();
        let mut next = self.log.earliest_offset();
        while next < self.log.flushed_offset() {
            let more = match self.log.read_range(next, 7, None) {
                // The one at `next` can be gone. Then the damage begins later.
                Err(StorageError::Damaged(range)) if self.lost.contains(&range.from) => {
                    next = Offset::new(range.to);
                    continue;
                }
                more => more.unwrap(),
            };
            let Some(last) = more.last() else {
                break;
            };
            next = Offset::new(last.offset.get() + 1);
            records.extend(more);
        }
        records
    }

    /// Makes sure that the log has what it has to have, and nothing else. Returns it.
    fn check(&self, context: &str) -> Vec<OwnedRecord> {
        let end = self.log.flushed_offset().get();
        assert!(end >= self.synced as u64, "{context}: {end}");
        let published = &self.published[..usize::try_from(end).unwrap()];
        let records = self.read();
        let mut found: HashMap<&[u8], u64> = HashMap::new();
        let mut last_offset = None;
        for record in &records {
            let offset = record.offset.get();
            assert!(Some(offset) > last_offset, "{context}: {offset}");
            last_offset = Some(offset);
            let message = &published[usize::try_from(offset).unwrap()];
            assert_eq!(record.key, message.key, "{context}: {offset}");
            assert_eq!(record.payload, message.payload, "{context}: {offset}");
            assert_eq!(record.timestamp_ms, message.timestamp_ms, "{context}");
            found.insert(&message.key, offset);
        }
        let earliest = self.log.earliest_offset().get();
        let kept = (0..)
            .zip(published)
            .filter(|(offset, _)| *offset >= earliest && !self.lost.contains(offset));
        let last: HashMap<&[u8], (u64, &Message)> = kept
            .clone()
            .map(|(offset, message)| (&message.key[..], (offset, message)))
            .collect();
        for (key, (offset, message)) in last {
            if key.is_empty() {
                continue;
            }
            let is_over = message.payload.is_empty()
                && message.timestamp_ms + TTL_MS < self.log.now_unix_millis();
            let found = found.get(key).copied();
            assert!(
                found == Some(offset) || (is_over && found.is_none()),
                "{context}: the last message with the key {key:?} is {offset}, but the log has {found:?}"
            );
        }
        let without_key =
            |offset: &u64| published[usize::try_from(*offset).unwrap()].key.is_empty();
        let expected = kept.map(|(offset, _)| offset).filter(without_key);
        let found = records.iter().map(|record| record.offset.get());
        assert!(expected.eq(found.filter(without_key)), "{context}");
        records
    }

    /// Makes sure that no message is left that another one supersedes. Only a segment with damage stays as it is.
    fn check_clean(&self, context: &str) {
        let records = self.check(context);
        if !self.lost.is_empty() {
            return;
        }
        let mut offsets = HashMap::new();
        for record in records.iter().filter(|record| !record.key.is_empty()) {
            let older = offsets.insert(record.key.clone(), record.offset);
            assert_eq!(older, None, "{context}: {:?}", record.key);
        }
    }

    /// Does something that a broker could do.
    fn act(&mut self, random: &mut SplitMix64) -> Result<(), StorageError> {
        let mut below = |n: u64| random.next_u64() % n;
        let compaction = self.compaction;
        match below(16) {
            0..=5 => {
                for _ in 0..=below(4) {
                    let key = match below(12) {
                        0 => String::new(),
                        n => format!("key-{n}"),
                    };
                    let is_deletion = !key.is_empty() && below(4) == 0;
                    let len = if below(20) == 0 { 400 } else { below(30) + 1 };
                    let len = if is_deletion { 0 } else { len };
                    let payload: Vec<u8> = (0..len).map(|_| below(256).to_le_bytes()[0]).collect();
                    self.publish(key.as_bytes(), &payload)?;
                }
                self.sync()
            }
            6 => self.log.seal_active_segment(),
            7 => {
                self.clock.advance_millis(below(TTL_MS));
                Ok(())
            }
            8 => self.log.reap_oldest_forced().map(|_| ()),
            9 => {
                let bounds = RetentionBounds {
                    max_messages: 20 + below(60),
                    ..RetentionBounds::default()
                };
                self.keep_house(bounds, &compaction).map(|_| ())
            }
            _ => self
                .keep_house(RetentionBounds::default(), &compaction)
                .map(|_| ()),
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn a_log_is_always_as_good_as_one_without_compaction() {
    let mut compacted = 0;
    for seed in seeds(0..60) {
        let mut random = SplitMix64::new(seed);
        // Few keys at a time, or few segments.
        let config = CompactionConfig {
            max_keys: [3, 5, 1_000][usize::try_from(seed % 3).unwrap()],
            max_source_segments: [1, 2, 8][usize::try_from(seed / 3 % 3).unwrap()],
            ..at_once()
        };
        let mut rig = Rig::open(InMemoryFs::new(), small()).unwrap();
        rig.compaction = CompactionConfig {
            mode: CompactionMode::InSteps,
            ..config
        };
        for step in 0..400 {
            let context = format!("seed {seed}, step {step}");
            match random.next_u64() % 40 {
                0 => rig = rig.restart(small()).unwrap(),
                1 => compacted += rig.log.maybe_compact(&config).unwrap().dropped,
                _ => rig.act(&mut random).unwrap(),
            }
            rig.check(&context);
        }
        rig.publish(b"", b"the end").unwrap();
        rig.sync().unwrap();
        rig.compact_all(&config);
        rig.check_clean(&format!("seed {seed}, end"));
    }
    assert!(compacted > 500, "{compacted}");
}

/// The same with a disk that is full most of the time. Then a message can be refused, but none that was accepted is lost.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn a_full_disk_costs_no_message() {
    let (mut refused, mut compacted) = (0, 0);
    for seed in seeds(200..260) {
        let mut random = SplitMix64::new(seed);
        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 100_000);
        let config = LogConfig {
            min_free_bytes: Some(400),
            ..small()
        };
        let mut rig = Rig::open(fs, config).unwrap();
        for step in 0..400 {
            let context = format!("seed {seed}, step {step}");
            match random.next_u64() % 40 {
                0 => rig = rig.restart(config).unwrap(),
                1..=4 => disk.set_free(random.next_u64() % 2_000),
                5 => disk.set_free(100_000),
                6..=7 => {
                    let outcome = rig.log.maybe_compact(&at_once());
                    compacted += outcome.map_or(0, |outcome| outcome.dropped);
                }
                _ => match rig.act(&mut random) {
                    Err(StorageError::DiskFull(_)) => refused += 1,
                    result => result.unwrap(),
                },
            }
            rig.check(&context);
        }
        disk.set_free(100_000);
        rig.publish(b"", b"the end").unwrap();
        rig.sync().unwrap();
        rig.compact_all(&at_once());
        rig.check_clean(&format!("seed {seed}, end"));
    }
    assert!(refused > 100 && compacted > 1_000, "{refused}, {compacted}");
}

/// Does the same things as another run with this seed until something fails.
fn run(fs: FaultFs<InMemoryFs>, seed: u64) -> (Option<Rig<FaultFs<InMemoryFs>>>, bool) {
    let mut random = SplitMix64::new(seed);
    let Ok(mut rig) = Rig::open(fs, small()) else {
        return (None, false);
    };
    for _ in 0..150 {
        if rig.act(&mut random).is_err() {
            return (Some(rig), false);
        }
    }
    (Some(rig), true)
}

/// Lets a broker be killed, or the computer lose its power, after each single change of a file or the directory.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn no_crash_costs_a_message() {
    let (mut was_lost, mut was_compacted) = (0, 0);
    for seed in seeds(100..103) {
        for changes in 1.. {
            assert!(changes < 5_000);
            let disk = InMemoryFs::new();
            let (fs, control) = FaultFs::new(disk.clone());
            control.stop_after(changes);
            let (rig, is_complete) = run(fs, seed);
            let Some(rig) = rig else {
                continue;
            };
            if changes % 2 == 0 {
                disk.simulate_power_loss_with(changes * 0x9E37_79B9);
            }
            let log = Log::open(disk, Arc::clone(&rig.clock), small()).unwrap();
            let damaged = log.damaged().into_iter();
            let lost: HashSet<_> = damaged.flat_map(|range| range.from..range.to).collect();
            let mut after = Rig {
                log,
                clock: rig.clock,
                published: rig.published,
                synced: rig.synced,
                lost,
                compaction: rig.compaction,
            };
            let context = format!("seed {seed}, {changes} changes");
            let is_safe = |offset: &u64| *offset < rig.synced as u64;
            assert!(
                !after.lost.iter().any(is_safe),
                "{context}: {:?}",
                after.lost
            );
            was_lost += after.lost.len();
            after.check(&context);
            let ends = after.log.flushed_offset().get();
            after.published.truncate(usize::try_from(ends).unwrap());
            // What is left of the interrupted pass does no harm later.
            after.publish(b"", b"the end").unwrap();
            after.sync().unwrap();
            after.compact_all(&at_once());
            after.check_clean(&context);
            let after = after.restart(small()).unwrap();
            after.check_clean(&context);
            was_compacted += usize::from(after.log.segment_count() < 5);
            if is_complete {
                break;
            }
        }
    }
    println!("{was_lost} messages were lost before they were synced, {was_compacted} compacted");
    assert!(was_compacted > 300, "{was_compacted}");
    assert!(was_lost > 3, "{was_lost}");
}

/// The files of a log.
fn len_of_segments(fs: &InMemoryFs) -> u64 {
    let ids = segment_ids(fs).unwrap();
    let len = |id| fs.open(&segment_file_name(id)).unwrap().len().unwrap();
    ids.into_iter().map(len).sum()
}

#[test]
fn nothing_happens_unless_it_is_turned_on() {
    let mut rig = Rig::open(InMemoryFs::new(), small()).unwrap();
    rig.publish_many(50, 2);
    let outcome = rig.log.maybe_compact(&CompactionConfig::default());
    assert_eq!(outcome.unwrap().compacted_segment_id, None);
    assert_eq!(rig.check("").len(), 50);
}

/// The log takes no more space than its keys need, however long it is in use. What a pass has kept can go with the next one.
#[test]
fn a_compacted_log_does_not_grow() {
    let disk = InMemoryFs::new();
    let mut rig = Rig::open(disk.clone(), small()).unwrap();
    for round in 0..40 {
        rig.publish_many(30, 20);
        rig.log
            .maybe_compact(&CompactionConfig {
                min_dirty_ratio_permille: 500,
                ..at_once()
            })
            .unwrap();
        let context = format!("round {round}");
        rig.check(&context);
        let len = len_of_segments(&disk);
        assert!(len < 8 * 700, "{context}: {len}");
    }
}

/// The segments that a pass replaces take the indexes for the search by time with them.
#[test]
fn a_pass_leaves_no_time_index_behind() {
    let fs = InMemoryFs::new();
    let mut rig = Rig::open(fs.clone(), small()).unwrap();
    for number in 0..100 {
        rig.clock.advance_millis(1);
        rig.publish(&[number % 3], b"content").unwrap();
    }
    rig.sync().unwrap();
    let indexes = || {
        let names = fs.list().unwrap();
        let ids = names.iter().map(|name| parse_segment_tindex_name(name));
        ids.flatten().collect::<Vec<_>>()
    };
    // Each search needs the index of the segment that has this time.
    for message in &rig.published {
        let time = message.timestamp_ms;
        rig.log.resolve_time_offset(time, true).unwrap();
    }
    let mut finished = segment_ids(&fs).unwrap();
    finished.pop();
    assert!(finished.len() > 5);
    assert_eq!(indexes(), finished);
    rig.compact_all(&at_once());
    assert!(segment_ids(&fs).unwrap().len() < 4);
    assert_eq!(indexes(), []);
}

/// A pass is due when half of the finished segments is new, or anything is if there is no space.
#[test]
fn a_pass_waits_until_it_is_worth_it() {
    let config = CompactionConfig {
        min_dirty_ratio_permille: 500,
        ..at_once()
    };
    let mut rig = Rig::open(InMemoryFs::new(), small()).unwrap();
    // All of these stay.
    rig.publish_many(100, 100);
    rig.log.maybe_compact(&config).unwrap();
    let finished = rig.log.segment_count() - 1;
    let mut new = 0;
    while rig.log.maybe_compact(&config).unwrap().dropped == 0 {
        rig.publish_many(1, 1);
        new = rig.log.segment_count() - 1 - finished;
        assert!(new <= finished + 1);
    }
    assert!(
        (finished - 1..=finished + 1).contains(&new),
        "{new} of {finished}"
    );

    let limited = LogConfig {
        max_total_bytes: 14 * 700,
        ..small()
    };
    let mut rig = Rig::open(InMemoryFs::new(), limited).unwrap();
    rig.publish_many(100, 100);
    while !rig.log.is_at_capacity() {
        assert_eq!(rig.log.maybe_compact(&config).unwrap().dropped, 0);
        rig.publish_many(1, 1);
    }
    // If the oldest messages make room for new ones, that is no reason.
    let patient = CompactionConfig {
        when_full: false,
        ..config
    };
    assert_eq!(rig.log.maybe_compact(&patient).unwrap().dropped, 0);
    assert!(rig.log.maybe_compact(&config).unwrap().dropped > 0);
    assert!(!rig.log.is_at_capacity());
    rig.check("");

    // The same goes for a disk without space.
    let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 100_000);
    let careful = LogConfig {
        min_free_bytes: Some(4_000),
        ..small()
    };
    let mut rig = Rig::open(fs, careful).unwrap();
    rig.publish_many(100, 100);
    rig.log.maybe_compact(&config).unwrap();
    rig.publish_many(30, 1);
    assert_eq!(rig.log.maybe_compact(&config).unwrap().dropped, 0);
    disk.set_free(3_500);
    let refused = (0..50).find_map(|_| rig.publish(b"key-0", b"content").err());
    assert!(matches!(refused, Some(StorageError::DiskFull(_))));
    assert_eq!(rig.log.maybe_compact(&patient).unwrap().dropped, 0);
    assert!(rig.log.maybe_compact(&config).unwrap().dropped > 0);
    rig.sync().unwrap();
    rig.check("");
}

/// If the limit for messages of a certain age is on, no message stays much longer because it is in one segment with newer
/// ones. Still, small segments are put together.
#[test]
fn old_messages_can_go_although_they_are_compacted() {
    let bounds = RetentionBounds {
        max_age_ms: 80_000,
        ..RetentionBounds::default()
    };
    let mut rig = Rig::open(InMemoryFs::new(), small()).unwrap();
    for i in 0..100 {
        rig.publish(b"", b"content").unwrap();
        // The one before it can go, so its segment is written again each time.
        rig.publish(b"key", b"content").unwrap();
        rig.sync().unwrap();
        rig.log.seal_active_segment().unwrap();
        rig.clock.advance_millis(5_000);
        rig.keep_house(bounds, &at_once()).unwrap();
        let left = rig.check("");
        let age = rig.log.now_unix_millis() - left[0].timestamp_ms;
        assert!(age <= 80_000 + 10_000 + 5_000, "{i}: {age}");
    }
    let (left, segments) = (rig.read().len(), rig.log.segment_count());
    assert!(left >= 16 && segments < 12, "{left} in {segments}");
}

/// Once the log does not take messages any more, a pass that is going on ends. In a broker, it would keep all others waiting.
#[test]
fn a_pass_ends_when_the_log_stops() {
    let disk = InMemoryFs::new();
    let mut rig = Rig::open(disk.clone(), small()).unwrap();
    rig.publish_many(60, 6);
    let bounds = RetentionBounds::default();
    for _ in 0..4 {
        assert!(rig.keep_house(bounds, &eager()).unwrap());
    }
    rig.log.freeze_after_external_failure("a sync", &"broken");
    let done = rig.log.housekeep(bounds, u64::MAX, &eager());
    assert!(!done.is_busy);
    assert_eq!(rig.check("").len(), 60);
}

/// If compaction is turned off, the pass that is going on ends, and what it has written so far goes.
#[test]
fn a_pass_ends_when_compaction_is_turned_off() {
    let bounds = RetentionBounds::default();
    let mut unfinished = 0;
    for steps in 1..50 {
        let disk = InMemoryFs::new();
        let mut rig = Rig::open(disk.clone(), small()).unwrap();
        rig.publish_many(60, 6);
        let mut is_busy = true;
        for _ in 0..steps {
            is_busy = is_busy && rig.keep_house(bounds, &eager()).unwrap();
        }
        if !is_busy {
            assert!(unfinished > 0);
            return;
        }
        let is_whole =
            |rig: &Rig<InMemoryFs>| segment_ids(&disk).unwrap().len() == rig.log.segment_count();
        unfinished += u32::from(!is_whole(&rig));
        let off = CompactionConfig::default();
        assert!(!rig.keep_house(bounds, &off).unwrap());
        rig.keep_house(bounds, &off).unwrap();
        rig.check("");
        assert!(is_whole(&rig), "{steps}");
    }
    panic!("a pass has too many steps");
}

#[test]
fn a_pass_goes_on_after_a_pause() {
    let steps = |pause_at: Option<usize>| {
        let mut rig = Rig::open(InMemoryFs::new(), small()).unwrap();
        rig.publish_many(100, 3);
        for step in 0..1_000 {
            if pause_at == Some(step) {
                let paused = CompactionConfig {
                    is_paused: true,
                    ..eager()
                };
                let before = rig.log.filesystem().bytes_written();
                for _ in 0..20 {
                    let nothing = CompactionOutcome::default();
                    assert_eq!(rig.log.maybe_compact(&paused).unwrap(), nothing);
                }
                assert_eq!(rig.log.filesystem().bytes_written(), before);
            }
            let outcome = rig.log.maybe_compact(&eager()).unwrap();
            if outcome.dropped > 0 {
                rig.check("");
                return step;
            }
        }
        panic!("the pass has no end");
    };
    let all = steps(None);
    assert!(all > 5, "{all}");
    for pause_at in 0..=all {
        assert_eq!(steps(Some(pause_at)), all, "{pause_at}");
    }
}

/// As older versions did not compact a segment twice, their logs can have messages in compacted segments that later ones
/// supersede, and deletions that could not go because of them.
#[test]
fn what_older_versions_have_left_goes_too() {
    let disk = InMemoryFs::new();
    let mut rig = Rig::open(disk.clone(), small()).unwrap();
    rig.publish(b"deleted", b"content").unwrap();
    rig.publish_many(40, 3);
    rig.publish(b"deleted", b"").unwrap();
    rig.publish_many(40, 3);
    let active = rig.log.active_segment_id();
    let published = rig.published;
    drop(rig.log);
    let ids: Vec<u64> = (0..active).collect();
    let (first, second) = ids.split_at(ids.len() / 2);
    for (sources, new) in [(first, active + 1), (second, active + 2)] {
        compacted::compact(&disk, sources, new, 0);
        for &id in sources {
            disk.remove(&segment_file_name(id)).unwrap();
        }
    }
    let mut rig = Rig {
        published,
        ..Rig::open(disk, small()).unwrap()
    };
    let has_deleted = |rig: &Rig<InMemoryFs>| {
        let records = rig.check("");
        records.iter().filter(|r| r.key == "deleted").count()
    };
    assert_eq!(has_deleted(&rig), 2);
    rig.clock.advance_millis(TTL_MS + 1);
    rig.compact_all(&at_once());
    rig.check_clean("");
    assert_eq!(has_deleted(&rig), 0);
}

/// Damaged segments stay as they are, but the others are compacted. Deletions after the damaged one stay, too, because it can
/// have older messages with the same keys.
#[test]
fn the_segments_around_a_damaged_one_are_compacted() {
    let disk = InMemoryFs::new();
    let mut rig = Rig::open(disk.clone(), small()).unwrap();
    rig.publish_many(70, 5);
    rig.publish(b"key-3", b"").unwrap();
    rig.publish_many(2, 2);
    rig.sync().unwrap();
    let damaged = 25;
    let segment = segment_ids(&disk).unwrap()[2];
    let file = disk.open(&segment_file_name(segment)).unwrap();
    let bytes = file.snapshot();
    let content = b"content 0025";
    let at = bytes
        .windows(content.len())
        .position(|bytes| bytes == content)
        .unwrap();
    file.write_all_at(b"C", at as u64).unwrap();

    let accept = small().with_damaged_segments(DamagedSegments::Accept);
    let mut rig = rig.restart(accept).unwrap();
    rig.clock.advance_millis(TTL_MS + 1);
    let is_damaged = |rig: &Rig<InMemoryFs>| {
        let read = rig.log.read_range(Offset::new(damaged), 1, None);
        matches!(read, Err(StorageError::Damaged(range)) if range.from == damaged)
    };
    let offsets = |rig: &Rig<InMemoryFs>| {
        let mut offsets = Vec::new();
        for offset in 0..rig.log.next_offset().get() {
            let read = rig.log.read_range(Offset::new(offset), 1, None);
            offsets.extend(read.iter().flatten().map(|record| record.offset.get()));
        }
        offsets.dedup();
        offsets
    };
    // The second round is a restart that does not know of the damage yet.
    for round in 0..2 {
        rig.log.seal_active_segment().unwrap();
        rig.log.maybe_compact(&at_once()).unwrap();
        let left = offsets(&rig);
        assert!(is_damaged(&rig));
        assert!(segment_ids(&disk).unwrap().contains(&segment));
        // One message is left of the segments before it, and all of its own.
        assert!(left.len() < 25, "{left:?}");
        assert!(left.contains(&70), "the deletion: {left:?}");
        assert!(left.contains(&(damaged - 1)) && left.contains(&(damaged + 1)));
        rig.publish_many(20, 2);
        rig = rig.restart(accept).unwrap();
        assert_eq!(rig.published.len(), 73 + 20 * (round + 1));
    }

    // When it is gone, so are its older messages, and the deletion can go.
    while rig.log.earliest_offset().get() <= damaged {
        rig.log.reap_oldest_forced().unwrap();
    }
    rig.compact_all(&at_once());
    rig.check_clean("");
    assert!(!offsets(&rig).contains(&70));
}

/// A disk can return wrong bytes for a while. The segment that was left out because of that can still have older messages of
/// keys that are deleted later, and nobody has compared it with the others.
#[test]
fn deletions_stay_after_a_segment_that_was_left_out() {
    let disk = InMemoryFs::new();
    let mut rig = Rig::open(disk.clone(), small()).unwrap();
    rig.publish(b"deleted", b"content").unwrap();
    rig.publish_many(40, 5);
    let file = disk.open(&segment_file_name(0)).unwrap();
    let whole = file.snapshot();
    file.write_all_at(&[whole[200] ^ 1], 200).unwrap();
    rig.publish(b"deleted", b"").unwrap();
    rig.publish_many(40, 5);
    assert!(rig.log.maybe_compact(&at_once()).unwrap().dropped > 0);
    assert!(segment_ids(&disk).unwrap().contains(&0));

    file.write_all_at(&whole, 0).unwrap();
    let mut rig = rig.restart(small()).unwrap();
    rig.clock.advance_millis(TTL_MS + 1);
    for round in 0..5 {
        rig.publish_many(20, 5);
        rig.log.maybe_compact(&at_once()).unwrap();
        rig.check(&format!("{round}"));
    }
}

/// What is saved about earlier passes only counts for the messages that were there then. An older version, which does not know
/// this file, can have cut off the end of the log.
#[test]
fn what_is_saved_does_not_count_for_other_messages() {
    let longer = InMemoryFs::new();
    let mut rig = Rig::open(longer.clone(), small()).unwrap();
    rig.publish_many(100, 5);
    rig.compact_all(&at_once());

    let disk = InMemoryFs::new();
    let mut rig = Rig::open(disk.clone(), small()).unwrap();
    rig.publish_many(20, 5);
    let name = "compacted.ckpt";
    let saved = longer.open(name).unwrap().snapshot();
    let file = disk.create_new(name).unwrap();
    file.write_all_at(&saved, 0).unwrap();
    let mut rig = rig.restart(small()).unwrap();
    rig.publish_many(79, 5);
    rig.publish_unique(30);
    let mut rig = rig.restart(small()).unwrap();
    rig.compact_all(&at_once());
    rig.check_clean("");
}

/// If the new messages have more keys than a pass can remember, the next ones go on.
#[test]
fn more_keys_than_fit_into_memory_take_more_passes() {
    let config = CompactionConfig {
        max_keys: 7,
        ..at_once()
    };
    let mut rig = Rig::open(InMemoryFs::new(), small()).unwrap();
    rig.publish_many(100, 40);
    rig.log.seal_active_segment().unwrap();
    let mut passes = 0;
    loop {
        let before = rig.check("").len();
        rig.log.maybe_compact(&config).unwrap();
        let after = rig.check("").len();
        passes += 1;
        assert!(passes < 50);
        if after == 40 {
            break;
        }
        assert!(after <= before);
    }
    assert!(passes > 5, "{passes}");
}

/// Such a pass does not know the keys of the last messages in a segment that it looks at. So it does not know either whether
/// there is anything left that a deletion among them has to delete.
#[test]
fn a_deletion_stays_if_its_key_was_not_read() {
    let config = CompactionConfig {
        max_keys: 2,
        ..at_once()
    };
    let mut rig = Rig::open(InMemoryFs::new(), small()).unwrap();
    for key in [b"a", b"b", b"c"] {
        rig.publish(key, b"content").unwrap();
    }
    rig.publish(b"a", b"").unwrap();
    rig.publish_many(20, 20);
    rig.log.seal_active_segment().unwrap();
    rig.clock.advance_millis(TTL_MS + 1);
    for pass in 0..20 {
        rig.log.maybe_compact(&config).unwrap();
        rig.check(&format!("{pass}"));
    }
    rig.check_clean("");
}

/// While a pass goes on, messages are published, and the oldest ones are deleted.
#[test]
fn a_pass_goes_on_when_its_segments_are_deleted() {
    // After each number of steps
    for steps in 0..40 {
        let mut rig = Rig::open(InMemoryFs::new(), small()).unwrap();
        rig.publish_many(100, 6);
        let mut is_busy = false;
        for _ in 0..steps {
            let bounds = RetentionBounds::default();
            is_busy = rig.keep_house(bounds, &eager()).unwrap();
        }
        let context = format!("{steps} steps");
        // The limit for all logs of a tenant is reached.
        let bounds = RetentionBounds {
            max_messages: rig.log.durable_record_count() - 1,
            ..RetentionBounds::default()
        };
        let done = rig.log.reap_with_active(bounds, u64::MAX);
        assert!(done.failed.is_none(), "{context}: {done:?}");
        assert_eq!(done.reaped.segments_reaped, 1, "{context}");
        assert_eq!(done.is_busy, is_busy, "{context}");
        for _ in 0..3 {
            rig.log.reap_oldest_forced().unwrap();
            rig.publish_many(4, 2);
            rig.check(&context);
        }
        for _ in 0..200 {
            rig.keep_house(RetentionBounds::default(), &eager())
                .unwrap();
            rig.check(&context);
        }
        rig.compact_all(&at_once());
        rig.check_clean(&context);
    }
}

/// The end of a log is cut off when a broker of a cluster has messages that the others do not. A pass that is going on must not
/// bring them back, and others with the same offsets count as new.
#[test]
fn what_is_cut_off_does_not_come_back() {
    let mut cuts = 0;
    for steps in 0..30 {
        let mut rig = Rig::open(InMemoryFs::new(), small()).unwrap();
        rig.publish_many(35, 10);
        // No message in front of the cut has one of these keys.
        for i in 0..25 {
            rig.publish(format!("other-{}", i % 5).as_bytes(), b"before the cut")
                .unwrap();
        }
        rig.sync().unwrap();
        for _ in 0..steps {
            rig.keep_house(RetentionBounds::default(), &eager())
                .unwrap();
        }
        let context = format!("{steps} steps");
        match rig.log.truncate_to(Offset::new(35)) {
            Err(StorageError::TruncateOutOfRange { .. }) => continue,
            result => result.unwrap(),
        };
        cuts += 1;
        rig.published.truncate(35);
        rig.synced = 35;
        rig.check(&context);
        // The same offsets, but other messages.
        rig.publish_many(20, 10);
        rig.publish(b"", b"the end").unwrap();
        rig.sync().unwrap();
        let mut rig = rig.restart(small()).unwrap();
        rig.compact_all(&at_once());
        rig.check_clean(&context);
    }
    assert!(cuts > 5, "{cuts}");

    // Now a pass has been over all of what is cut off. The segments before the cut stay as they are, because nothing goes there.
    let cut = 38;
    let mut rig = Rig::open(InMemoryFs::new(), small()).unwrap();
    rig.publish_many(cut, cut);
    rig.log.seal_active_segment().unwrap();
    for i in 0..65 {
        rig.publish(format!("other-{}", i % 5).as_bytes(), b"content")
            .unwrap();
    }
    rig.sync().unwrap();
    assert!(rig.log.maybe_compact(&at_once()).unwrap().dropped > 0);
    rig.log.truncate_to(Offset::new(cut as u64)).unwrap();
    rig.published.truncate(cut);
    rig.synced = cut;
    rig.publish_many(50, 10);
    rig.publish_unique(30);
    rig.compact_all(&at_once());
    rig.check_clean("after a pass");
}

/// If there is no space for a new segment, the pass leaves the old ones as they are, and a later one makes up for it.
#[test]
fn without_space_the_segments_stay() {
    let bytes = 100_000;
    let (fs, disk) = LimitedFs::new(InMemoryFs::new(), bytes);
    let config = LogConfig {
        min_free_bytes: Some(1_000),
        ..small()
    };
    let mut rig = Rig::open(fs, config).unwrap();
    rig.publish(b"key-0", b"").unwrap();
    rig.publish_many(100, 12);
    rig.log.seal_active_segment().unwrap();
    rig.clock.advance_millis(TTL_MS + 1);
    let used = bytes - disk.free();
    disk.set_free(600);
    for _ in 0..3 {
        let outcome = rig.log.maybe_compact(&at_once()).unwrap();
        assert_eq!(outcome.compacted_segment_id, None);
        assert_eq!(rig.check("").len(), 101);
    }
    // There is space for a few messages.
    disk.set_free(500 + 64 + 76 + 200);
    rig.log.maybe_compact(&at_once()).unwrap();
    rig.check("");
    assert!(disk.free() > 840, "{}", disk.free());
    disk.set_free(bytes);
    rig.compact_all(&at_once());
    rig.check_clean("");
    assert!(used > 6_000 && rig.read().len() == 12);
}

/// If a segment stays only because the disk is full, the next pass has to compare its messages again. Otherwise it would drop a
/// deletion, but keep the message that it has deleted.
#[test]
fn nothing_that_was_deleted_comes_back_after_the_disk_was_full() {
    let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 100_000);
    let config = LogConfig {
        min_free_bytes: Some(0),
        ..small()
    };
    let mut rig = Rig::open(fs, config).unwrap();
    // Nothing has to stay of the first segment.
    rig.publish(b"deleted", b"content").unwrap();
    rig.publish(b"deleted", b"").unwrap();
    rig.sync().unwrap();
    rig.log.seal_active_segment().unwrap();
    rig.publish_unique(30);
    rig.clock.advance_millis(TTL_MS + 1);
    // There is not even space for one message.
    disk.set_free(100);
    let outcome = rig.log.maybe_compact(&at_once()).unwrap();
    assert_eq!(outcome.compacted_segment_id, None);
    rig.check("full");
    disk.set_free(100_000);
    rig.publish_unique(30);
    rig.compact_all(&at_once());
    rig.check_clean("");
    assert_eq!(rig.read().len(), 60);
}

/// A pass does not begin with something for which there is not enough space, so it never fails because of that. If nothing is
/// left of some segments, their last message still needs space.
#[test]
fn a_pass_knows_how_much_space_it_needs() {
    let content = [7; 300];
    let needed = 44 + 1 + 300 + 64 + 76;
    // It also saves how far it has got.
    for free in (100..needed + 20).step_by(3).chain([needed - 1, needed]) {
        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 100_000);
        let config = LogConfig {
            min_free_bytes: Some(0),
            ..small()
        };
        let mut rig = Rig::open(fs, config).unwrap();
        for _ in 0..20 {
            rig.publish(b"a", &content).unwrap();
        }
        rig.sync().unwrap();
        disk.set_free(free);
        let outcome = rig.log.maybe_compact(&at_once()).unwrap();
        assert_eq!(outcome.dropped > 0, free >= needed, "{free}");
        rig.check(&format!("{free}"));
    }
}

/// A setting says how much a pass may use of what the log keeps free. That can also be all or none of it.
#[test]
fn a_pass_uses_only_the_space_that_it_may_have() {
    const KEPT: u64 = 10_000;
    let content = [7; 300];
    let needed = 44 + 1 + 300 + 64 + 76;
    let spares = [(None, KEPT / 2), (Some(0), 0), (Some(700), 700)];
    for (spare_bytes, spare) in spares.into_iter().chain([(Some(KEPT + 1), KEPT)]) {
        let enough = KEPT - spare + needed;
        for free in [enough - 1, enough] {
            let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 100_000);
            let config = LogConfig {
                min_free_bytes: Some(KEPT),
                ..small()
            };
            let mut rig = Rig::open(fs, config).unwrap();
            for _ in 0..20 {
                rig.publish(b"a", &content).unwrap();
            }
            rig.sync().unwrap();
            disk.set_free(free);
            let config = CompactionConfig {
                spare_bytes,
                ..at_once()
            };
            let outcome = rig.log.maybe_compact(&config).unwrap();
            assert_eq!(outcome.dropped > 0, free >= enough, "{spare} {free}");
            rig.check(&format!("{spare} {free}"));
        }
    }
}

/// With `CompactionMode::InBackground`, messages are published while a thread works on the log.
#[test]
#[cfg_attr(miri, ignore = "depends on time")]
fn a_thread_compacts_the_log_while_messages_are_published() {
    let config = CompactionConfig {
        mode: CompactionMode::InBackground,
        ..eager()
    };
    let disk = InMemoryFs::new();
    let mut rig = Rig::open(disk.clone(), small()).unwrap();
    let mut passes = 0;
    let mut was_busy = false;
    for _ in 0..10_000 {
        rig.publish_many(5, 5);
        let is_busy = rig.keep_house(RetentionBounds::default(), &config).unwrap();
        passes += u32::from(was_busy && !is_busy);
        was_busy = is_busy;
        if passes == 5 {
            break;
        }
        // The next pass waits for some time.
        rig.clock.advance_millis(5_000);
        if is_busy {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    assert_eq!(passes, 5);
    rig.check("");
    assert!(rig.read().len() < rig.published.len() / 2);

    // A stop does not wait until the pass is over, and the next start tidies up.
    for _ in 0..1_000 {
        rig.publish_many(5, 5);
        rig.clock.advance_millis(5_000);
        if rig.keep_house(RetentionBounds::default(), &config).unwrap() {
            break;
        }
    }
    let mut rig = rig.restart(small()).unwrap();
    rig.check("after a restart");
    rig.compact_all(&at_once());
    rig.check_clean("in the end");
}

/// Somebody looks for damage in the log while messages are published, while a compaction writes new segments, and while old ones are
/// deleted. None of that is damage.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn a_check_finds_nothing_while_the_log_changes() {
    let mut unfinished = 0;
    for seed in seeds(0..100) {
        let mut random = SplitMix64::new(seed);
        let disk = InMemoryFs::new();
        let mut rig = Rig::open(disk.clone(), small()).unwrap();
        for _ in 0..100 {
            rig.act(&mut random).unwrap();
        }
        let rig = Arc::new(Mutex::new((rig, random)));
        for round in 0..10 {
            let state = Arc::clone(&rig);
            let left = Mutex::new(100);
            let step: Step = Arc::new(move |_| {
                let (rig, random) = &mut *state.lock().unwrap();
                let mut left = left.lock().unwrap();
                for _ in 0..random.next_u64() % 3 {
                    if *left > 0 {
                        *left -= 1;
                        rig.act(random).unwrap();
                    }
                }
                Ok(())
            });
            unfinished += usize::from(has_unfinished(&disk));
            let mut check = LogCheck::new(disk.clone(), step).unwrap();
            let damage = check.next_damage().unwrap();
            assert_eq!(damage, [], "seed {seed}, round {round}");
        }
    }
    assert!(unfinished > 100, "{unfinished}");
}

/// Whether a compaction has begun with a segment that it has not finished yet.
fn has_unfinished(disk: &InMemoryFs) -> bool {
    segment_ids(disk).unwrap().into_iter().any(|id| {
        let bytes = disk.open(&segment_file_name(id)).unwrap().snapshot();
        let is_compacted = SegmentHeader::decode(&bytes).is_ok_and(|header| header.is_compacted());
        let end = bytes.len().saturating_sub(COMPACTION_META_LEN);
        is_compacted && CompactionMeta::decode(&bytes[end..]).is_err()
    })
}

/// The same with a thread that compacts, one that publishes, and one that looks for damage.
#[test]
#[cfg_attr(miri, ignore = "depends on time")]
fn a_thread_can_look_for_damage_while_another_one_compacts() {
    struct AtTheEnd<'a>(&'a AtomicBool);
    impl Drop for AtTheEnd<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let config = CompactionConfig {
        mode: CompactionMode::InBackground,
        ..eager()
    };
    let log_config = LogConfig {
        max_segment_bytes: 200_000,
        ..LogConfig::default()
    };
    let disk = InMemoryFs::new();
    let mut rig = Rig::open(disk.clone(), log_config).unwrap();
    let is_over = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let _at_the_end = AtTheEnd(&is_over);
        let checks = scope.spawn(|| {
            let step: Step = Arc::new(|_| Ok(()));
            let mut checks = 0;
            while !is_over.load(Ordering::SeqCst) {
                let mut check = LogCheck::new(disk.clone(), Arc::clone(&step)).unwrap();
                assert_eq!(check.next_damage().unwrap(), []);
                checks += 1;
            }
            checks
        });
        let payload = [7; 1_000];
        for i in 0..20_000 {
            rig.publish(format!("key-{}", i % 700).as_bytes(), &payload)
                .unwrap();
            rig.sync().unwrap();
            rig.clock.advance_millis(5_000);
            rig.keep_house(RetentionBounds::default(), &config).unwrap();
        }
        // On a busy machine, the thread that compacts has had little time so far.
        let start = Instant::now();
        while rig.read().len() >= rig.published.len() / 2 {
            assert!(start.elapsed() < Duration::from_secs(60));
            std::thread::sleep(Duration::from_millis(5));
            rig.clock.advance_millis(5_000);
            rig.keep_house(RetentionBounds::default(), &config).unwrap();
        }
        is_over.store(true, Ordering::SeqCst);
        assert!(checks.join().unwrap() > 2);
    });
    rig.check("");
}

fn on_faulty_disk() -> (Rig<FaultFs<InMemoryFs>>, FaultControl) {
    let (fs, control) = FaultFs::new(InMemoryFs::new());
    (Rig::open(fs, small()).unwrap(), control)
}

/// The longer it has not worked, the later the next try comes. Once it has worked, all of that is forgotten.
#[test]
fn the_tries_become_rarer_if_a_pass_keeps_failing() {
    let (mut rig, control) = on_faulty_disk();
    let bounds = RetentionBounds::default();
    for round in 0..2 {
        rig.publish_many(60, 6);
        control.set_fail_read(true);
        let mut tries = Vec::new();
        for second in 0..3_000 {
            if rig.keep_house(bounds, &at_once()).is_err() {
                tries.push(second);
            }
            rig.clock.advance_millis(1_000);
        }
        let expected = [0, 10, 30, 70, 150, 310, 630, 1_270, 1_910, 2_550];
        assert_eq!(tries, expected, "{round}");
        control.set_fail_read(false);
        let before = rig.check("").len();
        rig.clock.advance_millis(640_000);
        rig.keep_house(bounds, &at_once()).unwrap();
        assert!(rig.check("").len() < before);
    }
}

/// The disk can write something else than it was told to. A pass only deletes segments when it has read again what it has
/// written, and it can do without the rest of the new file.
#[test]
fn a_wrong_bit_in_the_new_segment_costs_nothing() {
    let (mut failed, mut flips) = (0, 0);
    for at in 0..900 {
        let (mut rig, control) = on_faulty_disk();
        rig.publish_many(35, 5);
        control.arm_checksum_flip(at);
        let result = rig.log.maybe_compact(&at_once());
        flips += control.checksum_flip_count();
        failed += u64::from(result.is_err());
        let context = format!("byte {at}: {result:?}");
        rig.check(&context);
        // Whatever is still to be written is right.
        control.arm_checksum_flip(u64::MAX);
        let mut rig = rig.restart(small()).unwrap();
        rig.check(&context);
        rig.publish(b"", b"the end").unwrap();
        rig.sync().unwrap();
        rig.compact_all(&at_once());
        rig.check_clean(&context);
    }
    assert!(failed > 200 && flips > failed, "{failed} of {flips}");
}

/// A pass has only a small part of a segment in memory, however long the segments are.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn a_pass_reads_a_little_at_a_time() {
    let (fs, control) = FaultFs::new(InMemoryFs::new());
    let config = LogConfig {
        max_segment_bytes: 4 << 20,
        ..LogConfig::default()
    };
    let mut rig = Rig::open(fs, config).unwrap();
    for i in 0..10_000 {
        let payload = [0; 1_000];
        rig.publish(format!("key-{}", i % 5_000).as_bytes(), &payload)
            .unwrap();
    }
    rig.sync().unwrap();
    let _ = control.take_largest_read();
    let outcome = rig.log.maybe_compact(&at_once()).unwrap();
    assert!(outcome.survivors > 1_000 && outcome.dropped > 1_000);
    let largest = control.take_largest_read();
    assert!(largest <= 256 * 1024, "{largest}");
    rig.check("");
}

/// After a failure, the log is as before, and the next pass comes later, but nothing else has to wait for it.
#[test]
fn a_failed_pass_changes_nothing() {
    let mut failures = 0;
    for failing in 1.. {
        assert!(failing < 200);
        let (mut rig, control) = on_faulty_disk();
        rig.publish_many(60, 6);
        control.fail_change_on(failing);
        let bounds = RetentionBounds::default();
        let result = rig.keep_house(bounds, &at_once());
        let context = format!("change {failing}");
        rig.check(&context);
        if control.is_failure_pending() {
            assert!(result.is_ok(), "{context}");
            break;
        }
        rig.publish_many(1, 1);
        if result.is_err() {
            failures += 1;
            // It waits for a while.
            let count = rig.log.segment_count();
            rig.keep_house(bounds, &at_once()).unwrap();
            assert_eq!(rig.log.segment_count(), count, "{context}");
        }
        rig.clock.advance_millis(10_000);
        rig.keep_house(bounds, &at_once()).unwrap();
        rig.compact_all(&at_once());
        rig.check_clean(&context);
    }
    assert!(failures > 10, "{failures}");
}

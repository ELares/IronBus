// SPDX-License-Identifier: MIT OR Apache-2.0
//! A full disk must not cost a message, and must not stop a log. New messages are refused until there is space
//! again, and those in the log can be read and deleted. That goes for a restart in the meantime, too.

use ironbus_core::clock::{Clock, ManualClock};
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::fault::{FaultControl, FaultFs};
#[cfg(unix)]
use ironbus_storage::fs::StdFs;
use ironbus_storage::fs::{Filesystem, InMemoryFs};
#[cfg(unix)]
use ironbus_storage::io::{is_no_space, RandomAccessFile as _};
use ironbus_storage::limited::{Disk, LimitedFs};
use ironbus_storage::log::{Append, Log, LogConfig, RetentionBounds};
use ironbus_storage::segment::StorageError;
#[cfg(unix)]
use ironbus_storage::substrate::ResolvedIoMode;
use proptest::prelude::*;

/// More space than any log here needs.
const PLENTY: u64 = 1 << 30;

/// Every message is written when it is appended, as in the logs that commit after each one. A segment takes
/// about four of them.
fn config() -> LogConfig {
    LogConfig {
        max_segment_bytes: 300,
        write_at_once: true,
        ..LogConfig::default()
    }
}

/// What the disk can do, and how many messages are committed together.
#[derive(Clone, Copy, Debug)]
struct Setup {
    can_reserve: bool,
    can_shorten: bool,
    is_told: bool,
    together: usize,
}

const LINUX: Setup = Setup {
    can_reserve: true,
    can_shorten: true,
    is_told: true,
    together: 4,
};
/// If no space can be reserved, a log has to write each message at once.
const ZFS: Setup = Setup {
    can_reserve: false,
    together: 1,
    ..LINUX
};
const APFS: Setup = Setup {
    can_shorten: false,
    ..LINUX
};

/// Setups in which a log never stops because the disk is full.
const SETUPS: [Setup; 7] = [
    LINUX,
    Setup {
        together: 1,
        ..LINUX
    },
    Setup {
        is_told: false,
        ..LINUX
    },
    ZFS,
    Setup {
        is_told: false,
        ..ZFS
    },
    APFS,
    Setup {
        can_reserve: false,
        together: 1,
        ..APFS
    },
];

impl Setup {
    fn config(self) -> LogConfig {
        LogConfig {
            write_at_once: self.together == 1,
            ..config()
        }
    }

    /// Puts `inner` on a disk like that, with `free` bytes left.
    fn disk(self, inner: &InMemoryFs, free: u64) -> (LimitedFs<InMemoryFs>, Disk) {
        let (fs, disk) = LimitedFs::new(inner.clone(), free);
        disk.set_can_reserve(self.can_reserve);
        disk.set_can_shorten(self.can_shorten);
        disk.set_told(self.is_told);
        (fs, disk)
    }
}

fn open<F: Filesystem>(fs: F, config: LogConfig) -> Log<F, ManualClock> {
    Log::open(fs, ManualClock::new(), config).unwrap()
}

/// Test messages have different sizes, so that a shorter one can come after one that did not fit.
fn message(i: usize) -> Vec<u8> {
    vec![u8::try_from(i % 251).unwrap(); i * 37 % 61]
}

fn append<F: Filesystem, C: Clock>(
    log: &mut Log<F, C>,
    payload: &[u8],
) -> Result<Offset, StorageError> {
    log.append(&Append {
        timestamp_ms: payload.len() as u64,
        flags: RecordFlags::EMPTY,
        key: b"",
        headers: b"",
        payload,
    })
}

/// Appends messages and commits so many of them `together`. Those that the log has taken are added to `stored`.
/// The only reason for the log to refuse one is that the disk is full.
fn publish_all<F: Filesystem>(
    log: &mut Log<F, ManualClock>,
    stored: &mut Vec<Vec<u8>>,
    payloads: &[Vec<u8>],
    together: usize,
) {
    for payloads in payloads.chunks(together) {
        for payload in payloads {
            match append(log, payload) {
                Ok(offset) => {
                    assert_eq!(offset.get(), stored.len() as u64);
                    stored.push(payload.clone());
                }
                Err(StorageError::DiskFull(_)) => {}
                Err(e) => panic!("{e:?}"),
            }
        }
        log.sync().unwrap();
        assert!(log.is_writable());
    }
}

/// Appends a message and commits it. Returns whether the log has taken it.
fn publish<F: Filesystem>(
    log: &mut Log<F, ManualClock>,
    stored: &mut Vec<Vec<u8>>,
    payload: Vec<u8>,
) -> bool {
    let before = stored.len();
    publish_all(log, stored, &[payload], 1);
    stored.len() > before
}

/// Checks that the log has all messages in `stored`, apart from the ones that were deleted, and no others.
fn check<F: Filesystem>(log: &Log<F, ManualClock>, stored: &[Vec<u8>]) {
    let start = log.earliest_offset();
    let records = log.read_from(start, stored.len() + 1).unwrap();
    let payloads: Vec<&[u8]> = records.iter().map(|r| &r.payload[..]).collect();
    let deleted = usize::try_from(start.get()).unwrap();
    assert_eq!(payloads, stored[deleted..]);
    assert_eq!(log.next_offset().get(), stored.len() as u64);
}

/// Whether opening the log has found nothing to repair. What was never committed must not look like damage.
fn is_clean<F: Filesystem>(log: &Log<F, ManualClock>) -> bool {
    log.loss_report().events.is_empty()
}

#[derive(Clone, Copy, Debug)]
enum Then {
    GoesOn,
    IsKilled,
    LosesPower,
}

/// The space can end in a record, in a footer or in a header, and before any of them, even before the first one.
/// Whatever of it is on the disk must not be in the way later, neither for the running log nor for the next one.
#[test]
fn a_log_goes_on_wherever_the_space_ends() {
    let messages: Vec<Vec<u8>> = (0..13).map(message).collect();
    for setup in SETUPS {
        let mut refused = 0;
        for free in 0..1_200 {
            for then in [Then::GoesOn, Then::IsKilled, Then::LosesPower] {
                let inner = InMemoryFs::new();
                let (fs, disk) = setup.disk(&inner, free);
                let mut log = open(fs, setup.config());
                let mut stored = Vec::new();
                publish_all(&mut log, &mut stored, &messages, setup.together);
                refused += messages.len() - stored.len();
                check(&log, &stored);

                let (mut log, disk) = match then {
                    Then::GoesOn => (log, disk),
                    Then::IsKilled | Then::LosesPower => {
                        drop(log);
                        if matches!(then, Then::LosesPower) {
                            inner.simulate_power_loss();
                        }
                        let (fs, disk) = setup.disk(&inner, 0);
                        (open(fs, setup.config()), disk)
                    }
                };
                check(&log, &stored);
                disk.set_free(0);
                publish(&mut log, &mut stored, message(1));
                check(&log, &stored);

                disk.set_free(PLENTY);
                let before = stored.len();
                publish_all(&mut log, &mut stored, &messages[..6], setup.together);
                assert_eq!(stored.len(), before + 6);
                check(&log, &stored);
                let log = open(log.into_filesystem(), setup.config());
                check(&log, &stored);
                assert!(is_clean(&log), "{setup:?} {then:?} {free}");
            }
        }
        assert!(refused > 5_000, "{setup:?}: {refused}");
    }
}

/// A message is refused only if there is no space for it, however much the log would like to reserve.
#[test]
fn a_log_uses_the_space_up_to_the_end() {
    for setup in SETUPS {
        let (fs, disk) = setup.disk(&InMemoryFs::new(), 10_000);
        let config = LogConfig {
            max_segment_bytes: 1 << 20,
            ..setup.config()
        };
        let mut log = open(fs, config);
        let mut stored = Vec::new();
        let is_full = (0..500).any(|_| !publish(&mut log, &mut stored, vec![7; 10]));
        assert!(is_full && disk.free() < 100, "{setup:?}: {}", disk.free());
        check(&log, &stored);
    }
}

/// What is left of the space is for all logs, so none of them reserves most of it for messages that may never
/// come.
#[test]
fn a_log_leaves_half_of_the_space_to_others() {
    let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 10_000);
    let config = LogConfig {
        max_segment_bytes: 1 << 20,
        ..LogConfig::default()
    };
    let mut log = open(fs, config);
    let mut stored = Vec::new();
    let mut steps = vec![disk.free()];
    let is_full = (0..500).any(|_| {
        let is_refused = !publish(&mut log, &mut stored, vec![7; 10]);
        if disk.free() != steps[steps.len() - 1] {
            steps.push(disk.free());
        }
        is_refused
    });
    assert!(is_full && disk.free() < 100, "{steps:?}");
    // The last ones are for one message each.
    let halves = steps.windows(2).take_while(|step| step[0] > 200);
    let halves: Vec<_> = halves.map(|step| step[0] - step[1]).collect();
    assert_eq!(halves.len(), 6, "{steps:?}");
    assert!(halves
        .iter()
        .zip(&steps)
        .all(|(taken, free)| *taken == free / 2));
    check(&log, &stored);
}

/// Other programs need some of the space, and so does the broker itself for more than messages.
#[test]
fn a_log_keeps_some_of_the_disk_free() {
    // The setting, how large the disk is, and what has to stay free.
    let cases = [
        (Some(5_000), 1 << 40, 5_000),
        (Some(0), 1 << 40, 0),
        (None, 200_000, 10_000),
        (None, 1 << 40, 64 << 20),
    ];
    for setup in SETUPS.into_iter().filter(|setup| setup.is_told) {
        for (min_free_bytes, total, min_free) in cases {
            let (fs, disk) = setup.disk(&InMemoryFs::new(), min_free + 3_000);
            disk.set_total(total);
            let config = LogConfig {
                min_free_bytes,
                ..setup.config()
            };
            let mut log = open(fs, config);
            let mut stored = Vec::new();
            // Only the header of the last segment can be in the space that stays free.
            let check_free = |stored: &[_]| {
                let free = disk.free();
                let expected = min_free.saturating_sub(64)..min_free + 200;
                assert!(expected.contains(&free), "{setup:?} {total} {free}");
                assert!(stored.len() > 20, "{setup:?} {total} {}", stored.len());
            };
            assert!((0..200).any(|i| !publish(&mut log, &mut stored, message(i))));
            check_free(&stored);

            // Others take space as well, and later there is more of it again.
            disk.set_free(min_free / 2);
            let mut log = open(log.into_filesystem(), config);
            check(&log, &stored);
            disk.set_free(min_free / 2);
            let refused = append(&mut log, &message(1)).unwrap_err().to_string();
            if min_free > 0 {
                let numbers = format!("{} bytes are free, and {min_free} are to", min_free / 2);
                assert!(refused.contains(&numbers), "{refused}");
            }
            assert!(refused.starts_with("the disk is full: "), "{refused}");
            disk.set_free(min_free + 3_000);
            assert!(publish(&mut log, &mut stored, message(1)));
            assert!((0..200).any(|i| !publish(&mut log, &mut stored, message(i))));
            check_free(&stored);
            check(&log, &stored);
        }
    }
}

/// Appends a message. For as long as it is refused, the log may delete its oldest segment. Returns how many it
/// has deleted, and whether it has taken the message in the end.
fn append_dropping<F: Filesystem, C: Clock>(log: &mut Log<F, C>, payload: &[u8]) -> (u64, bool) {
    let record = Append {
        timestamp_ms: 0,
        flags: RecordFlags::EMPTY,
        key: b"",
        headers: b"",
        payload,
    };
    let mut dropped = 0;
    for _ in 0..1_000 {
        match log.append(&record) {
            Ok(_) => return (dropped, true),
            Err(StorageError::DiskFull(_)) => {}
            Err(e) => panic!("{e:?}"),
        }
        match log.drop_oldest(&record).unwrap() {
            Some(outcome) => dropped += outcome.segments_reaped,
            None => return (dropped, false),
        }
    }
    panic!("the log does not get smaller");
}

/// Appends messages until the first one is refused, and returns how many the log has now.
fn fill_up<F: Filesystem, C: Clock>(log: &mut Log<F, C>) -> usize {
    let refused = (0..1_000).find(|&i| append(log, &message(i)).is_err());
    log.sync().unwrap();
    refused.unwrap()
}

/// Checks that the log has the messages from `first` to `end` and no other ones.
fn check_range<F: Filesystem, C: Clock>(log: &Log<F, C>, first: u64, end: usize) {
    assert_eq!(log.earliest_offset().get(), first);
    let records = log.read_from(Offset::new(first), 10_000).unwrap();
    let payloads: Vec<_> = records.iter().map(|r| r.payload.to_vec()).collect();
    let first = usize::try_from(first).unwrap();
    assert_eq!(payloads, (first..end).map(message).collect::<Vec<_>>());
}

/// More than [`message`] ever is, so that a full log has no space for it.
const LARGE: [u8; 80] = [1; 80];

#[test]
fn the_oldest_messages_can_make_room() {
    for setup in SETUPS {
        for min_free in [0, 5_000] {
            let (fs, disk) = setup.disk(&InMemoryFs::new(), min_free + 3_000);
            let config = setup.config().with_min_free_bytes(Some(min_free));
            let mut log = open(fs, config);
            let mut dropped = 0;
            for i in 0..500 {
                let (count, is_stored) = append_dropping(&mut log, &message(i));
                assert!(is_stored, "{setup:?} {i}");
                dropped += count;
                if i % setup.together == 0 {
                    log.sync().unwrap();
                }
            }
            log.sync().unwrap();
            let first = log.earliest_offset().get();
            assert!((400..480).contains(&first), "{setup:?} {first}");
            assert!(dropped > 80, "{setup:?} {dropped}");
            if setup.is_told {
                // Finishing a segment takes a few bytes of that.
                assert!(disk.free() >= min_free.saturating_sub(100), "{setup:?}");
            }
            check_range(&log, first, 500);
            let mut log = open(log.into_filesystem(), config);
            check_range(&log, first, 500);
            assert!(append_dropping(&mut log, &LARGE).1);
        }
    }
}

/// The space can end in a record or in a footer, or before the header of the next segment. Deleting a segment makes
/// room each time, so no message is refused.
#[test]
fn the_oldest_messages_can_make_room_wherever_the_space_ends() {
    for setup in SETUPS {
        for free in 3_000..3_400 {
            let (fs, _disk) = setup.disk(&InMemoryFs::new(), free);
            let mut log = open(fs, setup.config());
            for i in 0..100 {
                let is_stored = append_dropping(&mut log, &message(i)).1;
                assert!(is_stored, "{setup:?} {free} {i}");
                if i % setup.together == 0 {
                    log.sync().unwrap();
                }
            }
            log.sync().unwrap();
            check_range(&log, log.earliest_offset().get(), 100);
        }
    }
}

/// If others have taken more than the log has, it can only make room for them.
#[test]
fn messages_are_not_dropped_for_others() {
    let (fs, disk) = LINUX.disk(&InMemoryFs::new(), 20_000);
    let config = LINUX.config().with_min_free_bytes(Some(10_000));
    let mut log = open(fs, config);
    let end = fill_up(&mut log);
    let bytes = log.durable_record_bytes();
    disk.set_free(10_000 - bytes);
    assert_eq!(append_dropping(&mut log, &LARGE), (0, false));
    check_range(&log, 0, end);
    disk.set_free(12_000 - bytes);
    let (dropped, is_stored) = append_dropping(&mut log, &LARGE);
    assert!(is_stored && dropped > 10, "{dropped}");

    // The record takes a little more than its payload has, and so does a segment.
    let config = LogConfig {
        max_segment_bytes: 1 << 20,
        ..config
    };
    let make_room = |free| {
        let (fs, disk) = LINUX.disk(&InMemoryFs::new(), 20_000);
        let mut log = open(fs, config);
        fill_up(&mut log);
        disk.set_free(free - log.durable_record_bytes());
        append_dropping(&mut log, &LARGE)
    };
    for free in (10_000..12_000).step_by(20) {
        let (dropped, is_stored) = make_room(free);
        assert_eq!(dropped, u64::from(is_stored), "{free}");
        assert_eq!(is_stored, free > 11_100, "{free}");
    }
}

/// A log can take a large part of the disk with a single segment, or many of them do together.
#[test]
fn the_only_segment_can_make_room() {
    let config = LogConfig {
        max_segment_bytes: 1 << 20,
        ..LINUX.config()
    };
    let bounds = RetentionBounds {
        max_messages: 1,
        ..RetentionBounds::default()
    };
    let fill = || {
        let (fs, disk) = LINUX.disk(&InMemoryFs::new(), 10_000);
        let mut log = open(fs, config);
        let end = fill_up(&mut log);
        assert_eq!(log.segment_count(), 1);
        (log, disk, end)
    };
    let (mut log, disk, end) = fill();
    disk.set_free(0);
    // Not even another file has space now.
    assert_eq!(append_dropping(&mut log, &LARGE), (0, false));
    check_range(&log, 0, end);
    disk.set_free(100);
    assert_eq!(append_dropping(&mut log, &LARGE), (1, true));
    assert_eq!(log.earliest_offset().get(), end as u64);
    log.sync().unwrap();
    let log = open(log.into_filesystem(), config);
    assert_eq!(log.durable_record_count(), 1);

    // The segment is only finished for that.
    let (mut log, disk, _) = fill();
    disk.set_free(100);
    let done = log.housekeep(
        RetentionBounds::default(),
        u64::MAX,
        &CompactionConfig::default(),
    );
    assert!(done.failed.is_none(), "{done:?}");
    assert_eq!(log.segment_count(), 1);

    // Messages that the bounds do not keep, and that everyone has read, can go in any case.
    for (is_full, end_of_read) in [(true, true), (true, false), (false, true)] {
        let (mut log, disk, end) = fill();
        disk.set_free(100);
        if !is_full {
            let mut stored = (0..end).map(message).collect();
            assert!(publish(&mut log, &mut stored, message(0)));
        }
        let read = if end_of_read { u64::MAX } else { 5 };
        let done = log.housekeep(bounds, read, &CompactionConfig::default());
        assert!(done.failed.is_none(), "{done:?}");
        let is_gone = is_full && end_of_read;
        assert_eq!(done.reaped.segments_reaped, u64::from(is_gone));
        assert_eq!(append(&mut log, &LARGE).is_ok(), is_gone);
    }
}

/// If the space for a message cannot be reserved, it is still better to refuse it than to stop at the commit.
#[test]
fn a_disk_is_known_to_be_full_even_if_no_space_can_be_reserved() {
    let setup = Setup { together: 4, ..ZFS };
    let (fs, disk) = setup.disk(&InMemoryFs::new(), 0);
    disk.set_free(PLENTY);
    let mut log = open(fs, setup.config());
    let mut stored = Vec::new();
    for _ in 0..3 {
        disk.set_free(0);
        assert!(!publish(&mut log, &mut stored, vec![7; 1_000]));
        disk.set_free(PLENTY);
        assert!(publish(&mut log, &mut stored, vec![7; 1_000]));
    }
    check(&log, &stored);
}

/// A replica has to give up what its leader does not have. That makes room, so it must not need any.
#[test]
fn a_log_can_be_truncated_while_the_disk_is_full() {
    for setup in [LINUX, APFS] {
        for target in 0..12 {
            let (fs, disk) = setup.disk(&InMemoryFs::new(), PLENTY);
            let mut log = open(fs, setup.config());
            let mut stored = Vec::new();
            assert!((0..12).all(|i| publish(&mut log, &mut stored, message(i))));
            assert!(log.segment_count() > 2);
            disk.set_free(0);
            log.truncate_to(Offset::new(target as u64)).unwrap();
            stored.truncate(target);
            check(&log, &stored);

            disk.set_free(0);
            let mut log = open(log.into_filesystem(), setup.config());
            check(&log, &stored);
            assert!(is_clean(&log), "{setup:?} {target}");
            disk.set_free(PLENTY);
            assert!(publish(&mut log, &mut stored, message(1)));
            check(&log, &stored);
        }
    }
}

/// The log reserves as much as it has already. That must not include what it had before.
#[test]
fn a_truncated_log_takes_little_space_again() {
    let (fs, disk) = LINUX.disk(&InMemoryFs::new(), PLENTY);
    let config = LogConfig {
        max_segment_bytes: 1 << 20,
        ..LogConfig::default()
    };
    let mut log = open(fs, config);
    let mut stored = Vec::new();
    assert!((0..12).all(|_| publish(&mut log, &mut stored, vec![7; 100_000])));
    assert_eq!(log.segment_count(), 2);
    log.truncate_to(Offset::new(1)).unwrap();
    stored.truncate(1);
    assert!(publish(&mut log, &mut stored, message(1)));
    check(&log, &stored);
    let taken = PLENTY - disk.free();
    assert!((200_000..300_000).contains(&taken), "{taken}");
}

/// Some file systems accept a message and find no space for it when it is synced. Nobody knows then what is on the
/// disk, so the log stops, unless the segment has no message yet. It can be opened again all the same, and has
/// every message that was committed.
#[test]
fn a_log_can_be_opened_after_a_sync_has_found_no_space() {
    let mut stopped = 0;
    for (free, is_told) in (0..1_200).flat_map(|free| [(free, false), (free, true)]) {
        let inner = InMemoryFs::new();
        let open_full = |free| {
            let (fs, disk) = Setup { is_told, ..ZFS }.disk(&inner, free);
            disk.set_found_by_sync(true);
            (open(fs, config()), disk)
        };
        let (mut log, _) = open_full(free);
        let mut stored = Vec::new();
        for i in 0..13 {
            match append(&mut log, &message(i)).and_then(|_| log.sync()) {
                Ok(()) => stored.push(message(i)),
                Err(StorageError::DiskFull(_)) => assert!(log.is_writable()),
                Err(StorageError::WriterFrozen) => {
                    stopped += 1;
                    break;
                }
                Err(e) => panic!("{e:?}"),
            }
        }
        drop(log);
        inner.simulate_power_loss();

        let (mut log, disk) = open_full(0);
        check(&log, &stored);
        disk.set_free(PLENTY);
        assert!(publish(&mut log, &mut stored, message(1)));
        check(&log, &stored);
        assert!(is_clean(&log), "{free}");
    }
    assert!(stopped > 600, "{stopped}");
}

/// It is no reason to stop if a segment is new, because there is no message in it yet that could be lost.
#[test]
fn a_log_goes_on_after_the_sync_of_a_new_segment_has_found_no_space() {
    // There is space for the footer of the full segment, but not for the whole header of the next one.
    for free in 32..96 {
        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), PLENTY);
        disk.set_can_reserve(false);
        disk.set_found_by_sync(true);
        let mut log = open(fs, config());
        let mut stored = Vec::new();
        assert!((0..20).any(|i| {
            assert!(publish(&mut log, &mut stored, message(i)));
            log.active_segment_at_or_over_cap().unwrap()
        }));
        disk.set_free(free);
        for _ in 0..2 {
            assert!(!publish(&mut log, &mut stored, message(1)));
            check(&log, &stored);
        }
        disk.set_free(PLENTY);
        assert!(publish(&mut log, &mut stored, message(1)));
        let log = open(log.into_filesystem(), config());
        check(&log, &stored);
        assert!(is_clean(&log), "{free}");
    }
}

/// Deleting messages is what makes room, so nothing else may keep the log from doing that: not a segment that
/// it cannot finish, and not one that it cannot start.
#[test]
fn messages_can_be_deleted_while_the_disk_is_full() {
    let bounds = RetentionBounds {
        max_bytes: 1,
        ..RetentionBounds::default()
    };
    for free in 0..600 {
        // With the limit, the log is far too full.
        for max_total_bytes in [0, 100] {
            let (fs, disk) = LimitedFs::new(InMemoryFs::new(), PLENTY);
            disk.set_can_reserve(false);
            let mut log = open(fs, config());
            let mut stored = Vec::new();
            assert!((0..9).all(|i| publish(&mut log, &mut stored, message(i))));
            disk.set_free(free);
            assert!(!(9..30).all(|i| publish(&mut log, &mut stored, message(i))));
            disk.set_free(0);
            let limited = LogConfig {
                max_total_bytes,
                ..config()
            };
            let mut log = open(log.into_filesystem(), limited);
            check(&log, &stored);
            assert!(log.segment_count() > 2);

            let mut clean_up = || {
                let done = log.housekeep(bounds, u64::MAX, &CompactionConfig::default());
                assert!(done.failed.is_none(), "{done:?}");
                assert_eq!(log.segment_count(), 1);
            };
            clean_up();
            assert!(disk.free() > 300);
            // Now there is space to finish the last segment as well.
            clean_up();
            check(&log, &stored);
            assert!(publish(&mut log, &mut stored, message(1)));
            check(&log, &stored);
        }
    }
}

/// Finishing a segment makes its messages durable. If the next one cannot be created, a commit has nothing left
/// to do, so it must not fail.
#[test]
fn a_commit_does_not_need_the_next_segment() {
    type FaultyLog = Log<FaultFs<InMemoryFs>, ManualClock>;
    let commits: [fn(&mut FaultyLog); 3] = [
        |log| log.sync().unwrap(),
        |log| log.flush_no_sync().unwrap(),
        |log| assert!(log.prepare_async_sync().unwrap().is_none()),
    ];
    let together = LogConfig {
        write_at_once: false,
        ..config()
    };
    for commit in commits {
        let inner = InMemoryFs::new();
        let (fs, control) = FaultFs::new(inner.clone());
        let mut log = open(fs, together);
        control.fail_create_new(2);
        let taken = (0..20).take_while(|&i| append(&mut log, &message(i)).is_ok());
        let stored: Vec<_> = taken.map(message).collect();
        assert!((3..19).contains(&stored.len()));
        commit(&mut log);
        assert!(log.is_writable());
        let end = Offset::new(stored.len() as u64);
        assert_eq!((log.synced_offset(), log.flushed_offset()), (end, end));
        // The commit has tried again to create the segment, so this is the third time.
        assert_eq!(append(&mut log, b"next").unwrap(), end);

        drop(log);
        inner.simulate_power_loss();
        let log = open(LimitedFs::new(inner, PLENTY).0, together);
        check(&log, &stored);
    }
}

/// The newest messages are then in a segment that is finished already, or whose writer is gone.
#[test]
fn messages_are_found_by_time_while_none_can_be_written() {
    let stop: fn(&FaultControl) = |control| control.set_fail_sync(true);
    let put_off: fn(&FaultControl) = |control| control.fail_create_new(100);
    for fail in [stop, put_off] {
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = open(fs, config());
        // The time of a message is its size.
        let mut publish = |size: usize| append(&mut log, &vec![7; size]).and_then(|_| log.sync());
        assert!((1..7).all(|size| publish(size).is_ok()));
        fail(&control);
        let stored = (7..20).find(|&size| publish(size).is_err()).unwrap();
        for time in 1..stored as u64 {
            let offset = log.resolve_time_offset(time, true).unwrap();
            assert_eq!(offset.get(), time - 1);
        }
        let end = log.resolve_time_offset(stored as u64, true).unwrap();
        assert_eq!(end.get(), stored as u64 - 1);
    }
}

/// Only for space it makes sense to wait. After any other failure, nobody knows what is on the disk.
#[test]
fn a_log_stops_if_a_segment_cannot_be_finished_for_another_reason() {
    let write: fn(&FaultControl) = |control| control.set_fail_write(true);
    let sync: fn(&FaultControl) = |control| control.set_fail_sync(true);
    for fail in [write, sync] {
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = open(fs, config());
        let is_due = (0..20).any(|i| {
            append(&mut log, &message(i)).unwrap();
            log.sync().unwrap();
            log.active_segment_at_or_over_cap().unwrap()
        });
        assert!(is_due);
        fail(&control);
        let error = append(&mut log, b"next").unwrap_err();
        assert!(matches!(error, StorageError::WriterFrozen), "{error:?}");
        assert!(!log.is_writable());
    }
}

/// A real file can reserve more space again and again, up to a length each time. If there is not enough, that takes
/// none at all.
#[cfg(unix)]
fn check_reservations(small_disk: &std::path::Path, mode: ResolvedIoMode) {
    use std::os::unix::fs::MetadataExt as _;
    const MB: u64 = 1 << 20;

    let dir = tempfile::tempdir_in(small_disk).unwrap();
    let fs = StdFs::with_io_mode(dir.path().into(), mode);
    let file = fs.create_new("reserved").unwrap();
    file.write_all_at(&[7; 10_000], 0).unwrap();
    for len in [MB, 3 * MB, 2 * MB] {
        file.preallocate(len).unwrap();
    }
    let check_len = |mb: u64| {
        assert_eq!(file.len().unwrap(), mb * MB);
        file.sync_all().unwrap();
        let metadata = std::fs::metadata(dir.path().join("reserved")).unwrap();
        let taken = metadata.blocks() * 512;
        assert!((mb * MB..(mb + 1) * MB).contains(&taken), "{taken}");
    };
    check_len(3);
    let free = file.disk_space().unwrap().free / MB;
    let error = file.preallocate((free + 10) * MB).unwrap_err();
    assert!(is_no_space(&error), "{error}");
    check_len(3);
    file.preallocate(free / 2 * MB).unwrap();
    check_len(free / 2);

    let mut content = vec![1; 3 << 20];
    file.read_exact_at(&mut content, 0).unwrap();
    assert!(content[..10_000].iter().all(|&byte| byte == 7));
    assert!(content[10_000..].iter().all(|&byte| byte == 0));
}

/// The other tests only have a model of a full disk. This one needs `IRONBUS_SMALL_DISK`, a directory on a disk
/// with some 100 MB, which it fills up.
#[cfg(unix)]
#[test]
#[ignore = "needs a small disk, as CI has one"]
fn a_log_goes_on_after_a_real_disk_was_full() {
    let small_disk = std::env::var_os("IRONBUS_SMALL_DISK").unwrap();
    let large = |i: usize| vec![u8::try_from(i % 251).unwrap(); i * 7_919 % 300_000];
    let mut modes = vec![
        (ResolvedIoMode::Buffered, true),
        (ResolvedIoMode::Buffered, false),
    ];
    if cfg!(target_os = "linux") {
        modes.push((ResolvedIoMode::Direct, true));
        modes.push((ResolvedIoMode::Direct, false));
    }
    // This comes first, because some file systems free the space of deleted files only after a while.
    for &(mode, _) in &modes {
        check_reservations(small_disk.as_ref(), mode);
    }
    for (mode, write_at_once) in modes {
        let config = LogConfig {
            max_segment_bytes: 8 << 20,
            write_at_once,
            min_free_bytes: Some(0),
            ..LogConfig::default()
        };
        let dir = tempfile::tempdir_in(&small_disk).unwrap();
        let mut log = open(StdFs::with_io_mode(dir.path().into(), mode), config);
        let mut stored = Vec::new();
        let together = if write_at_once { 1 } else { 4 };
        // Even if one does not fit, a smaller one can.
        let mut refused = 0;
        for i in 0..500 {
            let messages: Vec<_> = (4 * i..4 * i + 4).map(large).collect();
            let before = stored.len();
            publish_all(&mut log, &mut stored, &messages, together);
            refused += before + 4 - stored.len();
            if refused >= 20 {
                break;
            }
        }
        assert!(refused >= 20, "the disk is too large");
        assert!(stored.len() > 100, "{mode:?}: {}", stored.len());
        check(&log, &stored);

        let mut log = open(log.into_filesystem(), config);
        check(&log, &stored);
        assert!(is_clean(&log), "{mode:?}");

        let bounds = RetentionBounds {
            max_bytes: 20 << 20,
            ..RetentionBounds::default()
        };
        log.reap(bounds, u64::MAX).unwrap();
        for i in 0..50 {
            assert!(publish(&mut log, &mut stored, large(i)), "{mode:?}: {i}");
        }
        check(&log, &stored);
        let log = open(log.into_filesystem(), config);
        check(&log, &stored);
        assert!(is_clean(&log), "{mode:?}");
    }
}

#[derive(Clone, Copy, Debug)]
enum Step {
    /// Messages of these sizes, up to the first 0.
    Publish([usize; 4]),
    /// A message of this size, for which the oldest ones may be deleted.
    PublishDropping(usize),
    /// Other programs take space or give it back, so that this is left.
    SetFree(u64),
    /// Deletes the oldest messages until the log has at most so many bytes, or one segment.
    Delete(u64),
    /// The program is started again.
    Restart(Then),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        6 => any::<[u8; 4]>().prop_map(|sizes| Step::Publish(sizes.map(|size| usize::from(size) / 2))),
        1 => (300..1_000_usize).prop_map(|size| Step::Publish([size, 0, 0, 0])),
        2 => (1..300_usize).prop_map(Step::PublishDropping),
        2 => (0..700_u64).prop_map(Step::SetFree),
        1 => (1..1_500_u64).prop_map(Step::Delete),
        1 => prop_oneof![Just(Then::GoesOn), Just(Then::IsKilled), Just(Then::LosesPower)]
            .prop_map(Step::Restart),
    ]
}

fn run(steps: &[Step], setup: Setup) {
    let inner = InMemoryFs::new();
    let (fs, disk) = setup.disk(&inner, PLENTY);
    let mut log = open(fs, setup.config());
    let mut stored = Vec::new();
    for (i, &step) in steps.iter().enumerate() {
        match step {
            Step::Publish(sizes) => {
                let sizes = sizes.into_iter().take_while(|&size| size > 0);
                let payload = |size| vec![u8::try_from(i % 251).unwrap(); size];
                let payloads: Vec<_> = sizes.map(payload).collect();
                publish_all(&mut log, &mut stored, &payloads, setup.together);
            }
            Step::PublishDropping(size) => {
                let payload = vec![u8::try_from(i % 251).unwrap(); size];
                let (dropped, is_stored) = append_dropping(&mut log, &payload);
                if is_stored {
                    stored.push(payload);
                    log.sync().unwrap();
                } else {
                    // Without knowing how much is free, the log can only try.
                    assert!(dropped == 0 || !setup.is_told, "{i}: {dropped}");
                }
            }
            Step::SetFree(free) => disk.set_free(free),
            Step::Delete(max_bytes) => {
                let bounds = RetentionBounds {
                    max_bytes,
                    ..RetentionBounds::default()
                };
                log.reap(bounds, u64::MAX).unwrap();
            }
            Step::Restart(then) => {
                let fs = log.into_filesystem();
                if matches!(then, Then::LosesPower) {
                    inner.simulate_power_loss();
                }
                log = open(fs, setup.config());
                assert!(is_clean(&log));
            }
        }
        check(&log, &stored);
    }
    disk.set_free(PLENTY);
    assert!(publish(&mut log, &mut stored, message(1)));
    check(&log, &stored);
}

proptest! {
    #[test]
    fn a_log_on_a_disk_that_others_fill_loses_nothing(
        steps in prop::collection::vec(step(), 1..80),
        setup in prop::sample::select(SETUPS.to_vec()),
    ) {
        run(&steps, setup);
    }
}

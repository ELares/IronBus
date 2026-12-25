// SPDX-License-Identifier: MIT OR Apache-2.0
//! A full disk must not cost a message, and must not stop a log. New messages are refused until there is space
//! again, and those in the log can be read and deleted. That goes for a restart in the meantime, too.

use ironbus_core::clock::{Clock, ManualClock};
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::limited::{Disk, LimitedFs};
use ironbus_storage::log::{Append, Log, LogConfig, RetentionBounds};
use ironbus_storage::segment::StorageError;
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

/// Appends a message and commits it. Returns whether the log has taken it, in which case it is added to
/// `stored`. The only reason for the log to refuse it is that the disk is full.
fn publish<F: Filesystem>(
    log: &mut Log<F, ManualClock>,
    stored: &mut Vec<Vec<u8>>,
    payload: Vec<u8>,
) -> bool {
    let appended = append(log, &payload);
    log.sync().unwrap();
    assert!(log.is_writable());
    match appended {
        Ok(offset) => {
            assert_eq!(offset.get(), stored.len() as u64);
            stored.push(payload);
            true
        }
        Err(StorageError::DiskFull(_)) => false,
        Err(e) => panic!("{e:?}"),
    }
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
    let mut refused_at_first = 0;
    for free in 0..1_200 {
        for can_reserve in [true, false] {
            for then in [Then::GoesOn, Then::IsKilled, Then::LosesPower] {
                let inner = InMemoryFs::new();
                let (fs, disk) = LimitedFs::new(inner.clone(), free);
                disk.set_can_reserve(can_reserve);
                let mut log = open(fs, config());
                let mut stored = Vec::new();
                let taken = (0..13).filter(|&i| publish(&mut log, &mut stored, message(i)));
                refused_at_first += 13 - taken.count();
                check(&log, &stored);

                let (mut log, disk) = match then {
                    Then::GoesOn => (log, disk),
                    Then::IsKilled | Then::LosesPower => {
                        drop(log);
                        if matches!(then, Then::LosesPower) {
                            inner.simulate_power_loss();
                        }
                        let (fs, disk) = LimitedFs::new(inner.clone(), 0);
                        disk.set_can_reserve(can_reserve);
                        (open(fs, config()), disk)
                    }
                };
                check(&log, &stored);
                disk.set_free(0);
                publish(&mut log, &mut stored, message(1));
                check(&log, &stored);

                disk.set_free(PLENTY);
                for i in 20..26 {
                    assert!(publish(&mut log, &mut stored, message(i)));
                }
                check(&log, &stored);
                let log = open(log.into_filesystem(), config());
                check(&log, &stored);
                assert!(is_clean(&log), "{then:?} {free}");
            }
        }
    }
    assert!(refused_at_first > 10_000, "{refused_at_first}");
}

/// Some file systems accept a message and find no space for it when it is synced. Nobody knows then what is on the
/// disk, so the log stops, unless the segment has no message yet. It can be opened again all the same, and has
/// every message that was committed.
#[test]
fn a_log_can_be_opened_after_a_sync_has_found_no_space() {
    let mut stopped = 0;
    for free in 0..1_200 {
        let inner = InMemoryFs::new();
        let open_full = |free| {
            let (fs, disk) = LimitedFs::new(inner.clone(), free);
            disk.set_can_reserve(false);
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
    assert!(stopped > 500, "{stopped}");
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

/// The other tests only have a model of a full disk. This one needs `IRONBUS_SMALL_DISK`, a directory on a disk
/// with some 100 MB, which it fills up.
#[cfg(unix)]
#[test]
#[ignore = "needs a small disk, as CI has one"]
fn a_log_goes_on_after_a_real_disk_was_full() {
    use ironbus_storage::fs::StdFs;
    use ironbus_storage::substrate::ResolvedIoMode;

    let small_disk = std::env::var_os("IRONBUS_SMALL_DISK").unwrap();
    let config = LogConfig {
        max_segment_bytes: 8 << 20,
        ..config()
    };
    let large = |i: usize| vec![u8::try_from(i % 251).unwrap(); i * 7_919 % 300_000];
    let mut modes = vec![ResolvedIoMode::Buffered];
    if cfg!(target_os = "linux") {
        modes.push(ResolvedIoMode::Direct);
    }
    for mode in modes {
        let dir = tempfile::tempdir_in(&small_disk).unwrap();
        let mut log = open(StdFs::with_io_mode(dir.path().into(), mode), config);
        let mut stored = Vec::new();
        // Even if one does not fit, a smaller one can.
        let refused = (0..2_000).filter(|&i| !publish(&mut log, &mut stored, large(i)));
        assert_eq!(refused.take(20).count(), 20, "the disk is too large");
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
    /// A message of this size.
    Publish(usize),
    /// Other programs take space or give it back, so that this is left.
    SetFree(u64),
    /// Deletes the oldest messages until the log has at most so many bytes, or one segment.
    Delete(u64),
    /// The program is started again.
    Restart(Then),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        6 => (0..100_usize).prop_map(Step::Publish),
        1 => (300..1_000_usize).prop_map(Step::Publish),
        2 => (0..700_u64).prop_map(Step::SetFree),
        1 => (1..1_500_u64).prop_map(Step::Delete),
        1 => prop_oneof![Just(Then::GoesOn), Just(Then::IsKilled), Just(Then::LosesPower)]
            .prop_map(Step::Restart),
    ]
}

fn run(
    steps: &[Step],
    can_reserve: bool,
    disk: &Disk,
    fs: LimitedFs<InMemoryFs>,
    inner: &InMemoryFs,
) {
    disk.set_can_reserve(can_reserve);
    let mut log = open(fs, config());
    let mut stored = Vec::new();
    for (i, &step) in steps.iter().enumerate() {
        match step {
            Step::Publish(size) => {
                let payload = vec![u8::try_from(i % 251).unwrap(); size];
                publish(&mut log, &mut stored, payload);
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
                log = open(fs, config());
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
        can_reserve: bool,
    ) {
        let inner = InMemoryFs::new();
        let (fs, disk) = LimitedFs::new(inner.clone(), PLENTY);
        run(&steps, can_reserve, &disk, fs, &inner);
    }
}

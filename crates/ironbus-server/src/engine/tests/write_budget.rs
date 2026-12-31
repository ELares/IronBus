// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for what the broker writes on a day, and what it may write.

use super::idle::{compacting, wait};
use super::*;
use ironbus_storage::written::WRITTEN_FILE;

type Fs = InMemoryFs;

const GROUP: &str = "g";
const MILLIS_PER_DAY: u64 = 24 * 60 * 60 * 1000;
/// Whatever is synced takes at least so much.
const BLOCK: u64 = 4096;

fn start(kind: &Kind<Fs>, fs: &Fs, config: &EngineConfig) -> TestEngine<Fs> {
    let config = EngineConfig {
        storage_mode: kind.storage_mode,
        ..config.clone()
    };
    let mut e = Engine::open(fs.clone(), Arc::new(ManualClock::new()), config).unwrap();
    (kind.declare)(&mut e).unwrap();
    e
}

/// The next message still counts for today, but no other one after it.
fn allow_one_more(e: &mut TestEngine<Fs>) {
    e.set_daily_write_budget(e.physical_bytes_written_today() + 1);
}

fn is_over_budget<T: std::fmt::Debug>(result: Result<T, EngineError>) -> bool {
    result.unwrap_err().is_daily_write_budget_exceeded()
}

/// The first message of a producer that gives its messages ids.
fn publish_with_id(kind: &Kind<Fs>, e: &mut TestEngine<Fs>, number: u32) -> AppendOutcome {
    let to = Destination {
        stream: kind.stream,
        ..Destination::default()
    };
    let id = DedupRequest {
        producer_id: b"p",
        epoch: 0,
        msg_id: b"id",
        seq: None,
        after: None,
    };
    let payload = number.to_le_bytes();
    let outcome = e.publish(&to, &part_keyed(b"key", &payload), Some(id));
    outcome.unwrap()
}

/// Whoever has got something already can go on, and nothing is deleted.
#[test]
fn no_new_message_is_stored_after_the_budget_is_used_up() {
    for kind in kinds() {
        let name = kind.name;
        let config = EngineConfig {
            disk_full_policy: DiskFullPolicy::DropOldest,
            log: LogConfig {
                max_segment_bytes: 200,
                ..LogConfig::default()
            },
            ..config(100, 5)
        };
        let mut e = start(&kind, &Fs::new(), &config);
        for number in 0..5 {
            kind.publish(&mut e, number).unwrap();
        }
        let first = publish_with_id(&kind, &mut e, 5);
        let half = |payload: &'static [u8; 4]| part_keyed(b"key", payload);
        let (known, other) = (half(&[7, 0, 0, 0]), half(&[8, 0, 0, 0]));
        e.txn_prepare(b"known", kind.stream, &known, b"").unwrap();

        allow_one_more(&mut e);
        kind.publish(&mut e, 6).unwrap();
        for refused in 1..4 {
            kind.is_full(&mut e);
            assert!(is_over_budget(kind.publish(&mut e, 9)), "{name}");
            let prepared = e.txn_prepare(b"other", kind.stream, &other, b"");
            assert!(is_over_budget(prepared), "{name}");
            assert_eq!(e.daily_budget_sheds(), 3 * refused, "{name}");
        }
        assert_eq!(e.open_transactions(), 1, "{name}");
        assert!(e.is_healthy());

        // This one is there already.
        let again = publish_with_id(&kind, &mut e, 5);
        assert_eq!(again.offset(), first.offset(), "{name}");
        assert!(matches!(again, AppendOutcome::Duplicate(_)), "{name}");
        e.txn_prepare(b"known", kind.stream, &known, b"").unwrap();
        e.txn_commit(b"known").unwrap();
        kind.reads(&mut e, GROUP, 0..8);
        assert_eq!(e.counters().segments_force_reaped, 0, "{name}");
        e.checkpoint_all_groups().unwrap();

        // Until midnight.
        let clock = e.log.clock_clone();
        clock.advance_millis(MILLIS_PER_DAY - 1);
        kind.is_full(&mut e);
        clock.advance_millis(1);
        kind.publish(&mut e, 8).unwrap();
        kind.reads(&mut e, GROUP, 8..9);
    }
}

/// What a client and the log are told.
#[test]
fn the_reason_is_said() {
    let events = logged(|| {
        let mut e = start(&kinds()[0], &Fs::new(), &config(10, 5));
        e.set_daily_write_budget(1);
        for _ in 0..3 {
            let error = e.produce(&append_at(b"x")).unwrap_err().to_string();
            assert!(error.contains("may write 1 on one day"), "{error}");
        }
    });
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(events[0].contains("before midnight UTC"), "{events:?}");
}

/// The count is not only about messages. But only those that producers have sent are what it is compared with, and each once.
#[test]
fn everything_that_goes_to_the_disk_counts() {
    for kind in kinds() {
        let name = kind.name;
        let mut e = start(&kind, &Fs::new(), &config(10, 1));
        // The files that every broker has.
        let mut before = e.physical_bytes_written();
        assert!(before >= BLOCK && e.logical_bytes_written() == 0, "{name}");
        // The key and the payload.
        let one = 7;
        let mut check = |e: &TestEngine<Fs>, blocks: u64, messages: u64| {
            let now = e.physical_bytes_written();
            assert!(now >= before + blocks * BLOCK, "{name}: {before}, {now}");
            assert_eq!(e.physical_bytes_written_today(), now, "{name}");
            assert_eq!(e.logical_bytes_written(), messages * one, "{name}");
            before = now;
        };
        kind.publish(&mut e, 0).unwrap();
        kind.publish(&mut e, 1).unwrap();
        check(&e, 2, 2);
        kind.read(&mut e, GROUP).unwrap();
        e.save_group(&kind.group(GROUP)).unwrap();
        check(&e, 1, 2);
        // This one becomes a dead letter.
        assert!(matches!(
            (kind.poll)(&mut e, GROUP, 0),
            Ok(Poll::Message(_))
        ));
        let clock = e.log.clock_clone();
        clock.advance_millis(3_600_000);
        let now = clock.now_monotonic_nanos();
        assert!(matches!(
            (kind.poll)(&mut e, GROUP, now),
            Ok(Poll::Parked { .. })
        ));
        check(&e, 1, 2);
        e.txn_prepare(b"id", kind.stream, &part_keyed(b"key", &[2; 4]), b"")
            .unwrap();
        check(&e, 1, 2);
        e.txn_commit(b"id").unwrap();
        check(&e, 2, 3);
        // A refused one does not count.
        e.set_daily_write_budget(1);
        kind.publish(&mut e, 3).unwrap_err();
        check(&e, 0, 3);
    }
}

/// Otherwise, a broker that is started often would write as much as it likes.
#[test]
fn a_start_on_the_same_day_gives_no_new_budget() {
    let kind = &kinds()[1];
    let fs = Fs::new();
    let budget = 1000 * BLOCK;
    let start = |day: u64| {
        let mut e = start(kind, &fs, &config(10, 5));
        e.log.clock_clone().advance_millis(day * MILLIS_PER_DAY);
        e.set_daily_write_budget(budget);
        e
    };
    let publish_until = |e: &mut TestEngine<Fs>, bytes: u64| {
        for _ in 0..2000 {
            if e.physical_bytes_written_today() >= bytes {
                return;
            }
            kind.publish(e, 0).unwrap();
        }
        panic!("nothing is counted");
    };
    let mut e = start(1);
    // The rounds save the count, but not each time.
    publish_until(&mut e, 20 * BLOCK);
    wait(&mut e, 20_000);
    assert!(!fs.exists(WRITTEN_FILE).unwrap());
    publish_until(&mut e, 400 * BLOCK);
    wait(&mut e, 20_000);
    drop(e);
    let mut e = start(1);
    let written = e.physical_bytes_written_today();
    assert!(written >= 400 * BLOCK, "{written}");
    let since_start = e.physical_bytes_written();
    assert!(since_start < 20 * BLOCK, "{since_start}");
    // So does a stop.
    publish_until(&mut e, 410 * BLOCK);
    e.checkpoint_all_groups().unwrap();
    drop(e);
    let mut e = start(1);
    let written = e.physical_bytes_written_today();
    assert!(written >= 410 * BLOCK, "{written}");
    // And the first message that is refused.
    publish_until(&mut e, budget);
    kind.is_full(&mut e);
    drop(e);
    for _ in 0..2 {
        kind.is_full(&mut start(1));
    }
    let mut e = start(2);
    assert!(e.physical_bytes_written_today() < 20 * BLOCK);
    kind.publish(&mut e, 0).unwrap();
}

/// A device whose clock has no battery begins at an earlier time after each start, until its clock is set.
#[test]
fn a_clock_that_goes_back_gives_no_new_budget() {
    let kind = &kinds()[0];
    let fs = Fs::new();
    let start = || {
        let mut e = start(kind, &fs, &config(10, 5));
        e.set_daily_write_budget(1);
        let clock = e.log.clock_clone();
        (e, clock)
    };
    let (mut e, clock) = start();
    clock.set_unix_millis(100 * MILLIS_PER_DAY);
    kind.is_full(&mut e);
    e.checkpoint_all_groups().unwrap();
    drop(e);
    for _ in 0..2 {
        let (mut e, clock) = start();
        kind.is_full(&mut e);
        clock.set_unix_millis(101 * MILLIS_PER_DAY - 1);
        kind.is_full(&mut e);
        e.checkpoint_all_groups().unwrap();
    }
    let (mut e, clock) = start();
    clock.advance_millis(5000);
    kind.is_full(&mut e);
    clock.set_unix_millis(101 * MILLIS_PER_DAY);
    kind.publish(&mut e, 0).unwrap();
    kind.is_full(&mut e);

    // It was ahead. Then the day of the count ends 24 hours after it has begun, however long the broker has been running.
    clock.advance_millis(1000);
    clock.set_unix_millis(50 * MILLIS_PER_DAY);
    clock.advance_millis(MILLIS_PER_DAY - 1001);
    kind.is_full(&mut e);
    clock.advance_millis(1);
    kind.publish(&mut e, 1).unwrap();
    kind.is_full(&mut e);
    // The next one begins at midnight again.
    kind.is_full(&mut e); // the one before has saved the count, which counts as well
    clock.advance_millis(1000);
    kind.publish(&mut e, 2).unwrap();
}

/// If nobody wants a budget, nothing is written for it.
#[test]
fn a_broker_without_a_budget_saves_no_count() {
    let kind = &kinds()[0];
    let fs = Fs::new();
    let mut e = start(kind, &fs, &config(10, 5));
    for number in 0..500 {
        kind.publish(&mut e, number).unwrap();
    }
    wait(&mut e, 100_000);
    e.checkpoint_all_groups().unwrap();
    assert!(!fs.exists(WRITTEN_FILE).unwrap());
    assert_eq!(e.daily_budget_sheds(), 0);
    // It goes on for one that has had a budget, because it can get one again on the same day.
    e.set_daily_write_budget(u64::MAX);
    e.checkpoint_all_groups().unwrap();
    let written = e.physical_bytes_written_today();
    let mut e = start(kind, &fs, &config(10, 5));
    for number in 0..10 {
        kind.publish(&mut e, number).unwrap();
    }
    e.checkpoint_all_groups().unwrap();
    let e = start(kind, &fs, &config(10, 5));
    assert!(e.physical_bytes_written_today() > written);
}

/// The count is lost then, but nothing else.
#[test]
fn a_damaged_count_does_not_keep_the_broker_from_starting() {
    let kind = &kinds()[0];
    let fs = Fs::new();
    let mut e = start(kind, &fs, &config(10, 5));
    e.set_daily_write_budget(1);
    e.save_written_at_stop().unwrap();
    e.save_written_at_stop().unwrap();
    drop(e);
    let file = fs.open(WRITTEN_FILE).unwrap();
    let len = usize::try_from(file.len().unwrap()).unwrap();
    file.write_all_at(&vec![0xff; len], 0).unwrap();
    let events = logged(|| {
        let mut e = start(kind, &fs, &config(10, 5));
        kind.publish(&mut e, 0).unwrap();
    });
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(events[0].contains(r#""artifact":"written""#), "{events:?}");
}

/// A compaction can wait, so it does not write then either. It goes on with what it has done.
#[test]
fn a_compaction_goes_on_the_next_day() {
    for kind in kinds::<Fs>() {
        let name = kind.name;
        if name == "shared" {
            continue; // this log is never compacted
        }
        let mut e = compacting(&kind, &config(10, 5));
        wait(&mut e, 40);
        // There is as much for each day as was written already.
        e.set_daily_write_budget(e.physical_bytes_written());
        wait(&mut e, 10_000);
        let written = e.physical_bytes_written();
        // It does not look after it all the time either.
        let looks = wait(&mut e, MILLIS_PER_DAY / 2);
        assert!(looks < 10_000, "{name}: {looks}");
        assert_eq!(kind.log(&e).durable_record_count(), 61, "{name}");
        assert_eq!(e.physical_bytes_written(), written, "{name}");

        wait(&mut e, MILLIS_PER_DAY / 2);
        let left = kind.log(&e).durable_record_count();
        assert!(left < 10, "{name}: {left}");
    }
}

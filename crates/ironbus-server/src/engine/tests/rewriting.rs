// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for the small files that the broker writes again once a day.

use super::idle::wait;
use super::*;
use ironbus_storage::fs::EphemeralFs;

type Fs = InMemoryFs;

const DAY_MILLIS: u64 = 24 * 60 * 60 * 1000;

fn start<F: Filesystem + Clone>(fs: &F, storage_mode: StorageMode) -> TestEngine<F> {
    let config = EngineConfig {
        storage_mode,
        max_messages: 5,
        log: LogConfig {
            max_segment_bytes: 400,
            ..LogConfig::default()
        },
        ..config(10, 5)
    };
    Engine::open(fs.clone(), Arc::new(ManualClock::new()), config).unwrap()
}

/// What can happen to a small file while the broker runs.
fn accidents() -> [fn(&Fs, &str); 2] {
    [
        |dir, file| {
            let file = dir.open(file).unwrap();
            let bytes = usize::try_from(file.len().unwrap()).unwrap();
            file.write_all_at(&vec![0xff; bytes], 0).unwrap();
        },
        |dir, file| dir.remove(file).unwrap(),
    ]
}

/// The disk loses the position of a group. A day later it is there again, so a start knows the group, and does not give it anything
/// twice.
#[test]
fn a_lost_position_is_there_again_after_a_day() {
    let courses = [0, 2]
        .into_iter()
        .flat_map(|read| accidents().map(|accident| (read, accident)));
    for (read, accident) in courses {
        for (kind, group) in kinds_and_groups::<Fs>() {
            let fs = Fs::new();
            let mut e = start(&fs, kind.storage_mode);
            (kind.declare)(&mut e).unwrap();
            kind.reads(&mut e, group, 0..0);
            for number in 0..3 {
                kind.publish(&mut e, number).unwrap();
            }
            for number in 0..read {
                assert_eq!(kind.read(&mut e, group), Some(number));
            }
            e.save_group(&kind.group(group)).unwrap();
            let file = group_checkpoint_name(group);
            let damaged = e.in_dir_of(&kind.log_id(), |dir| {
                accident(dir, &file);
                Ok(())
            });
            assert!(damaged.unwrap().is_some());

            wait(&mut e, DAY_MILLIS + 30_000);
            e = start(&fs, kind.storage_mode);
            let resumed = e.group_at(&kind.log_id(), group);
            assert!(resumed.is_some_and(|g| g.touched), "{}, {group}", kind.name);
            kind.reads(&mut e, group, read..3);
        }
    }
}

/// The same for the subjects, and for what the shared log says about its streams. Without that, the broker would not start.
#[test]
fn lost_tables_are_there_again_after_a_day() {
    for accident in accidents() {
        let fs = Fs::new();
        let mut e = start(&fs, StorageMode::SharedWal);
        e.declare_stream("s").unwrap();
        e.bind_subject("s", "orders.*").unwrap();
        for _ in 0..30 {
            e.produce_in_stream("s", &append_at(b"message")).unwrap();
        }
        wait(&mut e, 10_000);
        let first = |e: &TestEngine<Fs>| {
            let shared = e.shared_wal.as_ref().unwrap();
            shared.stream_earliest(&StreamId::named("s").unwrap())
        };
        let kept_from = first(&e);
        assert!(kept_from > 0);
        accident(&fs, BINDINGS_FILE);
        let shared = fs.subdir(SHARED_WAL_SUBDIR).unwrap();
        for file in ["reap-0.ckpt", "reap-1.ckpt"] {
            accident(&shared, file);
        }

        wait(&mut e, DAY_MILLIS);
        let e = start(&fs, StorageMode::SharedWal);
        assert_eq!(first(&e), kept_from);
        assert_eq!(e.binding_count(), 1);
    }
}

/// If a group has a file, the next start keeps all messages for it. So one that nobody has read does not get any, and neither does one
/// that was removed just before its turn.
#[test]
fn a_group_that_nobody_has_read_gets_no_file() {
    for is_removed in [false, true] {
        let fs = Fs::new();
        let mut e = start(&fs, StorageMode::PerStreamLogs);
        let kind = &kinds()[0];
        kind.publish(&mut e, 0).unwrap();
        if is_removed {
            for group in ["", "g"] {
                kind.reads(&mut e, group, 0..1);
                e.save_group(&kind.group(group)).unwrap();
            }
        } else {
            e.pause_group_in("paused", 2 * DAY_MILLIS).unwrap();
            e.set_broadcast_in("declared", true).unwrap();
            let subscription = Subscription::to("", "subscribed");
            e.subscribe(&subscription, MemberId::new(1)).unwrap();
        }
        wait(&mut e, DAY_MILLIS);
        if is_removed {
            for group in ["", "g"] {
                e.remove_group(&LogId::root(), group).unwrap();
            }
        }
        wait(&mut e, 30_000);
        let e = start(&fs, StorageMode::PerStreamLogs);
        assert!(e.groups_where(|group| group.touched).is_empty());
    }
}

/// At most one group a second, once a day. If one fails, the others have their turn nevertheless, and it is written with its next save.
#[test]
fn the_broker_writes_one_group_after_the_other() {
    let (fs, control) = FaultFs::new(Fs::new());
    let mut e = start(&fs, StorageMode::PerStreamLogs);
    let kind = &kinds()[0];
    kind.publish(&mut e, 0).unwrap();
    for group in ["", "a", "b", "c"] {
        kind.reads(&mut e, group, 0..1);
        e.save_group(&kind.group(group)).unwrap();
    }
    let changes = |e: &mut TestEngine<_>, millis| {
        let before = control.change_count();
        wait(e, millis);
        control.change_count() - before
    };
    for is_broken in [false, true] {
        assert_eq!(changes(&mut e, DAY_MILLIS - 5_000), 0);
        control.fail_change_on(u64::from(is_broken));
        let seconds = (0..10).map(|_| changes(&mut e, 1_000));
        let steps: Vec<_> = seconds.filter(|changes| *changes > 0).collect();
        // The position, and the delivery counts, which are at both ends of their slot, and a sync for each.
        assert_eq!(steps, [if is_broken { 1 } else { 5 }, 5, 5, 5]);
        assert_eq!(e.housekeeping_failures().positions, u64::from(is_broken));
    }
    for (group, is_new) in [("c", true), ("b", false)] {
        let before = control.change_count();
        e.save_group(&kind.group(group)).unwrap();
        assert_eq!(control.change_count() > before, is_new, "{group}");
    }
}

/// If everything is in memory, nothing is written.
#[test]
fn a_broker_without_files_writes_none() {
    let fs = EphemeralFs::new();
    let mut e = start(&fs, StorageMode::PerStreamLogs);
    let kind = &kinds()[0];
    kind.publish(&mut e, 0).unwrap();
    for group in ["", "g"] {
        kind.reads(&mut e, group, 0..1);
    }
    let before = fs.list().unwrap();
    wait(&mut e, DAY_MILLIS + 30_000);
    assert_eq!(fs.list().unwrap(), before);
}

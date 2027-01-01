// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for what the disk knows about a group. All of it is the same for every kind of stream.

use super::*;
use ironbus_storage::limited::LimitedFs;
use ironbus_storage::sim::{seeds, SplitMix64};
use std::collections::BTreeSet;

/// How many messages there are. If every fourth of them is not confirmed, there are ten gaps. The slots of the file with the position
/// only have room for two of the stretches between them.
const MESSAGES: u32 = 40;

fn start<F: Filesystem + Clone>(kind: &Kind<F>, fs: &F, checkpoint_interval: u64) -> TestEngine<F> {
    try_to_start(kind, fs, checkpoint_interval).unwrap()
}

fn try_to_start<F: Filesystem + Clone>(
    kind: &Kind<F>,
    fs: &F,
    checkpoint_interval: u64,
) -> Result<TestEngine<F>, EngineError> {
    let config = EngineConfig {
        storage_mode: kind.storage_mode,
        checkpoint_interval,
        ..config(MESSAGES + 1, 5)
    };
    let mut e = Engine::open(fs.clone(), Arc::new(ManualClock::new()), config)?;
    (kind.declare)(&mut e)?;
    Ok(e)
}

/// Gets all messages that the group can get, with their numbers.
fn take_all<F: Filesystem + Clone>(
    kind: &Kind<F>,
    e: &mut TestEngine<F>,
    group: &str,
) -> Vec<(u32, LeaseToken)> {
    let next = || match (kind.poll)(e, group, 0).unwrap() {
        Poll::Message(d) => Some((
            u32::from_le_bytes(d.record.payload[..].try_into().unwrap()),
            d.token,
        )),
        Poll::Idle => None,
        other => panic!("{}: {other:?}", kind.name),
    };
    std::iter::from_fn(next).collect()
}

fn confirm<F: Filesystem + Clone>(
    kind: &Kind<F>,
    e: &mut TestEngine<F>,
    group: &str,
    token: &LeaseToken,
) {
    assert_eq!(
        (kind.ack)(e, group, token),
        AckResult::Acked,
        "{}",
        kind.name
    );
}

/// Publishes the messages, and confirms them, the last one first, but not every fourth.
fn leave_gaps<F: Filesystem + Clone>(kind: &Kind<F>, e: &mut TestEngine<F>, group: &str) {
    for number in 0..MESSAGES {
        kind.publish(e, number).unwrap();
    }
    confirm_most(kind, e, group);
}

fn confirm_most<F: Filesystem + Clone>(kind: &Kind<F>, e: &mut TestEngine<F>, group: &str) {
    for (number, token) in take_all(kind, e, group).iter().rev() {
        if number % 4 != 0 {
            confirm(kind, e, group, token);
        }
    }
}

/// The messages that are left then.
fn gaps() -> Vec<u32> {
    (0..MESSAGES).step_by(4).collect()
}

/// Also if there are many gaps before it.
#[test]
fn after_a_stop_no_confirmed_message_comes_again() {
    for (kind, group) in kinds_and_groups() {
        let fs = InMemoryFs::new();
        let mut e = start(&kind, &fs, 1024);
        leave_gaps(&kind, &mut e, group);
        e.checkpoint_all_groups().unwrap();
        // Each start finds what the one before has found.
        for _ in 0..3 {
            drop(e);
            e = start(&kind, &fs, 1024);
            let held = take_all(&kind, &mut e, group);
            let numbers: Vec<_> = held.iter().map(|(number, _)| *number).collect();
            assert_eq!(numbers, gaps(), "{}, {group}", kind.name);
            e.checkpoint_all_groups().unwrap();
        }
    }
}

/// `--checkpoint-interval` says how many, also if there is a message before them that is not confirmed.
#[test]
fn after_a_crash_only_a_few_confirmed_messages_come_again() {
    const INTERVAL: usize = 8;
    // In this order, there are more and more gaps at first. The first message is never confirmed.
    let odd = (1..MESSAGES).step_by(2);
    let order: Vec<_> = odd.chain((2..MESSAGES).step_by(2)).collect();
    for (kind, group) in kinds_and_groups() {
        for count in 1..=order.len() {
            let fs = InMemoryFs::new();
            let mut e = start(&kind, &fs, INTERVAL as u64);
            for number in 0..MESSAGES {
                kind.publish(&mut e, number).unwrap();
            }
            let held = take_all(&kind, &mut e, group);
            let mut saves = 0;
            for &number in &order[..count] {
                confirm(&kind, &mut e, group, &held[number as usize].1);
                saves += usize::from(e.save_group_if_due(&kind.group(group)).unwrap());
            }
            assert_eq!(saves, count / INTERVAL, "{}, {group}", kind.name);
            drop(e);

            let left = take_all(&kind, &mut start(&kind, &fs, 1024), group);
            let left: BTreeSet<_> = left.iter().map(|(number, _)| *number).collect();
            let since_the_last_save = &order[count - count % INTERVAL..];
            let expected = since_the_last_save.iter().copied().chain([0]);
            assert_eq!(left, expected.collect(), "{}, {group}, {count}", kind.name);
        }
    }
}

/// What is left of these confirmed messages in the short form of a position: those before the first gap, and two stretches after it.
fn short_form(done: &BTreeSet<u32>) -> BTreeSet<u32> {
    let (mut stretches, mut was_done) = (0, true);
    let kept = (0..MESSAGES).take_while(|number| {
        let is_done = done.contains(number);
        stretches += usize::from(is_done && !was_done);
        was_done = is_done;
        stretches <= 2
    });
    kept.filter(|number| done.contains(number)).collect()
}

/// The broker ends at any time, the power can fail while the disk has written some of the blocks, and a sync can fail. The last position that
/// was saved is still there then, or a later one. There is never less than that.
#[test]
fn no_power_failure_costs_a_saved_position() {
    for (kind, group) in kinds_and_groups() {
        let (mut saves, mut interrupted) = (0, 0);
        for seed in seeds(0..40) {
            let mut random = SplitMix64::new(seed);
            let mut below = |end: usize| usize::try_from(random.next_u64() % end as u64).unwrap();
            let disk = InMemoryFs::new();
            let mut e = start(&kind, &FaultFs::new(disk.clone()).0, 1024);
            for number in 0..MESSAGES {
                kind.publish(&mut e, number).unwrap();
            }
            drop(e);
            // What the group had confirmed at the last save, and at later ones that have failed.
            let mut can_be = vec![BTreeSet::new()];
            // After more starts, the messages would have been delivered too often.
            for _ in 0..5 {
                let (fs, control) = FaultFs::new(disk.clone());
                let mut e = start(&kind, &fs, 1024);
                let mut held = take_all(&kind, &mut e, group);
                let mut done: BTreeSet<_> = (0..MESSAGES).collect();
                for (number, _) in &held {
                    done.remove(number);
                }
                let context = format!("{}, {group}, {seed}", kind.name);
                assert!(can_be.contains(&done), "{context}: {done:?}, {can_be:?}");
                control.stop_after(control.change_count() + below(30) as u64);
                for _ in 0..below(6) {
                    // If there is nothing new, nothing is saved. But what the start has found need not be on the disk yet.
                    if held.is_empty() {
                        break;
                    }
                    for _ in 0..(1 + below(3)).min(held.len()) {
                        let (number, token) = held.swap_remove(below(held.len()));
                        confirm(&kind, &mut e, group, &token);
                        done.insert(number);
                    }
                    if below(5) == 0 {
                        control.fail_sync_on(1 + below(2) as u64);
                    }
                    let is_saved = e.checkpoint_all_groups().is_ok();
                    let known = e.group_at(&kind.log_id(), group);
                    if is_saved && known.is_some_and(|known| known.unsaved() == 0) {
                        can_be.clear();
                        saves += 1;
                    } else {
                        interrupted += 1;
                        let least = can_be.iter().map(BTreeSet::len).min();
                        let short = short_form(&done);
                        if Some(short.len()) > least {
                            can_be.push(short);
                        }
                    }
                    can_be.push(done.clone());
                }
                drop(e);
                if below(2) == 0 {
                    disk.simulate_power_loss_with(below(usize::MAX) as u64);
                }
            }
        }
        let least = saves.min(interrupted);
        assert!(least > 60, "{}, {group}: {saves}, {interrupted}", kind.name);
    }
}

/// Retention keeps messages for a group from the first time on that somebody looks for some, also if the broker crashes before the group
/// has confirmed anything.
#[test]
fn a_start_knows_all_groups_that_somebody_has_read() {
    for (kind, group) in kinds_and_groups() {
        let fs = InMemoryFs::new();
        let start = || {
            let config = EngineConfig {
                storage_mode: kind.storage_mode,
                log: LogConfig::new(400).unwrap(),
                max_messages: 5,
                ..config(MESSAGES + 1, 5)
            };
            let mut e = Engine::open(fs.clone(), Arc::new(ManualClock::new()), config).unwrap();
            (kind.declare)(&mut e).unwrap();
            e
        };
        let mut e = start();
        // There is nothing yet.
        kind.reads(&mut e, group, 0..0);
        drop(e);

        let mut e = start();
        for number in 0..MESSAGES {
            kind.publish(&mut e, number).unwrap();
        }
        kind.reads(&mut e, group, 0..MESSAGES);
        kind.publish(&mut e, MESSAGES).unwrap();
        let first = kind.log(&e).earliest_offset();
        assert!(first > Offset::ZERO, "{}, {group}", kind.name);
    }
}

/// The broker can be killed while it saves that there is a new group. If the next start finds something of that, retention relies on it. So
/// a power failure must not take it away. If one step of that start fails, the next save makes up for it.
#[test]
fn a_new_group_that_a_start_has_found_stays() {
    for (kind, group) in kinds_and_groups() {
        let is_known = |e: &TestEngine<_>| {
            let resumed = e.group_at(&kind.log_id(), group);
            resumed.is_some_and(|g| g.touched)
        };
        // Returns whether the next start knows the group, and how many steps it has.
        let run = |changes: u64, failing: u64| {
            let fs = InMemoryFs::new();
            let (killed, control) = FaultFs::new(fs.clone());
            let mut e = start(&kind, &killed, 1024);
            control.stop_after(control.change_count() + changes);
            (kind.poll)(&mut e, group, 0).unwrap();
            drop(e);

            let (disk, control) = FaultFs::new(fs.clone());
            control.fail_change_on(failing);
            let Ok(mut e) = try_to_start(&kind, &disk, 1024) else {
                assert_ne!(failing, 0);
                return (false, 0);
            };
            let (was_known, steps) = (is_known(&e), control.change_count());
            control.fail_change_on(0);
            if failing > 0 {
                e.save_group(&kind.group(group)).unwrap();
            }
            drop(e);
            fs.simulate_power_loss();
            let e = start(&kind, &FaultFs::new(fs).0, 1024);
            let context = format!("{}, {group}: {changes}, {failing}", kind.name);
            assert_eq!(is_known(&e), was_known, "{context}");
            (was_known, steps)
        };
        let mut found = Vec::new();
        for changes in 0..8 {
            let (was_known, steps) = run(changes, 0);
            found.push(was_known);
            for failing in 1..=steps {
                run(changes, failing);
            }
        }
        // It is known from the moment on in which there is something of it.
        let since = found.iter().position(|is_known| *is_known).unwrap();
        assert!((1..5).contains(&since), "{}: {found:?}", kind.name);
        assert!(found[since..].iter().all(|is_known| *is_known));
    }
}

/// A save that could not sync the directory of a new file has failed. The next one does it, so that no power failure takes the file away.
#[test]
fn a_failed_sync_of_the_directory_is_repeated() {
    for (kind, group) in kinds_and_groups() {
        for good in 0..3 {
            let fs = InMemoryFs::new();
            let (failing, control) = FaultFs::new(fs.clone());
            let mut e = start(&kind, &failing, 1024);
            kind.publish(&mut e, 0).unwrap();
            control.fail_sync_dir_after(control.sync_dir_count() + good + 1);
            assert_eq!(take_all(&kind, &mut e, group).len(), 1);
            let _ = e.save_group(&kind.group(group));
            control.fail_sync_dir_after(0);
            e.save_group(&kind.group(group)).unwrap();
            drop(e);

            // It is still known that the group has got the message once.
            fs.simulate_power_loss();
            let mut e = start(&kind, &FaultFs::new(fs).0, 1024);
            let Poll::Message(again) = (kind.poll)(&mut e, group, 0).unwrap() else {
                panic!("{}, {group}: the message is gone", kind.name);
            };
            assert_eq!(again.deliveries, 2, "{}, {group}: {good}", kind.name);
        }
    }
}

/// The same for a consumer that reads many messages at once, also if it only says how far it is.
#[test]
fn a_start_knows_all_streaming_groups() {
    let consumer = MemberId::new(1);
    let courses = ["", "s"].map(|stream| [(stream, false), (stream, true)]);
    for (stream, only_commits) in courses.concat() {
        let fs = InMemoryFs::new();
        let start =
            || Engine::open(fs.clone(), Arc::new(ManualClock::new()), config(10, 5)).unwrap();
        let mut e = start();
        e.declare_stream("s").unwrap();
        let to = Subscription {
            streaming: Streaming::Only,
            ..Subscription::to(stream, "g")
        };
        e.subscribe(&to, consumer).unwrap();
        if only_commits {
            e.stream_commit_in_stream(stream, "g", Offset::ZERO)
                .unwrap();
        } else {
            let window = Window::new(Offset::ZERO, 10, None);
            e.stream_fetch_in_stream(stream, "g", consumer, window)
                .unwrap();
        }
        drop(e);

        let e = start();
        let resumed = e.group_at(&LogId::whole(stream).unwrap(), "g");
        assert!(
            resumed.is_some_and(|g| g.touched),
            "{stream:?} {only_commits}"
        );
    }
}

/// A consumer gets its messages also if the broker cannot write down that there is a new group. The next save does it.
#[test]
fn a_new_group_that_cannot_be_saved_gets_its_messages() {
    for (kind, group) in kinds_and_groups() {
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut e = start(&kind, &fs, 1024);
        kind.publish(&mut e, 0).unwrap();
        control.set_fail_write(true);
        assert!(matches!(
            (kind.poll)(&mut e, group, 0).unwrap(),
            Poll::Message(_)
        ));
        let failures = e.housekeeping_failures().positions;
        // A group of a stream with priority levels is in each of them.
        assert_eq!(failures, if kind.name == "priority" { 2 } else { 1 });
        control.set_fail_write(false);
        for is_due in [true, false] {
            let is_saved = e.save_group_if_due(&kind.group(group)).unwrap();
            assert_eq!(is_saved, is_due, "{}, {group}", kind.name);
        }
        drop(e);

        let e = start(&kind, &fs, 1024);
        let resumed = e.group_at(&kind.log_id(), group);
        assert!(resumed.is_some_and(|g| g.touched), "{}, {group}", kind.name);
    }
}

/// If the disk is full, not everything may get there. This is not tried again at each request, but when the broker stops.
#[test]
fn a_stop_saves_what_had_no_room_before() {
    for (kind, group) in kinds_and_groups() {
        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 1 << 28);
        let mut e = start(&kind, &fs, 8);
        for number in 0..MESSAGES {
            kind.publish(&mut e, number).unwrap();
        }
        let held = take_all(&kind, &mut e, group);
        let mut confirmed = held.iter().filter(|(number, _)| number % 4 != 0);
        // The files of the group get their space.
        confirm(&kind, &mut e, group, &confirmed.next().unwrap().1);
        e.checkpoint_all_groups().unwrap();
        for (_, token) in confirmed {
            confirm(&kind, &mut e, group, token);
        }
        let free = disk.free();
        disk.set_free(0);
        for is_due in [true, false, false] {
            let is_saved = e.save_group_if_due(&kind.group(group)).unwrap();
            assert_eq!(is_saved, is_due, "{}, {group}", kind.name);
        }
        disk.set_free(free);
        e.checkpoint_all_groups().unwrap();
        drop(e);

        let left = take_all(&kind, &mut start(&kind, &fs, 1024), group);
        let left: Vec<_> = left.iter().map(|(number, _)| *number).collect();
        assert_eq!(left, gaps(), "{}, {group}", kind.name);
    }
}

/// How often the messages of a group have been delivered is in a file of its own. It is only written if that has changed, and then it
/// costs the disk less than the whole slot.
#[test]
fn the_same_delivery_counts_are_written_once() {
    for (kind, group) in kinds_and_groups() {
        let context = format!("{}, {group}", kind.name);
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        // How many blocks a save has written, and whether it has worked.
        let save = |e: &mut TestEngine<_>| {
            let before = fs.bytes_written();
            let is_saved = e.save_group(&kind.group(group)).is_ok();
            ((fs.bytes_written() - before) / 4096, is_saved)
        };
        let take = |e: &mut TestEngine<_>, number: u32| {
            kind.publish(e, number).unwrap();
            take_all(&kind, e, group).remove(0).1
        };
        let mut e = start(&kind, &fs, 1024);
        let token = take(&mut e, 0);
        save(&mut e);
        // It is still held, and still for the first time.
        assert_eq!(save(&mut e), (0, true), "{context}");
        confirm(&kind, &mut e, group, &token);
        let (both, _) = save(&mut e);
        assert!((3..=4).contains(&both), "{context}: {both}");
        for number in 1..4 {
            let token = take(&mut e, number);
            confirm(&kind, &mut e, group, &token);
            assert_eq!(save(&mut e), (1, true), "{context}");
        }
        drop(e);

        let mut e = start(&kind, &fs, 1024);
        let token = take(&mut e, 4);
        confirm(&kind, &mut e, group, &token);
        assert_eq!(save(&mut e), (1, true), "{context}");
        // After a save that has failed, nobody knows which counts the file has.
        let token = take(&mut e, 5);
        control.fail_sync_on(1);
        assert!(!save(&mut e).1, "{context}");
        confirm(&kind, &mut e, group, &token);
        let (both, _) = save(&mut e);
        assert!((3..=4).contains(&both), "{context}: {both}");
    }
}

/// If the disk has everything about the groups of a stream, it costs nothing to close it.
#[test]
fn a_stream_is_closed_without_a_write() {
    let kind = kinds().into_iter().find(|kind| kind.name == "named");
    let (kind, group) = (kind.unwrap(), "g");
    let fs = InMemoryFs::new();
    let mut e = start(&kind, &fs, 1024);
    kind.publish(&mut e, 0).unwrap();
    for (_, token) in take_all(&kind, &mut e, group) {
        confirm(&kind, &mut e, group, &token);
    }
    let stream = kind.log_id().stream;
    e.evict_named_stream(&stream).unwrap();
    let written = fs.bytes_written();
    for _ in 0..3 {
        // This opens it again.
        assert!(take_all(&kind, &mut e, group).is_empty());
        assert!(e.streams.is_open(&stream));
        e.evict_named_stream(&stream).unwrap();
        assert!(e.group_at(&kind.log_id(), group).is_none());
        assert_eq!(fs.bytes_written(), written);
    }
}

/// If there is no room for all that a group has confirmed, what is on the disk stays there if it is more than what there is room for.
#[test]
fn a_full_disk_does_not_cost_what_is_saved() {
    type Fs = LimitedFs<InMemoryFs>;
    type Save = fn(&Kind<Fs>, &mut TestEngine<Fs>);
    let saves: [(&str, Save); 3] = [
        ("stop", |_, e| e.checkpoint_all_groups().unwrap()),
        ("close", |kind, e| {
            if kind.name == "named" {
                e.evict_named_stream(&kind.log_id().stream).unwrap();
            }
        }),
        ("daily", |_, e| {
            e.log
                .clock_clone()
                .advance_monotonic_nanos(25 * 3_600 * 1_000_000_000);
            for _ in 0..100 {
                e.do_what_is_due();
                e.log
                    .clock_clone()
                    .advance_monotonic_nanos(60 * 1_000_000_000);
            }
        }),
    ];
    for (kind, group) in kinds_and_groups() {
        for ((name, save), is_more) in saves.iter().flat_map(|save| [(save, false), (save, true)]) {
            let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 1 << 28);
            let mut e = start(&kind, &fs, 1024);
            leave_gaps(&kind, &mut e, group);
            kind.publish(&mut e, MESSAGES).unwrap();
            let last = take_all(&kind, &mut e, group).remove(0);
            e.checkpoint_all_groups().unwrap();
            if is_more {
                confirm(&kind, &mut e, group, &last.1);
            }
            let free = disk.free();
            disk.set_free(0);
            save(&kind, &mut e);
            // The broker crashes.
            drop(e);
            disk.set_free(free);

            let left = take_all(&kind, &mut start(&kind, &fs, 1024), group);
            let left: Vec<_> = left.iter().map(|(number, _)| *number).collect();
            let expected = [gaps(), vec![last.0]].concat();
            assert_eq!(left, expected, "{}, {group}, {name}, {is_more}", kind.name);
        }
    }
}

/// There is always room for the position and two stretches after it. They take the place of older ones if they say more.
#[test]
fn a_full_disk_still_has_room_for_a_part() {
    let steps = [vec![1, 3, 5, 7], vec![0]];
    for (kind, group) in kinds_and_groups() {
        for (count, saved) in [(1, vec![1, 3]), (2, vec![0, 1, 3, 5])] {
            let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 1 << 28);
            let mut e = start(&kind, &fs, 1024);
            for number in 0..MESSAGES {
                kind.publish(&mut e, number).unwrap();
            }
            let held = take_all(&kind, &mut e, group);
            // The files of the group get their space.
            e.checkpoint_all_groups().unwrap();
            let free = disk.free();
            disk.set_free(0);
            for confirmed in &steps[..count] {
                for number in confirmed {
                    confirm(&kind, &mut e, group, &held[*number].1);
                }
                e.checkpoint_all_groups().unwrap();
            }
            drop(e);
            disk.set_free(free);

            let left = take_all(&kind, &mut start(&kind, &fs, 1024), group);
            let left: Vec<_> = left.iter().map(|(number, _)| *number).collect();
            let expected = (0..MESSAGES).filter(|number| !saved.contains(number));
            let expected: Vec<_> = expected.collect();
            assert_eq!(left, expected, "{}, {group}, {count}", kind.name);
        }
    }
}

/// If the log has lost messages, for example after a power failure, others get their places. What the disk says about the lost ones must go
/// then, also if it says more than what there is room for. Otherwise, the group would miss the new ones.
#[test]
fn a_full_disk_does_not_keep_what_is_wrong() {
    const LEFT: u32 = 30;
    for (kind, group) in kinds_and_groups() {
        for (is_running, is_closed) in [(false, false), (true, false), (false, true), (true, true)]
        {
            if is_closed && kind.name != "named" {
                continue;
            }
            let (small, disk) = LimitedFs::new(InMemoryFs::new(), 1 << 28);
            let (fs, control) = FaultFs::new(small);
            let mut e = start(&kind, &fs, 1024);
            for number in 0..LEFT {
                kind.publish(&mut e, number).unwrap();
            }
            let (segment, end) = newest_segment(&kind, &e);
            for number in LEFT..MESSAGES {
                kind.publish(&mut e, number).unwrap();
            }
            confirm_most(&kind, &mut e, group);
            e.checkpoint_all_groups().unwrap();
            if is_running {
                let known = e.group_at_mut(&kind.log_id(), group).unwrap();
                assert!(known.forget_from(LEFT.into()));
            } else {
                drop(e);
                segment.set_len(end).unwrap();
                // This start cannot correct it.
                control.set_fail_write(true);
                e = start(&kind, &fs, 1024);
                control.set_fail_write(false);
                for number in LEFT..MESSAGES {
                    kind.publish(&mut e, number).unwrap();
                }
            }
            let free = disk.free();
            disk.set_free(0);
            if is_closed {
                e.evict_named_stream(&kind.log_id().stream).unwrap();
            } else {
                e.checkpoint_all_groups().unwrap();
            }
            drop(e);
            disk.set_free(free);

            let left = take_all(&kind, &mut start(&kind, &fs, 1024), group);
            let new = left.iter().map(|(number, _)| *number);
            let new: Vec<_> = new.filter(|number| *number >= LEFT).collect();
            let expected: Vec<_> = (LEFT..MESSAGES).collect();
            assert_eq!(new, expected, "{}, {group}, {is_running}", kind.name);
        }
    }
}

/// And the group stays in memory while its stream is closed.
#[test]
fn a_group_does_not_forget_what_the_disk_has_no_room_for() {
    let named = kinds().into_iter().find(|kind| kind.name == "named");
    let (kind, group) = (named.unwrap(), "g");
    let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 1 << 20);
    let mut e = start(&kind, &fs, 1024);
    leave_gaps(&kind, &mut e, group);
    e.checkpoint_all_groups().unwrap();
    drop(e);

    let mut e = start(&kind, &fs, 1024);
    let first = (kind.poll)(&mut e, group, 0).unwrap();
    confirm(&kind, &mut e, group, &message(first).token);
    let log = kind.log_id();
    let free = disk.free();
    disk.set_free(0);
    e.evict_named_stream(&log.stream).unwrap();
    assert!(e.group_at(&log, group).is_some());
    disk.set_free(free);
    // This opens the stream again.
    kind.publish(&mut e, MESSAGES).unwrap();
    e.evict_named_stream(&log.stream).unwrap();
    assert!(e.group_at(&log, group).is_none());

    let left = take_all(&kind, &mut e, group);
    let left: Vec<_> = left.iter().map(|(number, _)| *number).collect();
    assert_eq!(left, [&gaps()[1..], &[MESSAGES]].concat());
}

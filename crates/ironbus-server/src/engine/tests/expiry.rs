// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for groups that nobody uses any more.

use super::consumer::{Fs, CONSUMER, GROUP};
use super::idle::wait;
use super::members::in_metrics;
use super::*;
use ironbus_core::keyshared::{KeyOrdering, MemberId};
use ironbus_storage::sim::{seeds, SplitMix64};

/// After this time, a group expires.
const EXPIRY_MS: u64 = 600_000;

/// The broker notices it within this time.
const ROUND_MS: u64 = 10_000;

/// Retention keeps only messages that a group needs, apart from the newest segment.
fn config_of<F: Filesystem>(kind: &Kind<F>) -> EngineConfig {
    EngineConfig {
        storage_mode: kind.storage_mode,
        max_messages: 1,
        ..small_segment_config()
    }
}

fn start<F: Filesystem + Clone>(fs: F, config: &EngineConfig) -> TestEngine<F> {
    let mut e = Engine::open(fs, Arc::new(ManualClock::new()), config.clone()).unwrap();
    e.set_group_expiry(EXPIRY_MS);
    e
}

/// A broker with ten messages, of which `group` has confirmed the first three. All of this is on the disk.
fn with_group<F: Filesystem + Clone>(fs: F, kind: &Kind<F>, group: &str) -> TestEngine<F> {
    let mut e = start(fs, &config_of(kind));
    (kind.declare)(&mut e).unwrap();
    // Without a group, no message would stay.
    poll(&mut e, kind, group);
    for number in 0..10 {
        kind.publish(&mut e, number).unwrap();
    }
    assert_eq!(read_some(&mut e, kind, group, 3), [0, 1, 2]);
    // Nobody confirms this one.
    poll(&mut e, kind, group);
    e.save_group(&kind.group(group)).unwrap();
    e
}

fn poll<F: Filesystem + Clone>(e: &mut TestEngine<F>, kind: &Kind<F>, group: &str) -> Poll {
    let now = e.now_monotonic();
    (kind.poll)(e, group, now).unwrap()
}

/// Reads and confirms up to `max` messages, and returns their numbers.
fn read_some<F: Filesystem + Clone>(
    e: &mut TestEngine<F>,
    kind: &Kind<F>,
    group: &str,
    max: usize,
) -> Vec<u32> {
    let (mut numbers, mut is_told) = (Vec::new(), false);
    while numbers.len() < max {
        match poll(e, kind, group) {
            Poll::Message(d) => {
                assert_eq!((kind.ack)(e, group, &d.token), AckResult::Acked);
                numbers.push(u32::from_le_bytes(d.record.payload[..].try_into().unwrap()));
            }
            // It hears that some are gone before it gets the first one.
            Poll::Truncated { .. } => {
                assert!(numbers.is_empty() && !is_told, "{}", kind.name);
                is_told = true;
            }
            _ => break,
        }
    }
    numbers
}

/// How far a group is that is in memory. The group without a name does not count if nobody has read it.
fn position<F: Filesystem + Clone>(e: &TestEngine<F>, kind: &Kind<F>, group: &str) -> Option<u64> {
    let group = e.group_at(&kind.log_id(), group).filter(|g| g.touched)?;
    Some(group.backlog.committed().get())
}

/// Whether a group is nowhere any more, and retention keeps nothing for it.
fn is_gone<F: Filesystem + Clone>(e: &TestEngine<F>, kind: &Kind<F>, group: &str) -> bool {
    let logs = e.logs_of_group(&kind.group(group));
    logs.iter().all(|log| {
        // The default stream always has the group without a name, and its files.
        let is_always_there = kind.stream.is_empty() && group.is_empty();
        let is_in_memory = e.group_at(log, group).is_some_and(|g| g.touched);
        let is_on_disk = !is_always_there && e.is_saved(log, group).unwrap();
        !is_in_memory && !is_on_disk && e.first_needed(log, u64::MAX) == u64::MAX
    })
}

/// Retention keeps messages for a group that nobody uses any more. After some time, the group goes, and so do they. Whoever
/// comes back then begins with the first message that is there. After a restart, everything is the same.
#[test]
fn a_group_that_nobody_uses_expires() {
    for (kind, group) in kinds_and_groups::<Fs>() {
        let name = format!("{} {group:?}", kind.name);
        let fs = Fs::new();
        let mut e = with_group(fs.clone(), &kind, group);
        let first_kept = |e: &TestEngine<Fs>| kind.log(e).earliest_offset().get();
        wait(&mut e, EXPIRY_MS - 1);
        assert_eq!(position(&e, &kind, group), Some(3), "{name}");
        assert!(first_kept(&e) <= 3, "{name}");
        let events = logged(|| {
            wait(&mut e, ROUND_MS + 1);
        });
        assert!(is_gone(&e, &kind, group), "{name}");
        let first = first_kept(&e);
        assert!(first > 3, "{name}: {first}");
        // It has one position for each priority level.
        let parts = e.logs_of_group(&kind.group(group)).len();
        assert_eq!(events.len(), parts, "{name}: {events:?}");
        let fields = format!(r#""group":"{group}","confirmed":3,"end":10"#);
        assert!(events.iter().any(|event| event.contains(&fields)), "{name}");

        // Nothing is left of it that a start could find.
        e.checkpoint_all_groups().unwrap();
        drop(e);
        let mut e = start(fs, &config_of(&kind));
        assert!(is_gone(&e, &kind, group), "{name}");
        kind.publish(&mut e, 10).unwrap();
        let numbers = read_some(&mut e, &kind, group, 20);
        let first = u32::try_from(first).unwrap();
        assert_eq!(numbers, (first..11).collect::<Vec<_>>(), "{name}");
    }
}

/// A group that comes back is saved like a new one, although it is not as far as the old one was.
#[test]
fn a_group_that_comes_back_is_saved() {
    for (kind, group) in kinds_and_groups::<Fs>() {
        let name = format!("{} {group:?}", kind.name);
        let fs = Fs::new();
        // All messages stay.
        let config = EngineConfig {
            max_messages: 0,
            ..config_of(&kind)
        };
        let mut e = start(fs.clone(), &config);
        (kind.declare)(&mut e).unwrap();
        for number in 0..10 {
            kind.publish(&mut e, number).unwrap();
        }
        assert_eq!(read_some(&mut e, &kind, group, 5), [0, 1, 2, 3, 4]);
        e.save_group(&kind.group(group)).unwrap();
        wait(&mut e, EXPIRY_MS + ROUND_MS);
        assert_eq!(position(&e, &kind, group), None, "{name}");
        assert_eq!(read_some(&mut e, &kind, group, 2), [0, 1], "{name}");
        e.checkpoint_all_groups().unwrap();
        drop(e);
        let mut e = start(fs, &config);
        assert_eq!(read_some(&mut e, &kind, group, 2), [2, 3], "{name}");
    }
}

/// The time begins anew with a start of the broker, because the disk does not say when a group was used last.
#[test]
fn the_time_of_a_group_begins_with_the_broker() {
    for (kind, group) in kinds_and_groups::<Fs>() {
        let fs = Fs::new();
        let mut e = with_group(fs.clone(), &kind, group);
        wait(&mut e, EXPIRY_MS - 1);
        drop(e);
        let mut e = start(fs, &config_of(&kind));
        wait(&mut e, EXPIRY_MS - 1);
        assert_eq!(position(&e, &kind, group), Some(3), "{}", kind.name);
        wait(&mut e, ROUND_MS + 1);
        assert!(is_gone(&e, &kind, group), "{}", kind.name);
    }
}

/// Without the setting, a group stays, however long nobody uses it.
#[test]
fn no_group_expires_by_default() {
    const YEAR_MS: u64 = 365 * 24 * 3_600_000;
    for (kind, group) in kinds_and_groups::<Fs>() {
        let mut e = with_group(Fs::new(), &kind, group);
        e.set_group_expiry(0);
        for _ in 0..100 {
            e.log.clock_clone().advance_millis(YEAR_MS);
            e.do_what_is_due();
        }
        assert_eq!(position(&e, &kind, group), Some(3), "{}", kind.name);
    }
}

/// Groups are used at random. Each of them is there for as long as it should be, and goes in time.
#[test]
fn a_group_in_use_stays() {
    /// How far a group is, when it was used last, until when it is paused, and whether it has a consumer.
    #[derive(Clone, Copy, Default)]
    struct Model {
        position: u64,
        used_at: u64,
        paused_until: u64,
        has_consumer: bool,
    }
    let kinds = |seed| kinds::<Fs>().into_iter().map(move |kind| (kind, seed));
    for (kind, seed) in seeds(7..8).flat_map(kinds) {
        let mut random = SplitMix64::new(seed);
        let mut e = start(Fs::new(), &config_of(&kind));
        (kind.declare)(&mut e).unwrap();
        let clock = e.log.clock_clone();
        // Only the default stream has a group without a name, and only streams with one log know their consumers.
        let groups = [if kind.stream.is_empty() { "" } else { "c" }, "a", "b"];
        let knows_consumers = ["default", "named", "shared"].contains(&kind.name);
        let mut model: [Option<Model>; 3] = [None; 3];
        let (mut expired, mut published) = (0, 0);
        for step in 0..3_000 {
            let at = usize::try_from(random.next_u64() % 3).unwrap();
            let (group, known) = (groups[at], model[at].as_mut());
            let name = format!("seed {seed}, {} {step}: {group:?}", kind.name);
            let now = clock.now_monotonic_nanos() / MS;
            let mut used = None;
            match (random.next_u64() % 12, known) {
                (0..=2, _) => {
                    wait(&mut e, 1 + random.next_u64() % (EXPIRY_MS / 2));
                }
                (3, _) => {
                    kind.publish(&mut e, published).unwrap();
                    published += 1;
                }
                (4, Some(known)) if knows_consumers => {
                    let to = Subscription::to(kind.stream, group);
                    e.subscribe(&to, CONSUMER).unwrap();
                    known.has_consumer = true;
                    used = Some(known);
                }
                (5, Some(known)) if known.has_consumer => {
                    e.unsubscribe(kind.stream, group, CONSUMER);
                    known.has_consumer = false;
                    used = Some(known);
                }
                (6, Some(known)) if !group.is_empty() => {
                    let millis = random.next_u64() % EXPIRY_MS;
                    e.pause_group_in_stream(kind.stream, group, millis).unwrap();
                    known.paused_until = now + millis;
                    used = Some(known);
                }
                // A group begins with this. If all consumers leave a new one before that, it goes at once.
                (_, known) => {
                    let read = read_some(&mut e, &kind, group, 1).len();
                    let position = position(&e, &kind, group).unwrap();
                    // A new group goes to the first message that is there.
                    let before = known.as_ref().map_or(0, |known| known.position);
                    let is_next = position == before + u64::try_from(read).unwrap();
                    assert!(is_next || before == 0, "{name}");
                    let known = match known {
                        Some(known) => known,
                        None => model[at].insert(Model::default()),
                    };
                    known.position = position;
                    used = Some(known);
                }
            }
            if let Some(used) = used {
                used.used_at = now;
            }
            let now = clock.now_monotonic_nanos() / MS;
            for (group, state) in groups.iter().zip(&mut model) {
                let Some(known) = state else { continue };
                let unused = now.saturating_sub(known.used_at.max(known.paused_until));
                let is_there = position(&e, &kind, group);
                if known.has_consumer || unused < EXPIRY_MS {
                    assert_eq!(is_there, Some(known.position), "{name}: {group:?}");
                } else if unused >= EXPIRY_MS + ROUND_MS {
                    assert_eq!(is_there, None, "{name}: {group:?}");
                }
                if is_there.is_none() {
                    *state = None;
                    expired += 1;
                }
            }
        }
        assert!(expired > 20, "{}: {expired}", kind.name);
    }
}

/// A consumer that always gets messages from the highest priority level uses the group in the other ones, too.
#[test]
fn a_group_stays_in_the_levels_that_wait_for_their_turn() {
    let [.., kind] = kinds::<Fs>();
    let mut e = with_group(Fs::new(), &kind, "g");
    for _ in 0..5 {
        let urgent = Destination {
            stream: kind.stream,
            subject: b"",
            priority: 1,
        };
        e.publish(&urgent, &append_at(b"urgent"), None).unwrap();
        wait(&mut e, EXPIRY_MS / 2);
        let urgent = message(poll(&mut e, &kind, "g"));
        assert_eq!(&urgent.record.payload[..], b"urgent");
        assert_eq!((kind.ack)(&mut e, "g", &urgent.token), AckResult::Acked);
        assert_eq!(position(&e, &kind, "g"), Some(3));
    }
}

/// Whoever settles a message, or asks for more time, uses the group, even if it does not ask for another message.
#[test]
fn a_group_is_in_use_as_long_as_somebody_works_on_a_message() {
    for kind in kinds::<Fs>() {
        for what in 0..4 {
            let mut e = with_group(Fs::new(), &kind, "g");
            let held = message(poll(&mut e, &kind, "g")).token;
            wait(&mut e, EXPIRY_MS - 1);
            let group = kind.group("g");
            match what {
                0 => assert_eq!((kind.ack)(&mut e, "g", &held), AckResult::Acked),
                1 => drop(e.give_back(&group, &held, u64::MAX).unwrap()),
                2 => drop(e.extend(&group, &held)),
                _ => drop(e.reject(&group, &held).unwrap()),
            }
            wait(&mut e, EXPIRY_MS - 1);
            assert!(position(&e, &kind, "g") >= Some(3), "{} {what}", kind.name);
            wait(&mut e, ROUND_MS + 1);
            assert!(is_gone(&e, &kind, "g"), "{} {what}", kind.name);
        }
    }
}

/// The operator has asked for a broadcast group by its name, so it waits for its consumer for good.
#[test]
fn a_broadcast_group_stays() {
    let [kind, ..] = kinds::<Fs>();
    let mut e = with_group(Fs::new(), &kind, "g");
    e.set_broadcast_in("all", true).unwrap();
    let first = kind.log(&e).earliest_offset();
    wait(&mut e, 10 * EXPIRY_MS);
    assert!(!e.has_group("g") && e.is_broadcast_in("all"));
    assert_eq!(kind.log(&e).earliest_offset(), first);
}

/// If somebody comes back to a group for which the operator wants all messages with the same key to go to the same consumer
/// (#64), they still do.
#[test]
fn a_group_that_shares_keys_does_so_again() {
    let [kind, ..] = kinds::<Fs>();
    let mut e = start(Fs::new(), &config_of(&kind));
    e.set_configured_key_shared_groups(["g".to_string()]);
    for _ in 0..2 {
        assert!(!e.has_group("g"));
        e.subscribe(&Subscription::to("", "g"), CONSUMER).unwrap();
        let ordering = e.key_ordering_in_stream("", "g");
        assert_eq!(ordering, KeyOrdering::KeyShared);
        kind.publish(&mut e, 0).unwrap();
        let now = e.now_monotonic();
        message(e.poll_in_member("g", CONSUMER, now).unwrap());
        e.unsubscribe("", "g", CONSUMER);
        wait(&mut e, EXPIRY_MS + ROUND_MS);
    }
}

/// A group that is only on the disk (#277) expires, too. Its time runs from its last use on.
#[test]
fn a_group_that_is_only_on_the_disk_expires() {
    const IDLE_MS: u64 = 60_000;
    let [kind, ..] = kinds::<Fs>();
    let mut config = config_of(&kind);
    config.group_idle_evict_ms = IDLE_MS;
    let mut e = start(Fs::new(), &config);
    kind.publish(&mut e, 0).unwrap();
    for group in ["used", "unused", "given-up"] {
        kind.reads(&mut e, group, 0..1);
    }
    let on_disk = |e: &TestEngine<Fs>| {
        assert!(!e.has_group("used") && !e.has_group("unused") && !e.has_group("given-up"));
        let saved = e.group_last_checkpointed.keys();
        saved.cloned().collect::<Vec<_>>()
    };
    wait(&mut e, IDLE_MS + ROUND_MS);
    assert_eq!(on_disk(&e), ["given-up", "unused", "used"]);
    for number in 1..10 {
        kind.publish(&mut e, number).unwrap();
    }
    e.unsubscribe("", "given-up", CONSUMER);
    e.evict_group_if_idle("given-up");
    assert_eq!(on_disk(&e), ["unused", "used"]);
    // Whoever reads all messages leaves a group that can go out of memory again.
    wait(&mut e, EXPIRY_MS - IDLE_MS - 2 * ROUND_MS);
    assert_eq!(read_some(&mut e, &kind, "used", 20).len(), 9);
    wait(&mut e, IDLE_MS + ROUND_MS);
    assert_eq!(on_disk(&e), ["used"]);
    assert!(!e.is_saved(&LogId::root(), "unused").unwrap());
    wait(&mut e, EXPIRY_MS - IDLE_MS - ROUND_MS - 1);
    assert_eq!(on_disk(&e), ["used"]);
    wait(&mut e, ROUND_MS + 1);
    assert!(on_disk(&e).is_empty());
    assert!(is_gone(&e, &kind, "used"));
}

/// If the disk refuses to delete something of a group, all of it stays, and goes in a later round. That is also so if the
/// broker stops before that.
#[test]
fn a_group_stays_until_its_files_can_go() {
    for (kind, group) in kinds_and_groups() {
        for is_stopped in [false, true] {
            let mut failed = 0;
            for change in 1.. {
                let name = format!("{} {group:?} {is_stopped} {change}", kind.name);
                let (fs, control) = FaultFs::new(InMemoryFs::new());
                let mut e = with_group(fs.clone(), &kind, group);
                wait(&mut e, EXPIRY_MS - ROUND_MS);
                control.fail_change_on(change);
                for _ in 0..2 * ROUND_MS / 1_000 {
                    if control.is_failure_pending() {
                        wait(&mut e, 1_000);
                    }
                }
                if control.is_failure_pending() {
                    break;
                }
                let failures = e.housekeeping_failures().idle_groups;
                if failures == 0 {
                    // It could not reserve the space for the next group without a name.
                    assert!(is_gone(&e, &kind, group), "{name}");
                    continue;
                }
                // The group is in each priority level, and this can have been the other one.
                let left = position(&e, &kind, group);
                let is_right = left == Some(3) || (left.is_none() && kind.name == "priority");
                assert!(is_right, "{name}: {left:?}");
                failed += u32::from(left.is_some());
                if is_stopped {
                    e.checkpoint_all_groups().unwrap();
                    drop(e);
                    e = start(fs, &config_of(&kind));
                    assert_eq!(position(&e, &kind, group), left, "{name}");
                    wait(&mut e, EXPIRY_MS);
                }
                wait(&mut e, ROUND_MS);
                assert!(is_gone(&e, &kind, group), "{name}");
            }
            // It has two files, and each of them needs a sync.
            assert!(failed >= 4, "{} {group:?}: {failed}", kind.name);
        }
    }
}

/// After a power loss in the middle of it, the group is there with its position, or it is gone.
#[test]
fn a_power_loss_leaves_no_half_group() {
    for (kind, group) in kinds_and_groups() {
        for changes in 0..12 {
            for bits in 0..4 {
                let name = format!("{} {group:?} {changes} {bits}", kind.name);
                let (fs, control) = FaultFs::new(InMemoryFs::new());
                let disk = fs.inner().clone();
                let mut e = with_group(fs, &kind, group);
                wait(&mut e, EXPIRY_MS - ROUND_MS);
                control.stop_after(control.change_count() + changes);
                wait(&mut e, 2 * ROUND_MS);
                drop(e);
                disk.simulate_power_loss_with(bits);
                let (fs, _control) = FaultFs::new(disk);
                let e = start(fs, &config_of(&kind));
                let position = position(&e, &kind, group);
                assert!([Some(3), None].contains(&position), "{name}: {position:?}");
                if changes == 0 {
                    assert_eq!(position, Some(3), "{name}");
                }
            }
        }
    }
}

/// A group that goes makes room for another one, and leaves nothing in the metrics.
#[test]
fn an_expired_group_makes_room() {
    for kind in kinds::<Fs>() {
        // The default stream always has a group without a name.
        let max_groups = if kind.stream.is_empty() { 2 } else { 1 };
        let config = EngineConfig {
            max_groups,
            ..config_of(&kind)
        };
        let mut e = start(Fs::new(), &config);
        (kind.declare)(&mut e).unwrap();
        kind.publish(&mut e, 0).unwrap();
        kind.reads(&mut e, GROUP, 0..1);
        assert_eq!(in_metrics(&e), [(0, 1)], "{}", kind.name);
        let refused = (kind.poll)(&mut e, "new", 0).unwrap_err().to_string();
        assert!(refused.contains("--group-expiry-ms"), "{refused}");
        wait(&mut e, EXPIRY_MS + ROUND_MS);
        kind.reads(&mut e, "new", 0..1);
        assert_eq!(in_metrics(&e), [], "{}", kind.name);
    }
}

/// A stream can be closed while its groups are in memory. They still expire.
#[test]
fn a_group_expires_although_its_stream_is_closed() {
    let (mut e, _control, _clock) = one_open_stream();
    e.set_group_expiry(EXPIRY_MS);
    publish_to(&mut e, "a", b"key");
    let to = Subscription::to("a", "g");
    let member = MemberId::new(0);
    e.subscribe(&to, member).unwrap();
    let held = message(poll_a(&mut e));
    e.ack_in_stream("a", "g", &held.token);
    close_a(&mut e);
    let log = LogId::whole("a").unwrap();
    wait(&mut e, 2 * EXPIRY_MS);
    assert!(e.group_at(&log, "g").is_some());
    e.unsubscribe("a", "g", member);
    wait(&mut e, EXPIRY_MS + ROUND_MS);
    assert!(e.group_at(&log, "g").is_none());
    assert!(!e.is_saved(&log, "g").unwrap());
    assert!(!e.is_named_stream_resident("a"));
}

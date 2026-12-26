// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for consumers that wait for something new. This is the same for every kind of stream.

use super::consumer::{group_of, kinds_with_key_order, Fs, Rig, CONSUMER, GROUP, OTHER};
use super::poll::kinds_with_subjects;
use super::*;
use ironbus_core::delay::{encode_delay_headers, Delay};
use ironbus_core::ttl::encode_ttl_headers;
use ironbus_proto::message::AckOp;
use std::time::{Duration, Instant};

/// A time that never ends, in nanoseconds.
const EVER: u64 = u64::MAX;

impl<F: Filesystem + Clone> Rig<F> {
    fn poll_as(&mut self, member: MemberId) -> Poll {
        let group = group_of(&self.kind);
        self.e.poll_group(&group, member).unwrap()
    }

    /// Checks that this consumer gets the message with this number now.
    fn gets(&mut self, member: MemberId, number: u32) -> LeaseToken {
        let d = message(self.poll_as(member));
        let name = self.kind.name;
        assert_eq!(d.record.payload[..], number.to_le_bytes(), "{name}");
        d.token
    }

    /// This consumer asks for a message, and there is none. `None` if it does not wait for one.
    fn try_wait(&mut self, member: MemberId) -> Option<Waiter> {
        let poll = self.poll_as(member);
        assert!(matches!(poll, Poll::Idle), "{}: {poll:?}", self.kind.name);
        self.e.wait_for(&group_of(&self.kind), member)
    }

    fn wait(&mut self, member: MemberId) -> Waiter {
        self.try_wait(member).expect(self.kind.name)
    }

    /// Checks after how many nanoseconds this consumer looks again, and how long it waits in all.
    fn waits(&mut self, member: MemberId, look_again: u64, limit: u64) {
        let waiter = self.wait(member);
        let times = [waiter.look_again, waiter.limit()];
        let expected = [look_again, limit].map(Duration::from_nanos);
        assert_eq!(times, expected, "{}", self.kind.name);
    }

    /// Lets both consumers share the keys.
    fn both_share_keys(&mut self) {
        self.shares_keys();
        self.joins(OTHER);
    }

    fn joins(&mut self, member: MemberId) {
        let stream = self.kind.stream;
        assert!(self.e.join_member_in_stream(stream, GROUP, member));
    }

    fn leaves(&mut self, member: MemberId) -> bool {
        let stream = self.kind.stream;
        self.e.leave_member_in_stream(stream, GROUP, member)
    }
}

/// A key that `owner` gets if both consumers share the keys.
fn key_of(owner: MemberId) -> [u8; 1] {
    let mut router = KeyRouter::new();
    router.join(CONSUMER);
    router.join(OTHER);
    let mut keys = (0..=u8::MAX).map(|key| [key]);
    keys.find(|key| router.owner(key) == Some(owner)).unwrap()
}

/// Whoever waits looks again when the first message can come free: when the time of its consumer is over, or after the
/// delay with which it was given back. A consumer that has messages itself does not wait longer than for half of that time,
/// so that it can still settle them.
#[test]
fn a_consumer_looks_again_when_a_message_can_come_free() {
    for kind in kinds() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        rig.clock.advance_monotonic_nanos(1000);
        let first = rig.take(0, 1);
        rig.clock.advance_monotonic_nanos(10);
        let second = rig.take(1, 1);
        rig.waits(OTHER, 20, EVER);
        rig.waits(CONSUMER, 20, 10);

        rig.settles(&first, AckOp::Progress);
        rig.clock.advance_monotonic_nanos(5);
        rig.waits(OTHER, 25, EVER);
        rig.waits(CONSUMER, 25, 12);

        assert_eq!(rig.settle(&second, AckOp::Nack, 1), Settled::Done);
        rig.waits(CONSUMER, 25, 12);
        rig.settles(&first, AckOp::Ack);
        rig.clock.advance_monotonic_nanos(100);
        rig.waits(CONSUMER, MS - 100, EVER);

        rig.clock.advance_monotonic_nanos(MS - 100);
        let second = rig.gets(OTHER, 1);
        rig.waits(CONSUMER, 30, EVER);
        rig.waits(OTHER, 30, 15);
        assert_eq!(rig.settle_as(OTHER, &second, AckOp::Ack, 0), Settled::Done);
        rig.waits(OTHER, EVER, EVER);
    }
}

/// A message that was published with a delay holds up those after it. It can also be too old before it is due.
#[test]
fn a_consumer_looks_again_when_a_message_is_due() {
    for kind in kinds() {
        let mut rig = Rig::open(kind, Fs::new(), config(10, 5));
        let delayed = encode_delay_headers(Delay::from_millis(5), b"");
        let short_lived = encode_ttl_headers(Ttl::from_millis(3), &delayed);
        rig.clock.advance_millis(1000);
        rig.publish(0, b"key", "", &short_lived);
        rig.publish(1, b"key", "", &delayed);
        rig.publish(2, b"key", "", b"");
        rig.clock.advance_millis(1);
        rig.waits(OTHER, 2 * MS, EVER);
        rig.clock.advance_millis(2);
        rig.waits(OTHER, 2 * MS, EVER);
        rig.clock.advance_millis(2);
        rig.take(1, 1);
        rig.take(2, 1);
        // The date does not matter any more.
        rig.waits(OTHER, 30, EVER);
    }
}

/// While a group is paused, its consumers get nothing, and no time runs out. So they look again at the end of the pause.
#[test]
fn a_consumer_looks_again_when_a_pause_ends() {
    for kind in kinds() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        rig.take(0, 1);
        rig.take(1, 1);
        rig.clock.advance_monotonic_nanos(10);
        let waiter = rig.wait(OTHER);
        rig.pause(2);
        assert!(waiter.is_woken(), "{}", rig.kind.name);
        rig.waits(CONSUMER, 2 * MS, EVER);
        rig.clock.advance_millis(1);
        rig.waits(CONSUMER, MS, EVER);

        // The pause can end earlier.
        let waiter = rig.wait(OTHER);
        rig.pause(0);
        assert!(waiter.is_woken(), "{}", rig.kind.name);
        rig.waits(OTHER, 20, EVER);
        rig.waits(CONSUMER, 20, 10);
    }
}

/// A message can be reserved for a consumer that never asks for it. If there is no room for more messages in flight, others
/// only get theirs when that one is too old.
#[test]
fn a_consumer_looks_again_when_a_reserved_message_is_too_old() {
    for kind in kinds_with_key_order() {
        let mut rig = Rig::open(kind, Fs::new(), config(2, 5));
        let name = rig.kind.name;
        rig.both_share_keys();
        let short_lived = encode_ttl_headers(Ttl::from_millis(2), b"");
        rig.publish(0, &key_of(CONSUMER), "", &short_lived);
        rig.publish(1, &key_of(CONSUMER), "", b"");
        rig.waits(OTHER, EVER, EVER);
        rig.publish(2, &key_of(OTHER), "", b"");
        rig.waits(OTHER, 2 * MS, EVER);
        rig.clock.advance_millis(2);
        let poll = rig.poll_as(OTHER);
        assert!(matches!(poll, Poll::Passed), "{name}: {poll:?}");
        rig.gets(OTHER, 2);
    }
}

/// If a group has as many messages in flight as it may, new ones only come after the first one is settled. The consumer that
/// has it cannot do that while it waits, so it does not wait.
#[test]
fn a_consumer_does_not_wait_for_itself() {
    for kind in kinds() {
        let mut rig = Rig::new(kind, Fs::new(), config(1, 5));
        let name = rig.kind.name;
        let first = rig.take(0, 1);
        assert!(rig.try_wait(CONSUMER).is_none(), "{name}");
        rig.waits(OTHER, 30, EVER);
        // It has not got the message after all.
        rig.e.mark_undelivered(&group_of(&rig.kind), &first);
        rig.waits(CONSUMER, 30, EVER);

        rig.clock.advance_monotonic_nanos(30);
        let first = rig.gets(OTHER, 0);
        rig.waits(CONSUMER, 30, EVER);
        assert!(rig.try_wait(OTHER).is_none(), "{name}");
        rig.settle_as(OTHER, &first, AckOp::Ack, 0);
        // There are no more messages after this one.
        rig.gets(OTHER, 1);
        rig.waits(OTHER, 30, 15);
    }
}

/// The consumers of a priority stream wait for all of its levels.
#[test]
fn a_consumer_waits_for_all_levels() {
    let clock = Arc::new(ManualClock::new());
    let mut e = open_with_clock(config(1, 5), Arc::clone(&clock));
    e.declare_priority_stream("levels", 3).unwrap();
    let publish = |e: &mut Engine<_, _>, level| {
        let message = prio_append(b"");
        e.produce_in_stream_prioritized("levels", &message, level)
            .unwrap();
    };
    let (part, name) = (StreamPart::Levels, GROUP);
    let group = GroupRef {
        stream: "levels",
        part,
        name,
    };
    let wait = |e: &mut Engine<_, _>, member| {
        let poll = e.poll_group(&group, member).unwrap();
        assert!(matches!(poll, Poll::Idle), "{poll:?}");
        e.wait_for(&group, member)
    };
    let times = |waiter: Option<Waiter>| {
        waiter.map(|waiter| [waiter.look_again, waiter.limit()].map(|time| time.as_nanos()))
    };

    let mut tokens = Vec::new();
    for (level, member) in [(1, CONSUMER), (0, OTHER), (2, OTHER)] {
        clock.advance_monotonic_nanos(10);
        let waiter = wait(&mut e, member).unwrap();
        publish(&mut e, level);
        assert!(waiter.is_woken(), "{level}");
        tokens.push(message(e.poll_group(&group, member).unwrap()).token);
    }
    // The first message comes free after another 10 nanoseconds. It is not one of the second consumer, which has 20 left.
    assert_eq!(times(wait(&mut e, CONSUMER)), Some([10, 5]));
    assert_eq!(times(wait(&mut e, OTHER)), Some([10, 10]));
    let third = MemberId::new(2);
    assert_eq!(times(wait(&mut e, third)), Some([10, u128::from(EVER)]));

    // Now there is one more for the first consumer's level.
    publish(&mut e, 1);
    assert_eq!(times(wait(&mut e, CONSUMER)), None);
    let waiter = wait(&mut e, OTHER).unwrap();
    let settled = e.settle(&group, CONSUMER, &tokens[0], AckOp::Ack, 0);
    assert_eq!(settled.unwrap(), Settled::Done);
    assert!(waiter.is_woken());
    message(e.poll_group(&group, OTHER).unwrap());
}

/// A new message wakes up everybody who reads its log, whatever group that is for, and nobody else.
#[test]
fn a_new_message_wakes_up_the_consumers_of_its_log() {
    for kind in kinds() {
        let mut rig = Rig::open(kind, Fs::new(), config(10, 5));
        let name = rig.kind.name;
        let publish = |rig: &mut Rig<Fs>, stream: &str| {
            try_publish_to(&mut rig.e, stream, b"key", &7_u32.to_le_bytes()).unwrap();
        };
        rig.e.declare_stream("other").unwrap();
        let wait_in = |rig: &mut Rig<Fs>, group: &GroupRef<'_>| {
            let poll = rig.e.poll_group(group, CONSUMER).unwrap();
            assert!(matches!(poll, Poll::Idle), "{name}: {poll:?}");
            rig.e.wait_for(group, CONSUMER).unwrap()
        };
        let elsewhere = GroupRef::of_stream("other", GROUP);
        let other_group = rig.kind.group("others");

        let away = wait_in(&mut rig, &elsewhere);
        let mut waiters = vec![wait_in(&mut rig, &other_group)];
        waiters.extend([CONSUMER, OTHER].map(|member| rig.wait(member)));
        let stream = rig.kind.stream;
        publish(&mut rig, stream);
        for waiter in waiters {
            assert!(waiter.is_woken(), "{name}");
        }
        assert!(!away.is_woken(), "{name}");

        rig.gets(CONSUMER, 7);
        let waiter = rig.wait(OTHER);
        publish(&mut rig, "other");
        assert!(away.is_woken(), "{name}");
        assert!(!waiter.is_woken(), "{name}");
    }
}

/// The consumers of one partition do not care about messages for others.
#[test]
fn a_new_message_wakes_up_nobody_in_other_partitions() {
    let mut e = open(config(10, 5));
    let count = PartitionCount::new(2).unwrap();
    e.declare_partitioned_stream("parts", 2).unwrap();
    for partition in 0..2 {
        let waiters = [0, 1].map(|partition| {
            let part = StreamPart::Partition(partition);
            let (stream, name) = ("parts", GROUP);
            let group = GroupRef { stream, part, name };
            while let Poll::Message(d) = e.poll_group(&group, CONSUMER).unwrap() {
                e.settle(&group, CONSUMER, &d.token, AckOp::Ack, 0).unwrap();
            }
            e.wait_for(&group, CONSUMER).unwrap()
        });
        let key = key_for_partition(partition, count);
        e.produce_in_stream("parts", &part_keyed(&key, b""))
            .unwrap();
        let woken = waiters.map(|waiter| waiter.is_woken());
        assert_eq!(woken, [partition == 0, partition == 1]);
    }
}

/// Whoever waits is told if a message is given back: it can get it now, or knows when it can. More time for a message does
/// not matter to the others, and other groups have nothing to do with it.
#[test]
fn a_message_that_is_given_back_wakes_up_the_others() {
    for delay_ms in [0, 1] {
        for kind in kinds() {
            let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
            let name = rig.kind.name;
            let other_group = rig.kind.group("others");
            for _ in 0..2 {
                message(rig.e.poll_group(&other_group, CONSUMER).unwrap());
            }
            let poll = rig.e.poll_group(&other_group, OTHER).unwrap();
            assert!(matches!(poll, Poll::Idle), "{name}: {poll:?}");
            let elsewhere = rig.e.wait_for(&other_group, OTHER).unwrap();

            rig.take(0, 1);
            let second = rig.take(1, 1);
            let waiter = rig.wait(OTHER);
            rig.settles(&second, AckOp::Progress);
            assert!(!waiter.is_woken(), "{name}");
            let settled = rig.settle(&second, AckOp::Nack, delay_ms);
            assert_eq!(settled, Settled::Done, "{name}");
            assert!(waiter.is_woken(), "{name}");
            assert!(!elsewhere.is_woken(), "{name}");
        }
    }
}

/// If a group has as many messages in flight as it may, there is room for more when the first ones are done.
#[test]
fn a_message_that_is_done_makes_room() {
    for op in [AckOp::Ack, AckOp::Term] {
        for kind in kinds() {
            let mut rig = Rig::new(kind, Fs::new(), config(2, 5));
            let name = rig.kind.name;
            rig.kind.publish(&mut rig.e, 2).unwrap();
            let [first, second] = [0, 1].map(|number| rig.take(number, 1));
            let waiter = rig.wait(OTHER);
            rig.settles(&second, op);
            assert!(!waiter.is_woken(), "{name}");
            rig.settles(&first, op);
            assert!(waiter.is_woken(), "{name}");

            // Now there is room, but there are no more messages.
            rig.kind.publish(&mut rig.e, 3).unwrap();
            let [third, _] = [2, 3].map(|number| rig.take(number, 1));
            let waiter = rig.wait(OTHER);
            rig.settles(&third, op);
            assert!(!waiter.is_woken(), "{name}");
        }
    }
}

/// There is also room for more when a message is too old, or has been delivered too often. Whoever finds that out is not
/// always the one who waits.
#[test]
fn a_message_that_nobody_gets_makes_room() {
    for is_too_old in [false, true] {
        for kind in kinds() {
            let mut rig = Rig::open(kind, Fs::new(), config(1, 1));
            let name = rig.kind.name;
            let ttl = Ttl::from_millis(u64::from(is_too_old));
            rig.publish(0, b"key", "", &encode_ttl_headers(ttl, b""));
            rig.publish(1, b"key", "", b"");
            rig.take(0, 1);
            let waiter = rig.wait(OTHER);
            rig.clock.advance_millis(1);
            assert!(!waiter.is_woken(), "{name}");
            match rig.poll() {
                Poll::Passed if is_too_old => {}
                Poll::Parked { .. } if !is_too_old => {}
                other => panic!("{name}: {other:?}"),
            }
            assert!(waiter.is_woken(), "{name}");
        }
    }
}

/// In a key-shared group, a message waits until the earlier ones with its key are done. Then its key can belong to somebody
/// who waits.
#[test]
fn a_key_that_comes_free_wakes_up_its_owner() {
    for kind in kinds_with_key_order() {
        let mut rig = Rig::open(kind, Fs::new(), config(10, 5));
        let name = rig.kind.name;
        rig.shares_keys();
        for number in 0..3 {
            rig.publish(number, &key_of(OTHER), "", b"");
        }
        let first = rig.take(0, 1);
        rig.joins(OTHER);
        let waiter = rig.wait(OTHER);
        rig.settles(&first, AckOp::Ack);
        assert!(waiter.is_woken(), "{name}");

        // The next one is for the same consumer again, so nobody else has to know.
        let second = rig.gets(OTHER, 1);
        let waiter = rig.wait(CONSUMER);
        let settled = rig.settle_as(OTHER, &second, AckOp::Ack, 0);
        assert_eq!(settled, Settled::Done, "{name}");
        assert!(!waiter.is_woken(), "{name}");
    }
}

/// If a consumer leaves a key-shared group, others get its keys.
#[test]
fn a_consumer_that_leaves_wakes_up_the_others() {
    for kind in kinds_with_key_order() {
        let mut rig = Rig::open(kind, Fs::new(), config(10, 5));
        let name = rig.kind.name;
        rig.both_share_keys();
        rig.publish(0, &key_of(CONSUMER), "", b"");
        let waiter = rig.wait(OTHER);
        // This one has never been there.
        assert!(!rig.leaves(MemberId::new(2)), "{name}");
        rig.joins(MemberId::new(2));
        assert!(!waiter.is_woken(), "{name}");
        assert!(rig.leaves(MemberId::new(2)), "{name}");
        assert!(rig.leaves(CONSUMER), "{name}");
        assert!(waiter.is_woken(), "{name}");
        rig.gets(OTHER, 0);
    }
}

/// With another filter, a group does not wait any more for a message that is not due yet.
#[test]
fn a_new_filter_wakes_up_the_consumers() {
    for kind in kinds_with_subjects() {
        let mut rig = Rig::open(kind, Fs::new(), config(10, 5));
        let name = rig.kind.name;
        let delayed = encode_delay_headers(Delay::from_millis(5), b"");
        rig.publish(0, b"key", "bills", &delayed);
        rig.publish(1, b"key", "orders", b"");
        let waiter = rig.wait(OTHER);
        rig.wants("orders");
        assert!(waiter.is_woken(), "{name}");
        rig.passes(0, 1);
        rig.gets(OTHER, 1);
    }
}

/// A group remembers only so many messages that were confirmed out of order. Any more come free again at once.
#[test]
fn a_confirmation_that_is_not_remembered_wakes_up_the_others() {
    for kind in kinds() {
        let config = EngineConfig {
            max_acked_ahead_runs: 1,
            ..config(10, 5)
        };
        let mut rig = Rig::open(kind, Fs::new(), config);
        let name = rig.kind.name;
        for number in 0..4 {
            rig.kind.publish(&mut rig.e, number).unwrap();
        }
        let tokens = [0, 1, 2, 3].map(|number| rig.take(number, 1));
        let waiter = rig.wait(OTHER);
        rig.settles(&tokens[1], AckOp::Ack);
        assert!(!waiter.is_woken(), "{name}");
        rig.settles(&tokens[3], AckOp::Ack);
        assert!(waiter.is_woken(), "{name}");
        rig.gets(OTHER, 3);
    }
}

/// Consumers can also confirm all messages up to some offset at once. That makes room, too.
#[test]
fn a_confirmation_of_many_messages_makes_room() {
    for (name, is_streaming) in [("default", false), ("default", true), ("named", true)] {
        let kind = kinds().into_iter().find(|kind| kind.name == name).unwrap();
        let stream = kind.stream;
        let mut rig = Rig::open(kind, Fs::new(), config(2, 5));
        if is_streaming {
            rig.e.set_streaming_in_stream(stream, GROUP, true).unwrap();
        } else {
            rig.e.set_broadcast_in(GROUP, true).unwrap();
        }
        for number in 0..3 {
            rig.kind.publish(&mut rig.e, number).unwrap();
        }
        rig.take(0, 1);
        rig.take(1, 1);
        let waiter = rig.wait(OTHER);
        let up_to = Offset::new(2);
        let confirmed = if is_streaming {
            rig.e.stream_commit_in_stream(stream, GROUP, up_to)
        } else {
            rig.e.cumulative_ack_in(GROUP, up_to)
        };
        confirmed.unwrap();
        assert!(waiter.is_woken(), "{name}, {is_streaming}");
        rig.gets(OTHER, 2);
    }
}

/// Messages of the default stream are written to the disk several at a time. If the next one needs a new segment, those
/// before it are there as soon as theirs is finished. That is also so if the next one is refused, because there is no space
/// for the new segment.
#[test]
fn a_refused_message_can_make_others_visible() {
    let (fs, disk) = LimitedFs::new(InMemoryFs::new(), PLENTY);
    let config = config_disk_full(0, DiskFullPolicy::DropNew);
    let mut e = Engine::open(fs, ManualClock::new(), config).unwrap();
    let group = GroupRef::of_stream("", GROUP);
    // They fill the segment.
    for _ in 0..2 {
        e.append_no_sync(&append_at(&[0xab; 16])).unwrap();
    }
    assert!(matches!(
        e.poll_group(&group, CONSUMER).unwrap(),
        Poll::Idle
    ));
    let waiter = e.wait_for(&group, CONSUMER).unwrap();
    disk.set_free(0);
    let refused = e.append_no_sync(&append_at(b"")).unwrap_err();
    assert!(refused.is_at_capacity(), "{refused}");
    assert!(waiter.is_woken());
    message(e.poll_group(&group, CONSUMER).unwrap());
}

/// The broker can delete messages that a group still needs, to make room for new ones. Its consumers go on after them, even
/// if the new one is refused in the end.
#[test]
fn a_refused_message_can_cost_older_ones() {
    for kind in kinds() {
        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), PLENTY);
        let config = EngineConfig {
            log: LogConfig::new(400).unwrap(),
            disk_full_policy: DiskFullPolicy::DropOldest,
            ..config(1, 5)
        };
        let mut rig = Rig::open(kind, fs, config);
        let name = rig.kind.name;
        for number in 0..40 {
            rig.kind.publish(&mut rig.e, number).unwrap();
        }
        rig.take(0, 1);
        disk.set_free(0);
        // The space of the deleted messages does not become free.
        disk.set_keeps_deleted(true);
        // There can be some space in the newest segment.
        let is_woken = (40..60).find_map(|number| {
            let waiter = rig.wait(OTHER);
            let published = rig.kind.publish(&mut rig.e, number);
            published.is_err().then(|| waiter.is_woken())
        });
        assert_eq!(is_woken, Some(true), "{name}");
        let poll = rig.poll_as(OTHER);
        assert!(matches!(poll, Poll::Truncated { .. }), "{name}: {poll:?}");
    }
}

/// In a shared log, the oldest messages can be those of any stream.
#[test]
fn a_message_can_cost_those_of_other_streams() {
    for kind in kinds() {
        let config = EngineConfig {
            max_in_flight: 1,
            ..config_disk_full(500, DiskFullPolicy::DropOldest)
        };
        let mut rig = Rig::new(kind, Fs::new(), config);
        let name = rig.kind.name;
        rig.take(0, 1);
        let waiter = rig.wait(OTHER);
        for _ in 0..20 {
            publish_to(&mut rig.e, "other", b"key");
        }
        assert!(rig.e.counters().segments_force_reaped > 0, "{name}");
        let is_shared = name == "shared";
        assert_eq!(waiter.is_woken(), is_shared, "{name}");
        match rig.poll_as(OTHER) {
            Poll::Truncated { .. } if is_shared => {}
            Poll::Idle if !is_shared => {}
            other => panic!("{name}: {other:?}"),
        }
    }
}

/// A consumer from another tenant does not keep messages from being deleted. It goes on after them, too.
#[test]
fn retention_can_cost_an_importer_its_messages() {
    for is_importer in [false, true] {
        let mut e = open(EngineConfig {
            storage_mode: StorageMode::SharedWal,
            max_in_flight: 1,
            ..config_with_retention(300)
        });
        e.set_cross_tenant_sharing_active(is_importer);
        for _ in 0..2 {
            produce_named(&mut e, "acme/orders", &[0xab; 16]);
        }
        let group = GroupRef::of_stream("acme/orders", "globex/workers");
        message(e.poll_group(&group, CONSUMER).unwrap());
        assert!(matches!(e.poll_group(&group, OTHER).unwrap(), Poll::Idle));
        let waiter = e.wait_for(&group, OTHER).unwrap();
        for _ in 0..20 {
            produce_named(&mut e, "acme/other", &[0xab; 16]);
        }
        assert_eq!(waiter.is_woken(), is_importer);
        match e.poll_group(&group, OTHER).unwrap() {
            Poll::Truncated { .. } if is_importer => {}
            Poll::Idle if !is_importer => {}
            other => panic!("{is_importer}: {other:?}"),
        }
    }
}

/// If there are too many open streams, some are closed. That changes nothing for whoever waits for their messages.
#[test]
fn a_consumer_waits_for_a_closed_stream() {
    let (mut e, _control, _clock) = one_open_stream();
    e.declare_stream("a").unwrap();
    assert!(matches!(poll_a(&mut e), Poll::Idle));
    let group = GroupRef::of_stream("a", "g");
    let waiter = e.wait_for(&group, CONSUMER).unwrap();
    close_a(&mut e);
    assert!(!waiter.is_woken());
    publish_to(&mut e, "a", b"");
    assert!(waiter.is_woken());
}

/// If a group is forgotten, nobody waits for it any more.
#[test]
fn a_forgotten_group_wakes_up_its_consumers() {
    let mut e = open(config_with_idle_evict_ms(1000));
    let group = GroupRef::of_stream("", GROUP);
    assert!(matches!(
        e.poll_group(&group, CONSUMER).unwrap(),
        Poll::Idle
    ));
    let waiter = e.wait_for(&group, CONSUMER).unwrap();
    assert!(e.evict_group_if_idle(GROUP));
    assert!(waiter.is_woken());
    assert!(e.waiting.is_empty());

    // The same kinds of streams can have groups that end with their last consumer.
    for kind in kinds_with_key_order() {
        let mut rig = Rig::open(kind, Fs::new(), config(10, 5));
        let (name, stream) = (rig.kind.name, rig.kind.stream);
        rig.e
            .subscribe_ephemeral_in_stream(stream, GROUP, CONSUMER)
            .unwrap();
        let waiter = rig.wait(CONSUMER);
        rig.e.unsubscribe_in_stream(stream, GROUP, CONSUMER);
        assert!(waiter.is_woken(), "{name}");
        assert!(rig.e.waiting.is_empty(), "{name}");
    }
}

/// A consumer sleeps until its signal, until it has to look again, or until it has no patience left.
#[test]
fn a_consumer_sleeps_until_something_happens() {
    let long = Duration::from_secs(60);
    let [kind, ..] = kinds();
    let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
    rig.take(0, 1);
    rig.take(1, 1);
    let sleep = |waiter: &Waiter, patience, spins| {
        let started = Instant::now();
        waiter.sleep(patience, spins);
        started.elapsed()
    };
    for spins in [false, true] {
        // The first message comes free after 30 nanoseconds. But a sleep is not that short, so that the engine has time for
        // other things.
        let slept = sleep(&rig.wait(OTHER), long, spins);
        assert!((Duration::from_millis(1)..long).contains(&slept));
    }
    rig.pause(1_000_000);
    for spins in [false, true] {
        let patience = Duration::from_millis(5);
        let slept = sleep(&rig.wait(OTHER), patience, spins);
        assert!((patience..long).contains(&slept));
    }
    let waiters = [false, true].map(|spins| (rig.wait(OTHER), spins));
    let is_asleep = std::sync::Barrier::new(3);
    std::thread::scope(|scope| {
        for (waiter, spins) in &waiters {
            scope.spawn(|| {
                is_asleep.wait();
                assert!(sleep(waiter, long, *spins) < long);
            });
        }
        is_asleep.wait();
        std::thread::sleep(Duration::from_millis(20));
        // When the broker stops, nobody waits any more.
        drop(rig);
    });
    for (waiter, spins) in waiters {
        assert!(sleep(&waiter, long, spins) < long);
    }
}

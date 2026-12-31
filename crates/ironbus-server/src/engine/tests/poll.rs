// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for how consumers get their messages. This is the same for every kind of stream.

use super::consumer::{
    damage_first_message, group_of, kinds_with_key_order, with_targets, Fs, Hold, Rig, GROUP,
    TARGETS,
};
use super::*;
use ironbus_core::delay::{encode_delay_headers, Delay};
use ironbus_core::ttl::encode_ttl_headers;
use ironbus_proto::message::AckOp;
use ironbus_storage::compaction::CompactionConfig;
use proptest::prelude::*;
use proptest::sample::Index;
use std::time::Duration;

/// Whether this kind of stream stores the subject of a message.
fn has_subjects<F: Filesystem + Clone>(kind: &Kind<F>) -> bool {
    ["default", "named"].contains(&kind.name)
}

pub(super) fn kinds_with_subjects<F: Filesystem + Clone>() -> impl Iterator<Item = Kind<F>> {
    kinds().into_iter().filter(has_subjects)
}

impl<F: Filesystem + Clone> Rig<F> {
    /// Publishes the message `number`, which has this subject, or none if that is empty.
    pub(super) fn publish(&mut self, number: u32, key: &[u8], subject: &str, headers: &[u8]) {
        let message = Append {
            timestamp_ms: self.clock.now_unix_millis(),
            flags: RecordFlags::EMPTY,
            key,
            headers,
            payload: &number.to_le_bytes(),
        };
        let (stream, subject) = (self.kind.stream, subject.as_bytes());
        self.e
            .produce_in_stream_with_subject(stream, &message, subject)
            .unwrap();
    }

    pub(super) fn wants(&mut self, pattern: &str) {
        self.e
            .set_subject_filter_in_stream(self.kind.stream, GROUP, Some(pattern))
            .unwrap();
    }

    /// Makes the group key-shared. Its consumer gets all keys.
    pub(super) fn shares_keys(&mut self) {
        let (stream, ordering) = (self.kind.stream, KeyOrdering::KeyShared);
        self.e
            .set_key_ordering_in_stream(stream, GROUP, ordering)
            .unwrap();
        let member = MemberId::default();
        assert!(self.e.join_member_in_stream(stream, GROUP, member));
    }

    /// Checks that the next poll moves the group past these messages, because of its filter.
    pub(super) fn passes(&mut self, first: u64, end: u64) {
        let name = self.kind.name;
        match self.poll() {
            Poll::Filtered { from, to } => {
                assert_eq!((from.get(), to.get()), (first, end), "{name}");
            }
            other => panic!("{name}: {other:?}"),
        }
    }

    fn try_poll(&mut self) -> Result<Poll, EngineError> {
        let now = self.clock.now_monotonic_nanos();
        (self.kind.poll)(&mut self.e, GROUP, now)
    }
}

/// A message that is too old is not delivered, whatever stream it is in. It goes to the dead letters if the settings say
/// so.
#[test]
fn a_message_that_is_too_old_is_not_delivered() {
    for has_targets in [false, true] {
        for kind in kinds() {
            let config = EngineConfig {
                default_message_ttl_ms: 1000,
                dead_letter_expired: true,
                ..config(10, 5)
            };
            let config = if has_targets {
                with_targets(config)
            } else {
                config
            };
            let fs = Fs::new();
            let mut rig = Rig::new(kind, fs.clone(), config);
            let name = rig.kind.name;
            rig.clock.set_unix_millis(999);
            rig.take(0, 1);
            rig.publish(2, b"key", "", b"");
            rig.publish(3, b"key", "", &encode_ttl_headers(Ttl::from_millis(1), b""));
            rig.clock.set_unix_millis(1000);
            // The first one is too old as well when its time is over.
            rig.clock.advance_monotonic_nanos(30);
            for offset in [0, 1] {
                if has_targets {
                    let poll = rig.poll();
                    let is_parked =
                        matches!(&poll, Poll::Parked { offset: o, .. } if o.get() == offset);
                    assert!(is_parked, "{name}: {poll:?}");
                }
            }
            let token = rig.take(2, 1);
            rig.settles(&token, AckOp::Ack);
            if has_targets {
                assert!(matches!(rig.poll(), Poll::Parked { .. }), "{name}");
            }
            assert!(rig.is_idle(), "{name}");
            assert_eq!(rig.position(), 4, "{name}");

            let counts = (rig.e.counters().expired, rig.e.counters().dead_lettered);
            let expected = if has_targets { (0, 3) } else { (3, 0) };
            assert_eq!(counts, expected, "{name}");
            let reason = DeadLetterReason::TtlExpired;
            let expected = [(0, 0, 2, reason), (1, 1, 1, reason), (3, 3, 1, reason)];
            let expected = if has_targets { &expected[..] } else { &[] };
            for target in TARGETS {
                assert_eq!(rig.dead_letters(&fs, target), expected, "{name}, {target}");
            }
        }
    }
}

/// A producer need not say when it has sent a message. Then it does not count as sent in 1970, or it would be too old at once.
#[test]
fn a_message_without_a_time_gets_that_of_the_broker() {
    const NOW: u64 = 1_700_000_000_000;
    for kind in kinds() {
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            default_message_ttl_ms: 1000,
            ..config(10, 5)
        };
        let clock = Arc::new(ManualClock::at_unix_millis(NOW));
        let mut e = Engine::open(Fs::new(), clock.clone(), config).unwrap();
        (kind.declare)(&mut e).unwrap();
        let message = |timestamp_ms| Append {
            timestamp_ms,
            ..part_keyed(b"key", b"message")
        };
        e.txn_prepare(b"id", kind.stream, &message(0), b"").unwrap();
        clock.advance_millis(500);
        for time in [0, NOW - 100] {
            e.produce_in_stream(kind.stream, &message(time)).unwrap();
        }
        e.txn_commit(b"id").unwrap();
        for time in [NOW + 500, NOW - 100, NOW] {
            match (kind.poll)(&mut e, GROUP, 0).unwrap() {
                Poll::Message(d) => assert_eq!(d.record.timestamp_ms, time, "{}", kind.name),
                other => panic!("{}: {other:?}", kind.name),
            }
        }
    }
}

/// A streaming consumer reads the log as it is, so it still gets messages that are too old.
#[test]
fn a_streaming_consumer_still_gets_old_messages() {
    // The same kinds of streams have streaming consumers.
    for kind in kinds_with_subjects() {
        let config = EngineConfig {
            default_message_ttl_ms: 1,
            ..config(10, 5)
        };
        let mut rig = Rig::new(kind, Fs::new(), config);
        let (name, stream) = (rig.kind.name, rig.kind.stream);
        rig.clock.set_unix_millis(1);
        rig.e.set_streaming_in_stream(stream, GROUP, true).unwrap();
        let window = Window::new(Offset::ZERO, 10, None);
        let batch = rig
            .e
            .stream_fetch_in_stream(stream, GROUP, MemberId::default(), window)
            .unwrap();
        assert_eq!(batch.records.len(), 2, "{name}");
        assert!(rig.is_idle(), "{name}");
        assert_eq!(rig.e.counters().expired, 2, "{name}");
    }
}

/// A group that does not want a message does not put it into its dead letters.
#[test]
fn an_unwanted_message_is_not_kept_when_it_is_too_old() {
    for kind in kinds_with_subjects() {
        let config = EngineConfig {
            dead_letter_expired: true,
            ..with_targets(config(10, 5))
        };
        let fs = Fs::new();
        let mut rig = Rig::open(kind, fs.clone(), config);
        let name = rig.kind.name;
        let headers = encode_ttl_headers(Ttl::from_millis(1), b"");
        rig.publish(0, b"key", "bills", &headers);
        rig.publish(1, b"key", "orders", &headers);
        rig.clock.set_unix_millis(1);
        rig.wants("orders");
        rig.passes(0, 1);
        assert!(matches!(rig.poll(), Poll::Parked { .. }), "{name}");
        assert!(rig.is_idle(), "{name}");
        let expected = [(1, 1, 1, DeadLetterReason::TtlExpired)];
        assert_eq!(rig.dead_letters(&fs, TARGETS[0]), expected, "{name}");
    }
}

/// While the budget for retries is used up, a message that somebody has had before has to wait: for the delay that the
/// schedule has for its next attempt, but at least as long as a lease takes. The others do not.
#[test]
fn a_retry_has_to_wait_while_the_budget_is_used_up() {
    for (schedule, delay) in [(vec![], 30), (vec![10, 1000, 7000], 1000)] {
        for kind in kinds() {
            let config = EngineConfig {
                delivery: DeliveryConfig::new(5, false, schedule.clone()).unwrap(),
                retry_budget_ratio_per_million: 1,
                retry_budget_window_ms: 1,
                ..config(10, 5)
            };
            let mut rig = Rig::new(kind, Fs::new(), config);
            let token = rig.take(0, 1);
            for _ in 0..1000 {
                rig.e.retry_budget_record_shed();
            }
            rig.settles(&token, AckOp::Nack);
            let other = rig.take(1, 1);
            rig.settles(&other, AckOp::Ack);
            let name = rig.kind.name;
            assert_eq!(rig.e.backpressure_snapshot().retry_shed, 1, "{name}");
            assert_eq!(rig.held_by(MemberId::default()), (0, 0), "{name}");
            rig.clock.advance_monotonic_nanos(delay - 1);
            assert!(rig.is_idle(), "{name}");
            assert_eq!(rig.e.backpressure_snapshot().retry_shed, 1, "{name}");
            // This does not count as a delivery.
            rig.clock.advance_monotonic_nanos(5_000_000);
            rig.take(0, 2);
        }
    }
}

/// The budget for retries is a share of all messages that the broker gets, whichever stream they are for. While it refuses none,
/// messages can come again at once.
#[test]
fn the_budget_for_retries_counts_the_messages_of_every_stream() {
    for kind in kinds() {
        let config = EngineConfig {
            retry_budget_ratio_per_million: 100_000,
            ..config(10, 5)
        };
        let (fs, disk) = LimitedFs::new(Fs::new(), PLENTY);
        disk.set_reservation(Nothing);
        let mut rig = Rig::new(kind, fs, config);
        let name = rig.kind.name;
        for token in [0, 1].map(|number| rig.take(number, 1)) {
            rig.settles(&token, AckOp::Nack);
        }
        for number in 0..2 {
            rig.take(number, 2);
        }
        let limits = rig.e.backpressure_snapshot();
        assert_eq!(limits.retry_shed, 0, "{name}");
        // Two messages came for the first time, and two came again.
        assert_eq!(limits.retry_ratio_per_million, 500_000, "{name}");

        disk.set_free(0);
        for _ in 0..4 {
            rig.kind.is_full(&mut rig.e);
        }
        let limits = rig.e.backpressure_snapshot();
        assert_eq!(limits.retry_ratio_per_million, 750_000, "{name}");
    }
}

/// A consumer goes, and leaves some messages. They come again as soon as their time is over, although nobody publishes anything.
#[test]
fn messages_come_again_on_a_quiet_broker() {
    for kind in kinds() {
        let config = EngineConfig {
            retry_budget_ratio_per_million: 1,
            ..config(10, 5)
        };
        let mut rig = Rig::open(kind, Fs::new(), config);
        for number in 0..10 {
            rig.kind.publish(&mut rig.e, number).unwrap();
        }
        for deliveries in 1..=3 {
            for number in 0..10 {
                rig.take(number, deliveries);
            }
            // Longer than the window of the budget for retries.
            rig.clock.advance_monotonic_nanos(100_000_000_000);
        }
    }
}

/// If a message cannot be read, it was not delivered. So this does not use up one of its deliveries, and it need not wait.
#[test]
fn a_message_that_cannot_be_read_was_not_delivered() {
    for kind in kinds() {
        let (fs, control) = FaultFs::new(Fs::new());
        let mut rig = Rig::new(kind, fs, config(10, 1));
        control.set_fail_read(true);
        for _ in 0..3 {
            let refused = rig.try_poll();
            assert!(refused.is_err(), "{}: {refused:?}", rig.kind.name);
        }
        control.set_fail_read(false);
        rig.take(0, 1);
        rig.take(1, 1);
        assert_eq!(rig.e.counters().delivered, 2, "{}", rig.kind.name);
    }
}

/// If a message cannot be put into the dead letters, the group goes on with the next one. No consumer gets it again. It
/// is tried again when a consumer's time for it would be over.
#[test]
fn a_message_that_cannot_be_kept_holds_up_no_others() {
    for kind in kinds() {
        let (fs, disk) = LimitedFs::new(Fs::new(), PLENTY);
        disk.set_reservation(Nothing);
        let mut rig = Rig::open(kind, fs.clone(), config(10, 1));
        let name = rig.kind.name;
        // In the first round, there is no log for dead letters yet.
        for round in 0..2 {
            let (first, second) = (2 * round, 2 * round + 1);
            rig.kind.publish(&mut rig.e, first).unwrap();
            rig.kind.publish(&mut rig.e, second).unwrap();
            let token = rig.take(first, 1);
            rig.settles(&token, AckOp::Nack);
            disk.set_free(0);
            for attempt in 0..3 {
                let passed = rig.poll();
                assert!(matches!(passed, Poll::Passed), "{name}: {passed:?}");
                let failures = rig.e.housekeeping_failures().dead_letters;
                assert_eq!(failures, u64::from(3 * round + attempt + 1), "{name}");
                if attempt == 0 {
                    let other = rig.take(second, 1);
                    rig.settles(&other, AckOp::Ack);
                }
                assert!(rig.is_idle(), "{name}");
                assert_eq!(rig.position(), u64::from(first), "{name}");
                assert_eq!(rig.e.counters().dead_lettered, u64::from(round), "{name}");
                rig.clock.advance_monotonic_nanos(30);
            }
            disk.set_free(PLENTY);
            assert!(matches!(rig.poll(), Poll::Parked { .. }), "{name}");
            assert!(rig.is_idle(), "{name}");
            assert_eq!(rig.position(), u64::from(second) + 1, "{name}");
            let count = u64::from(round) + 1;
            assert_eq!(rig.e.dlq_records(), count, "{name}");
            // Nobody can get it again, so there is nothing to remember.
            assert_eq!(rig.remembered([DLQ_SUBDIR]), [None], "{name}");
            assert_eq!(rig.e.counters().dead_lettered, count, "{name}");
            assert_eq!(rig.e.counters().delivered, 2 * count, "{name}");
        }
    }
}

/// When messages are deleted that a group has not read, it forgets only those. Its consumers still hold what they got of
/// the others, and do not get again what they have confirmed.
#[test]
fn a_group_keeps_what_it_knows_about_messages_that_are_left() {
    for kind in kinds() {
        let config = config_disk_full(500, DiskFullPolicy::DropOldest);
        let mut rig = Rig::open(kind, Fs::new(), config);
        let name = rig.kind.name;
        for number in 0..8 {
            rig.kind.publish(&mut rig.e, number).unwrap();
        }
        let tokens: Vec<_> = (0..8).map(|number| rig.take(number, 1)).collect();
        rig.settles(&tokens[5], AckOp::Ack);
        rig.settles(&tokens[6], AckOp::Nack);
        rig.settles(&tokens[7], AckOp::Ack);
        let earliest = |rig: &Rig<Fs>| rig.kind.log(&rig.e).earliest_offset();
        let mut end = 8;
        while earliest(&rig) == Offset::ZERO && end < 100 {
            rig.kind.publish(&mut rig.e, end).unwrap();
            end += 1;
        }
        let first = rig.kind.is_told(&mut rig.e, GROUP, 0);
        assert!((1..5).contains(&first), "{name}: {first}");
        for number in 0..first {
            rig.is_over(&tokens[number as usize]);
        }
        rig.take(6, 2);
        for number in 8..end {
            rig.take(number, 1);
        }
        assert!(rig.is_idle(), "{name}");
        for number in first..5 {
            rig.settles(&tokens[number as usize], AckOp::Ack);
        }
        assert_eq!(rig.position(), 6, "{name}");
        // The new ones have numbers of their own, so an old answer cannot be taken for one about them.
        rig.is_over(&tokens[6]);
    }
}

/// The consumer is told which messages the filter has kept from it, before it gets the next one. The spans have no message
/// in them that somebody else has got.
#[test]
fn a_consumer_is_told_about_messages_it_does_not_want() {
    for kind in kinds_with_subjects() {
        let mut rig = Rig::open(kind, Fs::new(), config(10, 5));
        let name = rig.kind.name;
        for (number, subject) in (0..).zip(["bills", "orders", "bills", "bills", "orders", ""]) {
            rig.publish(number, b"key", subject, b"");
        }
        let first = rig.take(0, 1);
        let second = rig.take(1, 1);
        rig.settles(&first, AckOp::Nack);
        rig.wants("orders");
        rig.passes(0, 1);
        rig.passes(2, 4);
        rig.take(4, 1);
        rig.passes(5, 6);
        assert!(rig.is_idle(), "{name}");
        assert_eq!(rig.e.counters().filtered, 4, "{name}");
        rig.settles(&second, AckOp::Ack);
        assert_eq!(rig.position(), 4, "{name}");
        // Only the streams that have a name count for themselves, too.
        let mut counts = BTreeMap::from([(rig.kind.stream.to_string(), (3, 1, 0, 4))]);
        counts.remove("");
        assert_eq!(stream_metric_counts(&rig.e), counts, "{name}");
    }
}

/// Before a consumer gets a message, it can take any time to deal with the notice about others. Its time for the message
/// only begins when it gets it.
#[test]
fn the_time_for_a_message_begins_when_it_is_delivered() {
    for kind in kinds_with_subjects() {
        let mut rig = Rig::open(kind, Fs::new(), config(10, 1));
        let name = rig.kind.name;
        rig.publish(0, b"key", "bills", b"");
        rig.publish(1, b"key", "orders", b"");
        rig.wants("orders");
        rig.passes(0, 1);
        rig.clock.advance_monotonic_nanos(1000);
        let token = rig.take(1, 1);
        assert_eq!(rig.hold(&token), Hold::InTime, "{name}");
        rig.clock.advance_monotonic_nanos(29);
        assert!(rig.is_idle(), "{name}");
        assert_eq!(rig.hold(&token), Hold::InTime, "{name}");
    }
}

/// The poll that tells the consumer about unwanted messages has already read the one after them. The next poll does not read
/// it again.
#[test]
fn a_message_after_unwanted_ones_is_read_once() {
    for kind in kinds_with_subjects() {
        let (fs, control) = FaultFs::new(Fs::new());
        let mut rig = Rig::open(kind, fs, config(10, 5));
        rig.publish(0, b"key", "bills", b"");
        rig.publish(1, b"key", "orders", b"");
        rig.wants("orders");
        rig.passes(0, 1);
        control.set_fail_read(true);
        rig.take(1, 1);
    }
}

/// A message that waits for its turn is not read again before that.
#[test]
fn a_message_that_waits_is_not_read_again() {
    for kind in kinds_with_key_order() {
        let (fs, control) = FaultFs::new(Fs::new());
        let mut rig = Rig::open(kind, fs, config(10, 5));
        let name = rig.kind.name;
        rig.shares_keys();
        for number in 0..3 {
            rig.publish(number, b"key", "", b"");
        }
        let token = rig.take(0, 1);
        assert!(rig.is_idle(), "{name}");
        control.set_fail_read(true);
        assert!(rig.is_idle(), "{name}");
        control.set_fail_read(false);
        rig.settles(&token, AckOp::Ack);
        rig.take(1, 1);
    }
}

/// The message after unwanted ones is not taken from memory if the log has another one there now.
#[test]
fn a_message_that_was_read_ahead_can_be_lost() {
    let kind = kinds_with_subjects::<Fs>().find(|kind| kind.name == "named");
    let mut rig = Rig::open(kind.unwrap(), Fs::new(), config(10, 5));
    rig.publish(0, b"key", "bills", b"");
    rig.publish(1, b"key", "orders", b"");
    rig.wants("orders");
    rig.passes(0, 1);
    let named = rig.e.named_streams.get_mut(&sid("s")).unwrap();
    let group = named.groups.get_mut(GROUP).unwrap();
    assert!(group.read_ahead.is_some());
    group.forget_from(2);
    assert!(group.read_ahead.is_some());
    group.forget_from(1);
    assert!(group.read_ahead.is_none());
}

/// If the message after unwanted ones cannot be read, the consumer is first told about those.
#[test]
fn a_failed_read_does_not_hide_a_notice() {
    for kind in kinds_with_subjects() {
        let (fs, control) = FaultFs::new(Fs::new());
        let mut rig = Rig::open(kind, fs, config(10, 5));
        rig.publish(0, b"key", "bills", b"");
        rig.publish(1, b"key", "orders", b"");
        rig.wants("orders");
        let mut failures = 0;
        for read in 1..20 {
            control.fail_read_on(read);
            match rig.try_poll() {
                Err(_) => failures += 1,
                Ok(Poll::Filtered { from, to }) => {
                    assert_eq!((from, to), (Offset::ZERO, Offset::new(1)));
                    break;
                }
                Ok(other) => panic!("{}: {other:?}", rig.kind.name),
            }
        }
        control.fail_read_on(0);
        assert!(failures > 0, "{}", rig.kind.name);
        rig.take(1, 1);
    }
}

/// The group is moved past the messages that compaction has removed, and its consumer is told. It is told about each
/// message once, and in order, also if there are unwanted ones between them. But it is not told about those that a
/// consumer has confirmed already, or still holds.
#[test]
fn a_consumer_is_told_about_messages_that_compaction_removed() {
    for kind in kinds_with_subjects() {
        let mut rig = Rig::open(
            kind,
            Fs::new(),
            config_disk_full(0, DiskFullPolicy::DropNew),
        );
        let name = rig.kind.name;
        // Each third message is unwanted, and the last one about its key. The others all have the same key.
        let publish = |rig: &mut Rig<Fs>, number: u32| {
            let key = number.to_le_bytes();
            match number % 3 {
                0 => rig.publish(number, &key, "bills", b""),
                _ => rig.publish(number, b"key", "orders", b""),
            }
        };
        for number in 0..18 {
            publish(&mut rig, number);
        }
        let tokens: Vec<_> = (0..18).map(|number| rig.take(number, 1)).collect();
        // There will be holes of two messages. These are a whole one, and the first or the last message of others.
        let (confirmed, held) = ([4, 8], [1, 2, 10, 17]);
        let rests = [(5, 6), (7, 8), (11, 12), (16, 17)];
        for (offset, token) in (0..).zip(&tokens) {
            if confirmed.contains(&offset) {
                rig.settles(token, AckOp::Ack);
            } else if !held.contains(&offset) {
                rig.settles(token, AckOp::Nack);
            }
        }
        rig.e.set_compaction_config(CompactionConfig::enabled());
        for number in 18..36 {
            publish(&mut rig, number);
        }
        rig.wants("orders");
        let is_known = |offset| confirmed.contains(&offset) || held.contains(&offset);
        let mut next = 0;
        let mut counts = [0; 3];
        let mut holes = Vec::new();
        for _ in 0..100 {
            let (kind, from, to) = match rig.poll() {
                Poll::Filtered { from, to } => (0, from.get(), to.get()),
                Poll::Compacted { from, to } => (1, from.get(), to.get()),
                Poll::Message(d) => {
                    rig.settles(&d.token, AckOp::Ack);
                    (2, d.offset.get(), d.offset.get() + 1)
                }
                Poll::Idle => break,
                other => panic!("{name}: {other:?}"),
            };
            while is_known(next) {
                next += 1;
            }
            assert_eq!(from, next, "{name}: {counts:?}");
            assert!(from < to && !(from..to).any(is_known), "{name}: {from}");
            next = to;
            counts[kind] += 1;
            if kind == 1 {
                holes.push((from, to));
            }
        }
        assert_eq!(next, 36, "{name}");
        let has_rests = rests.iter().all(|rest| holes.contains(rest));
        assert!(has_rests, "{name}: {holes:?}");
        assert!(
            counts[..2].iter().all(|&count| count > 4),
            "{name}: {counts:?}"
        );
        // The consumers can still confirm what they hold.
        assert_eq!(rig.position(), 1, "{name}");
        for (_, token) in (0..)
            .zip(&tokens)
            .filter(|(offset, _)| held.contains(offset))
        {
            rig.settles(token, AckOp::Ack);
        }
        assert_eq!(rig.position(), 36, "{name}");
    }
}

/// A key-shared group can have a filter, too.
#[test]
fn a_key_shared_group_can_have_a_filter() {
    for kind in kinds_with_subjects() {
        let mut rig = Rig::open(kind, Fs::new(), config(10, 5));
        let name = rig.kind.name;
        for (number, subject) in (0..).zip(["orders", "bills", "orders", "bills"]) {
            rig.publish(number, b"key", subject, b"");
        }
        rig.shares_keys();
        rig.wants("orders");
        let first = rig.take(0, 1);
        // The other one has the same key, so it has to wait.
        rig.passes(1, 2);
        rig.passes(3, 4);
        assert!(rig.is_idle(), "{name}");
        rig.settles(&first, AckOp::Ack);
        let second = rig.take(2, 1);
        assert!(rig.is_idle(), "{name}");
        rig.settles(&second, AckOp::Ack);
        assert_eq!(rig.position(), 4, "{name}");
        assert_eq!(rig.e.counters().filtered, 2, "{name}");
    }
}

/// In a key-shared group, a message waits for the one before it with the same key. That is over once the group has given up
/// on that one, or once it is too old, or cannot be read any more.
#[test]
fn a_message_does_not_wait_for_one_that_nobody_gets_any_more() {
    for kind in kinds_with_key_order() {
        let mut rig = Rig::open(kind, Fs::new(), config(10, 1));
        let name = rig.kind.name;
        rig.shares_keys();
        let headers = encode_ttl_headers(Ttl::from_millis(2), b"");
        rig.publish(0, b"key", "", b"");
        rig.publish(1, b"key", "", &headers);
        rig.publish(2, b"key", "", b"");
        rig.take(0, 1);
        assert!(rig.is_idle(), "{name}");
        rig.clock.advance_monotonic_nanos(30);
        assert!(matches!(rig.poll(), Poll::Parked { .. }), "{name}");
        rig.take(1, 1);
        assert!(rig.is_idle(), "{name}");
        rig.clock.advance_millis(2);
        rig.take(2, 1);
        assert_eq!(rig.position(), 2, "{name}");
    }
    for kind in kinds_with_key_order() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        let name = rig.kind.name;
        rig.shares_keys();
        rig.take(0, 1);
        damage_first_message(rig.kind.log(&rig.e).filesystem());
        assert!(rig.is_idle(), "{name}");
        rig.clock.advance_monotonic_nanos(30);
        assert!(matches!(rig.poll(), Poll::Damaged(_)), "{name}");
        rig.take(1, 1);
        assert_eq!(rig.position(), 1, "{name}");
    }
}

/// A group can be evicted if it has nothing to do. But its own request does not evict it. It would be written to the disk
/// and read again each time.
#[test]
fn a_group_is_not_evicted_by_its_own_poll() {
    let (mut e, control, clock) = open_faulty(config_with_idle_evict_ms(1));
    e.produce(&append_at(b"message")).unwrap();
    let delivery = message(e.poll_now_in(GROUP).unwrap());
    assert_eq!(e.ack_in(GROUP, &delivery.token), AckResult::Acked);
    let before = control.change_count();
    clock.advance_millis(2);
    assert!(matches!(e.poll_now_in(GROUP).unwrap(), Poll::Idle));
    assert_eq!(control.change_count(), before);
    // The request of another group does.
    clock.advance_millis(2);
    assert!(matches!(e.poll_now_in("other").unwrap(), Poll::Message(_)));
    assert!(!e.has_group(GROUP));
    assert!(control.change_count() > before);
}

/// A poll does not say that there is nothing if it has not looked at all messages. Otherwise, a consumer would wait for new
/// ones, although there is one for it.
#[test]
fn a_consumer_does_not_wait_when_there_is_more_to_look_at() {
    for shares_keys in [false, true] {
        for kind in kinds_with_subjects() {
            let mut rig = Rig::open(kind, Fs::new(), config(10, 5));
            for number in 0..25 {
                rig.publish(number, b"key", "bills", b"");
            }
            rig.publish(25, b"key", "orders", b"");
            if shares_keys {
                rig.shares_keys();
            }
            rig.wants("orders");
            rig.passes(0, 10);
            rig.passes(10, 20);
            rig.passes(20, 25);
            rig.take(25, 1);
            assert!(rig.is_idle(), "{}", rig.kind.name);
        }
    }
    for kind in kinds() {
        let mut rig = Rig::open(kind, Fs::new(), config(10, 5));
        let name = rig.kind.name;
        let headers = encode_ttl_headers(Ttl::from_millis(1), b"");
        for number in 0..25 {
            rig.publish(number, b"key", "", &headers);
        }
        rig.publish(25, b"key", "", b"");
        rig.clock.set_unix_millis(1);
        for position in [10, 20] {
            let poll = rig.poll();
            assert!(matches!(poll, Poll::Passed), "{name}: {poll:?}");
            assert_eq!(rig.position(), position, "{name}");
        }
        rig.take(25, 1);
        assert!(rig.is_idle(), "{name}");
        // Nobody has settled this one, so the group stays where it is.
        for number in 26..50 {
            rig.publish(number, b"key", "", b"");
        }
        for number in 26..35 {
            rig.take(number, 1);
        }
        assert!(rig.is_idle(), "{name}");
    }
}

/// Each kind of stream has a poll of its own. The others are refused, and create no groups.
#[test]
fn a_stream_is_only_polled_as_what_it_is() {
    for kind in kinds::<Fs>() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        let (name, stream, part) = (rig.kind.name, rig.kind.stream, group_of(&rig.kind).part);
        let mut polls = Vec::new();
        if part != StreamPart::Whole {
            polls.push(rig.e.poll_in_stream(stream, GROUP, 0));
        }
        if part != StreamPart::Levels {
            // There are two partitions at most.
            polls.push(rig.e.poll_partition(stream, 2, GROUP, 0));
            polls.push(rig.e.poll_priority(stream, GROUP, 0));
        }
        if part == StreamPart::Whole {
            polls.push(rig.e.poll_partition(stream, 0, GROUP, 0));
        }
        for poll in polls {
            let error = poll.unwrap_err();
            let is_refused = matches!(
                error,
                EngineError::UnknownStream { .. } | EngineError::InvalidStreamName { .. }
            );
            assert!(is_refused, "{name}: {error}");
        }
        assert!(rig.e.partition_consumers.is_empty(), "{name}");
        rig.take(0, 1);
    }
}

/// Each priority level has offsets of its own. So whatever a consumer is told about a message, it says the level, too.
#[test]
fn each_offset_says_which_level_it_is_about() {
    // What the next answer is, and the offsets in it. All of them are about the upper one of two levels.
    fn ask(rig: &mut Rig<Fs>) -> (&'static str, Vec<u64>) {
        let (what, offsets) = match rig.poll() {
            Poll::Message(d) => ("message", vec![d.offset, d.token.offset]),
            Poll::Parked { offset, .. } => ("given up", vec![offset]),
            Poll::Truncated {
                earliest_retained, ..
            } => ("deleted", vec![earliest_retained]),
            Poll::Compacted { from, to } => ("compacted", vec![from, to]),
            Poll::Damaged(gap) => ("damaged", vec![gap.from, gap.to]),
            other => panic!("{other:?}"),
        };
        let offsets = offsets.into_iter().map(|offset| {
            let (level, offset) = decompose_priority_offset(offset.get());
            assert_eq!(level, 1, "{what}");
            offset.get()
        });
        (what, offsets.collect())
    }
    let start = |messages: u32, config: EngineConfig, is_compacted: bool| {
        let kind = kinds::<Fs>().into_iter().find(|k| k.name == "priority");
        let mut rig = Rig::open(kind.unwrap(), Fs::new(), config);
        if is_compacted {
            rig.e.set_compaction_config(CompactionConfig::enabled());
        }
        for number in 0..messages {
            let message = Append {
                timestamp_ms: 0,
                flags: RecordFlags::EMPTY,
                key: b"key",
                headers: b"",
                payload: &number.to_le_bytes(),
            };
            rig.e
                .produce_in_stream_prioritized("s", &message, 1)
                .unwrap();
        }
        rig
    };
    let upper = |rig: &Rig<Fs>| {
        let log = rig.e.partitioned[&sid("s")].partition(PartitionIndex::new(1));
        let log = log.unwrap();
        (log.earliest_offset().get(), log.filesystem().clone())
    };

    let mut rig = start(1, config(10, 1), false);
    assert_eq!(ask(&mut rig), ("message", vec![0, 0]));
    rig.clock.advance_monotonic_nanos(30);
    assert_eq!(ask(&mut rig), ("given up", vec![0]));

    let mut rig = start(20, config_disk_full(500, DiskFullPolicy::DropOldest), false);
    let (earliest, _) = upper(&rig);
    assert!(earliest > 0);
    assert_eq!(ask(&mut rig), ("deleted", vec![earliest]));

    let mut rig = start(20, config_disk_full(0, DiskFullPolicy::DropNew), true);
    let (what, offsets) = ask(&mut rig);
    assert_eq!((what, offsets[0]), ("compacted", 0));
    assert_eq!(ask(&mut rig), ("message", vec![offsets[1]; 2]));

    let mut rig = start(2, config(10, 1), false);
    let (_, dir) = upper(&rig);
    damage_first_message(&dir);
    assert_eq!(ask(&mut rig), ("damaged", vec![0, 1]));
    assert_eq!(ask(&mut rig), ("message", vec![1, 1]));
}

/// The settings say how many groups a stream can have. No more are created then, but those that are there go on.
#[test]
fn a_stream_has_a_limited_number_of_groups() {
    for max_groups in [0, 1, 3] {
        for kind in kinds::<Fs>() {
            let config = EngineConfig {
                max_groups,
                ..config(10, 5)
            };
            let mut rig = Rig::new(kind, Fs::new(), config);
            let name = rig.kind.name;
            // The default stream always has the group without a name, and it counts.
            let taken = usize::from(name == "default");
            let limit = (max_groups != 0).then_some(max_groups - taken.min(max_groups));
            let groups: Vec<_> = (0..limit.unwrap_or(5)).map(|i| i.to_string()).collect();
            let mut poll = |group: &str| (rig.kind.poll)(&mut rig.e, group, 0);
            for offset in 0..2 {
                for group in &groups {
                    let next = message(poll(group).unwrap());
                    assert_eq!(next.offset.get(), offset, "{name}, {group}");
                }
                if limit.is_some() {
                    let refused = poll("another").unwrap_err();
                    let is_limit =
                        matches!(refused, EngineError::TooManyGroups { max } if max == max_groups);
                    assert!(is_limit, "{name}: {refused}");
                }
            }
        }
    }
}

/// A group needs a proper name, except the one that the default stream always has.
#[test]
fn a_group_needs_a_proper_name() {
    for kind in kinds::<Fs>() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        let name = rig.kind.name;
        let mut poll = |group: &str| (rig.kind.poll)(&mut rig.e, group, 0);
        let longest = "g".repeat(MAX_GROUP_NAME_LEN);
        let too_long = format!("{longest}g");
        for group in ["", "a group", "a\n", "caf\u{e9}", &too_long] {
            let polled = poll(group);
            if group.is_empty() && name == "default" {
                assert!(polled.is_ok());
            } else {
                let is_refused = matches!(polled, Err(EngineError::InvalidGroupName));
                assert!(is_refused, "{name}, {group:?}: {polled:?}");
            }
        }
        message(poll(&longest).unwrap());
    }
}

/// The lower priority levels wait as long as there is more to look at in a higher one.
#[test]
fn a_poll_that_only_moves_the_group_does_not_go_on_with_the_next_level() {
    let clock = Arc::new(ManualClock::new());
    let mut e = open_with_clock(config(10, 5), Arc::clone(&clock));
    e.declare_priority_stream("s", 3).unwrap();
    let headers = encode_ttl_headers(Ttl::from_millis(1), b"");
    let mut publish = |priority: u8, headers: &[u8]| {
        let message = Append {
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers,
            payload: &[priority],
        };
        e.produce_in_stream_prioritized("s", &message, priority)
            .unwrap();
    };
    publish(0, b"");
    for _ in 0..11 {
        publish(1, &headers);
    }
    publish(1, b"");
    clock.set_unix_millis(1);
    let first = e.poll_priority("s", GROUP, 0).unwrap();
    assert!(matches!(first, Poll::Passed), "{first:?}");
    for level in [1, 0] {
        let next = message(e.poll_priority("s", GROUP, 0).unwrap());
        assert_eq!(next.record.payload[..], [level]);
    }
}

/// The time that it takes to deliver a message is measured for each kind of stream. A poll that finds nothing does not
/// count.
#[test]
fn deliveries_are_measured() {
    for kind in kinds() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        for number in 0..2 {
            rig.take(number, 1);
        }
        assert!(rig.is_idle());
        let count = rig.e.registry().deliver_latency().count();
        assert_eq!(count, 2, "{}", rig.kind.name);
    }
}

/// How many messages [`GROUP`] still has to confirm, according to the metrics.
fn lag<C: Clock + Clone>(e: &Engine<Fs, C>) -> u64 {
    let stats = e.group_consumer_stats();
    stats.iter().find(|stat| stat.group == GROUP).unwrap().lag
}

/// How far a consumer group of the default stream is behind is known after each poll that moves it.
#[test]
fn the_lag_follows_each_move() {
    const MESSAGES: u64 = 20;
    let kind = kinds::<Fs>().into_iter().next().unwrap();
    let config = EngineConfig {
        default_message_ttl_ms: 1,
        ..config_disk_full(0, DiskFullPolicy::DropNew)
    };
    let mut rig = Rig::open(kind, Fs::new(), config);
    let check = |rig: &Rig<Fs>, position: u64| {
        assert_eq!(rig.position(), position);
        assert_eq!(lag(&rig.e), MESSAGES - position);
    };
    // Now, only the last message with a key stays.
    rig.e.set_compaction_config(CompactionConfig::enabled());
    for number in 0..20 {
        let key = if number == 4 { "other" } else { "key" };
        rig.publish(number, key.as_bytes(), "", b"");
    }
    let skip = |rig: &mut Rig<Fs>| match rig.poll() {
        Poll::Idle => None,
        Poll::Compacted { to, .. } => {
            check(rig, to.get());
            Some(to.get())
        }
        other => panic!("{other:?}"),
    };
    let next = skip(&mut rig).unwrap();
    assert_eq!(next, 4);
    let token = rig.take(4, 1);
    rig.settles(&token, AckOp::Ack);
    check(&rig, next + 1);
    // The others are too old, but there is another gap in front of them.
    rig.clock.set_unix_millis(1);
    let gaps = (0..MESSAGES).map_while(|_| skip(&mut rig)).count();
    assert!(gaps > 0);
    check(&rig, MESSAGES);
}

/// Messages that the group gives up or that are too old are no lag any more, whatever kind of stream it is.
#[test]
fn messages_that_nobody_gets_are_no_lag() {
    for kind in kinds::<Fs>() {
        let config = EngineConfig {
            default_message_ttl_ms: 1,
            ..config(10, 1)
        };
        let mut rig = Rig::new(kind, Fs::new(), config);
        let check = |rig: &Rig<Fs>, position: u64| {
            assert_eq!(rig.position(), position, "{}", rig.kind.name);
            assert_eq!(lag(&rig.e), 2 - position, "{}", rig.kind.name);
        };
        // The first message is given up, and the second one is too old.
        rig.take(0, 1);
        rig.clock.advance_monotonic_nanos(30);
        assert!(matches!(rig.poll(), Poll::Parked { .. }));
        check(&rig, 1);
        rig.clock.set_unix_millis(1);
        assert!(rig.is_idle(), "{}", rig.kind.name);
        check(&rig, 2);
    }
}

/// A producer can wait until one certain group of the default stream has got its message. When this group gives the
/// message up, the producer hears of it. Other groups do not matter, and neither do messages of other streams.
#[test]
fn a_producer_hears_when_its_message_is_given_up() {
    for awaited in [GROUP, "others"] {
        for kind in kinds::<Fs>() {
            let mut rig = Rig::new(kind, Fs::new(), config(10, 1));
            let name = rig.kind.name;
            let producer = MemberId::new(42);
            rig.e.set_confirm_group(awaited);
            rig.e.register_l2_confirm(Offset::ZERO, producer);
            rig.take(0, 1);
            rig.clock.advance_monotonic_nanos(30);
            assert!(matches!(rig.poll(), Poll::Parked { .. }), "{name}");
            let answers = rig.e.drain_l2_confirms(producer);
            let answers: Vec<_> = answers.iter().map(|a| (a.offset, a.status)).collect();
            let mut expected = vec![(0, ConfirmStatus::DeadLettered)];
            expected.retain(|_| name == "default" && awaited == GROUP);
            assert_eq!(answers, expected, "{name}, {awaited}");
        }
    }
}

/// The same goes for commits that confirm several messages. The producers that wait for one of these hear of it, too.
#[test]
fn the_lag_follows_each_bulk_commit() {
    for is_streaming in [false, true] {
        let mut e = open(config(10, 5));
        let producer = MemberId::new(42);
        e.set_confirm_group(GROUP);
        for number in 0..3 {
            let offset = produce(&mut e, &[number]);
            e.register_l2_confirm(offset, producer);
        }
        if is_streaming {
            e.set_streaming_in_stream("", GROUP, true).unwrap();
        } else {
            e.set_broadcast_in(GROUP, true).unwrap();
        }
        for (up_to, consumed) in [(2, vec![0, 1]), (1, vec![]), (3, vec![2])] {
            let up_to = Offset::new(up_to);
            if is_streaming {
                e.stream_commit_in(GROUP, up_to).unwrap();
            } else {
                e.cumulative_ack_in(GROUP, up_to).unwrap();
            }
            let position = e.committed_offset_in(GROUP).get();
            assert_eq!(position, up_to.get().max(2));
            assert_eq!(lag(&e), 3 - position);
            assert_eq!(e.counters().acks, position);
            let answers = e.drain_l2_confirms(producer).into_iter().map(|answer| {
                assert_eq!(answer.status, ConfirmStatus::Consumed);
                answer.offset
            });
            assert_eq!(answers.collect::<Vec<_>>(), consumed);
        }
    }
}

/// A group can have consumers that get one message at a time, and others that read whole batches. What the second kind
/// confirms is done for the first kind, too. A message with the same key need not wait for it any more.
#[test]
fn a_streaming_commit_counts_for_all_consumers_of_a_group() {
    // The same kinds of streams have streaming consumers.
    for kind in kinds_with_subjects() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        let (name, stream) = (rig.kind.name, rig.kind.stream);
        rig.shares_keys();
        rig.kind.publish(&mut rig.e, 2).unwrap();
        let first = rig.take(0, 1);
        assert!(rig.is_idle(), "{name}");
        rig.e.set_streaming_in_stream(stream, GROUP, true).unwrap();
        let commit = |rig: &mut Rig<Fs>, up_to| {
            let up_to = Offset::new(up_to);
            rig.e.stream_commit_in_stream(stream, GROUP, up_to).unwrap();
        };
        commit(&mut rig, 1);
        rig.is_over(&first);
        let second = rig.take(1, 1);
        // This one confirms nothing new, so the consumer still holds its message.
        commit(&mut rig, 1);
        assert_eq!(rig.hold(&second), Hold::InTime, "{name}");
        assert!(rig.is_idle(), "{name}");
        rig.settles(&second, AckOp::Ack);
        rig.take(2, 1);
        assert_eq!(rig.position(), 2, "{name}");
        assert_eq!(rig.e.counters().acks, 2, "{name}");
    }
}

/// The keys of messages and the consumers in the random test.
const KEYS: [&[u8]; 4] = [b"", b"a", b"b", b"c"];
const MEMBERS: u64 = 3;

/// What a message is like in the random test.
#[derive(Clone, Copy, Debug)]
struct Shape {
    key: &'static [u8],
    /// Also by a group with a filter.
    is_wanted: bool,
    /// It is too old after this time. 0 is never.
    ttl_ms: u64,
    delay_ms: u64,
}

#[derive(Clone, Copy, Debug)]
enum Step {
    /// This many messages like that.
    Publish(Shape, usize),
    /// This consumer asks for a message.
    Poll(u64),
    /// One of the deliveries so far is answered by the consumer that got it.
    Settle(Index, AckOp, u64),
    /// This consumer answers it, whoever got it.
    Meddle(u64, Index, AckOp),
    /// It has not reached its consumer.
    Miss(Index),
    /// The engine looks up how much each consumer holds.
    Count,
    /// A consumer comes to a key-shared group, or leaves it.
    Join(u64),
    Leave(u64),
    /// The group gets its filter, or loses it.
    Filter(bool),
    /// This many nanoseconds pass.
    Wait(u64),
    /// The date changes by this many milliseconds.
    Age(u64),
}

fn steps() -> impl Strategy<Value = Vec<Step>> {
    // Most of them are plain.
    let shape = (0..KEYS.len(), 0..4, 0..4, 0..4).prop_map(|(key, unwanted, ttl, delay)| Shape {
        key: KEYS[key],
        is_wanted: unwanted > 0,
        ttl_ms: if ttl == 1 { 2 } else { 0 },
        delay_ms: if delay == 1 { 2 } else { 0 },
    });
    let op = prop_oneof![
        3 => Just(AckOp::Ack),
        2 => Just(AckOp::Nack),
        1 => Just(AckOp::Term),
        2 => Just(AckOp::Progress),
    ];
    let delay_ms = prop_oneof![Just(0), Just(u64::MAX)];
    // Sometimes, a poll finds nothing but messages that nobody gets.
    let count = prop_oneof![5 => Just(1), 1 => 2..10usize];
    let settle = (any::<Index>(), op.clone(), delay_ms);
    let meddle = (0..MEMBERS, any::<Index>(), op);
    let step = prop_oneof![
        4 => (shape, count).prop_map(|(shape, count)| Step::Publish(shape, count)),
        8 => (0..MEMBERS).prop_map(Step::Poll),
        4 => settle.prop_map(|(i, op, delay)| Step::Settle(i, op, delay)),
        1 => meddle.prop_map(|(member, i, op)| Step::Meddle(member, i, op)),
        1 => any::<Index>().prop_map(Step::Miss),
        3 => Just(Step::Count),
        2 => (1..40u64).prop_map(Step::Wait),
        1 => (1..3u64).prop_map(Step::Age),
        1 => (0..MEMBERS).prop_map(Step::Join),
        1 => (0..MEMBERS).prop_map(Step::Leave),
        1 => any::<bool>().prop_map(Step::Filter),
    ];
    proptest::collection::vec(step, 0..80)
}

/// What a message is doing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    /// Whoever asks next gets it.
    Free,
    /// It was given back, and has to wait until then.
    Waits(u64),
    /// It is out since `since`. The consumer of this delivery has time for it until `until`.
    Held {
        delivery: usize,
        since: u64,
        until: u64,
    },
    Done,
}

#[derive(Clone)]
struct Expected {
    shape: Shape,
    bytes: usize,
    published_ms: u64,
    state: State,
    deliveries: u32,
}

/// What a poll has to find.
#[derive(Debug, PartialEq, Eq)]
enum Finds {
    Nothing,
    /// Nothing yet, but there is more to look at.
    Passed,
    Message(u64, u32),
    Parked(u64),
    Filtered(u64, u64),
    Deleted(u64, u64),
}

/// Which message was delivered, and who got it.
#[derive(Clone, Copy)]
struct Delivered {
    message: usize,
    member: Option<u64>,
}

/// The delivery of messages in its simplest form: a list of messages, and what each of them is doing.
#[derive(Clone, Default)]
struct Model {
    messages: Vec<Expected>,
    deliveries: Vec<Delivered>,
    /// The consumers of a key-shared group.
    members: Option<KeyRouter>,
    has_filter: bool,
    expired: u64,
    filtered: u64,
    given_up: u64,
}

impl Model {
    const WINDOW: usize = 4;
    const MAX_DELIVER: u32 = 3;

    /// All messages before this one are done.
    fn position(&self) -> usize {
        let mut messages = self.messages.iter();
        let first = messages.position(|message| message.state != State::Done);
        first.unwrap_or(self.messages.len())
    }

    /// Whether this consumer can get the message. In a key-shared group, a message waits for all earlier ones with its key.
    fn is_its_turn(&self, offset: usize, member: u64) -> bool {
        let key = self.messages[offset].shape.key;
        let Some(members) = self.members.as_ref().filter(|_| !key.is_empty()) else {
            return true;
        };
        let mut earlier = self.messages[..offset].iter();
        earlier.all(|message| message.shape.key != key || message.state == State::Done)
            && members.owner(key) == Some(MemberId::new(member))
    }

    fn poll(&mut self, member: u64, earliest: usize, now: u64, now_ms: u64) -> Finds {
        let first = self.position();
        if first < earliest {
            for message in &mut self.messages[first..earliest] {
                message.state = State::Done;
            }
            return Finds::Deleted(first as u64, earliest as u64);
        }
        let end = self.messages.len().min(first + Model::WINDOW);
        let mut unwanted = None;
        for offset in first..end {
            let is_its_turn = self.is_its_turn(offset, member);
            let message = &mut self.messages[offset];
            let is_out = match message.state {
                State::Free => false,
                State::Waits(until) | State::Held { until, .. } => now < until,
                State::Done => true,
            };
            if !is_out && self.has_filter && !message.shape.is_wanted {
                message.state = State::Done;
                self.filtered += 1;
                unwanted = unwanted.or(Some(offset));
                continue;
            }
            if let Some(from) = unwanted {
                return Finds::Filtered(from as u64, offset as u64);
            }
            if is_out {
                continue;
            }
            let age = now_ms - message.published_ms;
            if message.shape.ttl_ms > 0 && age >= message.shape.ttl_ms {
                message.state = State::Done;
                self.expired += 1;
                continue;
            }
            if age < message.shape.delay_ms {
                return Finds::Nothing;
            }
            if !is_its_turn {
                continue;
            }
            if message.deliveries == Model::MAX_DELIVER {
                message.state = State::Done;
                self.given_up += 1;
                return Finds::Parked(offset as u64);
            }
            message.deliveries += 1;
            message.state = State::Held {
                delivery: self.deliveries.len(),
                since: now,
                until: now + 30,
            };
            self.deliveries.push(Delivered {
                message: offset,
                member: Some(member),
            });
            return Finds::Message(offset as u64, message.deliveries);
        }
        match unwanted {
            Some(from) => Finds::Filtered(from as u64, end as u64),
            None if self.position() > first && end < self.messages.len() => Finds::Passed,
            None => Finds::Nothing,
        }
    }

    fn settle(
        &mut self,
        member: u64,
        delivery: usize,
        (op, delay_ms): (AckOp, u64),
        now: u64,
    ) -> Settled {
        let delivered = self.deliveries[delivery];
        let message = &mut self.messages[delivered.message];
        let since = match message.state {
            State::Held {
                delivery: last,
                since,
                ..
            } if last == delivery && delivered.member == Some(member) => since,
            _ => return Settled::NotHeld,
        };
        message.state = match op {
            AckOp::Ack | AckOp::Term => State::Done,
            AckOp::Nack if delay_ms == 0 => State::Waits(now),
            // This is the only delay in the settings.
            AckOp::Nack => State::Waits(now + 20),
            AckOp::Progress if now >= since + 100 => return Settled::NoMoreTime,
            AckOp::Progress => State::Held {
                delivery,
                since,
                until: (now + 30).min(since + 100),
            },
        };
        Settled::Done
    }

    fn hold(&self, member: u64, delivery: usize, now: u64) -> Hold {
        let delivered = self.deliveries[delivery];
        match self.messages[delivered.message].state {
            State::Held {
                delivery: last,
                until,
                ..
            } if last == delivery && delivered.member == Some(member) => {
                if now < until {
                    Hold::InTime
                } else {
                    Hold::Overdue
                }
            }
            _ => Hold::Lost,
        }
    }

    /// How many messages the consumer is working on, and their bytes.
    fn held_by(&self, member: u64, now: u64) -> (u32, u64) {
        let deliveries = 0..self.deliveries.len();
        let in_time = deliveries.filter(|&i| self.hold(member, i, now) == Hold::InTime);
        let sizes = in_time.map(|i| self.messages[self.deliveries[i].message].bytes);
        sizes.fold((0, 0), |(messages, bytes), size| {
            (messages + 1, bytes + size as u64)
        })
    }

    /// How much time the consumer has left until it loses a message that it is working on. `None` if there is none.
    fn time_left(&self, member: u64, now: u64) -> Option<u64> {
        let is_its_own = |delivery: usize| self.deliveries[delivery].member == Some(member);
        let times = self
            .messages
            .iter()
            .filter_map(|message| match message.state {
                State::Held {
                    delivery, until, ..
                } if is_its_own(delivery) => until.checked_sub(now),
                _ => None,
            });
        times.filter(|&left| left > 0).min()
    }

    /// Whether nobody gets anything new until this consumer has settled a message: there is no room for more messages, and
    /// it has the first one.
    fn is_its_move(&self, member: u64) -> bool {
        let first = self.position();
        let is_full = first + Model::WINDOW < self.messages.len();
        is_full
            && matches!(self.messages[first].state, State::Held { delivery, .. }
                if self.deliveries[delivery].member == Some(member))
    }
}

/// A consumer that waits, since a poll has found nothing for it.
struct Waiting {
    waiter: Waiter,
    /// The time and the date at which it began.
    since: u64,
    since_ms: u64,
}

/// A stream and the model of it.
struct Pair {
    rig: Rig<Fs>,
    model: Model,
    tokens: Vec<LeaseToken>,
    /// The consumers that wait. They cannot do anything else meanwhile.
    waiting: BTreeMap<u64, Waiting>,
}

impl Pair {
    fn new(kind: Kind<Fs>, shares_keys: bool) -> Pair {
        let window = u32::try_from(Model::WINDOW).unwrap();
        let limits = config_disk_full(500, DiskFullPolicy::DropOldest);
        let config = EngineConfig {
            delivery: DeliveryConfig::new(Model::MAX_DELIVER, false, vec![20]).unwrap(),
            max_in_flight: window,
            ..limits
        };
        let rig = Rig::open(kind, Fs::new(), config);
        let mut pair = Pair {
            rig,
            model: Model::default(),
            tokens: Vec::new(),
            waiting: BTreeMap::new(),
        };
        pair.step(Step::Filter(true));
        if shares_keys {
            pair.rig.shares_keys();
            let mut members = KeyRouter::new();
            members.join(MemberId::default());
            pair.model.members = Some(members);
        }
        pair
    }

    fn publish(&mut self, mut shape: Shape) {
        let subject = match (has_subjects(&self.rig.kind), shape.is_wanted) {
            (false, _) => "",
            (true, true) => "orders",
            (true, false) => "bills",
        };
        // Without subjects, there is no filter.
        shape.is_wanted |= subject.is_empty();
        let number = u32::try_from(self.model.messages.len()).unwrap();
        let headers = encode_delay_headers(Delay::from_millis(shape.delay_ms), b"");
        let headers = encode_ttl_headers(Ttl::from_millis(shape.ttl_ms), &headers);
        let has_keys = group_of(&self.rig.kind).part == StreamPart::Whole;
        let key = if has_keys { shape.key } else { b"key" };
        self.rig.publish(number, key, subject, &headers);
        self.model.messages.push(Expected {
            shape,
            bytes: key.len() + headers.len() + 4,
            published_ms: self.rig.clock.now_unix_millis(),
            state: State::Free,
            deliveries: 0,
        });
    }

    /// The first message that has not been deleted, the time, and the date.
    fn earliest_and_now(&self) -> (usize, u64, u64) {
        let earliest = self.rig.kind.log(&self.rig.e).earliest_offset().get();
        let clock = &self.rig.clock;
        (
            usize::try_from(earliest).unwrap(),
            clock.now_monotonic_nanos(),
            clock.now_unix_millis(),
        )
    }

    /// Whether this consumer has found something. If not, it waits.
    fn poll(&mut self, member: u64) -> bool {
        self.waiting.remove(&member);
        let name = self.rig.kind.name;
        let (earliest, now, now_ms) = self.earliest_and_now();
        let expected = self.model.poll(member, earliest, now, now_ms);
        let group = group_of(&self.rig.kind);
        let found = self.rig.e.poll_group(&group, MemberId::new(member));
        let found = match found.unwrap() {
            Poll::Idle => Finds::Nothing,
            Poll::Passed => Finds::Passed,
            Poll::Message(d) => {
                self.tokens.push(d.token);
                let number = u32::from_le_bytes(d.record.payload[..].try_into().unwrap());
                assert_eq!(u64::from(number), d.offset.get(), "{name}");
                Finds::Message(d.offset.get(), d.deliveries)
            }
            Poll::Parked { offset, .. } => Finds::Parked(offset.get()),
            Poll::Filtered { from, to } => Finds::Filtered(from.get(), to.get()),
            Poll::Truncated {
                earliest_retained,
                skipped,
            } => {
                let to = earliest_retained.get();
                Finds::Deleted(to - skipped, to)
            }
            other => panic!("{name}: {other:?}"),
        };
        assert_eq!(found, expected, "{name}");
        if found == Finds::Nothing {
            self.wait(member);
        }
        found != Finds::Nothing
    }

    /// Lets this consumer wait after a poll that has found nothing, if there is something to wait for.
    fn wait(&mut self, member: u64) {
        let name = self.rig.kind.name;
        let (_, since, since_ms) = self.earliest_and_now();
        let group = group_of(&self.rig.kind);
        let waiter = self.rig.e.wait_for(&group, MemberId::new(member));
        assert_eq!(waiter.is_none(), self.model.is_its_move(member), "{name}");
        let Some(waiter) = waiter else {
            return;
        };
        let has_time = match self.model.time_left(member, since) {
            Some(left) => waiter.limit() < Duration::from_nanos(left),
            None => waiter.limit() == Duration::from_nanos(u64::MAX),
        };
        assert!(has_time, "{name}: {waiter:?}");
        let waiting = Waiting {
            waiter,
            since,
            since_ms,
        };
        self.waiting.insert(member, waiting);
    }

    /// Checks that nobody waits in vain: a consumer that has no signal, and does not look again by itself yet, would still
    /// get nothing.
    fn check_waiting(&mut self) {
        let (earliest, now, now_ms) = self.earliest_and_now();
        self.waiting.retain(|_, waiting| {
            let passed = Duration::from_nanos(now - waiting.since);
            let passed = passed.max(Duration::from_millis(now_ms - waiting.since_ms));
            !waiting.waiter.is_woken() && passed < waiting.waiter.look_again
        });
        for (&member, waiting) in &self.waiting {
            let found = self.model.clone().poll(member, earliest, now, now_ms);
            let (name, waiter) = (self.rig.kind.name, &waiting.waiter);
            assert_eq!(found, Finds::Nothing, "{name}, {member}: {waiter:?}");
        }
    }

    /// The consumer that got the message answers it, or `member`.
    fn settle(&mut self, member: Option<u64>, delivery: usize, op: AckOp, delay_ms: u64) {
        let now = self.rig.clock.now_monotonic_nanos();
        let member = member.or(self.model.deliveries[delivery].member);
        let member = member.unwrap_or(0);
        self.waiting.remove(&member);
        let answer = (op, delay_ms);
        let expected = self.model.settle(member, delivery, answer, now);
        let (member, token) = (MemberId::new(member), self.tokens[delivery]);
        let settled = self.rig.settle_as(member, &token, op, delay_ms);
        assert_eq!(settled, expected, "{}: {op:?}", self.rig.kind.name);
    }

    fn count(&mut self) {
        let now = self.rig.clock.now_monotonic_nanos();
        for member in 0..MEMBERS {
            let expected = self.model.held_by(member, now);
            let held = self.rig.held_by(MemberId::new(member));
            assert_eq!(held, expected, "{}, {member}", self.rig.kind.name);
        }
    }

    fn join(&mut self, member: u64) {
        self.waiting.remove(&member);
        if let Some(members) = &mut self.model.members {
            let member = MemberId::new(member);
            let (stream, e) = (self.rig.kind.stream, &mut self.rig.e);
            let is_new = e.join_member_in_stream(stream, GROUP, member);
            assert_eq!(is_new, members.join(member));
        }
    }

    fn leave(&mut self, member: u64) {
        self.waiting.remove(&member);
        if let Some(members) = &mut self.model.members {
            let member = MemberId::new(member);
            let (stream, e) = (self.rig.kind.stream, &mut self.rig.e);
            let was_there = e.leave_member_in_stream(stream, GROUP, member);
            assert_eq!(was_there, members.leave(member));
        }
    }

    fn step(&mut self, step: Step) {
        match step {
            Step::Publish(shape, count) => (0..count).for_each(|_| self.publish(shape)),
            Step::Poll(member) => {
                self.poll(member);
            }
            Step::Settle(..) | Step::Meddle(..) | Step::Miss(_) if self.tokens.is_empty() => {}
            Step::Settle(index, op, delay_ms) => {
                self.settle(None, index.index(self.tokens.len()), op, delay_ms);
            }
            Step::Meddle(member, index, op) => {
                self.settle(Some(member), index.index(self.tokens.len()), op, 0);
            }
            Step::Miss(index) => {
                let delivery = index.index(self.tokens.len());
                let (group, token) = (group_of(&self.rig.kind), self.tokens[delivery]);
                self.rig.e.mark_undelivered(&group, &token);
                if let Some(member) = self.model.deliveries[delivery].member.take() {
                    self.waiting.remove(&member);
                }
            }
            Step::Count => self.count(),
            Step::Join(member) => self.join(member),
            Step::Leave(member) => self.leave(member),
            Step::Filter(is_on) if has_subjects(&self.rig.kind) => {
                let pattern = is_on.then_some("orders");
                let (stream, e) = (self.rig.kind.stream, &mut self.rig.e);
                e.set_subject_filter_in_stream(stream, GROUP, pattern)
                    .unwrap();
                self.model.has_filter = is_on;
            }
            Step::Filter(_) => {}
            Step::Wait(nanos) => self.rig.clock.advance_monotonic_nanos(nanos),
            Step::Age(ms) => {
                let now_ms = self.rig.clock.now_unix_millis();
                self.rig.clock.set_unix_millis(now_ms + ms);
            }
        }
        let name = self.rig.kind.name;
        assert_eq!(self.rig.position(), self.model.position() as u64, "{name}");
        let now = self.rig.clock.now_monotonic_nanos();
        for (delivery, token) in self.tokens.iter().enumerate() {
            for member in 0..MEMBERS {
                let expected = self.model.hold(member, delivery, now);
                let found = self.rig.hold_of(MemberId::new(member), token);
                assert_eq!(found, expected, "{name}, {member}: {token:?}");
            }
        }
        self.check_waiting();
    }

    /// This consumer confirms all messages that it can get.
    fn confirm_all(&mut self, member: u64) {
        // Each message is found once at most, and there can be one other answer before it.
        for _ in 0..=2 * self.model.messages.len() {
            let before = self.tokens.len();
            if !self.poll(member) {
                break;
            }
            if self.tokens.len() > before {
                self.settle(None, before, AckOp::Ack, 0);
            }
            self.check_waiting();
        }
    }

    /// Goes on until each message is done, and checks what has become of all.
    fn finish(&mut self) {
        let count = self.model.messages.len();
        self.join(0);
        for _ in 0..=count {
            self.step(Step::Wait(1000));
            self.step(Step::Age(1000));
            (0..MEMBERS).for_each(|member| self.confirm_all(member));
        }
        self.count();
        let name = self.rig.kind.name;
        assert_eq!(self.rig.position(), count as u64, "{name}");
        let counters = self.rig.e.counters();
        let counts = (
            counters.delivered,
            counters.redelivered,
            counters.expired,
            counters.filtered,
            counters.dead_lettered,
        );
        let model = &self.model;
        let delivered = model.deliveries.len() as u64;
        let again = model.messages.iter();
        let again = again.map(|message| u64::from(message.deliveries.saturating_sub(1)));
        let expected = (
            delivered,
            again.sum(),
            model.expired,
            model.filtered,
            model.given_up,
        );
        assert_eq!(counts, expected, "{name}");
    }
}

proptest! {
    /// Whatever happens, consumers get their messages as [`Model`] says, in each kind of stream.
    #[test]
    fn messages_are_delivered_as_in_the_model(steps in steps()) {
        let all = kinds().into_iter().map(|kind| (kind, false));
        let key_shared = kinds_with_key_order().map(|kind| (kind, true));
        for (kind, shares_keys) in all.chain(key_shared) {
            let mut pair = Pair::new(kind, shares_keys);
            for step in &steps {
                pair.step(*step);
            }
            pair.finish();
        }
    }
}

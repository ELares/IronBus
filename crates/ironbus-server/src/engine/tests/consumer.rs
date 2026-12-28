// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for what consumers do with the messages that they hold. All of it is the same for every kind of stream.

use super::*;
use ironbus_core::format::SEGMENT_HEADER_LEN;
use ironbus_proto::message::AckOp;
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::dlq::{read_dead_letter_entries, DlqSink};

pub(super) type Fs = InMemoryFs;

pub(super) const GROUP: &str = "workers";
const OPS: [AckOp; 4] = [AckOp::Ack, AckOp::Nack, AckOp::Term, AckOp::Progress];
/// The consumer that gets the messages, if nothing else is said, and another one.
pub(super) const CONSUMER: MemberId = MemberId::new(0);
pub(super) const OTHER: MemberId = MemberId::new(1);
/// Two targets for dead letters, instead of the usual one.
pub(super) const TARGETS: [&str; 2] = ["first", "second"];

/// The group that reads the messages of [`Kind::publish`].
pub(super) fn group_of<F: Filesystem + Clone>(kind: &Kind<F>) -> GroupRef<'static> {
    kind.group(GROUP)
}

/// The kinds of streams whose groups can be key-shared.
pub(super) fn kinds_with_key_order<F: Filesystem + Clone>() -> impl Iterator<Item = Kind<F>> {
    let is_whole = |kind: &Kind<F>| group_of(kind).part == StreamPart::Whole;
    kinds().into_iter().filter(is_whole)
}

/// Damages the first message in the log of this directory, so that it cannot be read any more.
pub(super) fn damage_first_message<F: Filesystem>(dir: &F) {
    let segment = dir.open(&segment_file_name(0)).unwrap();
    let at = SEGMENT_HEADER_LEN + RECORD_HEADER_LEN;
    segment.write_all_at(&[0xff; 4], at as u64).unwrap();
}

pub(super) fn with_targets(config: EngineConfig) -> EngineConfig {
    EngineConfig {
        dead_letter_exchange: Some(DeadLetterExchange::new(TARGETS).unwrap()),
        ..config
    }
}

/// Whether a consumer holds a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Hold {
    /// It does, and it has time left for it.
    InTime,
    /// Its time is over, but nobody has got the message since. So it can still settle it.
    Overdue,
    /// It does not: it never got the message, it has settled it, or the message was delivered again.
    Lost,
}

/// An engine with one stream, and the group that reads it.
pub(super) struct Rig<F: Filesystem> {
    pub(super) kind: Kind<F>,
    pub(super) e: TestEngine<F>,
    pub(super) clock: Arc<ManualClock>,
}

impl<F: Filesystem + Clone> Rig<F> {
    pub(super) fn open(kind: Kind<F>, fs: F, config: EngineConfig) -> Rig<F> {
        let storage_mode = kind.storage_mode;
        let clock = Arc::new(ManualClock::new());
        let config = EngineConfig {
            storage_mode,
            ..config
        };
        let mut e = Engine::open(fs, Arc::clone(&clock), config).unwrap();
        (kind.declare)(&mut e).unwrap();
        Rig { kind, e, clock }
    }

    /// The stream has two messages, 0 and 1.
    pub(super) fn new(kind: Kind<F>, fs: F, config: EngineConfig) -> Rig<F> {
        let mut rig = Rig::open(kind, fs, config);
        for number in 0..2 {
            rig.kind.publish(&mut rig.e, number).unwrap();
        }
        rig
    }

    pub(super) fn poll(&mut self) -> Poll {
        let now = self.clock.now_monotonic_nanos();
        (self.kind.poll)(&mut self.e, GROUP, now).unwrap()
    }

    pub(super) fn is_idle(&mut self) -> bool {
        match self.poll() {
            Poll::Idle => true,
            Poll::Message(_) => false,
            other => panic!("{}: {other:?}", self.kind.name),
        }
    }

    /// Gets the next message, which must be this one, for the `deliveries`-th time.
    pub(super) fn take(&mut self, number: u32, deliveries: u32) -> LeaseToken {
        let d = message(self.poll());
        let found = u32::from_le_bytes(d.record.payload[..].try_into().unwrap());
        let name = self.kind.name;
        assert_eq!((found, d.deliveries), (number, deliveries), "{name}");
        d.token
    }

    pub(super) fn settle(&mut self, token: &LeaseToken, op: AckOp, delay_ms: u64) -> Settled {
        self.settle_as(CONSUMER, token, op, delay_ms)
    }

    pub(super) fn settle_as(
        &mut self,
        member: MemberId,
        token: &LeaseToken,
        op: AckOp,
        delay_ms: u64,
    ) -> Settled {
        let group = group_of(&self.kind);
        let settled = self.e.settle(&group, member, token, op, delay_ms);
        settled.unwrap()
    }

    /// Checks that `op` does what the consumer wants.
    pub(super) fn settles(&mut self, token: &LeaseToken, op: AckOp) {
        let settled = self.settle(token, op, 0);
        assert_eq!(settled, Settled::Done, "{}: {op:?}", self.kind.name);
    }

    pub(super) fn hold(&self, token: &LeaseToken) -> Hold {
        self.hold_of(CONSUMER, token)
    }

    pub(super) fn hold_of(&self, member: MemberId, token: &LeaseToken) -> Hold {
        let group = group_of(&self.kind);
        if !self.e.holds(&group, member, token) {
            return Hold::Lost;
        }
        let (g, token) = self.e.group_with(&group, token).unwrap();
        let now = g.lease_observe_now(self.clock.now_monotonic_nanos());
        if g.backlog.leases().is_claimable(token.offset, now) {
            Hold::Overdue
        } else {
            Hold::InTime
        }
    }

    /// How many messages the consumer is working on, and their bytes.
    pub(super) fn held_by(&mut self, member: MemberId) -> (u32, u64) {
        let held = self.e.held_by(&group_of(&self.kind), member);
        (held.messages, held.bytes)
    }

    /// Checks that nothing can be done with this token any more.
    pub(super) fn is_over(&mut self, token: &LeaseToken) {
        assert_eq!(self.hold(token), Hold::Lost, "{}", self.kind.name);
        for op in OPS {
            let settled = self.settle(token, op, 0);
            assert_eq!(settled, Settled::NotHeld, "{}: {op:?}", self.kind.name);
        }
    }

    /// All messages before this offset are done.
    pub(super) fn position(&self) -> u64 {
        let GroupRef { stream, part, name } = group_of(&self.kind);
        let position = match part {
            StreamPart::Whole => self.e.committed_offset_in_stream(stream, name),
            StreamPart::Partition(partition) => self
                .e
                .committed_offset_in_partition(stream, partition, name),
            StreamPart::Levels => self.e.committed_offset_in_partition(stream, 0, name),
        };
        position.get()
    }

    /// Each dead letter of the target: which message it is, its offset, how often it was delivered, and why it is there.
    pub(super) fn dead_letters(
        &self,
        fs: &F,
        target: &str,
    ) -> Vec<(u32, u64, u32, DeadLetterReason)> {
        let stream = |streams: &str| {
            let streams = fs.subdir(streams).unwrap();
            streams
                .subdir(&stream_subdir_name(self.kind.stream))
                .unwrap()
        };
        let dir = match self.kind.name {
            "default" => fs.clone(),
            "partitioned" => stream("pstreams").subdir("p-00000001").unwrap(),
            "priority" => stream("prstreams").subdir("p-00000000").unwrap(),
            _ => stream("streams"),
        };
        let entries = read_dead_letter_entries(&dir, target).unwrap();
        let entries = entries.into_iter().map(|entry| {
            assert_eq!((&entry.group[..], &entry.key[..]), (GROUP, &b"key"[..]));
            let number = u32::from_le_bytes(entry.payload[..].try_into().unwrap());
            (number, entry.source_offset, entry.attempt, entry.reason)
        });
        entries.collect()
    }

    /// Checks that each of the [`TARGETS`] has the message 0 once, because it was rejected after so many deliveries.
    fn is_copied_once(&self, fs: &F, deliveries: u32) {
        let expected = [(0, 0, deliveries, DeadLetterReason::Rejected)];
        for target in TARGETS {
            let name = self.kind.name;
            assert_eq!(self.dead_letters(fs, target), expected, "{name}, {target}");
        }
    }

    /// The highest offset in each of these targets for which it is remembered that the message has a copy there.
    pub(super) fn remembered<const N: usize>(&self, targets: [&str; N]) -> [Option<u64>; N] {
        targets.map(|target| {
            let sink = self.e.dead_letters.get(&self.kind.log_id(), target);
            sink.unwrap().highest_for_group(GROUP)
        })
    }
}

/// A message that is given back comes again: at once, after the time that the consumer asks for, or after the time from
/// the settings, which gets longer with each attempt. Others can be delivered before that.
#[test]
fn a_message_that_is_given_back_comes_again() {
    let from_settings = u64::MAX;
    for (delay_ms, delays) in [(0, [0; 2]), (1, [1_000_000; 2]), (from_settings, [50, 200])] {
        for kind in kinds() {
            let delivery = DeliveryConfig::new(5, false, vec![50, 200]).unwrap();
            let config = EngineConfig {
                delivery,
                ..config(10, 5)
            };
            let mut rig = Rig::new(kind, Fs::new(), config);
            let mut token = rig.take(0, 1);
            for (attempt, delay) in (1..).zip(delays) {
                assert_eq!(rig.hold(&token), Hold::InTime);
                let settled = rig.settle(&token, AckOp::Nack, delay_ms);
                assert_eq!(settled, Settled::Done, "{}", rig.kind.name);
                rig.is_over(&token);
                if attempt == 1 && delay > 0 {
                    let other = rig.take(1, 1);
                    rig.settles(&other, AckOp::Ack);
                }
                if delay > 0 {
                    rig.clock.advance_monotonic_nanos(delay - 1);
                    assert!(rig.is_idle(), "{}, attempt {attempt}", rig.kind.name);
                    rig.clock.advance_monotonic_nanos(1);
                }
                token = rig.take(0, attempt + 1);
            }
            assert_eq!(rig.position(), 0, "{}", rig.kind.name);
            rig.settles(&token, AckOp::Ack);
            let position = if delays[0] > 0 { 2 } else { 1 };
            assert_eq!(rig.position(), position, "{}", rig.kind.name);
        }
    }
}

/// A consumer can ask for a longer delay than the broker can count. The message does not come again then.
#[test]
fn a_message_can_be_given_back_for_ever() {
    // In nanoseconds, this is slightly more than the highest number.
    let delay_ms = u64::MAX / 1_000_000 + 1;
    for kind in kinds() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        let token = rig.take(0, 1);
        let settled = rig.settle(&token, AckOp::Nack, delay_ms);
        assert_eq!(settled, Settled::Done, "{}", rig.kind.name);
        let other = rig.take(1, 1);
        rig.settles(&other, AckOp::Ack);
        rig.clock.advance_monotonic_nanos(u64::MAX / 2);
        assert!(rig.is_idle(), "{}", rig.kind.name);
    }
}

/// A message that is given back as often as it may be delivered goes to the dead letters.
#[test]
fn a_message_that_is_given_back_too_often_is_given_up() {
    for kind in kinds() {
        let fs = Fs::new();
        let mut rig = Rig::new(kind, fs.clone(), config(10, 3));
        for attempt in 1..=3 {
            let token = rig.take(0, attempt);
            rig.settles(&token, AckOp::Nack);
        }
        let poll = rig.poll();
        let is_parked = matches!(poll, Poll::Parked { .. });
        assert!(is_parked, "{}: {poll:?}", rig.kind.name);
        assert_eq!(rig.position(), 1, "{}", rig.kind.name);
        let expected = [(0, 0, 4, DeadLetterReason::MaxDeliverExceeded)];
        let found = rig.dead_letters(&fs, DLQ_SUBDIR);
        assert_eq!(found, expected, "{}", rig.kind.name);
        rig.take(1, 1);
    }
}

/// A rejected message does not come again. If there are targets for dead letters, each of them gets a copy.
#[test]
fn a_rejected_message_does_not_come_again() {
    for has_targets in [false, true] {
        for kind in kinds() {
            let fs = Fs::new();
            let config = config(10, 5);
            let config = if has_targets {
                with_targets(config)
            } else {
                config
            };
            let mut rig = Rig::new(kind, fs.clone(), config);
            let streams = rig.e.known_named_streams.clone();
            let token = rig.take(0, 1);
            rig.settles(&token, AckOp::Nack);
            let token = rig.take(0, 2);
            rig.settles(&token, AckOp::Term);
            rig.is_over(&token);
            assert_eq!(rig.position(), 1, "{}", rig.kind.name);
            let next = rig.take(1, 1);
            rig.settles(&next, AckOp::Ack);
            assert!(rig.is_idle());

            if has_targets {
                rig.is_copied_once(&fs, 2);
                // Nobody can get it again, so there is nothing to remember.
                assert_eq!(rig.remembered(TARGETS), [None; 2], "{}", rig.kind.name);
            } else {
                for target in TARGETS {
                    assert_eq!(rig.dead_letters(&fs, target), [], "{}", rig.kind.name);
                }
            }
            assert_eq!(rig.dead_letters(&fs, DLQ_SUBDIR), [], "{}", rig.kind.name);
            assert_eq!(rig.e.known_named_streams, streams, "{}", rig.kind.name);
            let count = u64::from(has_targets);
            assert_eq!(rig.e.counters().dead_lettered, count, "{}", rig.kind.name);
            let last = has_targets.then_some(Offset::new(0));
            let name = rig.kind.name;
            assert_eq!(rig.e.last_dead_lettered_offset(), last, "{name}");
            // Only the streams that have a name count for themselves, too.
            let mut counts = Vec::new();
            let streams = rig.e.registry().stream_consumers();
            streams.for_each_series(|stream, _, _, dead, _| {
                counts.push((stream.to_string(), dead));
            });
            let mut expected = vec![(rig.kind.stream.to_string(), count)];
            expected.retain(|(stream, _)| !stream.is_empty());
            assert_eq!(counts, expected, "{name}");
        }
    }
}

/// While other messages before it are not done, a rejected one stays remembered, so that a crash does not lead to a
/// second copy.
#[test]
fn a_copy_is_remembered_as_long_as_its_message_can_come_again() {
    for kind in kinds::<Fs>() {
        let mut rig = Rig::new(kind, Fs::new(), with_targets(config(10, 5)));
        let first = rig.take(0, 1);
        let second = rig.take(1, 1);
        rig.settles(&second, AckOp::Term);
        assert_eq!(rig.position(), 0, "{}", rig.kind.name);
        assert_eq!(rig.remembered(TARGETS), [Some(1); 2], "{}", rig.kind.name);
        rig.settles(&first, AckOp::Term);
        assert_eq!(rig.position(), 2, "{}", rig.kind.name);
        assert_eq!(rig.remembered(TARGETS), [None; 2], "{}", rig.kind.name);
    }
}

/// A consumer can ask for more time again and again, up to a limit.
#[test]
fn a_consumer_can_ask_for_more_time() {
    for kind in kinds() {
        // 30 ns for each message, and 100 ns at most.
        let mut rig = Rig::new(kind, Fs::new(), config(1, 5));
        let token = rig.take(0, 1);
        for _ in 0..3 {
            rig.clock.advance_monotonic_nanos(25);
            rig.settles(&token, AckOp::Progress);
            assert_eq!(rig.hold(&token), Hold::InTime);
            assert!(rig.is_idle(), "{}: nobody else gets it", rig.kind.name);
        }
        rig.clock.advance_monotonic_nanos(24);
        assert_eq!(rig.hold(&token), Hold::InTime, "{}", rig.kind.name);
        rig.clock.advance_monotonic_nanos(1);
        let settled = rig.settle(&token, AckOp::Progress, 0);
        assert_eq!(settled, Settled::NoMoreTime, "{}", rig.kind.name);
        assert_eq!(rig.hold(&token), Hold::Overdue, "{}", rig.kind.name);
        rig.settles(&token, AckOp::Ack);
        assert_eq!(rig.position(), 1, "{}", rig.kind.name);
    }
}

/// When the time for a message is over, whoever asks next gets it. Until then, the consumer can still settle it.
#[test]
fn a_late_answer_counts_until_somebody_else_gets_the_message() {
    for op in OPS {
        for is_too_late in [false, true] {
            for kind in kinds() {
                let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
                let token = rig.take(0, 1);
                rig.clock.advance_monotonic_nanos(29);
                assert_eq!(rig.hold(&token), Hold::InTime, "{}", rig.kind.name);
                rig.clock.advance_monotonic_nanos(1);
                assert_eq!(rig.hold(&token), Hold::Overdue, "{}", rig.kind.name);
                if is_too_late {
                    let again = rig.take(0, 2);
                    rig.is_over(&token);
                    assert_eq!(rig.hold(&again), Hold::InTime, "{}", rig.kind.name);
                } else {
                    rig.settles(&token, op);
                    let is_done = matches!(op, AckOp::Ack | AckOp::Term);
                    assert_eq!(rig.position(), u64::from(is_done), "{}", rig.kind.name);
                    let is_extended = op == AckOp::Progress;
                    let expected = if is_extended {
                        Hold::InTime
                    } else {
                        Hold::Lost
                    };
                    assert_eq!(rig.hold(&token), expected, "{}", rig.kind.name);
                }
            }
        }
    }
}

/// A request for a message that nobody holds does nothing. It does not even create the group or the stream.
#[test]
fn nothing_happens_to_a_message_that_nobody_holds() {
    for kind in kinds() {
        let mut rig = Rig::new(kind, Fs::new(), with_targets(config(10, 5)));
        let token = rig.take(0, 1);
        let group = group_of(&rig.kind);
        let not_yet = LeaseToken {
            offset: Offset::new(1),
            ..token
        };
        let other_generation = LeaseToken {
            generation: token.generation + 1,
            ..token
        };
        rig.is_over(&not_yet);
        rig.is_over(&other_generation);
        for unknown in [
            GroupRef {
                name: "others",
                ..group
            },
            GroupRef {
                stream: "unknown",
                ..group
            },
            GroupRef {
                stream: "not a name",
                ..group
            },
            GroupRef {
                part: StreamPart::Partition(7),
                ..group
            },
        ] {
            for op in OPS {
                let settled = rig.e.settle(&unknown, CONSUMER, &token, op, 0).unwrap();
                assert_eq!(settled, Settled::NotHeld, "{unknown:?}: {op:?}");
            }
            assert!(!rig.e.holds(&unknown, CONSUMER, &token), "{unknown:?}");
            let held = rig.e.held_by(&unknown, CONSUMER);
            assert_eq!(held.messages, 0, "{unknown:?}");
            rig.e.mark_undelivered(&unknown, &token);
        }
        assert!(!rig.e.has_group("others"));
        assert!(!rig.e.stream_exists("unknown"));
        assert_eq!(rig.e.counters().dead_lettered, 0);
        assert_eq!(rig.hold(&token), Hold::InTime, "{}", rig.kind.name);
        assert_eq!(rig.position(), 0, "{}", rig.kind.name);
    }
}

/// Consumers of the same group cannot answer for each other, even if one of them says the right number.
#[test]
fn only_the_consumer_that_got_a_message_can_settle_it() {
    for kind in kinds() {
        let fs = Fs::new();
        let mut rig = Rig::new(kind, fs.clone(), with_targets(config(10, 5)));
        let name = rig.kind.name;
        let token = rig.take(0, 1);
        let egress = rig.e.egress_limit();
        for op in OPS {
            let settled = rig.settle_as(OTHER, &token, op, 0);
            assert_eq!(settled, Settled::NotHeld, "{name}: {op:?}");
        }
        assert_eq!(rig.hold_of(OTHER, &token), Hold::Lost, "{name}");
        assert_eq!(rig.hold(&token), Hold::InTime, "{name}");
        assert_eq!(rig.dead_letters(&fs, TARGETS[0]), [], "{name}");
        assert_eq!(rig.e.egress_limit(), egress, "{name}");
        rig.settles(&token, AckOp::Ack);
        assert_eq!(rig.position(), 1, "{name}");
    }
}

/// The messages that a consumer is working on count for it, and those of others do not. That decides how many more it gets.
#[test]
fn a_message_counts_for_the_consumer_that_got_it() {
    // The key has 3 bytes, and the payload 4.
    let messages = |count: u32| (count, 7 * u64::from(count));
    for kind in kinds() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        let name = rig.kind.name;
        assert_eq!(rig.held_by(CONSUMER), messages(0), "{name}");
        let first = rig.take(0, 1);
        rig.clock.advance_monotonic_nanos(20);
        let second = rig.take(1, 1);
        assert_eq!(rig.held_by(CONSUMER), messages(2), "{name}");
        assert_eq!(rig.held_by(OTHER), messages(0), "{name}");

        // Its time for the first one is over, until it asks for more.
        rig.clock.advance_monotonic_nanos(10);
        assert_eq!(rig.held_by(CONSUMER), messages(1), "{name}");
        rig.settles(&first, AckOp::Progress);
        assert_eq!(rig.held_by(CONSUMER), messages(2), "{name}");
        rig.settles(&second, AckOp::Ack);
        assert_eq!(rig.held_by(CONSUMER), messages(1), "{name}");

        // Somebody else gets the first one.
        rig.clock.advance_monotonic_nanos(30);
        let group = group_of(&rig.kind);
        let again = message(rig.e.poll_group(&group, OTHER).unwrap());
        assert_eq!(rig.held_by(CONSUMER), messages(0), "{name}");
        assert_eq!(rig.held_by(OTHER), messages(1), "{name}");
        rig.is_over(&first);
        assert_eq!(rig.hold_of(OTHER, &again.token), Hold::InTime, "{name}");
    }
}

/// If a message does not reach its consumer, nobody holds it, and it comes again like one that nobody has settled.
#[test]
fn a_message_that_has_not_reached_its_consumer_comes_again() {
    for kind in kinds() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        let name = rig.kind.name;
        let token = rig.take(0, 1);
        rig.e.mark_undelivered(&group_of(&rig.kind), &token);
        assert_eq!(rig.held_by(CONSUMER), (0, 0), "{name}");
        rig.is_over(&token);
        rig.take(1, 1);
        rig.clock.advance_monotonic_nanos(29);
        assert!(rig.is_idle(), "{name}");
        rig.clock.advance_monotonic_nanos(1);
        rig.take(0, 2);
    }
}

/// Messages of different priority levels can have the same offset in their level, but they are not mixed up.
#[test]
fn a_message_is_settled_in_its_own_priority_level() {
    let kind = kinds::<Fs>()
        .into_iter()
        .find(|kind| kind.name == "priority");
    let mut rig = Rig::new(kind.unwrap(), Fs::new(), config(10, 5));
    let message = Append {
        timestamp_ms: 0,
        flags: RecordFlags::EMPTY,
        key: b"key",
        headers: b"",
        payload: &7_u32.to_le_bytes(),
    };
    rig.e
        .produce_in_stream_prioritized("s", &message, 1)
        .unwrap();
    let positions = |rig: &Rig<Fs>| {
        [0, 1].map(|level| rig.e.committed_offset_in_partition("s", level, GROUP).get())
    };
    // The higher level comes first.
    let urgent = rig.take(7, 1);
    let normal = rig.take(0, 1);
    assert_eq!(rig.held_by(CONSUMER), (2, 14), "all levels count together");
    assert_eq!(rig.hold(&urgent), Hold::InTime);
    rig.settles(&urgent, AckOp::Nack);
    assert_eq!(rig.hold(&urgent), Hold::Lost);
    assert_eq!(rig.hold(&normal), Hold::InTime);
    let urgent = rig.take(7, 2);
    rig.clock.advance_monotonic_nanos(20);
    rig.settles(&normal, AckOp::Progress);
    rig.clock.advance_monotonic_nanos(20);
    assert_eq!(rig.hold(&urgent), Hold::Overdue);
    assert_eq!(rig.hold(&normal), Hold::InTime);
    rig.settles(&urgent, AckOp::Term);
    assert_eq!(positions(&rig), [0, 1]);
    rig.settles(&normal, AckOp::Ack);
    assert_eq!(positions(&rig), [1, 1]);
}

/// A rejected message is copied from its stream, also if that was closed for want of files in the meantime.
#[test]
fn a_rejected_message_is_copied_from_a_closed_stream() {
    let kind = kinds().into_iter().find(|kind| kind.name == "named");
    let fs = Fs::new();
    let config = EngineConfig {
        max_open_streams: 1,
        ..with_targets(config(10, 5))
    };
    let mut rig = Rig::new(kind.unwrap(), fs.clone(), config);
    let token = rig.take(0, 1);
    publish_to(&mut rig.e, "other", b"");
    assert!(!rig.e.is_named_stream_resident("s"));
    rig.settles(&token, AckOp::Term);
    rig.is_copied_once(&fs, 1);
    rig.take(1, 1);
}

/// A consumer can reject a message that is not there any more, or not in one piece. There is nothing to copy then.
#[test]
fn a_message_that_is_gone_can_be_rejected() {
    for cause in ["damage", "deletion", "compaction"] {
        for kind in kinds::<Fs>() {
            if (cause, kind.name) == ("compaction", "shared") {
                // A log that streams share is not compacted.
                continue;
            }
            let fs = Fs::new();
            let config = config_disk_full(600, DiskFullPolicy::DropOldest);
            let mut rig = Rig::new(kind, fs.clone(), with_targets(config));
            let token = rig.take(0, 1);
            let first = |rig: &Rig<Fs>| {
                let log = rig.kind.log(&rig.e);
                let read = log.read_from(log.earliest_offset(), 1);
                read.map(|records| records[0].offset)
            };
            if cause == "damage" {
                damage_first_message(rig.kind.log(&rig.e).filesystem());
                assert!(first(&rig).is_err());
            } else {
                if cause == "compaction" {
                    // Now, only the last message with a key stays.
                    rig.e.set_compaction_config(CompactionConfig::enabled());
                }
                for number in 2..100 {
                    if first(&rig).unwrap() > Offset::ZERO {
                        break;
                    }
                    rig.kind.publish(&mut rig.e, number).unwrap();
                }
                assert!(first(&rig).unwrap() > Offset::ZERO);
                let is_deleted = rig.kind.log(&rig.e).earliest_offset() > Offset::ZERO;
                assert_eq!(is_deleted, cause == "deletion", "{}", rig.kind.name);
            }
            rig.settles(&token, AckOp::Term);
            assert_eq!(rig.position(), 1, "{}", rig.kind.name);
            for target in TARGETS {
                assert_eq!(rig.dead_letters(&fs, target), [], "{}", rig.kind.name);
            }
            assert_eq!(rig.e.counters().dead_lettered, 0, "{}", rig.kind.name);
        }
    }
}

/// If a message cannot be read, there is nothing to copy yet. So the consumer keeps it and can try again.
#[test]
fn a_message_is_not_rejected_while_it_cannot_be_read() {
    for kind in kinds() {
        let (fs, control) = FaultFs::new(Fs::new());
        let mut rig = Rig::new(kind, fs.clone(), with_targets(config(10, 5)));
        let token = rig.take(0, 1);
        control.set_fail_read(true);
        let group = group_of(&rig.kind);
        let refused = rig.e.settle(&group, CONSUMER, &token, AckOp::Term, 0);
        assert!(refused.is_err(), "{}: {refused:?}", rig.kind.name);
        control.set_fail_read(false);
        assert_eq!(rig.hold(&token), Hold::InTime, "{}", rig.kind.name);
        assert_eq!(rig.position(), 0, "{}", rig.kind.name);
        rig.settles(&token, AckOp::Term);
        assert_eq!(rig.position(), 1, "{}", rig.kind.name);
        rig.is_copied_once(&fs, 1);
    }
}

/// On a full disk, there is no space for the copy of a rejected message. So the consumer keeps it and can try again.
#[test]
fn a_message_is_not_rejected_without_space_for_the_copy() {
    for kind in kinds() {
        let (fs, disk) = LimitedFs::new(Fs::new(), PLENTY);
        let mut rig = Rig::new(kind, fs.clone(), with_targets(config(10, 5)));
        let token = rig.take(0, 1);
        disk.set_free(0);
        for _ in 0..3 {
            let group = group_of(&rig.kind);
            let refused = rig.e.settle(&group, CONSUMER, &token, AckOp::Term, 0);
            let is_full = refused.as_ref().is_err_and(EngineError::is_at_capacity);
            assert!(is_full, "{}: {refused:?}", rig.kind.name);
            assert_eq!(rig.hold(&token), Hold::InTime, "{}", rig.kind.name);
        }
        assert_eq!(rig.position(), 0, "{}", rig.kind.name);
        assert_eq!(rig.e.counters().dead_lettered, 0, "{}", rig.kind.name);
        disk.set_free(PLENTY);
        rig.settles(&token, AckOp::Term);
        assert_eq!(rig.position(), 1, "{}", rig.kind.name);
        rig.is_copied_once(&fs, 1);
    }
}

/// If a copy cannot be stored, the consumer still holds the message, and can try again. If that fails, too, the message
/// comes again after a restart. In the end, each target has it once, and it counts once.
#[test]
fn a_message_is_not_rejected_before_each_target_has_it() {
    for index in 0..kinds::<Fs>().len() {
        let (mut failures, mut again) = (0, 0);
        let mut is_through = false;
        for step in 1..100 {
            let kind = kinds().into_iter().nth(index).unwrap();
            let name = kind.name;
            let config = || with_targets(config(10, 5));
            let (fs, control) = FaultFs::new(Fs::new());
            let mut rig = Rig::new(kind, fs.clone(), config());
            let token = rig.take(0, 1);
            control.fail_change_on(step);
            let group = group_of(&rig.kind);
            let settled = rig.e.settle(&group, CONSUMER, &token, AckOp::Term, 0);
            if control.is_failure_pending() {
                is_through = true;
                break;
            }
            // Some steps can fail without any effect.
            if let Err(error) = settled {
                failures += 1;
                let context = format!("{name}, step {step}: {error}");
                assert_eq!(rig.hold(&token), Hold::InTime, "{context}");
                assert_eq!(rig.position(), 0, "{context}");
                assert_eq!(rig.e.counters().dead_lettered, 0, "{context}");
                if rig
                    .e
                    .settle(&group, CONSUMER, &token, AckOp::Term, 0)
                    .is_ok()
                {
                    again += 1;
                } else {
                    let Rig { kind, e, .. } = rig;
                    drop(e);
                    rig = Rig::open(kind, fs.clone(), config());
                    let token = rig.take(0, 1);
                    rig.settles(&token, AckOp::Term);
                }
            }
            assert_eq!(rig.position(), 1, "{name}, step {step}");
            assert_eq!(rig.e.counters().dead_lettered, 1, "{name}, step {step}");
            rig.is_copied_once(&fs, 1);
        }
        assert!(
            is_through && again > 2 && failures > again + 2,
            "{again} of {failures}"
        );
    }
}

/// After a failed sync, nobody knows which dead letters are on the disk. So they stay closed until the next start, but consumers
/// keep their connections, and get everything else.
#[test]
fn dead_letters_that_have_stopped_do_not_stop_their_group() {
    for kind in kinds() {
        let name = kind.name;
        let (fs, control) = FaultFs::new(Fs::new());
        let config = || EngineConfig {
            max_open_streams: 1,
            ..with_targets(config(10, 1))
        };
        let mut rig = Rig::new(kind, fs.clone(), config());
        for number in 2..4 {
            rig.kind.publish(&mut rig.e, number).unwrap();
        }
        let first = rig.take(0, 1);
        rig.settles(&first, AckOp::Term);
        let second = rig.take(1, 1);
        control.set_fail_sync(true);
        for step in ["sync", "stopped", "closed"] {
            let context = format!("{name}, {step}");
            if step == "closed" {
                publish_to(&mut rig.e, "other", b"");
            }
            let group = group_of(&rig.kind);
            let refused = rig.e.settle(&group, CONSUMER, &second, AckOp::Term, 0);
            control.set_fail_sync(false);
            let error = refused.unwrap_err();
            assert!(!error.is_fatal(), "{context}: {error}");
            assert_eq!(error.code().as_str(), "ERR_STORAGE", "{context}");
            let text = error.to_string();
            let is_clear =
                text.starts_with("dead letters are not available until the broker is restarted (");
            assert!(is_clear, "{context}: {text}");
            assert_eq!(rig.hold(&second), Hold::InTime, "{context}");
        }
        assert_eq!(rig.e.housekeeping_failures().dead_letters, 3, "{name}");
        let third = rig.take(2, 1);
        rig.settles(&third, AckOp::Ack);
        // The time for the second message is over, and it would be given up now.
        rig.clock.advance_monotonic_nanos(30);
        let passed = rig.poll();
        assert!(matches!(passed, Poll::Passed), "{name}: {passed:?}");
        rig.take(3, 1);
        assert_eq!(rig.position(), 1, "{name}");

        let Rig { kind, e, .. } = rig;
        drop(e);
        let mut rig = Rig::open(kind, fs.clone(), config());
        // If the stream was closed, its position is saved, and also that the second message was delivered as often as it may.
        for _ in rig.position()..2 {
            match rig.poll() {
                Poll::Message(again) => rig.settles(&again.token, AckOp::Term),
                other => assert!(matches!(other, Poll::Parked { .. }), "{name}: {other:?}"),
            }
        }
        for target in TARGETS {
            let kept = rig.dead_letters(&fs, target);
            let kept: Vec<_> = kept.iter().map(|(number, ..)| *number).collect();
            assert_eq!(kept, [0, 1], "{name}, {target}");
        }
    }
}

/// Consumers that keep up get more messages at a time, and those that do not get fewer, whatever stream they read.
#[test]
fn what_consumers_do_moves_the_egress_limit() {
    for kind in kinds() {
        let config = EngineConfig {
            egress_limit: 16,
            ..config(10, 5)
        };
        let mut rig = Rig::new(kind, Fs::new(), config);
        let token = rig.take(0, 1);
        for (op, limit) in [(AckOp::Progress, 16), (AckOp::Nack, 8)] {
            rig.settles(&token, op);
            assert_eq!(rig.e.egress_limit(), limit, "{}: {op:?}", rig.kind.name);
        }
        let token = rig.take(0, 2);
        rig.settles(&token, AckOp::Ack);
        assert_eq!(rig.e.egress_limit(), 9, "{}", rig.kind.name);
        let token = rig.take(1, 1);
        rig.settles(&token, AckOp::Term);
        rig.is_over(&token);
        assert_eq!(rig.e.egress_limit(), 9, "{}", rig.kind.name);
    }
}

/// In a group that keeps the order of each key, a message that is given back still comes before the next one with its
/// key. A rejected one makes room for that.
#[test]
fn a_message_that_is_given_back_keeps_its_place() {
    for kind in kinds_with_key_order::<Fs>() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        let stream = rig.kind.stream;
        rig.e
            .set_key_ordering_in_stream(stream, GROUP, KeyOrdering::KeyShared)
            .unwrap();
        assert!(rig.e.join_member_in_stream(stream, GROUP, CONSUMER));
        let next = |rig: &mut Rig<Fs>| {
            let now = rig.clock.now_monotonic_nanos();
            let poll = rig.e.poll_in_stream_member(stream, GROUP, CONSUMER, now);
            match poll.unwrap() {
                Poll::Message(d) => Some((d.offset.get(), d.token)),
                Poll::Idle => None,
                other => panic!("{}: {other:?}", rig.kind.name),
            }
        };
        let (offset, token) = next(&mut rig).unwrap();
        assert_eq!(offset, 0, "{}", rig.kind.name);
        assert_eq!(next(&mut rig), None, "{}", rig.kind.name);
        assert_eq!(rig.settle(&token, AckOp::Nack, 1), Settled::Done);
        assert_eq!(next(&mut rig), None, "{}: it waits", rig.kind.name);
        rig.clock.advance_monotonic_nanos(1_000_000);
        let (offset, token) = next(&mut rig).unwrap();
        assert_eq!(offset, 0, "{}", rig.kind.name);
        assert_eq!(next(&mut rig), None, "{}", rig.kind.name);
        rig.settles(&token, AckOp::Term);
        let (offset, _) = next(&mut rig).unwrap();
        assert_eq!(offset, 1, "{}", rig.kind.name);
    }
}

/// While a group is paused, the time for its messages does not run.
#[test]
fn no_message_is_overdue_while_its_group_is_paused() {
    for kind in kinds::<Fs>() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        let token = rig.take(0, 1);
        rig.e
            .pause_group_in_stream(rig.kind.stream, GROUP, 1)
            .unwrap();
        rig.clock.advance_monotonic_nanos(1_000_000 + 29);
        assert_eq!(rig.hold(&token), Hold::InTime, "{}", rig.kind.name);
        rig.clock.advance_monotonic_nanos(1);
        assert_eq!(rig.hold(&token), Hold::Overdue, "{}", rig.kind.name);
    }
}

/// A consumer gets a message only once it is on the disk. If it does not get there, its producer is told so. A power loss
/// takes it away then, and another one gets its offset. So no consumer may have got it (I2).
#[test]
fn a_message_that_does_not_get_to_the_disk_is_not_delivered() {
    for (kind, kind_after) in kinds().into_iter().zip(kinds()) {
        let disk = Fs::new();
        let (fs, control) = FaultFs::new(disk.clone());
        let mut rig = Rig::new(kind, fs, config(10, 5));
        let name = rig.kind.name;
        control.set_fail_sync(true);
        assert!(rig.kind.publish(&mut rig.e, 2).is_err(), "{name}");
        rig.take(0, 1);
        rig.take(1, 1);
        assert!(rig.is_idle(), "{name}");

        drop(rig);
        disk.simulate_power_loss();
        let mut rig = Rig::open(kind_after, disk, config(10, 5));
        let offset = rig.kind.publish(&mut rig.e, 3).unwrap();
        assert_eq!(offset.get(), 2, "{name}");
        rig.take(0, 1);
        rig.take(1, 1);
        rig.take(3, 1);
    }
}

/// A group that lasts as long as its connection often has another name each time. So nothing about it may stay in memory,
/// and that includes which messages it has given up.
#[test]
fn an_ephemeral_group_is_forgotten() {
    // The others have no such groups.
    for kind in kinds::<Fs>().into_iter().take(3) {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 1));
        let (name, stream, log) = (rig.kind.name, rig.kind.stream, rig.kind.log_id());
        let member = MemberId::new(1);
        let subscribed = rig.e.subscribe(&ephemeral(stream, GROUP), member);
        subscribed.unwrap();
        let first = rig.take(0, 1);
        rig.take(1, 1);
        // It gives up the second message while it still works on the first one, so its position stays.
        rig.clock.advance_monotonic_nanos(20);
        rig.settles(&first, AckOp::Progress);
        rig.clock.advance_monotonic_nanos(10);
        let parked = rig.poll();
        assert!(matches!(parked, Poll::Parked { .. }), "{name}: {parked:?}");
        assert_eq!(rig.remembered(["dlq"]), [Some(1)], "{name}");
        rig.e.unsubscribe(stream, GROUP, member);
        assert_eq!(rig.remembered(["dlq"]), [None], "{name}");
        assert!(rig.e.group_at(&log, GROUP).is_none(), "{name}");
        let (_, saved) = rig.e.groups_of(&log).unwrap();
        assert!(!saved.contains_key(GROUP), "{name}");
    }
}

/// A stream that is closed because others are used more has no open files, so its dead letters are closed, too. Those of
/// the other streams stay open.
#[test]
fn the_dead_letters_of_a_closed_stream_are_closed_with_it() {
    let clock = Arc::new(ManualClock::new());
    let one_stream = EngineConfig {
        max_open_streams: 1,
        ..config(10, 1)
    };
    let mut e = open_with_clock(one_stream, Arc::clone(&clock));
    e.declare_partitioned_stream("jobs", 2).unwrap();
    let key = key_for_partition(1, PartitionCount::new(2).unwrap());
    let partition = GroupRef {
        stream: "jobs",
        part: StreamPart::Partition(1),
        name: GROUP,
    };
    let groups = [
        GroupRef::of_stream("", GROUP),
        partition,
        GroupRef::of_stream("a", GROUP),
    ];
    let logs = [
        LogId::root(),
        LogId {
            stream: sid("jobs"),
            part: Some(1),
        },
        LogId::whole("a").unwrap(),
    ];
    let give_up_one = |e: &mut TestEngine<Fs>, group: &GroupRef<'_>| {
        e.produce_in_stream(group.stream, &part_keyed(&key, b"x"))
            .unwrap();
        message(e.poll_group(group, MemberId::default()).unwrap());
        clock.advance_monotonic_nanos(30);
        let parked = e.poll_group(group, MemberId::default()).unwrap();
        assert!(
            matches!(parked, Poll::Parked { .. }),
            "{group:?}: {parked:?}"
        );
    };
    let kept = |e: &TestEngine<Fs>| {
        let sinks = logs.each_ref().map(|log| e.dead_letters.get(log, "dlq"));
        sinks.map(|sink| sink.map(DlqSink::records))
    };

    for group in &groups {
        give_up_one(&mut e, group);
    }
    assert_eq!(kept(&e), [Some(1), Some(1), Some(1)]);
    e.produce_in_stream("b", &part_keyed(&key, b"x")).unwrap();
    assert!(!e.is_named_stream_resident("a"));
    assert_eq!(kept(&e), [Some(1), Some(1), None]);
    give_up_one(&mut e, &groups[2]);
    assert_eq!(kept(&e), [Some(1), Some(1), Some(2)]);
}

/// For another stream, the one is closed that nobody has used for the longest time. Whoever confirms a message uses its
/// stream.
#[test]
fn a_stream_is_in_use_while_its_messages_are_confirmed() {
    let two_streams = EngineConfig {
        max_open_streams: 2,
        ..config(10, 5)
    };
    let mut e = open(two_streams);
    let group = GroupRef::of_stream("a", GROUP);
    produce_to(&mut e, "a", b"x");
    let held = message(e.poll_group(&group, CONSUMER).unwrap());
    produce_to(&mut e, "b", b"x");
    let settled = e
        .settle(&group, CONSUMER, &held.token, AckOp::Ack, 0)
        .unwrap();
    assert_eq!(settled, Settled::Done);
    produce_to(&mut e, "c", b"x");
    let open = ["a", "b", "c"].map(|stream| e.is_named_stream_resident(stream));
    assert_eq!(open, [true, false, true]);
}

/// Checks how many confirmed messages have been counted: for the broker, for the group, and for the stream if that has a
/// name. The time that it took is measured as often.
fn assert_confirmed(rig: &Rig<Fs>, count: u64) {
    let (e, name, stream) = (&rig.e, rig.kind.name, rig.kind.stream);
    let mut of_group = 0;
    let throughput = e.registry().throughput();
    throughput.for_each_series(|label, _, confirmed| {
        if label == GROUP {
            of_group = confirmed;
        }
    });
    let of_stream = stream_metric_counts(e).get(stream).map(|counts| counts.1);
    let measured = e.registry().consume_latency().count();
    let counts = (e.counters().acks, of_group, measured, of_stream);
    let has_name = !stream.is_empty();
    let expected = (count, count, count, has_name.then_some(count));
    assert_eq!(counts, expected, "{name}");
}

/// Each message that is confirmed counts once. What else a consumer does with a message does not count there.
#[test]
fn a_confirmed_message_counts_once() {
    for kind in kinds::<Fs>() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        let first = rig.take(0, 1);
        let second = rig.take(1, 1);
        rig.settles(&second, AckOp::Progress);
        rig.settles(&second, AckOp::Nack);
        assert_confirmed(&rig, 0);
        rig.settles(&first, AckOp::Ack);
        rig.is_over(&first);
        assert_confirmed(&rig, 1);
    }
}

/// A group remembers only so many messages that it has confirmed out of order (#543). One more comes again, and does not
/// count until the group can remember it.
#[test]
fn a_message_that_is_not_remembered_comes_again() {
    for kind in kinds::<Fs>() {
        let config = EngineConfig {
            max_acked_ahead_runs: 1,
            ..config(10, 5)
        };
        let mut rig = Rig::new(kind, Fs::new(), config);
        for number in 2..5 {
            rig.kind.publish(&mut rig.e, number).unwrap();
        }
        let held: Vec<_> = (0..5).map(|number| rig.take(number, 1)).collect();
        // One after the other would be one run, but there is a gap between these two.
        rig.settles(&held[1], AckOp::Ack);
        rig.settles(&held[3], AckOp::Ack);
        assert_confirmed(&rig, 1);
        assert_eq!(rig.e.backpressure_snapshot().ack_ahead_shed, 1);
        let again = rig.take(3, 1);
        for token in [&held[0], &held[2], &again] {
            rig.settles(token, AckOp::Ack);
        }
        assert_eq!(rig.position(), 4, "{}", rig.kind.name);
        assert_confirmed(&rig, 4);
    }
}

/// A group is idle if it has neither asked for messages nor confirmed any for a while. One that needs long for each
/// message is not.
#[test]
fn a_group_is_in_use_while_it_confirms_messages() {
    let clock = Arc::new(ManualClock::new());
    let mut e = open_with_clock(config_with_idle_evict_ms(50), Arc::clone(&clock));
    e.produce(&part_keyed(b"", b"x")).unwrap();
    let group = GroupRef::of_stream("", GROUP);
    let held = message(e.poll_group(&group, CONSUMER).unwrap());
    clock.advance_monotonic_nanos(60 * MS);
    let settled = e
        .settle(&group, CONSUMER, &held.token, AckOp::Ack, 0)
        .unwrap();
    assert_eq!(settled, Settled::Done);
    for (wait, is_there) in [(0, true), (40, true), (20, false)] {
        clock.advance_monotonic_nanos(wait * MS);
        e.sweep_idle_groups(clock.now_monotonic_nanos());
        assert_eq!(e.has_group(GROUP), is_there, "after {wait} ms more");
    }
}

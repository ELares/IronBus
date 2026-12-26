// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for what consumers do with the messages that they hold. All of it is the same for every kind of stream.

use super::*;
use ironbus_core::format::SEGMENT_HEADER_LEN;
use ironbus_proto::message::AckOp;
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::dlq::read_dead_letter_entries;

pub(super) type Fs = InMemoryFs;

pub(super) const GROUP: &str = "workers";
const OPS: [AckOp; 4] = [AckOp::Ack, AckOp::Nack, AckOp::Term, AckOp::Progress];
/// Two targets for dead letters, instead of the usual one.
pub(super) const TARGETS: [&str; 2] = ["first", "second"];

/// The group that reads the messages of [`Kind::publish`].
pub(super) fn group_of<F: Filesystem>(kind: &Kind<F>) -> GroupRef<'static> {
    let part = match kind.name {
        "partitioned" => StreamPart::Partition(1),
        "priority" => StreamPart::Levels,
        _ => StreamPart::Whole,
    };
    let (stream, name) = (kind.stream, GROUP);
    GroupRef { stream, part, name }
}

/// The kinds of streams that have dead letters.
pub(super) fn kinds_with_dead_letters<F: Filesystem + Clone>() -> impl Iterator<Item = Kind<F>> {
    let has_some = |kind: &Kind<F>| group_of(kind).part == StreamPart::Whole;
    kinds().into_iter().filter(has_some)
}

pub(super) fn with_targets(config: EngineConfig) -> EngineConfig {
    EngineConfig {
        dead_letter_exchange: Some(DeadLetterExchange::new(TARGETS).unwrap()),
        ..config
    }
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
        let group = group_of(&self.kind);
        self.e.settle(&group, token, op, delay_ms).unwrap()
    }

    /// Checks that `op` does what the consumer wants.
    pub(super) fn settles(&mut self, token: &LeaseToken, op: AckOp) {
        let settled = self.settle(token, op, 0);
        assert_eq!(settled, Settled::Done, "{}: {op:?}", self.kind.name);
    }

    pub(super) fn hold(&self, token: &LeaseToken) -> Hold {
        self.e.hold(&group_of(&self.kind), token)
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
        let entries = match StreamId::named(self.kind.stream) {
            Ok(id) => {
                let streams = fs.subdir(STREAMS_SUBDIR).unwrap();
                let stream = streams.subdir(&stream_subdir_name(id.name())).unwrap();
                read_dead_letter_entries(&stream, target)
            }
            Err(_) => read_dead_letter_entries(fs, target),
        };
        let entries = entries.unwrap().into_iter().map(|entry| {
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

    /// The highest offset in each target that is open for which it is remembered that the message has a copy there.
    pub(super) fn remembered(&self) -> Vec<Option<u64>> {
        let sinks = match StreamId::named(self.kind.stream) {
            Ok(id) => self.e.named_dlq.get(&id),
            Err(_) => Some(&self.e.dlq),
        };
        let sinks = sinks.into_iter().flatten().flatten();
        sinks.map(|sink| sink.highest_for_group(GROUP)).collect()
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

/// A message that is given back as often as it may be delivered goes to the dead letters, if the stream has some.
#[test]
fn a_message_that_is_given_back_too_often_is_given_up() {
    for kind in kinds() {
        let has_dead_letters = group_of(&kind).part == StreamPart::Whole;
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
        let reason = DeadLetterReason::MaxDeliverExceeded;
        let expected = has_dead_letters.then_some((0, 0, 4, reason));
        let found = rig.dead_letters(&fs, DLQ_SUBDIR);
        assert_eq!(found, Vec::from_iter(expected), "{}", rig.kind.name);
        rig.take(1, 1);
    }
}

/// A rejected message does not come again. If there are targets for dead letters, each of them gets a copy.
#[test]
fn a_rejected_message_does_not_come_again() {
    for has_targets in [false, true] {
        for kind in kinds() {
            let is_kept = has_targets && group_of(&kind).part == StreamPart::Whole;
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

            if is_kept {
                rig.is_copied_once(&fs, 2);
                // Nobody can get it again, so there is nothing to remember.
                assert_eq!(rig.remembered(), [None; 2], "{}", rig.kind.name);
            } else {
                for target in TARGETS {
                    assert_eq!(rig.dead_letters(&fs, target), [], "{}", rig.kind.name);
                }
            }
            assert_eq!(rig.dead_letters(&fs, DLQ_SUBDIR), [], "{}", rig.kind.name);
            assert_eq!(rig.e.known_named_streams, streams, "{}", rig.kind.name);
            let count = u64::from(is_kept);
            assert_eq!(rig.e.counters().dead_lettered, count, "{}", rig.kind.name);
            let last = is_kept.then_some(Offset::new(0));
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
    for kind in kinds_with_dead_letters::<Fs>() {
        let mut rig = Rig::new(kind, Fs::new(), with_targets(config(10, 5)));
        let first = rig.take(0, 1);
        let second = rig.take(1, 1);
        rig.settles(&second, AckOp::Term);
        assert_eq!(rig.position(), 0, "{}", rig.kind.name);
        assert_eq!(rig.remembered(), [Some(1); 2], "{}", rig.kind.name);
        rig.settles(&first, AckOp::Term);
        assert_eq!(rig.position(), 2, "{}", rig.kind.name);
        assert_eq!(rig.remembered(), [None; 2], "{}", rig.kind.name);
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
                let settled = rig.e.settle(&unknown, &token, op, 0).unwrap();
                assert_eq!(settled, Settled::NotHeld, "{unknown:?}: {op:?}");
            }
            assert_eq!(rig.e.hold(&unknown, &token), Hold::Lost, "{unknown:?}");
        }
        assert!(!rig.e.has_group("others"));
        assert!(!rig.e.stream_exists("unknown"));
        assert_eq!(rig.e.counters().dead_lettered, 0);
        assert_eq!(rig.hold(&token), Hold::InTime, "{}", rig.kind.name);
        assert_eq!(rig.position(), 0, "{}", rig.kind.name);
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
        for kind in kinds_with_dead_letters::<Fs>() {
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
                let dir = rig.kind.log(&rig.e).filesystem();
                let segment = dir.open(&segment_file_name(0)).unwrap();
                let at = SEGMENT_HEADER_LEN + RECORD_HEADER_LEN;
                segment.write_all_at(&[0xff; 4], at as u64).unwrap();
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
    for kind in kinds_with_dead_letters() {
        let (fs, control) = FaultFs::new(Fs::new());
        let mut rig = Rig::new(kind, fs.clone(), with_targets(config(10, 5)));
        let token = rig.take(0, 1);
        control.set_fail_read(true);
        let group = group_of(&rig.kind);
        let refused = rig.e.settle(&group, &token, AckOp::Term, 0);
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
    for kind in kinds_with_dead_letters() {
        let (fs, disk) = LimitedFs::new(Fs::new(), PLENTY);
        let mut rig = Rig::new(kind, fs.clone(), with_targets(config(10, 5)));
        let token = rig.take(0, 1);
        disk.set_free(0);
        for _ in 0..3 {
            let group = group_of(&rig.kind);
            let refused = rig.e.settle(&group, &token, AckOp::Term, 0);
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

/// If a copy cannot be stored, the consumer still holds the message. After a restart, it comes again, and in the end,
/// each target has it once.
#[test]
fn a_message_is_not_rejected_before_each_target_has_it() {
    for index in 0..kinds_with_dead_letters::<Fs>().count() {
        let mut failures = 0;
        let mut is_through = false;
        for step in 1..100 {
            let kind = kinds_with_dead_letters().nth(index).unwrap();
            let name = kind.name;
            let config = || with_targets(config(10, 5));
            let (fs, control) = FaultFs::new(Fs::new());
            let mut rig = Rig::new(kind, fs.clone(), config());
            let token = rig.take(0, 1);
            control.fail_change_on(step);
            let group = group_of(&rig.kind);
            let settled = rig.e.settle(&group, &token, AckOp::Term, 0);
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
                let Rig { kind, e, .. } = rig;
                drop(e);
                rig = Rig::open(kind, fs.clone(), config());
                let token = rig.take(0, 1);
                rig.settles(&token, AckOp::Term);
            }
            assert_eq!(rig.position(), 1, "{name}, step {step}");
            rig.is_copied_once(&fs, 1);
        }
        assert!(is_through && failures > 4, "{failures} failures");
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
    // Only these kinds can keep the order.
    for kind in kinds_with_dead_letters::<Fs>() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        let (stream, member) = (rig.kind.stream, MemberId::new(1));
        rig.e
            .set_key_ordering_in_stream(stream, GROUP, KeyOrdering::KeyShared)
            .unwrap();
        assert!(rig.e.join_member_in_stream(stream, GROUP, member));
        let next = |rig: &mut Rig<Fs>| {
            let now = rig.clock.now_monotonic_nanos();
            let poll = rig.e.poll_in_stream_member(stream, GROUP, member, now);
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
    // Only these kinds can be paused.
    for kind in kinds_with_dead_letters::<Fs>() {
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

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for what a consumer gets with one trip to the engine.

use super::consumer::{group_of, with_targets, Fs, Rig, CONSUMER, GROUP};
use super::poll::kinds_with_subjects;
use super::*;
use crate::engine::steps::{Abilities, Step, StepEnd, STEP_MESSAGES, STEP_NANOS};
use ironbus_proto::message::{AckBody, AckOp};

/// For everything that there is.
const ALL: Step = Step {
    abilities: Abilities {
        reads_compressed: true,
        knows_compacted: false,
        knows_filtered: false,
    },
    messages: u32::MAX,
    bytes: u64::MAX,
    to_send: usize::MAX,
    end: None,
    quiet_until: None,
    can_wait: true,
};

/// The number of the message, or what the consumer gets instead of it.
type Got = Result<u32, &'static str>;

impl<F: Filesystem + Clone> Rig<F> {
    fn step(&mut self, step: Step) -> (Vec<Got>, StepEnd) {
        let found = self.e.poll_step(&group_of(&self.kind), CONSUMER, step);
        let got = found.polls.into_iter().map(|poll| match poll {
            Ok(Poll::Message(d)) => Ok(u32::from_le_bytes(
                d.record.payload[..4].try_into().unwrap(),
            )),
            Ok(Poll::Parked { .. }) => Err("parked"),
            Ok(Poll::Filtered { .. }) => Err("filtered"),
            Err(_) => Err("error"),
            other => panic!("{}: {other:?}", self.kind.name),
        });
        (got.collect(), found.end)
    }
}

fn ack(op: AckOp, token: LeaseToken) -> AckBody {
    AckBody {
        op,
        offset: token.offset.get(),
        generation: token.generation,
        delay_ms: 0,
    }
}

fn numbers(range: std::ops::Range<u32>) -> Vec<Got> {
    range.map(Ok).collect()
}

/// A consumer gets all that it wants at once, in order, and only learns how it can wait if there is nothing at all.
#[test]
fn a_step_finds_as_many_messages_as_the_consumer_wants() {
    for kind in kinds() {
        let mut rig = Rig::new(kind, Fs::new(), config(1000, 5));
        for number in 2..500 {
            rig.kind.publish(&mut rig.e, number).unwrap();
        }
        let name = rig.kind.name;
        let up_to = |messages| Step { messages, ..ALL };
        assert!(matches!(rig.step(up_to(3)), (got, StepEnd::Full) if got == numbers(0..3)));
        let most = 3 + u32::try_from(STEP_MESSAGES).unwrap();
        let (got, end) = rig.step(ALL);
        assert_eq!(got, numbers(3..most), "{name}");
        assert!(matches!(end, StepEnd::Full), "{name}: {end:?}");
        let (got, end) = rig.step(ALL);
        assert_eq!(got, numbers(most..500), "{name}");
        assert!(matches!(end, StepEnd::Nothing(None)), "{name}: {end:?}");
        for (step, is_told) in [
            (ALL, true),
            (
                Step {
                    can_wait: false,
                    ..ALL
                },
                false,
            ),
        ] {
            let (got, end) = rig.step(step);
            assert!(got.is_empty(), "{name}");
            let StepEnd::Nothing(waiter) = end else {
                panic!("{name}: {end:?}");
            };
            assert_eq!(waiter.is_some(), is_told, "{name}");
        }
    }
}

/// The last message can go over a limit, because its size is only known when it is leased. If a message becomes a dead letter,
/// the client gets nothing of its content, but it takes memory until then.
#[test]
fn a_step_ends_when_there_is_enough() {
    let size = "key".len() + 4;
    for kind in kinds() {
        let mut rig = Rig::new(kind, Fs::new(), config(100, 1));
        // In a shared log, each message has the name of its stream.
        let stream: &[u8] = if rig.kind.name == "shared" { b"s" } else { b"" };
        let in_answer = ironbus_storage::segment::frame_len(size, stream);
        for number in 2..12 {
            rig.kind.publish(&mut rig.e, number).unwrap();
        }
        let name = rig.kind.name;
        let bytes = |bytes| Step { bytes, ..ALL };
        let to_send = |to_send| Step { to_send, ..ALL };
        let mut next = 0;
        for (step, count) in [
            (bytes(1), 1),
            (bytes(2 * size as u64), 2),
            (bytes(2 * size as u64 + 1), 3),
            (to_send(1), 1),
            (to_send(2 * in_answer), 2),
            (to_send(2 * in_answer + 1), 3),
        ] {
            let (got, end) = rig.step(step);
            assert_eq!(got, numbers(next..next + count), "{name}: {step:?}");
            assert!(matches!(end, StepEnd::Full), "{name}: {end:?}");
            next += count;
        }
        assert_eq!(next, 12);
        // Each of them was delivered once, which is as often as it can be.
        rig.clock.advance_monotonic_nanos(30);
        assert_eq!(rig.step(to_send(2 * in_answer)).0, [Err("parked"); 2]);
        assert_eq!(rig.step(bytes(1)).0, [Err("parked"); 10], "{name}");
    }
}

/// A clock on which every look at it takes this time.
#[derive(Clone)]
struct SlowClock(Arc<ManualClock>, u64);

impl Clock for SlowClock {
    fn now_unix_millis(&self) -> u64 {
        self.0.now_unix_millis()
    }

    fn now_monotonic_nanos(&self) -> u64 {
        self.0.advance_monotonic_nanos(self.1);
        self.0.now_monotonic_nanos()
    }
}

/// The engine does nothing for anybody else during a step.
#[test]
fn a_step_does_not_take_long() {
    let look = STEP_NANOS / 100;
    let clock = SlowClock(Arc::new(ManualClock::new()), look);
    let config = EngineConfig {
        lease: LeaseConfig::from_millis(u64::MAX, u64::MAX),
        ..config(1000, 5)
    };
    let mut e = Engine::open(Fs::new(), clock.clone(), config).unwrap();
    for number in 0..500u32 {
        let message = Append {
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload: &number.to_le_bytes(),
        };
        e.produce(&message).unwrap();
    }
    let (stream, part, name) = ("", StreamPart::Whole, GROUP);
    let group = GroupRef { stream, part, name };
    let (mut count, mut steps, mut acks) = (0, 0, Vec::new());
    while count < 500 {
        let began = clock.0.now_monotonic_nanos();
        let found = e.poll_step(&group, CONSUMER, ALL);
        let took = clock.0.now_monotonic_nanos() - began;
        assert!(took < STEP_NANOS + 10 * look, "{took}");
        assert!(found.polls.len() > 10 || count + found.polls.len() == 500);
        for poll in found.polls {
            let d = message(poll.unwrap());
            assert_eq!(d.offset.get(), count as u64);
            acks.push(ack(AckOp::Ack, d.token));
            count += 1;
        }
        steps += 1;
    }
    assert!(steps > 5, "{steps}");

    let (mut rest, mut steps) = (&acks[..], 0);
    while !rest.is_empty() {
        let began = clock.0.now_monotonic_nanos();
        let settled = e.settle_step(&group, CONSUMER, rest);
        let took = clock.0.now_monotonic_nanos() - began;
        assert!(took < STEP_NANOS + 10 * look, "{took}");
        assert!(settled.len() > 10 || settled.len() == rest.len());
        assert!(settled
            .iter()
            .all(|settled| matches!(settled, Ok(Settled::Done))));
        rest = &rest[settled.len()..];
        steps += 1;
    }
    assert_eq!(e.committed_offset_in_stream("", GROUP).get(), 500);
    assert!(steps > 1, "{steps}");
}

/// If a consumer cannot get rid of one message, that does not concern the next ones.
#[test]
fn a_step_goes_on_after_a_message_that_cannot_be_settled() {
    for kind in 0..kinds::<FaultFs<Fs>>().len() {
        let (fs, control) = FaultFs::new(Fs::new());
        let kind = kinds().into_iter().nth(kind).unwrap();
        let mut rig = Rig::new(kind, fs, with_targets(config(10, 5)));
        let tokens = [rig.take(0, 1), rig.take(1, 1)];
        let acks = [
            ack(AckOp::Term, tokens[0]),
            ack(AckOp::Ack, tokens[1]),
            ack(AckOp::Ack, tokens[1]),
        ];
        control.set_fail_sync(true);
        let settled = rig.e.settle_step(&group_of(&rig.kind), CONSUMER, &acks);
        let is_expected = matches!(
            settled[..],
            [Err(_), Ok(Settled::Done), Ok(Settled::NotHeld)]
        );
        assert!(is_expected, "{}: {settled:?}", rig.kind.name);
    }
}

/// The consumer still gets the messages that were found before an error, and those after it with the next step.
#[test]
fn an_error_is_the_last_thing_that_a_step_finds() {
    for kind in 0..kinds::<FaultFs<Fs>>().len() {
        let mut errors_after = std::collections::BTreeSet::new();
        for broken in 1..40 {
            let (fs, control) = FaultFs::new(Fs::new());
            let kind = kinds().into_iter().nth(kind).unwrap();
            let mut rig = Rig::new(kind, fs, config(10, 5));
            for number in 2..6 {
                rig.kind.publish(&mut rig.e, number).unwrap();
            }
            control.fail_read_on(broken);
            let (mut got, _) = rig.step(ALL);
            let is_over = got.last() != Some(&Err("error"));
            if !is_over {
                got.pop();
                errors_after.insert(got.len());
                control.fail_read_on(0);
                got.extend(rig.step(ALL).0);
            }
            assert_eq!(got, numbers(0..6), "{}: {broken}", rig.kind.name);
            if is_over {
                break;
            }
        }
        assert!(
            errors_after.contains(&0) && errors_after.contains(&5),
            "{errors_after:?}"
        );
    }
}

/// A client that does not know the notice about unwanted messages gets those after them with the same step.
#[test]
fn a_step_goes_on_after_what_the_client_does_not_hear_of() {
    for knows_filtered in [false, true] {
        for kind in kinds_with_subjects() {
            let mut rig = Rig::open(kind, Fs::new(), config(100, 5));
            for number in 0..30 {
                let subject = if number % 10 == 9 { "orders" } else { "bills" };
                rig.publish(number, b"key", subject, b"");
            }
            rig.wants("orders");
            let step = Step {
                abilities: Abilities {
                    knows_filtered,
                    ..ALL.abilities
                },
                ..ALL
            };
            let notice = knows_filtered.then_some(Err("filtered"));
            let expected = [9, 19, 29]
                .into_iter()
                .flat_map(|n| notice.into_iter().chain([Ok(n)]));
            let expected: Vec<Got> = expected.collect();
            assert_eq!(rig.step(step).0, expected, "{}", rig.kind.name);
        }
    }
}

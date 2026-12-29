// SPDX-License-Identifier: MIT OR Apache-2.0
//! Messages for named streams that wait at the same time.

use super::*;
use crate::actor::tests::{
    append, append_dedup, append_faf, config, rig_probed_with, send_blocking_job,
};
use crate::actor::{EngineHandle, OwnedDedup, Publish};
use crate::engine::{DurabilityLevel, EngineConfig, EngineError, GroupRef, Poll, StreamPart};
use bytes::Bytes;
use ironbus_core::clock::ManualClock;
use ironbus_core::keyshared::MemberId;
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::InMemoryFs;
use ironbus_storage::shared_wal::StorageMode;
use std::collections::BTreeSet;
use std::sync::mpsc::sync_channel;
use std::thread::JoinHandle;

type Fs = FaultFs<InMemoryFs>;
type Outcome = Receiver<ProduceOutcome>;

/// The name of a stream, and a priority level.
type Place = (&'static str, u8);

/// Both loops of the actor. The level only counts for the default stream.
const LOOPS: [DurabilityLevel; 2] = [DurabilityLevel::Sync, DurabilityLevel::Async];

/// A broker, where to publish to, and how many logs the named streams have together.
struct Setup {
    name: &'static str,
    config: EngineConfig,
    places: &'static [Place],
    logs: u64,
}

impl Setup {
    /// Whether messages that are confirmed have to be there after a power loss.
    fn is_safe(&self, stream: &str) -> bool {
        !stream.is_empty() || self.config.durability_level == DurabilityLevel::Sync
    }
}

fn setups(durability_level: DurabilityLevel) -> [Setup; 3] {
    let config = EngineConfig {
        durability_level,
        ..config()
    };
    [
        Setup {
            name: "a log for each stream",
            config: config.clone(),
            // `parts` has two partitions.
            places: &[
                ("", 0),
                ("a", 0),
                ("b", 0),
                ("parts", 0),
                ("levels", 0),
                ("levels", 1),
            ],
            logs: 6,
        },
        Setup {
            name: "one open stream",
            config: EngineConfig {
                max_open_streams: 1,
                ..config.clone()
            },
            places: &[("a", 0), ("", 0), ("b", 0)],
            logs: 2,
        },
        Setup {
            name: "one log for all",
            config: EngineConfig {
                storage_mode: StorageMode::SharedWal,
                ..config
            },
            places: &[("a", 0), ("b", 0), ("", 0)],
            logs: 1,
        },
    ]
}

struct Broker {
    handle: EngineHandle<Fs, ManualClock>,
    actor: JoinHandle<Engine<Fs, ManualClock>>,
    control: FaultControl,
    disk: InMemoryFs,
}

fn to(place: Place) -> OwnedDestination {
    let (stream, priority) = place;
    OwnedDestination {
        stream: stream.to_string(),
        subject: Vec::new(),
        priority,
    }
}

fn answer(outcome: &Outcome) -> ProduceOutcome {
    outcome.recv_timeout(Duration::from_secs(20)).unwrap()
}

impl Broker {
    /// Starts a broker, and publishes two messages with the number 0 to each place, so that all logs are there.
    fn start(setup: &Setup) -> Broker {
        let (handle, actor, control, disk) = rig_probed_with(setup.config.clone());
        let broker = Broker {
            handle,
            actor,
            control,
            disk,
        };
        if setup.places.iter().any(|(stream, _)| *stream == "parts") {
            let declared = broker.handle.with(|e| {
                e.declare_partitioned_stream("parts", 2)?;
                e.declare_priority_stream("levels", 2)
            });
            declared.unwrap().unwrap();
        }
        for (producer, &place) in [setup.places, setup.places].concat().iter().enumerate() {
            // After the first number, a log has its files for them.
            let message = numbered(0, &producer.to_le_bytes(), 1);
            let outcome = answer(&broker.publish(place, message));
            assert!(
                matches!(outcome, ProduceOutcome::Appended(_)),
                "{outcome:?}"
            );
        }
        broker
    }

    fn publish(&self, place: Place, message: OwnedAppend) -> Outcome {
        let to = Some(Box::new(to(place)));
        self.handle.publish_async(to, message).unwrap()
    }

    /// Lets the actor take all commands at once that `send` sends.
    fn at_once<T>(&self, send: impl FnOnce() -> T) -> T {
        let (is_busy, go_on) = send_blocking_job(&self.handle);
        is_busy.recv().unwrap();
        let result = send();
        go_on.send(()).unwrap();
        result
    }

    /// Ends the broker without a last sync, takes everything away that is not durable, and returns the numbers of all
    /// messages that are left in each stream.
    fn after_power_loss(self, setup: &Setup) -> Vec<(&'static str, Vec<u8>)> {
        let Broker {
            handle,
            actor,
            disk,
            ..
        } = self;
        drop(handle);
        drop(actor.join().unwrap());
        disk.simulate_power_loss();
        let mut e = Engine::open(disk, ManualClock::new(), setup.config.clone()).unwrap();
        let streams: BTreeSet<_> = setup.places.iter().map(|(stream, _)| *stream).collect();
        let stored = |stream| (stream, numbers(&mut e, stream));
        streams.into_iter().map(stored).collect()
    }
}

/// The numbers of the messages in a stream.
fn numbers(e: &mut Engine<InMemoryFs, ManualClock>, stream: &str) -> Vec<u8> {
    let parts = match stream {
        "parts" => vec![StreamPart::Partition(0), StreamPart::Partition(1)],
        "levels" => vec![StreamPart::Levels],
        _ => vec![StreamPart::Whole],
    };
    let mut numbers = Vec::new();
    for part in parts {
        let name = "readers";
        let group = GroupRef { stream, part, name };
        // A group can hold 64 messages.
        for _ in 0..64 {
            match e.poll_group(&group, MemberId::new(1)).unwrap() {
                Poll::Message(delivery) => numbers.push(delivery.record.payload[0]),
                Poll::Idle => break,
                other => panic!("{other:?}"),
            }
        }
    }
    numbers.sort_unstable();
    numbers
}

/// All messages that wait at the same time need one sync for each log. No answer comes before that.
#[test]
fn messages_that_wait_together_share_their_syncs() {
    for durability_level in LOOPS {
        for setup in setups(durability_level) {
            if setup.name == "one open stream" {
                continue; // Closing a stream needs a sync, too.
            }
            let sent: Vec<_> = setup.places.iter().copied().cycle().zip(1..=50).collect();
            let broker = Broker::start(&setup);
            let before = broker.control.sync_count();
            broker.control.close_sync_gate();
            let outcomes: Vec<_> = broker.at_once(|| {
                let publish = |&(place, number)| broker.publish(place, append(&[number]));
                sent.iter().map(publish).collect()
            });
            broker.control.wait_for_sync_gate_entered(1);
            for (((stream, _), _), outcome) in sent.iter().zip(&outcomes) {
                assert!(outcome.try_recv().is_err() || !setup.is_safe(stream));
            }
            broker.control.open_sync_gate();
            for (((stream, _), _), outcome) in sent.iter().zip(&outcomes) {
                if setup.is_safe(stream) {
                    let outcome = answer(outcome);
                    let is_stored = matches!(outcome, ProduceOutcome::Appended(_));
                    assert!(is_stored, "{outcome:?}");
                }
            }
            let syncs = broker.control.sync_count() - before;
            let logs = setup.logs + u64::from(setup.is_safe(""));
            assert_eq!(syncs, logs, "{}, {durability_level:?}", setup.name);
            for (stream, stored) in broker.after_power_loss(&setup) {
                // Each place has two messages with the number 0.
                let first = setup
                    .places
                    .iter()
                    .flat_map(|&place| [(place, 0), (place, 0)]);
                let sent = first.chain(sent.iter().copied());
                let sent = sent.filter(|((name, _), _)| *name == stream);
                let sent: Vec<_> = sent.map(|(_, number)| number).collect();
                let is_right = stored == sent || !setup.is_safe(stream);
                assert!(is_right, "{}, {stream}: {stored:?}", setup.name);
            }
        }
    }
}

/// Whatever goes wrong with the disk, a message that was confirmed is there. A log that cannot be written or synced only
/// concerns those who have published to it.
#[test]
fn a_failure_only_concerns_its_log() {
    for durability_level in LOOPS {
        for setup in setups(durability_level) {
            let (mut failed, mut is_over) = (BTreeSet::new(), false);
            for broken in 1..100 {
                let broker = Broker::start(&setup);
                let outcomes: Vec<_> = broker.at_once(|| {
                    broker.control.fail_change_on(broken);
                    let places = [setup.places, setup.places].concat().into_iter().zip(1..);
                    let publish =
                        |(place, number)| (place, number, broker.publish(place, append(&[number])));
                    places.map(publish).collect()
                });
                let mut confirmed = Vec::new();
                let mut refused = BTreeSet::new();
                for &(place, number, ref outcome) in &outcomes {
                    match answer(outcome) {
                        ProduceOutcome::Appended(_) => confirmed.push((place.0, number)),
                        ProduceOutcome::Failed(EngineError::StreamUnavailable { name, .. }) => {
                            assert_eq!(name, place.0);
                            refused.insert(place);
                        }
                        ProduceOutcome::Fatal(_) if place.0.is_empty() => {
                            refused.insert(place);
                        }
                        // The stream was closed, and could not be opened.
                        ProduceOutcome::Failed(_) if setup.name == "one open stream" => {
                            refused.insert(place);
                        }
                        other => panic!("{}, {broken}: {other:?}", setup.name),
                    }
                }
                is_over = broker.control.is_failure_pending();
                broker.control.fail_change_on(0);
                // Only one log has a problem. If several streams have it, all of them hear it.
                let many = if setup.logs == 1 && !refused.contains(&("", 0)) {
                    setup.places.len() - 1
                } else {
                    1
                };
                let is_right = refused.is_empty() || refused.len() == many;
                assert!(is_right, "{}, {broken}: {refused:?}", setup.name);
                // The broker goes on.
                for &place in setup.places {
                    let outcome = answer(&broker.publish(place, append(&[200])));
                    let is_stored = matches!(outcome, ProduceOutcome::Appended(_));
                    // The other partition of a stream may go on.
                    assert!(is_stored || refused.contains(&place), "{outcome:?}");
                }
                failed.append(&mut refused);
                for (stream, stored) in broker.after_power_loss(&setup) {
                    let confirmed = confirmed.iter().filter(|(name, _)| *name == stream);
                    for (_, number) in confirmed.filter(|_| setup.is_safe(stream)) {
                        let copies = stored.iter().filter(|stored| *stored == number);
                        let copies: Vec<_> = copies.collect();
                        let what = format!("{}, {broken}: {stream} {number}", setup.name);
                        assert_eq!(copies, [number], "{what}");
                    }
                }
                if is_over {
                    break;
                }
            }
            assert!(is_over, "{}", setup.name);
            assert_eq!(
                failed.len(),
                setup.places.len(),
                "{}: {failed:?}",
                setup.name
            );
        }
    }
}

/// A message with a number from its producer.
fn numbered(payload: u8, producer: &[u8], number: u8) -> OwnedAppend {
    OwnedAppend {
        dedup: Some(OwnedDedup {
            producer_id: Bytes::copy_from_slice(producer),
            epoch: 1,
            msg_id: Bytes::new(),
            seq: Some(u64::from(number)),
        }),
        ..append(&[payload])
    }
}

/// A message that the producer can send again, with an id or with a number.
fn repeatable(number: u8, has_id: bool) -> OwnedAppend {
    if has_id {
        append_dedup(&[number], b"producer", 1, &[number])
    } else {
        numbered(number, b"producer", number)
    }
}

/// A message that comes again before it is on the disk is not stored twice, and its answer also waits for the sync.
#[test]
fn a_repeated_message_waits_for_the_first_one() {
    for durability_level in LOOPS {
        for setup in setups(durability_level) {
            for (has_id, fails) in [(true, false), (true, true), (false, false), (false, true)] {
                let broker = Broker::start(&setup);
                let places = || setup.places.iter().zip(1u8..);
                let outcomes: Vec<_> = broker.at_once(|| {
                    broker.control.set_fail_sync(fails);
                    let publish = |(&place, number)| {
                        let first = broker.publish(place, repeatable(number, has_id));
                        (first, broker.publish(place, repeatable(number, has_id)))
                    };
                    places().map(publish).collect()
                });
                for (((stream, level), number), (first, second)) in places().zip(&outcomes) {
                    let outcomes = (answer(first), answer(second));
                    let what = format!("{}, {stream}, {has_id}: {outcomes:?}", setup.name);
                    match outcomes {
                        (
                            ProduceOutcome::Appended(first),
                            ProduceOutcome::AppendedDuplicate(second),
                        ) => {
                            assert!(!(fails && setup.is_safe(stream)), "{what}");
                            assert_eq!(first, second, "{what}");
                            // Each partition had one message, everything else two.
                            let offset = if *stream == "parts" { 1 } else { 2 };
                            assert_eq!(first.get(), offset, "{what}");
                            let message = repeatable(number, has_id);
                            match answer(&broker.publish((stream, *level), message)) {
                                ProduceOutcome::AppendedDuplicate(third) => {
                                    assert_eq!(third, first);
                                }
                                other => panic!("{what}, then {other:?}"),
                            }
                        }
                        (ProduceOutcome::Failed(first), ProduceOutcome::Failed(second)) => {
                            assert!(fails, "{what}");
                            assert_eq!(first.code(), second.code(), "{what}");
                        }
                        (ProduceOutcome::Fatal(_), ProduceOutcome::Fatal(_)) => {
                            assert!(fails && stream.is_empty(), "{what}");
                        }
                        _ => panic!("{what}"),
                    }
                }
                broker.control.set_fail_sync(false);
                for (stream, stored) in broker.after_power_loss(&setup) {
                    let stored: Vec<_> = stored.into_iter().filter(|number| *number > 0).collect();
                    let sent = places().filter(|((name, _), _)| *name == stream);
                    let sent: Vec<_> = sent.map(|(_, number)| number).collect();
                    let is_right = fails || stored == sent || !setup.is_safe(stream);
                    assert!(is_right, "{}, {stream}: {stored:?}", setup.name);
                }
            }
        }
    }
}

/// A broker that stops makes the messages durable that came before that, and refuses the others.
#[test]
fn a_stop_does_not_lose_messages_that_wait() {
    for durability_level in LOOPS {
        for setup in setups(durability_level) {
            let broker = Broker::start(&setup);
            let (stop, is_stopped) = sync_channel(1);
            let (before, after) = broker.at_once(|| {
                let publish = |number| {
                    let publish = |&place| broker.publish(place, append(&[number]));
                    setup.places.iter().map(publish).collect::<Vec<_>>()
                };
                let before = publish(1);
                broker.handle.tx.send(Command::Shutdown(stop)).unwrap();
                (before, publish(2))
            });
            for outcome in &before {
                let outcome = answer(outcome);
                assert!(
                    matches!(outcome, ProduceOutcome::Appended(_)),
                    "{outcome:?}"
                );
            }
            let stopped = is_stopped.recv_timeout(Duration::from_secs(20)).unwrap();
            stopped.unwrap();
            for outcome in &after {
                let outcome = answer(outcome);
                assert!(matches!(outcome, ProduceOutcome::AtCapacity), "{outcome:?}");
            }
            let stored = broker.after_power_loss(&setup);
            let mut numbers: Vec<_> = stored
                .into_iter()
                .flat_map(|(_, numbers)| numbers)
                .filter(|number| [1, 2].contains(number))
                .collect();
            numbers.sort_unstable();
            assert_eq!(numbers, vec![1; setup.places.len()], "{}", setup.name);
        }
    }
}

/// A message by subject for the default stream shares the sync of its other messages.
#[test]
fn a_message_by_subject_joins_those_of_the_default_stream() {
    for durability_level in LOOPS {
        let [setup, ..] = setups(durability_level);
        let broker = Broker::start(&setup);
        let by_subject = || {
            Some(Box::new(OwnedDestination {
                subject: b"a.b".to_vec(),
                ..OwnedDestination::default()
            }))
        };
        let before = broker.control.sync_count();
        let outcomes = broker.at_once(|| {
            [
                broker.handle.produce_async(append(&[1])).unwrap(),
                broker
                    .handle
                    .publish_async(by_subject(), append(&[2]))
                    .unwrap(),
                broker.handle.produce_async(append(&[3])).unwrap(),
            ]
        });
        for (offset, outcome) in (2..).zip(&outcomes) {
            let outcome = answer(outcome);
            let is_there = matches!(outcome, ProduceOutcome::Appended(at) if at.get() == offset);
            assert!(is_there, "{outcome:?}");
        }
        if durability_level == DurabilityLevel::Sync {
            assert_eq!(broker.control.sync_count() - before, 1);
        }
        let subjects = broker.handle.with(|e| {
            let mut subjects = Vec::new();
            while let Ok(Poll::Message(delivery)) = e.poll_now_in("") {
                subjects.push(delivery.record.subject().to_vec());
            }
            subjects
        });
        let subjects = subjects.unwrap();
        assert_eq!(subjects, [&b""[..], b"", b"", b"a.b", b""]);
        drop(broker.handle);
        broker.actor.join().unwrap();
    }
}

/// Appends a message for the stream `a` that came at the time `enqueued`. Returns how many messages wait then, and how many are
/// expected.
fn add(
    e: &mut Engine<InMemoryFs, ManualClock>,
    named: &mut NamedPublishes,
    enqueued: u64,
    message: OwnedAppend,
) -> (usize, usize) {
    let message = OwnedAppend {
        enqueue_monotonic_nanos: enqueued,
        ..message
    };
    let (reply, _) = sync_channel(1);
    named.add(e, &to(("a", 0)), &message, reply);
    (named.waiting.len(), named.expected)
}

/// Most producers wait for an answer, and then send the next message. So there will soon be as many messages as in the last
/// commit, and those that came during it.
#[test]
fn a_commit_tells_how_many_messages_to_expect() {
    let clock = ManualClock::new();
    clock.advance_monotonic_nanos(100);
    let config = EngineConfig {
        // One message without an answer is allowed now, and another one a second later.
        fire_and_forget_msg_rate: 1,
        fire_and_forget_refill_ms: 1000,
        ..config()
    };
    let mut e = Engine::open(InMemoryFs::new(), clock, config).unwrap();
    let mut named = NamedPublishes::default();
    for waiting in 1..=3 {
        assert_eq!(add(&mut e, &mut named, 50, append(b"x")), (waiting, 0));
    }
    named.commit(&mut e);
    assert_eq!((named.waiting.len(), named.expected), (0, 3));
    // This one has waited for the end of the commit, so it is from another producer.
    assert_eq!(add(&mut e, &mut named, 99, append(b"x")), (1, 4));
    assert_eq!(add(&mut e, &mut named, 100, append(b"x")), (2, 4));
    assert_eq!(add(&mut e, &mut named, 101, append(b"x")), (3, 4));
    // The limit drops the second of these.
    assert_eq!(add(&mut e, &mut named, 99, append_faf(b"x")), (4, 5));
    assert_eq!(add(&mut e, &mut named, 99, append_faf(b"x")), (4, 5));
    // A message that cannot be stored does not wait, either.
    let refused = OwnedAppend {
        headers: Bytes::from_static(b"DUE1????????"),
        ..append(b"x")
    };
    assert_eq!(add(&mut e, &mut named, 99, refused), (4, 5));
    named.commit(&mut e);
    assert_eq!((named.waiting.len(), named.expected), (0, 4));
    // Without a message there is no commit.
    named.commit(&mut e);
    assert_eq!(named.expected, 4);
}

/// A commit only waits if it is worth it, and never for longer than a tenth of the time that it takes.
#[test]
fn a_commit_does_not_wait_for_long() {
    let mut e = Engine::open(InMemoryFs::new(), ManualClock::new(), config()).unwrap();
    let mut patience = |waiting, expected, sync_nanos| {
        let mut named = NamedPublishes::default();
        for _ in 0..waiting {
            add(&mut e, &mut named, 0, append(b"x"));
        }
        (named.expected, named.sync_nanos) = (expected, sync_nanos);
        named.patience().map(|patience| patience.as_nanos())
    };
    let sync = 4_000_000; // 4 ms
    assert_eq!(patience(0, 2, sync), None);
    assert_eq!(patience(1, 2, sync), Some(400_000));
    assert_eq!(patience(2, 2, sync), None);
    assert_eq!(patience(3, 2, sync), None);
    assert_eq!(patience(1, 2, 30 * sync), Some(1_000_000));
    // A quick disk, or messages that are only in memory.
    assert_eq!(patience(1, 2, SLOW_SYNC_NANOS), Some(20_000));
    assert_eq!(patience(1, 2, SLOW_SYNC_NANOS - 1), None);
}

/// The wait ends as soon as the messages are there that were expected, or another command.
#[test]
fn the_wait_takes_no_more_messages_than_expected() {
    let mut e = Engine::open(InMemoryFs::new(), ManualClock::new(), config()).unwrap();
    let queue_room = QueueRoom::new(1 << 20);
    let publish = |place: Option<Place>| {
        let to = place.map(|place| Box::new(to(place)));
        let (append, reply) = (append(b"x"), sync_channel(1).0);
        let publish = Publish::WithReply { append, to, reply };
        let bytes = publish.size();
        queue_room.take(bytes);
        Command::Publish(publish, bytes)
    };
    let mut wait = |expected, commands: Vec<Command<InMemoryFs, ManualClock>>| {
        let (tx, rx) = sync_channel(10);
        for command in commands {
            tx.send(command).unwrap();
        }
        drop(tx);
        let (mut named, mut batch) = (NamedPublishes::default(), Vec::new());
        add(&mut e, &mut named, 0, append(b"x"));
        named.expected = expected;
        let end = Instant::now() + Duration::from_secs(60);
        let next = take_until(end, &mut e, &mut batch, &mut named, &rx, &queue_room);
        for command in next.iter().chain(&rx.try_iter().collect::<Vec<_>>()) {
            if let Command::Publish(_, bytes) = command {
                queue_room.give_back(*bytes);
            }
        }
        assert_eq!(queue_room.taken(), 0);
        (named.waiting.len(), batch.len(), next.is_some())
    };
    let (a, b, default) = (Some(("a", 0)), Some(("b", 0)), None);
    assert_eq!(wait(3, vec![]), (1, 0, false));
    assert_eq!(wait(3, vec![publish(a)]), (2, 0, false));
    assert_eq!(
        wait(3, vec![publish(a), publish(b), publish(a)]),
        (3, 0, false)
    );
    assert_eq!(wait(1, vec![publish(a)]), (1, 0, false));
    // Those for the default stream join its next commit.
    assert_eq!(wait(3, vec![publish(default), publish(b)]), (2, 1, false));
    let job = || Command::Run(Box::new(|_| ()));
    assert_eq!(wait(3, vec![publish(a), job(), publish(a)]), (2, 0, true));
    let woken = vec![Command::Wake, publish(a), Command::Wake];
    assert_eq!(wait(3, woken), (2, 0, false));
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for consumers that wait for a message.

use super::consumer::{
    ack_frame, auth, engine_with_stream, new_session, publish_to, subscribe_frame, Token, KINDS,
};
use super::*;
use crate::actor::{spawn_actor, EngineHandle, DEFAULT_CHANNEL_BOUND};
use crate::clock::SystemClock;
use crate::engine::DurabilityLevel;
use ironbus_core::delay::{encode_delay_headers, Delay};
use ironbus_proto::message::AckOp;
use std::sync::mpsc;
use std::thread::{scope, sleep, ScopedJoinHandle};

/// How long consumers wait here if nothing happens, in milliseconds. If an answer takes half of that, a test fails.
const PATIENCE_MS: u64 = 20_000;

/// A broker with one stream, a thread of its own, and a real clock. It stops when this is dropped.
struct Broker {
    kind: &'static str,
    engine: EngineHandle<InMemoryFs, SystemClock>,
    auth: Arc<AuthConfig>,
}

/// The settings of a broker whose consumers have so many milliseconds for each message.
fn config(lease_ms: u64) -> EngineConfig {
    EngineConfig {
        consume_longpoll_ms: PATIENCE_MS,
        lease: LeaseConfig::from_millis(lease_ms, lease_ms),
        max_delay_ms: 60_000,
        ..test_config()
    }
}

impl Broker {
    fn new(kind: &'static str, config: EngineConfig) -> Self {
        let e = engine_with_stream(kind, InMemoryFs::new(), SystemClock::new(), config);
        let (engine, _) = spawn_actor(e, DEFAULT_CHANNEL_BOUND);
        let auth = auth();
        Broker { kind, engine, auth }
    }

    fn publish(&self, number: u8, headers: &[u8]) {
        let (kind, headers) = (self.kind, headers.to_vec());
        let publish = move |e: &mut Engine<_, _>| {
            let message = Append {
                timestamp_ms: 0,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: &headers,
                payload: &[number],
            };
            publish_to(e, kind, 1, &message);
        };
        self.engine.with(publish).unwrap();
    }

    fn consumer(&self) -> Consumer<'_> {
        let (session, connect) = new_session(self.kind, &self.auth);
        let session = session.with_consume_longpoll_ms(self.engine.consume_longpoll_ms());
        let broker = self;
        let mut consumer = Consumer { broker, session };
        consumer.send(&connect);
        if !self.kind.starts_with("default") {
            let reply = consumer.send(&subscribe_frame(self.kind, 1));
            assert_eq!(one_response(&reply).0, FrameType::Ok, "{}", self.kind);
        }
        consumer
    }

    fn count_waiting(&self) -> usize {
        self.engine.with(|e| e.count_waiting()).unwrap()
    }

    /// Returns as soon as a consumer waits, or if `consumer` has ended.
    fn wait_for<T>(&self, consumer: &ScopedJoinHandle<'_, T>) {
        while !consumer.is_finished() && self.count_waiting() == 0 {}
    }

    /// What this consumer gets if `event` happens while it waits for a message.
    fn while_waiting(&self, consumer: &mut Consumer<'_>, event: impl FnOnce()) -> Vec<(Token, u8)> {
        scope(|scope| {
            let consumer = scope.spawn(|| consumer.get(1));
            self.wait_for(&consumer);
            event();
            consumer.join().unwrap()
        })
    }
}

struct Consumer<'a> {
    broker: &'a Broker,
    session: Session,
}

impl Consumer<'_> {
    /// The answers to these requests, which must not take long.
    fn send(&mut self, requests: &[u8]) -> Vec<u8> {
        let started = Instant::now();
        let answers = answers(&mut self.session, &self.broker.engine, requests);
        let took = started.elapsed();
        let is_soon = took < Duration::from_millis(PATIENCE_MS / 2);
        assert!(is_soon, "{}: {took:?}", self.broker.kind);
        answers
    }

    /// Asks for so many messages.
    fn get(&mut self, count: u32) -> Vec<(Token, u8)> {
        let answer = self.send(&frame(FrameType::Flow, &count.to_le_bytes()));
        let numbers = delivered_payloads(&answer);
        let numbers = numbers.iter().map(|payload| payload[0]);
        delivered_tokens(&answer).into_iter().zip(numbers).collect()
    }

    fn settle(&mut self, op: AckOp, token: Token) {
        let answer = one_response(&self.send(&ack_frame(op, token)));
        let kind = self.broker.kind;
        assert_eq!(answer, (FrameType::AckStatus, vec![1]), "{kind}: {op:?}");
    }
}

/// Checks that this is the message with this number, and nothing else.
fn only(number: u8, messages: &[(Token, u8)]) -> Token {
    match messages {
        [(token, found)] if *found == number => *token,
        _ => panic!("{messages:?} instead of {number}"),
    }
}

/// Whatever kind of stream a consumer reads, it gets a new message at once.
#[test]
fn a_waiting_consumer_gets_a_new_message() {
    for kind in KINDS {
        let broker = Broker::new(kind, config(60_000));
        let mut consumer = broker.consumer();
        only(
            7,
            &broker.while_waiting(&mut consumer, || broker.publish(7, b"")),
        );
    }
}

/// A client can say with each request how long it wants to wait. Then this counts, and not what the broker does by default.
#[test]
fn a_client_can_say_how_long_it_waits() {
    for longpoll_ms in [0, 1, PATIENCE_MS] {
        for kind in KINDS {
            let config = EngineConfig {
                consume_longpoll_ms: longpoll_ms,
                ..config(60_000)
            };
            let broker = Broker::new(kind, config);
            let mut consumer = broker.consumer();
            let waiting = fetch_frame(1, 0, PATIENCE_MS, false);
            let answer = scope(|scope| {
                let consumer = scope.spawn(|| consumer.send(&waiting));
                broker.wait_for(&consumer);
                broker.publish(7, b"");
                consumer.join().unwrap()
            });
            assert_eq!(delivered_payloads(&answer), [[7]], "{kind}, {longpoll_ms}");

            for (limit_ms, no_wait) in [(50, false), (PATIENCE_MS, true)] {
                let started = Instant::now();
                let answer = consumer.send(&fetch_frame(1, 0, limit_ms, no_wait));
                let messages = delivered_payloads(&answer);
                assert!(messages.is_empty(), "{kind}, {longpoll_ms}: {messages:?}");
                let has_waited = started.elapsed() >= Duration::from_millis(50);
                assert_eq!(has_waited, !no_wait, "{kind}, {longpoll_ms}");
            }
        }
    }
}

/// The broker would not notice for so long that a client is gone.
#[test]
fn no_client_waits_for_ever() {
    let [second, minute, day] = [1, 60, 86_400].map(Duration::from_secs);
    for (wanted, longpoll, expected) in [
        (second, Duration::ZERO, second),
        (second, minute, second),
        (minute, Duration::ZERO, LONGEST_WAIT),
        (minute, second, LONGEST_WAIT),
        (day, minute, minute),
        (Duration::MAX, minute, minute),
    ] {
        let wait = longest_wait(wanted, longpoll);
        assert_eq!(wait, expected, "{wanted:?}, {longpoll:?}");
    }
}

/// A consumer that asks for several messages gets what there is. It does not wait until there are that many.
#[test]
fn a_consumer_does_not_wait_for_more_messages() {
    for kind in KINDS {
        for gets_batches in [false, true] {
            let broker = Broker::new(kind, config(60_000));
            broker.publish(7, b"");
            let mut consumer = broker.consumer();
            consumer.session.deliver_batch_enabled = gets_batches;
            only(7, &consumer.get(2));
        }
    }
}

/// A long answer is sent in parts. When the consumer has got one of them, the answer does not wait for more messages.
#[test]
fn a_consumer_does_not_wait_in_the_middle_of_an_answer() {
    for kind in KINDS {
        for gets_batches in [false, true] {
            let broker = Broker::new(kind, config(60_000));
            (7..10).for_each(|number| broker.publish(number, b""));
            let mut consumer = broker.consumer();
            consumer.session.deliver_batch_enabled = gets_batches;
            // Each message is a part of its own.
            consumer.session.portions = Portions { pass: 1, part: 1 };
            let numbers: Vec<_> = consumer.get(4).into_iter().map(|got| got.1).collect();
            assert_eq!(numbers, [7, 8, 9], "{kind}, {gets_batches}");
        }
    }
}

/// If several consumers wait, a new message is for one of them. The others go on waiting.
#[test]
fn a_new_message_is_for_one_of_the_waiting_consumers() {
    for kind in KINDS {
        let broker = &Broker::new(kind, config(60_000));
        let mut got = scope(|scope| {
            let consumers = [(); 3].map(|()| scope.spawn(|| broker.consumer().get(1)));
            for number in 0..3 {
                let started = Instant::now();
                while broker.count_waiting() < 3 - usize::from(number) {
                    assert!(started.elapsed() < Duration::from_millis(PATIENCE_MS));
                }
                broker.publish(number, b"");
            }
            consumers.map(|consumer| consumer.join().unwrap())
        });
        got.sort_by_key(|messages| messages.first().map(|(_, number)| *number));
        for (number, messages) in (0..).zip(&got) {
            only(number, messages);
        }
    }
}

/// A waiting consumer also gets a message that another one gives back, or has no time left for.
#[test]
fn a_waiting_consumer_gets_a_message_that_comes_free() {
    for kind in KINDS {
        for (lease_ms, is_given_back) in [(60_000, true), (200, false)] {
            let broker = Broker::new(kind, config(lease_ms));
            broker.publish(7, b"");
            let [mut first, mut second] = [broker.consumer(), broker.consumer()];
            let token = only(7, &first.get(1));
            let give_back = || {
                if is_given_back {
                    first.settle(AckOp::Nack, token);
                }
            };
            only(7, &broker.while_waiting(&mut second, give_back));
        }
    }
}

/// If the group has as many messages in flight as it may, the next one comes when another consumer has confirmed one.
#[test]
fn a_waiting_consumer_gets_a_message_when_there_is_room() {
    for kind in KINDS {
        let config = EngineConfig {
            max_in_flight: 1,
            ..config(60_000)
        };
        let broker = Broker::new(kind, config);
        broker.publish(7, b"");
        broker.publish(8, b"");
        let [mut first, mut second] = [broker.consumer(), broker.consumer()];
        let token = only(7, &first.get(1));
        let confirm = || first.settle(AckOp::Ack, token);
        only(8, &broker.while_waiting(&mut second, confirm));
    }
}

/// A message that was published with a delay comes when it is due.
#[test]
fn a_waiting_consumer_gets_a_message_when_it_is_due() {
    let headers = encode_delay_headers(Delay::from_millis(100), b"");
    for kind in KINDS {
        let broker = Broker::new(kind, config(60_000));
        let mut consumer = broker.consumer();
        let publish = || broker.publish(7, &headers);
        only(7, &broker.while_waiting(&mut consumer, publish));
    }
}

/// A consumer waits for so long in all, also if something wakes it up shortly before the end and there is nothing for it.
#[test]
fn a_consumer_does_not_begin_to_wait_again() {
    let config = EngineConfig {
        consume_longpoll_ms: 2_000,
        ..config(60_000)
    };
    let broker = Broker::new("default", config);
    broker.publish(7, b"");
    let [mut first, mut second] = [broker.consumer(), broker.consumer()];
    let (offset, generation) = only(7, &first.get(1));
    let started = Instant::now();
    let mut given_back_after = Duration::ZERO;
    let give_back = || {
        sleep(Duration::from_millis(1_900));
        given_back_after = started.elapsed();
        let later = AckBody {
            op: AckOp::Nack,
            offset,
            generation,
            delay_ms: 60_000,
        };
        let mut body = Vec::new();
        encode_ack(&later, &mut body);
        first.send(&frame(FrameType::Ack, &body));
    };
    assert_eq!(broker.while_waiting(&mut second, give_back), []);
    let took = started.elapsed();
    let patience = Duration::from_millis(2_000);
    let expected = patience..given_back_after + patience;
    assert!(expected.contains(&took), "{took:?} instead of {expected:?}");
}

/// A consumer cannot settle a message while it waits for others. So it gets its answer while it still has half of its time
/// for that. The answer does not come earlier, also if something wakes up the consumer before and there is nothing for it.
#[test]
fn a_waiting_consumer_keeps_time_for_its_messages() {
    let broker = Broker::new("default", config(2_000));
    broker.publish(7, b"");
    let mut consumer = broker.consumer();
    let before = Instant::now();
    let token = only(7, &consumer.get(1));
    let started = Instant::now();
    let publish = || {
        sleep(Duration::from_millis(600));
        broker.publish(8, &encode_delay_headers(Delay::from_millis(60_000), b""));
    };
    assert_eq!(broker.while_waiting(&mut consumer, publish), []);
    let took = started.elapsed();
    let time_left = Duration::from_millis(2_000).saturating_sub(started - before);
    assert!(took >= time_left / 2, "{took:?} of {time_left:?}");
    consumer.settle(AckOp::Ack, token);
}

/// There can be no new message for a group until this consumer has settled one. Then it does not wait.
#[test]
fn a_consumer_that_holds_up_the_others_does_not_wait() {
    for kind in KINDS {
        let config = EngineConfig {
            max_in_flight: 1,
            ..config(60_000)
        };
        let broker = Broker::new(kind, config);
        broker.publish(7, b"");
        broker.publish(8, b"");
        let mut consumer = broker.consumer();
        let token = only(7, &consumer.get(2));
        assert_eq!(consumer.get(1), [], "{kind}");
        consumer.settle(AckOp::Ack, token);
        only(8, &consumer.get(1));
    }
}

/// A client can send several requests at once. The answers to the first ones do not wait until there is one to the last.
#[test]
fn a_waiting_consumer_gets_its_other_answers() {
    for kind in KINDS {
        let broker = Broker::new(kind, config(60_000));
        broker.publish(7, b"");
        let mut consumer = broker.consumer();
        let token = only(7, &consumer.get(1));
        let more = frame(FrameType::Flow, &1u32.to_le_bytes());
        let answers = consumer.send(&[ack_frame(AckOp::Ack, token), more].concat());
        let expected = [
            (FrameType::AckStatus, vec![1]),
            (FrameType::FlowEnd, vec![0; 4]),
        ];
        assert_eq!(decode_all(&answers), expected, "{kind}");
    }
}

/// No message is overlooked, whenever it comes: when the consumer is about to look for it, when it has just found out that
/// there is none, or when it sleeps already.
#[test]
fn no_message_is_overlooked() {
    // With `none`, the engine does not sync, and does its work in another way.
    for durability_level in [DurabilityLevel::Sync, DurabilityLevel::None] {
        for kind in KINDS {
            let config = EngineConfig {
                durability_level,
                ..config(60_000)
            };
            let broker = &Broker::new(kind, config);
            let (is_ready, ready) = mpsc::channel();
            scope(|scope| {
                let consumer = scope.spawn(move || {
                    let mut consumer = broker.consumer();
                    for number in 0..=u8::MAX {
                        is_ready.send(()).unwrap();
                        let token = only(number, &consumer.get(1));
                        consumer.settle(AckOp::Ack, token);
                    }
                });
                for number in 0..=u8::MAX {
                    ready.recv().unwrap();
                    if number % 3 > 0 {
                        broker.wait_for(&consumer);
                    }
                    if number % 3 > 1 {
                        sleep(Duration::from_micros(100));
                    }
                    broker.publish(number, b"");
                }
            });
        }
    }
}

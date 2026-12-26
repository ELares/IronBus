// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for how a consumer gets its messages over a connection and what it can do with them. All of it is the same for
//! every kind of stream, also for those of a tenant.

use super::*;
use crate::engine::{AckResult, NackResult};
use ironbus_core::backpressure::CreditAutotuner;
use ironbus_core::partition::{partition_for_key, PartitionCount};
use ironbus_core::ttl::{encode_ttl_headers, Ttl};
use ironbus_proto::err::{decode_err_body, ServerErrorCode};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::dlq::DeadLetterExchange;
use ironbus_storage::fault::FaultFs;
use ironbus_storage::limited::LimitedFs;
use ironbus_storage::shared_wal::StorageMode;

const KINDS: [&str; 7] = [
    "default",
    "named",
    "shared",
    "partitioned",
    "priority",
    "default of a tenant",
    "named of a tenant",
];
const OPS: [AckOp; 4] = [AckOp::Ack, AckOp::Nack, AckOp::Term, AckOp::Progress];
const TOKEN: &[u8] = b"acme-token";

/// The offset and the generation of a delivered message.
type Token = (u64, u64);

/// A broker with one stream. Its consumers can hold a message for 30 ns, or for 100 ns at most.
struct Broker<F: Filesystem> {
    kind: &'static str,
    e: DirectEngine<F, Arc<ManualClock>>,
    clock: Arc<ManualClock>,
    auth: Arc<AuthConfig>,
}

impl Broker<InMemoryFs> {
    /// Here, a consumer can hold two messages at a time.
    fn new(kind: &'static str, messages: u8) -> Self {
        let config = EngineConfig {
            consumer_credit: 2,
            ..test_config()
        };
        Broker::open(kind, InMemoryFs::new(), config, messages)
    }
}

impl<F: Filesystem + Clone + 'static> Broker<F> {
    fn open(kind: &'static str, fs: F, config: EngineConfig, messages: u8) -> Self {
        let clock = Arc::new(ManualClock::new());
        let storage_mode = match kind {
            "shared" => StorageMode::SharedWal,
            _ => StorageMode::PerStreamLogs,
        };
        let config = EngineConfig {
            storage_mode,
            ..config
        };
        let mut e = Engine::open(fs, Arc::clone(&clock), config).unwrap();
        match kind {
            "default" => {}
            "partitioned" => drop(e.declare_partitioned_stream("orders", 2).unwrap()),
            "priority" => drop(e.declare_priority_stream("orders", 2).unwrap()),
            "default of a tenant" => drop(e.declare_stream("acme").unwrap()),
            "named of a tenant" => drop(e.declare_stream("acme/orders").unwrap()),
            _ => drop(e.declare_stream("orders").unwrap()),
        }
        let auth = mt_auth(&[(TOKEN, &[Scope::Subscribe], "acme")], &[]);
        let broker = Broker {
            kind,
            e: DirectEngine::new(e),
            clock,
            auth,
        };
        for number in 0..messages {
            broker.publish(number, 1);
        }
        broker
    }

    /// Publishes to this partition of a partitioned stream, and to level 1 of a priority stream.
    fn publish(&self, number: u8, partition: u32) {
        self.publish_with(number, partition, b"");
    }

    fn publish_with(&self, number: u8, partition: u32, headers: &[u8]) {
        let partitions = PartitionCount::new(2).unwrap();
        let mut keys = (0..u32::MAX).map(u32::to_le_bytes);
        let key = keys.find(|key| partition_for_key(key, partitions).get() == partition);
        let message = Append {
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key: &key.unwrap(),
            headers,
            payload: &[number],
        };
        let mut e = self.e.engine_mut();
        let published = match self.kind {
            "default" => e.produce(&message),
            "default of a tenant" => e.produce_in_stream("acme", &message),
            "named of a tenant" => e.produce_in_stream("acme/orders", &message),
            _ => e.produce_in_stream_prioritized("orders", &message, 1),
        };
        published.unwrap();
    }

    fn consumer(&self) -> Consumer<'_, F> {
        self.consumer_of(1)
    }

    /// Partitioned streams have a consumer for each partition.
    fn consumer_of(&self, partition: u32) -> Consumer<'_, F> {
        let is_tenant = self.kind.ends_with("of a tenant");
        let (session, connect) = if is_tenant {
            let auth = Arc::clone(&self.auth);
            let session = Session::with_member_id_and_auth(MemberId::new(1), auth, None);
            (session, mt_connect(TOKEN, true))
        } else {
            (Session::new(), streams_connect_frame())
        };
        let broker = self;
        let mut consumer = Consumer { broker, session };
        consumer.send(&connect);
        if !self.kind.starts_with("default") {
            let mut body = Vec::new();
            let sub = ironbus_proto::message::SubToBody {
                stream_id: b"orders",
                group: b"w",
                partition: (self.kind == "partitioned").then_some(partition),
                ephemeral: false,
            };
            ironbus_proto::message::encode_sub_to(&sub, &mut body).unwrap();
            let reply = consumer.send(&frame(FrameType::SubTo, &body));
            assert_eq!(one_response(&reply).0, FrameType::Ok, "{}", self.kind);
        }
        consumer
    }

    fn wait(&self, nanos: u64) {
        self.clock.advance_monotonic_nanos(nanos);
    }
}

fn streams_connect_frame() -> Vec<u8> {
    let connect = ironbus_proto::message::ConnectBody {
        wants_ephemeral_groups: false,
        requested_credit: None,
        requested_credit_bytes: None,
        wants_gap_marker: false,
        default_ack_level: None,
        understands_streaming: false,
        default_tier: None,
        understands_deliver_batch: false,
        understands_streams: true,
        understands_compressed_delivery: false,
        wants_subject_filter: false,
    };
    let mut body = Vec::new();
    ironbus_proto::message::encode_connect(&connect, &mut body);
    frame(FrameType::Connect, &body)
}

fn ack_frame(op: AckOp, (offset, generation): Token) -> Vec<u8> {
    let delay_ms = 0;
    let ack = AckBody {
        op,
        offset,
        generation,
        delay_ms,
    };
    let mut body = Vec::new();
    encode_ack(&ack, &mut body);
    frame(FrameType::Ack, &body)
}

struct Consumer<'a, F: Filesystem> {
    broker: &'a Broker<F>,
    session: Session,
}

impl<F: Filesystem + Clone + 'static> Consumer<'_, F> {
    fn send(&mut self, frame: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let sent = self.session.process(&self.broker.e, frame, &mut out);
        sent.unwrap();
        out
    }

    /// Asks for up to so many messages.
    fn get(&mut self, count: u32) -> Vec<Token> {
        self.get_by(FrameType::Flow, count)
    }

    fn get_by(&mut self, verb: FrameType, count: u32) -> Vec<Token> {
        delivered_tokens(&self.ask(verb, count))
    }

    /// There are two ways to ask for messages.
    fn ask(&mut self, verb: FrameType, count: u32) -> Vec<u8> {
        let request = match verb {
            FrameType::Flow => frame(FrameType::Flow, &count.to_le_bytes()),
            _ => fetch_frame(count, 0, 0, true),
        };
        let answer = self.send(&request);
        let end = decode_all(&answer).pop().unwrap();
        assert_eq!(end.0, FrameType::FlowEnd, "{}", self.broker.kind);
        answer
    }

    /// Asks for more than there is, and gets this one message.
    fn get_only(&mut self) -> Token {
        let got = self.get(10);
        assert_eq!(got.len(), 1, "{}", self.broker.kind);
        got[0]
    }

    /// Returns the status from the broker: 1 = done, 0 = the consumer does not hold the message (any more), 2 = there
    /// is no more time for the message.
    fn settle(&mut self, op: AckOp, token: Token) -> u8 {
        let reply = one_response(&self.send(&ack_frame(op, token)));
        assert_eq!(reply.0, FrameType::AckStatus, "{}", self.broker.kind);
        reply.1[0]
    }
}

/// A group can be paused, whatever it reads. Then its consumers get nothing until it goes on.
#[test]
fn a_consumer_of_a_paused_group_gets_nothing() {
    use ironbus_proto::message::{encode_pause_group, PauseGroupBody};
    for kind in ["named", "shared", "partitioned", "priority"] {
        let broker = Broker::new(kind, 1);
        let mut consumer = broker.consumer();
        for (pause_ms, messages) in [(1000, 0), (0, 1)] {
            let mut body = Vec::new();
            let (stream_id, group) = (b"orders", b"w");
            let pause = PauseGroupBody {
                stream_id,
                group,
                pause_ms,
            };
            encode_pause_group(&pause, &mut body).unwrap();
            let reply = consumer.send(&frame(FrameType::PauseGroup, &body));
            assert_eq!(one_response(&reply).0, FrameType::Ok, "{kind}");
            assert_eq!(consumer.get(1).len(), messages, "{kind}");
        }
    }
}

/// A silent consumer may be working on a message, as long as it has time left for one.
#[test]
fn a_silent_consumer_can_be_at_work() {
    for kind in KINDS {
        let broker = Broker::new(kind, 2);
        let mut consumer = broker.consumer();
        let is_at_work = |consumer: &mut Consumer<'_, _>| {
            let silence = Duration::from_secs(3_600);
            let why = consumer.session.why_silent(&broker.e, silence).unwrap();
            assert!(matches!(why, Silence::AtWork | Silence::Idle), "{kind}");
            why == Silence::AtWork
        };
        assert!(!is_at_work(&mut consumer), "{kind}");
        let first = consumer.get(1)[0];
        broker.wait(20);
        let second = consumer.get(1)[0];
        broker.wait(20);
        assert!(
            is_at_work(&mut consumer),
            "{kind}: it still has time for the second one"
        );
        broker.wait(10);
        assert!(!is_at_work(&mut consumer), "{kind}");
        // Nobody else has asked for the messages since.
        assert_eq!(consumer.settle(AckOp::Progress, first), 1, "{kind}");
        assert!(is_at_work(&mut consumer), "{kind}");
        assert_eq!(consumer.settle(AckOp::Ack, first), 1, "{kind}");
        assert!(!is_at_work(&mut consumer), "{kind}");
        assert_eq!(consumer.settle(AckOp::Ack, second), 1, "{kind}");
    }
}

/// Others have to wait for a consumer that shares keys with them, and for the only one that its group can have. So it
/// cannot be silent for longer than it has for a message, 30 ns here.
#[test]
fn a_silent_consumer_has_to_make_room_for_others() {
    let e = DirectEngine::new(engine());
    let groups = ["shared".to_string()];
    e.engine_mut().set_configured_key_shared_groups(groups);
    e.engine_mut().set_broadcast_in("single", true).unwrap();
    produce_named(&e, "orders", b"x");
    let is_in_the_way = |consumer: &mut Session| {
        [29, 30].map(|silence| {
            let why = consumer.why_silent(&e, Duration::from_nanos(silence));
            match why.unwrap() {
                Silence::HoldsUpOthers => true,
                Silence::Idle => false,
                other => panic!("{other:?}"),
            }
        })
    };
    for stream in ["", "orders"] {
        for (group, keys_are_shared) in [("shared", true), ("workers", false)] {
            let join = |member| {
                let (member, group) = (MemberId::new(member), group.as_bytes());
                match stream {
                    "" => connect_and_sub(&e, member, group),
                    _ => connect_streams_and_sub_to(&e, member, stream.as_bytes(), group),
                }
            };
            let mut first = join(1);
            assert_eq!(is_in_the_way(&mut first), [false, false], "{group}");
            let mut second = join(2);
            for consumer in [&mut first, &mut second] {
                let expected = [false, keys_are_shared];
                assert_eq!(is_in_the_way(consumer), expected, "{stream}, {group}");
            }
            second.leave_current_key_shared(&e).unwrap();
            assert_eq!(is_in_the_way(&mut first), [false, false], "{group}");
        }
    }
    let mut single = connect_and_sub(&e, MemberId::new(3), b"single");
    assert_eq!(is_in_the_way(&mut single), [false, true]);
}

/// Both ways to ask for messages give the same ones, from whatever the consumer reads.
#[test]
fn there_are_two_ways_to_get_the_messages() {
    for kind in KINDS {
        let mut answers = Vec::new();
        for verb in [FrameType::Flow, FrameType::Fetch] {
            let broker = Broker::new(kind, 2);
            let mut consumer = broker.consumer();
            let answer = consumer.ask(verb, 10);
            assert_eq!(delivered_payloads(&answer), [[0], [1]], "{kind}, {verb:?}");
            answers.push(answer);
        }
        assert!(answers[0] == answers[1], "{kind}");
    }
}

/// A consumer can confirm its message, give it back, reject it, or ask for more time.
#[test]
fn a_consumer_can_do_everything_with_its_message() {
    for kind in KINDS {
        for op in OPS {
            let broker = Broker::new(kind, 1);
            let mut consumer = broker.consumer();
            let token = consumer.get_only();
            assert_eq!(consumer.settle(op, token), 1, "{kind}: {op:?}");
            let is_done = matches!(op, AckOp::Ack | AckOp::Term);
            let is_held = !consumer.session.leased.is_empty();
            assert_eq!(is_held, op == AckOp::Progress, "{kind}: {op:?}");

            // Only a message that was given back comes again at once. Another one comes when its time is over, if it is
            // not done.
            let at_once = consumer.get(10);
            let expected = usize::from(op == AckOp::Nack);
            assert_eq!(at_once.len(), expected, "{kind}: {op:?}");
            broker.wait(30);
            let later = consumer.get(10);
            assert_eq!(later.len(), usize::from(!is_done), "{kind}: {op:?}");
            // The number of the delivery is part of the token, so the old one is not valid any more.
            for op in OPS {
                assert_eq!(consumer.settle(op, token), 0, "{kind}: {op:?}");
            }
            for token in later {
                assert_eq!(consumer.settle(AckOp::Ack, token), 1, "{kind}: {op:?}");
            }
            broker.wait(100);
            assert_eq!(broker.consumer().get(10), [], "{kind}: {op:?}");
        }
    }
}

/// As long as a consumer asks for more time, nobody else gets its message, up to a limit.
#[test]
fn a_consumer_can_work_on_a_message_for_longer() {
    for kind in KINDS {
        let broker = Broker::new(kind, 1);
        let mut consumer = broker.consumer();
        let token = consumer.get_only();
        for _ in 0..4 {
            broker.wait(24);
            assert_eq!(consumer.settle(AckOp::Progress, token), 1, "{kind}");
            assert_eq!(broker.consumer().get(10), [], "{kind}");
        }
        broker.wait(4);
        assert_eq!(consumer.settle(AckOp::Progress, token), 2, "{kind}");
        // Nobody else has asked for it since, so this is not too late.
        assert_eq!(consumer.settle(AckOp::Ack, token), 1, "{kind}");
        assert_eq!(broker.consumer().get(10), [], "{kind}");
    }
}

/// A consumer that lets as many messages expire as it may hold gets them again.
#[test]
fn a_consumer_gets_its_expired_messages_again() {
    for kind in KINDS {
        for verb in [FrameType::Flow, FrameType::Fetch] {
            let broker = Broker::new(kind, 3);
            let mut consumer = broker.consumer();
            let first = consumer.get_by(verb, 10);
            assert_eq!(first.len(), 2, "{kind}, {verb:?}: it may hold two");
            assert_eq!(consumer.get_by(verb, 10), [], "{kind}, {verb:?}");
            broker.wait(30);
            let second = consumer.get_by(verb, 10);
            let offsets = |tokens: &[Token]| tokens.iter().map(|t| t.0).collect::<Vec<_>>();
            assert_eq!(offsets(&second), offsets(&first), "{kind}, {verb:?}");
            assert_eq!(consumer.get_by(verb, 10), [], "{kind}, {verb:?}");
            for token in first {
                assert_eq!(consumer.settle(AckOp::Ack, token), 0, "{kind}, {verb:?}");
            }
            for token in second {
                assert_eq!(consumer.settle(AckOp::Ack, token), 1, "{kind}, {verb:?}");
            }
            assert_eq!(consumer.get_by(verb, 10).len(), 1, "{kind}, {verb:?}");
        }
    }
}

/// When others have got the messages of a consumer, it does not hold them any more. So it can get as many new ones.
#[test]
fn a_consumer_is_free_again_when_others_have_got_its_messages() {
    for kind in KINDS {
        for verb in [FrameType::Flow, FrameType::Fetch] {
            let broker = Broker::new(kind, 5);
            let (mut slow, mut other) = (broker.consumer(), broker.consumer());
            let first = slow.get_by(verb, 10);
            broker.wait(30);
            let offsets = |tokens: &[Token]| tokens.iter().map(|t| t.0).collect::<Vec<_>>();
            let again = other.get_by(verb, 10);
            assert_eq!(offsets(&again), offsets(&first), "{kind}, {verb:?}");
            let next = slow.get_by(verb, 10);
            assert_eq!(next.len(), 2, "{kind}, {verb:?}");
            assert!(next[0].0 > first[1].0, "{kind}, {verb:?}");
        }
    }
}

/// A consumer gets a message with its first request, although there are many before it that nobody gets any more. An
/// empty answer would mean that there is none.
#[test]
fn a_consumer_gets_a_message_behind_many_expired_ones() {
    let headers = encode_ttl_headers(Ttl::from_millis(1), b"");
    for kind in KINDS {
        for verb in [FrameType::Flow, FrameType::Fetch] {
            let broker = Broker::new(kind, 0);
            for _ in 0..1_000 {
                broker.publish_with(0, 1, &headers);
            }
            broker.publish(1, 1);
            broker.clock.set_unix_millis(1);
            let count = broker.consumer().get_by(verb, 1).len();
            assert_eq!(count, 1, "{kind}, {verb:?}");
        }
    }
}

/// A clock on which every look at it takes a second.
#[derive(Clone)]
struct SlowClock(Arc<ManualClock>);

impl Clock for SlowClock {
    fn now_unix_millis(&self) -> u64 {
        self.0.now_unix_millis()
    }

    fn now_monotonic_nanos(&self) -> u64 {
        self.0.advance_monotonic_nanos(1_000_000_000);
        self.0.now_monotonic_nanos()
    }
}

/// A slow broker with 45 expired messages, and then a good one. Each poll looks at 10 messages. An empty answer can be
/// held up for 20 seconds, to wait for new messages.
fn slow_engine() -> Engine<InMemoryFs, SlowClock> {
    let clock = SlowClock(Arc::new(ManualClock::new()));
    let config = EngineConfig {
        consume_longpoll_ms: 20_000,
        ..test_config()
    };
    let mut e = Engine::open(InMemoryFs::new(), clock.clone(), config).unwrap();
    let headers = encode_ttl_headers(Ttl::from_millis(1), b"");
    let headers = std::iter::repeat(&headers[..]).take(45).chain([&b""[..]]);
    for headers in headers {
        let message = Append {
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers,
            payload: b"",
        };
        e.produce(&message).unwrap();
    }
    clock.0.set_unix_millis(1);
    e
}

/// Messages that nobody gets cannot hold up an answer for more than a second, unless the client gives more or less time.
#[test]
fn an_answer_does_not_take_too_long() {
    let flow = frame(FrameType::Flow, &1u32.to_le_bytes());
    let fetch = |expires_ms| fetch_frame(1, 0, expires_ms, false);
    let requests = [
        (flow, 20),
        (fetch(0), 20),
        (fetch(2_500), 10),
        (fetch(100_000), 45),
    ];
    for (request, position) in requests {
        let e = DirectEngine::new(slow_engine());
        let mut session = Session::new();
        let mut out = Vec::new();
        let connect = frame(FrameType::Connect, b"");
        session.process(&e, &connect, &mut out).unwrap();
        for at in (position..45).step_by(position).chain([45]) {
            out.clear();
            session.process(&e, &request, &mut out).unwrap();
            let count = delivered_tokens(&out).len();
            assert_eq!(count, usize::from(at == 45), "{request:?}");
            let committed = e.engine_mut().committed_offset_in("");
            assert_eq!(committed.get(), at as u64, "{request:?}");
        }
    }
}

/// If an answer has taken long enough, the consumer gets the messages that have been found so far.
#[test]
fn an_answer_that_took_too_long_has_what_was_found() {
    let flow = frame(FrameType::Flow, &5u32.to_le_bytes());
    for request in [flow, fetch_frame(5, 0, 0, false)] {
        for takes_batches in [false, true] {
            let clock = SlowClock(Arc::new(ManualClock::new()));
            let config = EngineConfig {
                lease: LeaseConfig::from_millis(u64::MAX, u64::MAX),
                ..test_config()
            };
            let mut e = Engine::open(InMemoryFs::new(), clock, config).unwrap();
            for number in 0..6 {
                let message = Append {
                    timestamp_ms: 0,
                    flags: RecordFlags::EMPTY,
                    key: b"",
                    headers: b"",
                    payload: b"",
                };
                let subject = if number == 0 { "new" } else { "old" };
                e.produce_with_subject(&message, subject.as_bytes())
                    .unwrap();
            }
            // The unwanted messages are not next to each other, so each of them takes a poll.
            let tokens = [(); 6].map(|()| match e.poll_now().unwrap() {
                Poll::Message(delivery) => delivery.token,
                other => panic!("{other:?}"),
            });
            for (number, token) in tokens.iter().enumerate() {
                if [2, 4].contains(&number) {
                    assert_eq!(e.ack(token), AckResult::Acked);
                } else {
                    assert_eq!(e.nack(token, 0).unwrap(), NackResult::Requeued);
                }
            }
            e.set_subject_filter_in("", Some("new")).unwrap();

            let e = DirectEngine::new(e);
            let mut session = Session::new();
            let mut out = Vec::new();
            let connect = batch_connect_body(false, takes_batches);
            let connect = frame(FrameType::Connect, &connect);
            session.process(&e, &connect, &mut out).unwrap();
            assert_eq!(session.tierw_batchable(), takes_batches);
            out.clear();
            session.process(&e, &request, &mut out).unwrap();
            let offsets: Vec<_> = delivered_tokens(&out).iter().map(|t| t.0).collect();
            assert_eq!(offsets, [0], "{request:?}, {takes_batches}");
            assert_eq!(flow_end_count(&out), 1, "{request:?}, {takes_batches}");
            assert_eq!(e.engine_mut().counters().filtered, 2);
        }
    }
}

/// If a consumer gets an empty answer although there is more to look at, it gets that at once. The broker does not wait
/// for a new message.
#[test]
fn an_empty_answer_is_not_held_up_when_there_is_more_to_look_at() {
    let flow = frame(FrameType::Flow, &1u32.to_le_bytes());
    for request in [flow, fetch_frame(1, 0, 0, false)] {
        let bound = crate::actor::DEFAULT_CHANNEL_BOUND;
        let (handle, actor) = crate::actor::spawn_actor(slow_engine(), bound);
        let budget = handle.consume_longpoll_ms();
        let mut session = Session::new().with_consume_longpoll_ms(budget);
        let mut out = Vec::new();
        let connect = frame(FrameType::Connect, b"");
        session.process(&handle, &connect, &mut out).unwrap();
        for count in [0, 0, 1] {
            out.clear();
            let start = std::time::Instant::now();
            session.process(&handle, &request, &mut out).unwrap();
            let took = start.elapsed();
            assert!(took < Duration::from_secs(10), "{took:?}");
            assert_eq!(delivered_tokens(&out).len(), count);
        }
        drop(handle);
        actor.join().unwrap();
    }
}

/// Some consumers do not know the notices about messages that they do not get. So they need not ask again after one.
#[test]
fn a_consumer_only_asks_again_after_a_notice_that_it_knows() {
    let clients = [(false, false), (false, true), (true, false), (true, true)];
    for cause in ["filter", "compaction"] {
        for (knows_gaps, knows_filters) in clients {
            let is_told = knows_gaps && (knows_filters || cause == "compaction");
            for verb in [FrameType::Flow, FrameType::Fetch] {
                let case = format!("{cause}, {knows_gaps}, {knows_filters}, {verb:?}");
                let mut config = test_config();
                config.log.max_segment_bytes = 160;
                let broker = Broker::open("named", InMemoryFs::new(), config, 0);
                let mut consumer = broker.consumer();
                consumer.session.gap_marker_enabled = knows_gaps;
                consumer.session.subject_filter_enabled = knows_filters;
                if cause == "compaction" {
                    let compaction = CompactionConfig::enabled();
                    broker.e.engine_mut().set_compaction_config(compaction);
                }
                // They have the same key, and no subject.
                for number in 0..10 {
                    broker.publish(number, 1);
                }
                if cause == "filter" {
                    let mut e = broker.e.engine_mut();
                    e.set_subject_filter_in_stream("orders", "w", Some("new"))
                        .unwrap();
                    let message = Append {
                        timestamp_ms: 0,
                        flags: RecordFlags::EMPTY,
                        key: b"",
                        headers: b"",
                        payload: b"",
                    };
                    e.produce_in_stream_with_subject("orders", &message, b"new")
                        .unwrap();
                }
                let answer = consumer.ask(verb, 1);
                let is_notice = decode_all(&answer)[0].0 == FrameType::GapMarker;
                assert_eq!(is_notice, is_told, "{case}");
                let count = delivered_tokens(&answer).len();
                assert_eq!(count, usize::from(!is_told), "{case}");
                if is_told {
                    assert_eq!(consumer.get_by(verb, 1).len(), 1, "{case}");
                }
            }
        }
    }
}

/// A consumer can settle a message although its time is over, also after another request for messages, as long as
/// nobody has got it again.
#[test]
fn a_late_answer_counts_if_nobody_has_got_the_message_again() {
    for kind in KINDS {
        for op in OPS {
            let broker = Broker::new(kind, 3);
            let mut consumer = broker.consumer();
            let tokens = consumer.get(10);
            broker.wait(30);
            let again = consumer.get(1);
            assert_eq!(again.len(), 1, "{kind}: {op:?}");
            assert_eq!(again[0].0, tokens[0].0, "{kind}: {op:?}");
            assert_eq!(consumer.settle(op, tokens[0]), 0, "{kind}: {op:?}");
            assert_eq!(consumer.settle(op, tokens[1]), 1, "{kind}: {op:?}");

            // With more time for the second message, the consumer holds two. Otherwise, there is room for another one.
            let next = consumer.get(10);
            let second = tokens[1].0;
            match op {
                AckOp::Progress => assert_eq!(next, [], "{kind}"),
                AckOp::Nack => assert!(next.len() == 1 && next[0].0 == second, "{kind}"),
                _ => assert!(next.len() == 1 && next[0].0 > second, "{kind}: {op:?}"),
            }
        }
    }
}

/// A consumer that gives a message back seems to have too many (#552). So it may hold fewer from now on. If somebody else
/// has got the message in the meantime, its answer means nothing.
#[test]
fn a_consumer_that_gives_a_message_back_may_hold_fewer() {
    for kind in KINDS {
        let config = EngineConfig {
            consumer_credit: 1000,
            ..test_config()
        };
        let broker = Broker::open(kind, InMemoryFs::new(), config, 1);
        let mut consumer = broker.consumer();
        let first = consumer.get_only();
        for _ in 0..1000 {
            consumer.session.credit_keep_up();
        }
        let limit = |consumer: &Consumer<'_, _>| {
            let limit = consumer.session.credit_autotune.as_ref();
            limit.map(CreditAutotuner::window)
        };
        for op in [AckOp::Progress, AckOp::Nack] {
            assert_eq!(limit(&consumer), Some(1000), "{kind}");
            assert_eq!(consumer.settle(op, first), 1, "{kind}");
        }
        assert_eq!(limit(&consumer), Some(500), "{kind}");
        let second = consumer.get_only();
        broker.wait(30);
        broker.consumer().get_only();
        assert_eq!(consumer.settle(AckOp::Nack, second), 0, "{kind}");
        assert_eq!(limit(&consumer), Some(500), "{kind}");
    }
}

/// The first messages of two partitions have the same offset and the same generation.
#[test]
fn a_consumer_only_settles_messages_of_its_own_partition() {
    for op in OPS {
        let broker = Broker::new("partitioned", 0);
        for partition in 0..2 {
            broker.publish(0, partition);
        }
        let mut other = broker.consumer_of(0);
        let mut consumer = broker.consumer_of(1);
        let token = consumer.get_only();
        assert_eq!(other.get_only(), token);
        broker.wait(20);
        assert_eq!(consumer.settle(op, token), 1, "{op:?}");
        assert_eq!(broker.consumer_of(0).get(10), [], "{op:?}");
        broker.wait(20);
        // Only the consumer of partition 1 has asked for more time.
        assert_eq!(broker.consumer_of(0).get(10).len(), 1, "{op:?}");
        assert_eq!(other.settle(AckOp::Ack, token), 0, "{op:?}");
        let count = usize::from(op == AckOp::Nack);
        assert_eq!(broker.consumer_of(1).get(10).len(), count, "{op:?}");
    }
}

/// If there is no space for the copy of a rejected message, the consumer keeps it and can try again.
#[test]
fn a_message_that_cannot_be_rejected_stays_with_its_consumer() {
    for kind in ["default", "named", "shared", "named of a tenant"] {
        let config = EngineConfig {
            dead_letter_exchange: Some(DeadLetterExchange::new(["rejected"]).unwrap()),
            ..test_config()
        };
        let plenty = 1 << 20;
        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), plenty);
        let broker = Broker::open(kind, fs, config, 1);
        let mut consumer = broker.consumer();
        let token = consumer.get_only();
        disk.set_free(0);
        for _ in 0..2 {
            let (frame_type, body) = one_response(&consumer.send(&ack_frame(AckOp::Term, token)));
            assert_eq!(frame_type, FrameType::Err, "{kind}");
            let refusal = decode_err_body(&body);
            assert_eq!(refusal.code, Some(ServerErrorCode::AtCapacity), "{kind}");
        }
        assert_eq!(consumer.settle(AckOp::Progress, token), 1, "{kind}");
        disk.set_free(plenty);
        assert_eq!(consumer.settle(AckOp::Term, token), 1, "{kind}");
        assert_eq!(consumer.settle(AckOp::Term, token), 0, "{kind}");
        assert_eq!(broker.e.engine_mut().counters().dead_lettered, 1, "{kind}");
    }
}

/// After a failed sync, the log for rejected messages takes no more of them until a restart. So the connection ends.
#[test]
fn a_connection_ends_if_no_message_can_be_rejected_any_more() {
    for kind in ["default", "named", "shared", "named of a tenant"] {
        let config = EngineConfig {
            dead_letter_exchange: Some(DeadLetterExchange::new(["rejected"]).unwrap()),
            ..test_config()
        };
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let broker = Broker::open(kind, fs, config, 2);
        let mut consumer = broker.consumer();
        let tokens = consumer.get(10);
        assert_eq!(consumer.settle(AckOp::Term, tokens[0]), 1, "{kind}");
        control.set_fail_sync(true);
        let mut out = Vec::new();
        let request = ack_frame(AckOp::Term, tokens[1]);
        let ended = consumer.session.process(&broker.e, &request, &mut out);
        assert!(matches!(ended, Err(SessionError::EngineFatal(_))), "{kind}");
        let (frame_type, body) = one_response(&out);
        assert_eq!(frame_type, FrameType::Err, "{kind}");
        assert_eq!(body, b"fatal storage error", "{kind}");
    }
}

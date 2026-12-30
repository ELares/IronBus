// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for how a consumer gets its messages over a connection and what it can do with them. All of it is the same for
//! every kind of stream, also for those of a tenant.

use super::*;
use crate::engine::{
    decompose_priority_offset, AckResult, AppendOutcome, DedupRequest, NackResult,
};
use crate::obs::tests::logged;
use ironbus_core::backpressure::CreditAutotuner;
use ironbus_core::compress::{compress_payload, Codec, CompressConfig, CODEC_ID_LZ4};
use ironbus_core::partition::{partition_for_key, PartitionCount};
use ironbus_core::ttl::{encode_ttl_headers, Ttl};
use ironbus_proto::err::{decode_err_body, ServerErrorCode};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::dlq::DeadLetterExchange;
use ironbus_storage::fault::FaultFs;
use ironbus_storage::limited::LimitedFs;
use ironbus_storage::shared_wal::StorageMode;

/// The default stream, in which most messages have a number from their producer.
pub(super) const NUMBERED: &str = "default with numbers";

pub(super) const KINDS: [&str; 8] = [
    "default",
    NUMBERED,
    "named",
    "shared",
    "partitioned",
    "priority",
    "default of a tenant",
    "named of a tenant",
];
const OPS: [AckOp; 4] = [AckOp::Ack, AckOp::Nack, AckOp::Term, AckOp::Progress];
pub(super) const TOKEN: &[u8] = b"acme-token";

/// The offset and the generation of a delivered message.
pub(super) type Token = (u64, u64);
/// The offset, the flags and the payload of a delivered message.
pub(super) type Received = (u64, u8, Vec<u8>);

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
        let e = engine_with_stream(kind, fs, Arc::clone(&clock), config);
        let broker = Broker {
            kind,
            e: DirectEngine::new(e),
            clock,
            auth: auth(),
        };
        for number in 0..messages {
            broker.publish(number, 1);
        }
        broker
    }

    /// Publishes to this partition of a partitioned stream, or to this level of a priority stream.
    fn publish(&self, number: u8, partition: u32) {
        self.publish_with(number, partition, b"");
    }

    fn publish_with(&self, number: u8, partition: u32, headers: &[u8]) {
        self.publish_as(RecordFlags::EMPTY, partition, headers, &[number]);
    }

    /// A message that is said to be compressed, but that nobody can decompress.
    fn publish_unreadable(&self) {
        self.publish_as(RecordFlags::COMPRESSED, 1, b"", &unreadable_payload());
    }

    fn publish_as(&self, flags: RecordFlags, partition: u32, headers: &[u8], payload: &[u8]) {
        let message = Append {
            timestamp_ms: 0,
            flags,
            key: b"",
            headers,
            payload,
        };
        publish_to(&mut self.e.engine_mut(), self.kind, partition, &message);
    }

    fn consumer(&self) -> Consumer<'_, F> {
        self.consumer_of(1)
    }

    /// Partitioned streams have a consumer for each partition.
    fn consumer_of(&self, partition: u32) -> Consumer<'_, F> {
        let (session, connect) = new_session(self.kind, &self.auth);
        let broker = self;
        let mut consumer = Consumer { broker, session };
        consumer.send(&connect);
        if !self.kind.starts_with("default") {
            consumer.subscribe(partition);
        }
        consumer
    }

    fn wait(&self, nanos: u64) {
        self.clock.advance_monotonic_nanos(nanos);
    }
}

/// The login of a consumer that belongs to the tenant `acme`.
pub(super) fn auth() -> Arc<AuthConfig> {
    mt_auth(&[(TOKEN, &[Scope::Subscribe], "acme")], &[])
}

/// A broker with one stream of this kind.
pub(super) fn engine_with_stream<F: Filesystem + Clone, C: Clock + Clone>(
    kind: &str,
    fs: F,
    clock: C,
    config: EngineConfig,
) -> Engine<F, C> {
    let storage_mode = match kind {
        "shared" => StorageMode::SharedWal,
        _ => StorageMode::PerStreamLogs,
    };
    let config = EngineConfig {
        storage_mode,
        ..config
    };
    let mut e = Engine::open(fs, clock, config).unwrap();
    match kind {
        "default" | NUMBERED => {}
        "partitioned" => drop(e.declare_partitioned_stream("orders", 2).unwrap()),
        "priority" => drop(e.declare_priority_stream("orders", 2).unwrap()),
        "default of a tenant" => drop(e.declare_stream("acme").unwrap()),
        "named of a tenant" => drop(e.declare_stream("acme/orders").unwrap()),
        _ => drop(e.declare_stream("orders").unwrap()),
    }
    e
}

/// Publishes to this partition of a partitioned stream, or to this level of a priority stream. The message gets the key
/// for that.
pub(super) fn publish_to<F: Filesystem + Clone, C: Clock + Clone>(
    e: &mut Engine<F, C>,
    kind: &str,
    partition: u32,
    message: &Append<'_>,
) {
    let message = &Append {
        key: &key_for(partition, 0),
        ..*message
    };
    publish_as_it_is(e, kind, partition, message);
}

/// One of the keys whose messages go to this partition.
pub(super) fn key_for(partition: u32, number: usize) -> [u8; 4] {
    let partitions = PartitionCount::new(2).unwrap();
    let keys = (0..u32::MAX).map(u32::to_le_bytes);
    let mut keys = keys.filter(|key| partition_for_key(key, partitions).get() == partition);
    keys.nth(number).unwrap()
}

/// Whether a message of the stream [`NUMBERED`] has a number.
pub(super) fn has_number(offset: u64) -> bool {
    offset % 3 != 1
}

/// Publishes a message with the key that it has. `level` is for priority streams.
pub(super) fn publish_as_it_is<F: Filesystem + Clone, C: Clock + Clone>(
    e: &mut Engine<F, C>,
    kind: &str,
    level: u32,
    message: &Append<'_>,
) {
    let published = match kind {
        "default" => e.produce(message),
        NUMBERED => {
            let offset = e.flushed_offset().get();
            let identity = DedupRequest {
                producer_id: PRODUCER,
                // With a new epoch, a producer can begin with any number.
                epoch: offset,
                msg_id: b"",
                seq: Some(7),
                after: None,
            };
            let identity = has_number(offset).then_some(identity);
            let stored = e.append_no_sync_dedup(message, identity).unwrap();
            assert_eq!(stored, AppendOutcome::Appended(Offset::new(offset)));
            e.commit_batch().map(|()| Offset::new(offset))
        }
        "default of a tenant" => e.produce_in_stream("acme", message),
        "named of a tenant" => e.produce_in_stream("acme/orders", message),
        _ => {
            let level = u8::try_from(level).unwrap();
            e.produce_in_stream_prioritized("orders", message, level)
        }
    };
    published.unwrap();
}

/// A connection for a consumer of such a stream, and the first thing that it has to send.
pub(super) fn new_session(kind: &str, auth: &Arc<AuthConfig>) -> (Session, Vec<u8>) {
    if kind.ends_with("of a tenant") {
        let auth = Arc::clone(auth);
        let session = Session::with_member_id_and_auth(next_member_id(), auth, None);
        (session, mt_connect(TOKEN, true))
    } else {
        (Session::new(), streams_connect_frame())
    }
}

/// Subscribes to the stream, or to this partition of it, in the group `w`.
pub(super) fn subscribe_frame(kind: &str, partition: u32) -> Vec<u8> {
    let sub = ironbus_proto::message::SubToBody {
        stream_id: b"orders",
        group: b"w",
        partition: (kind == "partitioned").then_some(partition),
        ..ironbus_proto::message::SubToBody::default()
    };
    let mut body = Vec::new();
    ironbus_proto::message::encode_sub_to(&sub, &mut body).unwrap();
    frame(FrameType::SubTo, &body)
}

/// A broker takes a compressed message without a look at the compressed bytes.
pub(super) fn unreadable_payload() -> Vec<u8> {
    raw_descriptor(CODEC_ID_LZ4, 0, 100, b"not compressed")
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

pub(super) fn ack_frame(op: AckOp, (offset, generation): Token) -> Vec<u8> {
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

/// There are two ways to ask for messages.
pub(super) fn request(verb: FrameType, count: u32) -> Vec<u8> {
    match verb {
        FrameType::Flow => frame(FrameType::Flow, &count.to_le_bytes()),
        _ => fetch_frame(count, 0, 0, true),
    }
}

struct Consumer<'a, F: Filesystem> {
    broker: &'a Broker<F>,
    session: Session,
}

impl<F: Filesystem + Clone + 'static> Consumer<'_, F> {
    fn send(&mut self, requests: &[u8]) -> Vec<u8> {
        answers(&mut self.session, &self.broker.e, requests)
    }

    /// Subscribes to the stream, or to this partition of it.
    fn subscribe(&mut self, partition: u32) {
        let kind = self.broker.kind;
        let reply = self.send(&subscribe_frame(kind, partition));
        assert_eq!(one_response(&reply).0, FrameType::Ok, "{kind}");
    }

    /// How many messages the consumer is working on.
    fn in_flight(&self) -> u32 {
        held(&self.session, &self.broker.e).messages
    }

    /// Asks for up to so many messages.
    fn get(&mut self, count: u32) -> Vec<Token> {
        self.get_by(FrameType::Flow, count)
    }

    fn get_by(&mut self, verb: FrameType, count: u32) -> Vec<Token> {
        delivered_tokens(&self.ask(verb, count))
    }

    fn ask(&mut self, verb: FrameType, count: u32) -> Vec<u8> {
        let answer = self.send(&request(verb, count));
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

    /// How many messages the consumer may hold at the moment. `None` if it has not asked for any yet.
    fn window(&self) -> Option<u32> {
        let limit = self.session.credit_autotune.as_ref();
        limit.map(CreditAutotuner::window)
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
            second.leave_group(&e).unwrap();
            assert_eq!(is_in_the_way(&mut first), [false, false], "{group}");
        }
    }
    let mut single = connect_and_sub(&e, MemberId::new(3), b"single");
    assert_eq!(is_in_the_way(&mut single), [false, true]);

    // A subscription by subject is like any other.
    let mut guest = connect_streams_and_sub_to(&e, MemberId::new(4), b"orders", b"workers");
    guest.subject_filter_enabled = true;
    e.engine_mut().bind_subject("", "a.*").unwrap();
    let mut answer = Vec::new();
    let subscribe = subsub_frame(b"a.*", b"single", 1);
    guest.process(&e, &subscribe, &mut answer).unwrap();
    assert_eq!(err_code(&answer), Some(ServerErrorCode::BroadcastGroupBusy));
    assert_eq!(
        (guest.stream(), guest.subscription()),
        ("orders", "workers")
    );
    single.leave_group(&e).unwrap();
    answer.clear();
    guest.process(&e, &subscribe, &mut answer).unwrap();
    assert_eq!(one_response(&answer).0, FrameType::Ok);
    assert_eq!((guest.stream(), guest.subscription()), ("", "single"));
    assert_eq!(is_in_the_way(&mut guest), [false, true]);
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
            let is_held = consumer.in_flight() == 1;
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

/// For a short message, the trip to the thread of the engine takes longer than all the rest. So one trip is for many messages.
#[test]
fn a_consumer_gets_many_messages_with_few_trips_to_the_engine() {
    for kind in KINDS {
        for verb in [FrameType::Flow, FrameType::Fetch] {
            let [for_one, for_many] = [1, 60].map(|messages| {
                let config = EngineConfig {
                    consumer_credit: 60,
                    max_in_flight: 60,
                    ..test_config()
                };
                let broker = Broker::open(kind, InMemoryFs::new(), config, messages);
                let mut consumer = broker.consumer();
                let before = broker.e.trips();
                let count = consumer.get_by(verb, messages.into()).len();
                assert_eq!(count, usize::from(messages), "{kind}, {verb:?}");
                broker.e.trips() - before
            });
            assert!(for_many <= for_one + 2, "{kind}, {verb:?}: {for_many}");
        }
    }
}

/// The same goes for what a consumer does with its messages. It does not matter whether it sends that one by one or at once,
/// with or without other requests in between.
#[test]
fn a_consumer_settles_many_messages_with_few_trips_to_the_engine() {
    for kind in KINDS {
        let [one_by_one, at_once] = [false, true].map(|is_at_once| {
            let config = EngineConfig {
                consumer_credit: 60,
                max_in_flight: 60,
                ..test_config()
            };
            let broker = Broker::open(kind, InMemoryFs::new(), config, 50);
            let mut consumer = broker.consumer();
            let tokens = consumer.get(60);
            assert_eq!(tokens.len(), 50, "{kind}");
            let ops = OPS.into_iter().cycle();
            let acks = ops.zip(&tokens).map(|(op, token)| ack_frame(op, *token));
            let mut requests: Vec<Vec<u8>> = acks.collect();
            requests.push(ack_frame(AckOp::Ack, tokens[0]));
            requests.insert(40, ack_frame(AckOp::Ack, (999, 1)));
            requests.insert(30, frame(FrameType::Ping, b""));
            requests.insert(20, frame(FrameType::Ack, b"no ack"));
            if is_at_once {
                requests = vec![requests.concat()];
            }
            let before = broker.e.trips();
            let sent = requests.iter().map(|request| consumer.send(request));
            let answers = sent.collect::<Vec<_>>().concat();
            let trips = broker.e.trips() - before;
            assert_eq!(trips, if is_at_once { 3 } else { 52 }, "{kind}");
            broker.wait(test_config().lease.visibility_nanos);
            (answers, consumer.window(), consumer.get(60))
        });
        assert_eq!(one_by_one, at_once, "{kind}");
        assert_eq!(decode_all(&at_once.0).len(), 54, "{kind}");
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
            e.set_subject_filter_in_stream("", "", Some("new")).unwrap();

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

/// A consumer has an empty answer at once if it could not get a new message anyway: because it holds as many as it may,
/// because it asks for none, or because there are more to look at. It cannot confirm anything before it has the answer.
#[test]
fn a_consumer_does_not_wait_for_messages_that_it_cannot_get() {
    let readable = (RecordFlags::EMPTY, b"1".to_vec());
    let unreadable = (RecordFlags::COMPRESSED, unreadable_payload());
    let (one_message, one_byte) = ((1, 0), (64, 1));
    // With the messages of the log, and what the consumer asks for and gets each time.
    let cases = [
        (one_message, [&readable, &readable], [(5, 1), (5, 0)]),
        (one_byte, [&readable, &readable], [(5, 1), (5, 0)]),
        ((64, 0), [&readable, &readable], [(0, 0), (5, 2)]),
        ((64, 0), [&unreadable, &readable], [(1, 0), (1, 1)]),
        ((64, 0), [&unreadable, &readable], [(5, 1), (0, 0)]),
    ];
    for (case, ((credit, credit_bytes), messages, requests)) in cases.into_iter().enumerate() {
        for verb in [FrameType::Flow, FrameType::Fetch] {
            let config = EngineConfig {
                consumer_credit: credit,
                consumer_credit_bytes: credit_bytes,
                consume_longpoll_ms: 20_000,
                ..test_config()
            };
            let mut e = Engine::open(InMemoryFs::new(), ManualClock::new(), config).unwrap();
            for (flags, payload) in messages {
                let message = Append {
                    timestamp_ms: 0,
                    flags: *flags,
                    key: b"",
                    headers: b"",
                    payload,
                };
                e.produce(&message).unwrap();
            }
            let bound = crate::actor::DEFAULT_CHANNEL_BOUND;
            let (handle, actor) = crate::actor::spawn_actor(e, bound);
            let mut session = longpoll_consumer(&handle);
            for (wanted, expected) in requests {
                let request = match verb {
                    FrameType::Flow => frame(FrameType::Flow, &u32::to_le_bytes(wanted)),
                    _ => fetch_frame(wanted, 0, 0, false),
                };
                let mut out = Vec::new();
                let start = std::time::Instant::now();
                session.process(&handle, &request, &mut out).unwrap();
                let took = start.elapsed();
                assert!(took < Duration::from_secs(10), "{case}, {verb:?}: {took:?}");
                assert_eq!(flow_end_count(&out), expected, "{case}, {verb:?}");
                let count = delivered_tokens(&out).len();
                assert_eq!(count, expected as usize, "{case}, {verb:?}");
            }
            drop(session);
            drop(handle);
            actor.join().unwrap();
        }
    }
}

/// The messages of an answer, and the size of each batch among them.
pub(super) fn messages_and_batches(answer: &[u8]) -> (Vec<Received>, Vec<usize>) {
    let (mut messages, mut batches) = (Vec::new(), Vec::new());
    for (frame_type, body) in decode_all(answer) {
        match frame_type {
            FrameType::DeliverBatch => {
                let batch = decode_batch_records(&body);
                batches.push(batch.len());
                let batch = batch.into_iter();
                messages.extend(
                    batch.map(|(offset, _, flags, _, _, _, payload)| (offset, flags, payload)),
                );
            }
            FrameType::Deliver => {
                let message = decode_deliver(&body).unwrap();
                messages.push((message.offset, message.flags, message.payload.to_vec()));
            }
            _ => assert_eq!(frame_type, FrameType::FlowEnd),
        }
    }
    assert_eq!(flow_end_count(answer) as usize, messages.len());
    (messages, batches)
}

/// The byte limit of a Fetch is for its answer. What the consumer has got before does not count, but it does for the limit
/// of the connection.
#[test]
fn a_consumer_can_limit_the_bytes_of_an_answer() {
    for kind in KINDS {
        for credit_bytes in [0, 11] {
            let config = EngineConfig {
                consumer_credit_bytes: credit_bytes,
                ..test_config()
            };
            let broker = Broker::open(kind, InMemoryFs::new(), config, 6);
            let mut consumer = broker.consumer();
            // Each message has 5 bytes, with its key. The last one of an answer can go over the limit.
            let expected = if credit_bytes == 0 {
                [1, 1, 2, 2]
            } else {
                [1, 1, 1, 0]
            };
            for (max_bytes, count) in [1, 5, 6, 0].into_iter().zip(expected) {
                let answer = consumer.send(&fetch_frame(10, max_bytes, 0, true));
                let case = format!("{kind}, {credit_bytes}, {max_bytes}");
                assert_eq!(delivered_tokens(&answer).len(), count, "{case}");
            }
        }
    }
}

/// A message that the broker decompresses for a consumer counts with the size that the consumer gets.
#[test]
fn a_decompressed_message_counts_with_its_full_size() {
    let payload = lz4_compressible_payload();
    let compressed = compress_payload(&payload, &CompressConfig::default()).unwrap();
    for kind in KINDS {
        for verb in [FrameType::Flow, FrameType::Fetch] {
            for takes_batches in [false, true] {
                for reads_compressed in [false, true] {
                    let config = EngineConfig {
                        consumer_credit_bytes: 20_000,
                        ..test_config()
                    };
                    let broker = Broker::open(kind, InMemoryFs::new(), config, 0);
                    let headers = [b'h'; 2_000];
                    for _ in 0..8 {
                        broker.publish_as(compressed.flag(), 1, &headers, &compressed.stored);
                    }
                    let mut consumer = broker.consumer();
                    consumer.session.deliver_batch_enabled = takes_batches;
                    consumer.session.compressed_delivery_enabled = reads_compressed;
                    let got = [(); 2].map(|()| {
                        let (messages, _) = messages_and_batches(&consumer.ask(verb, 10));
                        messages.len()
                    });
                    // Each message has 10 kB, or 2 kB as it is stored. The last one of an answer can go over the limit.
                    let expected = if reads_compressed { [8, 0] } else { [2, 2] };
                    let case = format!("{kind}, {verb:?}, {takes_batches}, {reads_compressed}");
                    assert_eq!(got, expected, "{case}");
                }
            }
        }
    }
}

/// A message that the broker cannot decompress for a consumer does not hold up those after it. The consumer does not hold
/// it, and somebody else can get it later.
#[test]
fn a_message_that_a_consumer_cannot_read_does_not_hold_up_others() {
    for kind in KINDS {
        for verb in [FrameType::Flow, FrameType::Fetch] {
            for takes_batches in [false, true] {
                let case = format!("{kind}, {verb:?}, {takes_batches}");
                let broker = Broker::open(kind, InMemoryFs::new(), test_config(), 1);
                broker.publish_unreadable();
                broker.publish(2, 1);
                broker.publish(3, 1);
                let mut consumer = broker.consumer();
                consumer.session.deliver_batch_enabled = takes_batches;
                let (messages, batches) = messages_and_batches(&consumer.ask(verb, 10));
                let payloads: Vec<_> = messages.iter().map(|m| &m.2[..]).collect();
                assert_eq!(payloads, [[0], [2], [3]], "{case}");
                let is_batched = takes_batches && ["default", NUMBERED].contains(&kind);
                assert_eq!(batches, vec![2; usize::from(is_batched)], "{case}");
                assert_eq!(consumer.in_flight(), 3, "{case}");
                assert_eq!(consumer.get_by(verb, 10), [], "{case}");

                broker.wait(30);
                let mut other = broker.consumer();
                other.session.compressed_delivery_enabled = true;
                let (messages, _) = messages_and_batches(&other.ask(verb, 10));
                assert_eq!(messages.len(), 4, "{case}");
                assert_eq!(messages[1].2, unreadable_payload(), "{case}");
            }
        }
    }
}

/// A batch has the messages as they are stored. A consumer that cannot read compressed ones gets each of those on its
/// own, and decompressed.
#[test]
fn a_consumer_only_gets_compressed_messages_that_it_can_read() {
    let long = lz4_compressible_payload();
    let payloads = [&b"1"[..], b"2", &long, b"4", b"5", b"6"];
    for verb in [FrameType::Flow, FrameType::Fetch] {
        for reads_compressed in [false, true] {
            let case = format!("{verb:?}, {reads_compressed}");
            let mut config = EngineConfig {
                compression: Codec::Lz4,
                ..test_config()
            };
            // A batch has only messages of one segment. The first one ends with the fifth message.
            config.log.max_segment_bytes = 390;
            let broker = Broker::open("default", InMemoryFs::new(), config, 0);
            for payload in payloads {
                broker.publish_as(RecordFlags::EMPTY, 1, b"", payload);
            }
            let mut consumer = broker.consumer();
            consumer.session.deliver_batch_enabled = true;
            consumer.session.compressed_delivery_enabled = reads_compressed;
            let (messages, batches) = messages_and_batches(&consumer.ask(verb, 10));
            let expected: &[usize] = if reads_compressed { &[5] } else { &[2, 2] };
            assert_eq!(batches, expected, "{case}");
            assert_eq!(messages.len(), 6, "{case}");
            assert_eq!(consumer.in_flight(), 6, "{case}");
            for (number, (offset, flags, payload)) in messages.into_iter().enumerate() {
                assert_eq!(offset, number as u64, "{case}");
                let is_compressed = flags & RecordFlags::COMPRESSED.bits() != 0;
                assert_eq!(is_compressed, reads_compressed && number == 2, "{case}");
                if !is_compressed {
                    assert!(payload == payloads[number], "{case}: message {number}");
                }
            }
        }
    }
}

/// A broker that gets a message right after a consumer has looked for one for the first time.
struct LateMessage {
    broker: crate::actor::EngineHandle<InMemoryFs, ManualClock>,
    is_there: std::cell::Cell<bool>,
}

impl EngineAccess<InMemoryFs, ManualClock> for LateMessage {
    fn produce(&self, append: OwnedAppend) -> Result<ProduceOutcome, ActorGone> {
        self.broker.produce(append)
    }

    fn with<R, J>(&self, job: J) -> Result<R, ActorGone>
    where
        R: Send + 'static,
        J: FnOnce(&mut Engine<InMemoryFs, ManualClock>) -> R + Send + 'static,
    {
        let result = self.broker.with(job)?;
        if !self.is_there.get() && self.broker.with(|e| e.has_been_read("w"))? {
            self.is_there.set(true);
            self.produce(longpoll_append(b"late"))?;
        }
        Ok(result)
    }

    fn now_monotonic_nanos(&self) -> u64 {
        self.broker.now_monotonic_nanos()
    }

    fn consumer_credit_caps(&self) -> (u32, u64) {
        self.broker.consumer_credit_caps()
    }
}

/// If there is no message, a consumer can wait for the next one. It also gets one that comes just before it begins to wait.
#[test]
fn a_consumer_decides_whether_it_waits_for_a_message() {
    let flow = frame(FrameType::Flow, &1u32.to_le_bytes());
    let requests = [
        (flow, 1),
        (fetch_frame(1, 0, 0, false), 1),
        (fetch_frame(1, 0, 15_000, false), 1),
        (fetch_frame(1, 0, 0, true), 0),
        (fetch_frame(1, 0, 15_000, true), 0),
    ];
    for (request, expected) in requests {
        let (broker, actor) = longpoll_rig(20_000);
        let mut session = longpoll_consumer(&broker);
        let mut out = Vec::new();
        let subscribe = frame(FrameType::Sub, b"w");
        session.process(&broker, &subscribe, &mut out).unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        out.clear();
        let is_there = std::cell::Cell::new(false);
        let late = LateMessage { broker, is_there };
        let start = std::time::Instant::now();
        session.process(&late, &request, &mut out).unwrap();
        let took = start.elapsed();
        assert!(took < Duration::from_secs(10), "{request:?}: {took:?}");
        assert!(late.is_there.get());
        assert_eq!(flow_end_count(&out), expected, "{request:?}");
        drop(late);
        actor.join().unwrap();
    }
}

/// A Fetch with a time limit has what was found by then, not everything that there is.
#[test]
fn a_fetch_with_a_time_limit_ends_in_time() {
    let clock = SlowClock(Arc::new(ManualClock::new()));
    let config = EngineConfig {
        lease: LeaseConfig::from_millis(u64::MAX, u64::MAX),
        ..test_config()
    };
    let mut e = Engine::open(InMemoryFs::new(), clock.clone(), config).unwrap();
    for _ in 0..10 {
        let message = Append {
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload: b"",
        };
        e.produce(&message).unwrap();
    }
    let e = DirectEngine::new(e);
    let mut session = Session::new();
    let mut out = Vec::new();
    let connect = frame(FrameType::Connect, b"");
    session.process(&e, &connect, &mut out).unwrap();
    for (limit_s, is_all) in [(10, false), (1000, true)] {
        out.clear();
        let start = clock.0.now_monotonic_nanos();
        let request = fetch_frame(10, 0, limit_s * 1_000, false);
        session.process(&e, &request, &mut out).unwrap();
        let count = flow_end_count(&out);
        assert!(count > 0, "{limit_s} s: {count}");
        let held = held(&session, &e).messages;
        assert_eq!(held == 10, is_all, "{limit_s} s: {count}");
        // It can take a little longer, because it is not cut off in the middle of a message.
        let took = clock.0.now_monotonic_nanos() - start;
        assert!(took < (limit_s + 10) * 1_000_000_000, "{limit_s} s: {took}");
    }
}

/// An answer says how many messages it has, also if there are more than the consumer wants.
#[test]
fn an_answer_says_how_many_messages_it_has() {
    for kind in KINDS {
        for verb in [FrameType::Flow, FrameType::Fetch] {
            for takes_batches in [false, true] {
                let broker = Broker::open(kind, InMemoryFs::new(), test_config(), 6);
                let mut consumer = broker.consumer();
                consumer.session.deliver_batch_enabled = takes_batches;
                for (wanted, expected) in [(1, 1), (3, 3), (10, 2)] {
                    // This compares the messages with the number in the answer.
                    let (messages, _) = messages_and_batches(&consumer.ask(verb, wanted));
                    let case = format!("{kind}, {verb:?}, {takes_batches}, {wanted}");
                    assert_eq!(messages.len(), expected, "{case}");
                }
            }
        }
    }
}

/// If a message cannot be read, the consumer gets those before it. It gets an error if there are none: a client that gets
/// one does not look at the rest of the answer.
#[test]
fn an_answer_ends_when_a_message_cannot_be_read() {
    for kind in KINDS {
        for verb in [FrameType::Flow, FrameType::Fetch] {
            for takes_batches in [false, true] {
                let mut seen = [0; 4];
                for read in 1..100 {
                    let case = format!("{kind}, {verb:?}, {takes_batches}, {read}");
                    let (fs, control) = FaultFs::new(InMemoryFs::new());
                    let broker = Broker::open(kind, fs, test_config(), 3);
                    let mut consumer = broker.consumer();
                    consumer.session.deliver_batch_enabled = takes_batches;
                    control.fail_read_on(read);
                    let mut answer = Vec::new();
                    let events = logged(|| answer = consumer.send(&request(verb, 10)));
                    let is_logged = |event: &String| event.contains("reading messages failed");
                    let is_logged = events.iter().any(is_logged);
                    let mut frames = decode_all(&answer);
                    let is_through = control.is_failure_pending();
                    control.fail_read_on(0);
                    let last = frames.pop().unwrap();
                    let messages = frames.iter().map(|(ty, body)| match ty {
                        FrameType::Deliver => 1,
                        FrameType::DeliverBatch => decode_batch_records(body).len(),
                        _ => panic!("{case}: {ty:?}"),
                    });
                    let got: usize = messages.sum();
                    let expected = if got > 0 {
                        let count = u32::try_from(got).unwrap();
                        (FrameType::FlowEnd, count.to_le_bytes().to_vec())
                    } else {
                        (FrameType::Err, b"fetch failed".to_vec())
                    };
                    assert_eq!(last, expected, "{case}");
                    assert_eq!(is_logged, got < 3, "{case}: {events:?}");
                    assert!(got == 3 || !is_through, "{case}");
                    // It got each message that it holds, and it can go on with the next request.
                    assert_eq!(got, consumer.in_flight() as usize, "{case}");
                    let rest = messages_and_batches(&consumer.ask(verb, 10)).0;
                    assert_eq!(got + rest.len(), 3, "{case}");
                    if is_through {
                        break;
                    }
                    seen[got] += 1;
                }
                let is_seen = seen[..3].iter().all(|count| *count > 0);
                assert!(is_seen, "{kind}, {verb:?}, {takes_batches}: {seen:?}");
            }
        }
    }
}

/// Messages can be deleted while a consumer holds them. Once it knows, they take none of its places any more.
#[test]
fn a_consumer_does_not_hold_messages_that_were_deleted() {
    for kind in KINDS {
        for verb in [FrameType::Flow, FrameType::Fetch] {
            let mut config = EngineConfig {
                disk_full_policy: DiskFullPolicy::DropOldest,
                ..test_config()
            };
            // A segment has two messages, and the stream has room for three segments.
            config.log.max_segment_bytes = 160;
            config.log.max_total_bytes = 300;
            let broker = Broker::open(kind, InMemoryFs::new(), config, 2);
            let mut consumer = broker.consumer();
            assert_eq!(consumer.get_by(verb, 10).len(), 2, "{kind}, {verb:?}");
            for number in 2..12 {
                broker.publish(number, 1);
            }
            let frames = decode_all(&consumer.ask(verb, 1));
            assert_eq!(frames[0].0, FrameType::Truncated, "{kind}, {verb:?}");
            assert_eq!(consumer.in_flight(), 0, "{kind}, {verb:?}");
            assert!(!consumer.get_by(verb, 10).is_empty(), "{kind}, {verb:?}");
        }
    }
}

/// A consumer may hold more messages at a time if it asks for at least as many as it has room for, and gets them.
#[test]
fn the_window_grows_with_each_answer_that_fills_it() {
    for verb in [FrameType::Flow, FrameType::Fetch] {
        let config = EngineConfig {
            consumer_credit: 1_000,
            max_in_flight: 1_000,
            ..test_config()
        };
        let broker = Broker::open("default", InMemoryFs::new(), config, 10);
        let mut consumer = broker.consumer();
        // It wants more than there is.
        assert_eq!(consumer.get_by(verb, 100).len(), 10, "{verb:?}");
        assert_eq!(consumer.window(), Some(64), "{verb:?}");
        for number in 10..200 {
            broker.publish(number, 1);
        }
        // What it asks for, what it gets, and how many it may hold after that.
        let requests = [(1, 1, 64), (53, 53, 128), (100, 64, 192)];
        let mut last = (0, 0);
        for (wanted, expected, window) in requests {
            let got = consumer.get_by(verb, wanted);
            assert_eq!(got.len(), expected, "{verb:?}, {wanted}");
            assert_eq!(consumer.window(), Some(window), "{verb:?}, {wanted}");
            last = got[0];
        }
        // It gives one back, so it may hold fewer than it does. Then it gets nothing.
        assert_eq!(consumer.settle(AckOp::Nack, last), 1, "{verb:?}");
        assert_eq!(consumer.in_flight(), 127, "{verb:?}");
        for wanted in [0, 10] {
            assert_eq!(consumer.window(), Some(96), "{verb:?}, {wanted}");
            assert_eq!(consumer.get_by(verb, wanted), [], "{verb:?}, {wanted}");
        }
        assert_eq!(consumer.window(), Some(96), "{verb:?}");
    }
}

/// The operator can limit how many messages a consumer gets at a time (#69). The limit falls if a consumer already holds
/// that many and wants more than the limit again.
#[test]
fn a_consumer_that_does_not_keep_up_gets_fewer_messages_at_a_time() {
    for kind in KINDS {
        for verb in [FrameType::Flow, FrameType::Fetch] {
            let config = EngineConfig {
                egress_limit: 16,
                max_in_flight: 100,
                ..test_config()
            };
            let broker = Broker::open(kind, InMemoryFs::new(), config, 100);
            let mut consumer = broker.consumer();
            // What it asks for, what it gets, and the limit after that.
            let requests = [(20, 16, 16), (20, 16, 8), (1, 1, 8), (8, 8, 8), (9, 8, 4)];
            for (at, (wanted, expected, limit)) in requests.into_iter().enumerate() {
                let count = consumer.get_by(verb, wanted).len();
                assert_eq!(count, expected, "{kind}, {verb:?}, {at}");
                let found = broker.e.engine_mut().egress_limit();
                assert_eq!(found, limit, "{kind}, {verb:?}, {at}");
            }
        }
    }
}

/// A group gives up on a message once its copy is stored. If nothing can be stored any more, its consumers still get the
/// other messages.
#[test]
fn a_consumer_goes_on_if_its_group_cannot_give_up_on_a_message() {
    for kind in KINDS {
        for verb in [FrameType::Flow, FrameType::Fetch] {
            let config = EngineConfig {
                delivery: DeliveryConfig::new(1, false, vec![]).unwrap(),
                ..test_config()
            };
            let (fs, control) = FaultFs::new(InMemoryFs::new());
            let broker = Broker::open(kind, fs, config, 4);
            let mut consumer = broker.consumer();
            assert_eq!(consumer.get_by(verb, 2).len(), 2, "{kind}, {verb:?}");
            broker.wait(30);
            let frames = decode_all(&consumer.ask(verb, 1));
            assert_eq!(frames[0].0, FrameType::DeadLetter, "{kind}, {verb:?}");
            control.set_fail_sync(true);
            // Now the second one cannot be given up.
            let got: Vec<Token> = (0..4).flat_map(|_| consumer.get_by(verb, 1)).collect();
            assert_eq!(got.len(), 2, "{kind}, {verb:?}: {got:?}");
            for token in got {
                assert_eq!(consumer.settle(AckOp::Ack, token), 1, "{kind}, {verb:?}");
            }
        }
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
        for op in [AckOp::Progress, AckOp::Nack] {
            assert_eq!(consumer.window(), Some(1000), "{kind}");
            assert_eq!(consumer.settle(op, first), 1, "{kind}");
        }
        assert_eq!(consumer.window(), Some(500), "{kind}");
        let second = consumer.get_only();
        broker.wait(30);
        broker.consumer().get_only();
        assert_eq!(consumer.settle(AckOp::Nack, second), 0, "{kind}");
        assert_eq!(consumer.window(), Some(500), "{kind}");
    }
}

/// A consumer can hold two messages here. One whose time was over does not count, also not while the broker puts off its
/// redelivery because there are too many (#402). It can still be confirmed.
#[test]
fn a_message_that_comes_again_later_takes_no_place() {
    for kind in KINDS {
        let config = EngineConfig {
            consumer_credit: 2,
            retry_budget_ratio_per_million: 1,
            retry_budget_window_ms: 1,
            ..test_config()
        };
        let broker = Broker::open(kind, InMemoryFs::new(), config, 2);
        let mut consumer = broker.consumer();
        let late = consumer.get(2);
        assert_eq!(late.len(), 2, "{kind}");
        broker.wait(30);
        for _ in 0..1000 {
            broker.e.engine_mut().retry_budget_record_shed();
        }
        for number in 2..5 {
            broker.publish(number, 1);
            let token = consumer.get_only();
            assert_eq!(consumer.settle(AckOp::Ack, token), 1, "{kind}");
        }
        let retries = broker.e.engine_mut().backpressure_snapshot().retry_shed;
        assert_eq!(retries, 2, "{kind}: both are put off");
        for token in late {
            assert_eq!(consumer.settle(AckOp::Ack, token), 1, "{kind}");
        }
    }
}

/// Only the connection that got a message can settle it (#175), although others can find out its offset and its generation.
#[test]
fn a_consumer_cannot_settle_the_message_of_another() {
    for kind in KINDS {
        for op in OPS {
            let broker = Broker::new(kind, 1);
            let (mut consumer, mut other) = (broker.consumer(), broker.consumer());
            let token = consumer.get_only();
            assert_eq!(other.settle(op, token), 0, "{kind}: {op:?}");
            broker.wait(30);
            // Its time is over, but nobody has got it since.
            assert_eq!(other.settle(op, token), 0, "{kind}: {op:?}");
            assert_eq!(consumer.settle(op, token), 1, "{kind}: {op:?}");
        }
    }
}

/// Whoever chooses the id of a session takes a small one. So the others get large ones.
#[test]
fn a_session_gets_an_id_that_no_other_has() {
    let [first, second] = [Session::new(), Session::default()].map(|s| s.member_id.0.get());
    assert_ne!(first, second);
    assert!(first.min(second) >= 1 << 63);
}

/// A consumer that subscribes to the same group again still holds what it got before.
#[test]
fn a_consumer_keeps_its_messages_when_it_subscribes_again() {
    for kind in KINDS.into_iter().filter(|k| !k.starts_with("default")) {
        let broker = Broker::new(kind, 3);
        let mut consumer = broker.consumer();
        let got = consumer.get(10);
        assert_eq!(got.len(), 2, "{kind}: it can hold two");
        consumer.subscribe(1);
        assert_eq!(consumer.get(10), [], "{kind}");
        for token in got {
            assert_eq!(consumer.settle(AckOp::Ack, token), 1, "{kind}");
        }
        assert_eq!(consumer.get(10).len(), 1, "{kind}");
    }
}

/// Each level of a priority stream is a log of its own. If messages of one are deleted, a consumer still holds those of
/// the others.
#[test]
fn a_consumer_keeps_the_messages_of_the_other_levels() {
    for deleted in 0..2 {
        let mut config = EngineConfig {
            disk_full_policy: DiskFullPolicy::DropOldest,
            ..test_config()
        };
        // A segment has two messages, and each level has room for three segments.
        config.log.max_segment_bytes = 160;
        config.log.max_total_bytes = 300;
        let broker = Broker::open("priority", InMemoryFs::new(), config, 0);
        broker.publish(0, 0);
        broker.publish(1, 1);
        let mut consumer = broker.consumer();
        let got = consumer.get(10);
        assert_eq!(got.len(), 2);
        for number in 2..12 {
            broker.publish(number, deleted);
        }
        let frames = decode_all(&consumer.ask(FrameType::Flow, 1));
        assert_eq!(frames[0].0, FrameType::Truncated, "{deleted}");
        assert_eq!(consumer.in_flight(), 1, "{deleted}");
        for token in got {
            let (level, _) = decompose_priority_offset(token.0);
            let is_there = u8::from(level != deleted);
            assert_eq!(consumer.settle(AckOp::Ack, token), is_there, "{deleted}");
        }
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
    for kind in KINDS {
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

/// After a failed sync, the log for rejected messages takes no more of them until a restart. The consumer hears that, and can do
/// something else with the message.
#[test]
fn a_consumer_hears_that_no_message_can_be_rejected_any_more() {
    for kind in KINDS {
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
        for _ in 0..2 {
            let reply = consumer.send(&ack_frame(AckOp::Term, tokens[1]));
            let (frame_type, body) = one_response(&reply);
            assert_eq!(frame_type, FrameType::Err, "{kind}");
            let refusal = decode_err_body(&body);
            assert_eq!(refusal.code, Some(ServerErrorCode::Storage), "{kind}");
            let why = "dead letters are not available until the broker is restarted";
            assert!(refusal.message.starts_with(why), "{kind}: {refusal:?}");
        }
        assert_eq!(consumer.settle(AckOp::Ack, tokens[1]), 1, "{kind}");
    }
}

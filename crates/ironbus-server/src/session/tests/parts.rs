// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for long answers. The broker sends them in parts, and a client gets the same as if they came in one go.

use super::consumer::{
    ack_frame, engine_with_stream, key_for, new_session, publish_as_it_is, subscribe_frame,
    unreadable_payload, KINDS, NUMBERED, TOKEN,
};
use super::*;
use crate::registry::tests::most_bytes;
use ironbus_core::compress::{compress_payload, CompressConfig, CODEC_ID_LZ4};
use ironbus_core::ttl::{encode_ttl_headers, Ttl};
use ironbus_proto::message::{decode_truncated, encode_stream_fetch, StreamFetchBody};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::fault::FaultFs;
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::sim::SplitMix64;
use proptest::prelude::*;

const IN_ONE_GO: Portions = Portions {
    pass: usize::MAX,
    part: usize::MAX,
};

/// Two messages like [`SHORT`] fill a part, and two or three of them end a pass.
const SMALL: Portions = Portions {
    pass: 200,
    part: 250,
};

const SHORT: Message = Message {
    form: Form::Plain,
    size: 50,
    key: 0,
    level: 0,
    ttl_ms: 0,
    is_damaged: false,
};

const EVERYTHING: Request = Request::Next {
    count: 100,
    max_bytes: 0,
};

/// The kinds of streams that can be streamed.
const STREAMED: [&str; 5] = [
    "default",
    NUMBERED,
    "named",
    "default of a tenant",
    "named of a tenant",
];

/// A broker with one stream, and a consumer for it.
#[allow(clippy::struct_excessive_bools)] // They have nothing to do with each other.
#[derive(Clone, Copy, Debug)]
struct Setting {
    kind: &'static str,
    is_streaming: bool,
    takes_batches: bool,
    reads_compressed: bool,
    is_compacted: bool,
    max_segment_bytes: u64,
    /// So many bytes the consumer can hold. 0 is no limit.
    budget: u64,
}

#[derive(Clone, Copy, Debug)]
enum Form {
    Plain,
    Compressed,
    /// It is compressed, but that made it longer. The broker does not do that, but a client can.
    Longer,
    /// It is said to be compressed, but nobody can decompress it.
    Unreadable,
}

#[derive(Clone, Copy, Debug)]
struct Message {
    form: Form,
    size: usize,
    key: usize,
    /// Priority streams have two of them.
    level: u32,
    /// It expires after so many milliseconds. 0 is never.
    ttl_ms: u64,
    is_damaged: bool,
}

/// What a consumer can ask for.
#[derive(Clone, Copy, Debug)]
enum Request {
    /// Messages. A streaming consumer goes on with those after its last answer.
    Next {
        count: u32,
        max_bytes: u64,
    },
    /// For groups, this is a Fetch. A streaming consumer reads from this message on.
    Other {
        start: u64,
        count: u32,
        max_bytes: u64,
    },
    /// Only for streaming consumers: messages of this time.
    Span {
        first: u64,
        last: u64,
    },
    /// Only for groups: settles one of the messages that it has got.
    Settle(usize, AckOp),
    Ping,
}

#[derive(Clone, Debug)]
enum Step {
    Publish(Vec<Message>),
    /// The client sends all of these at once.
    Send(Vec<Request>),
    /// The time for the messages in flight goes on.
    Wait(u64),
    /// Messages get older.
    Age(u64),
}

/// What a client takes from an answer.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Got {
    Message {
        offset: u64,
        flags: u8,
        timestamp_ms: u64,
        key: Vec<u8>,
        headers: Vec<u8>,
        payload: Vec<u8>,
    },
    End,
    /// Every other frame.
    Other(FrameType, Vec<u8>),
}

/// A broker and its client.
struct Rig<F: Filesystem> {
    setting: Setting,
    disk: InMemoryFs,
    clock: Arc<ManualClock>,
    e: DirectEngine<F, Arc<ManualClock>>,
    session: Session,
    published: usize,
    /// Each frame has at most this many bytes, also if there is no message in it.
    longest: usize,
    /// The last message that was damaged, if nobody has read anything since.
    fresh_damage: Option<usize>,
    /// The same if somebody has.
    old_damage: Option<usize>,
    /// The offset and the generation of each message that the client has got.
    tokens: Vec<(u64, u64)>,
    /// Where a streaming consumer goes on.
    next: u64,
}

/// Every kind of consumer for each kind of stream. There is one large segment, and no limit for the bytes that a consumer
/// can hold.
fn ways() -> Vec<Setting> {
    let mut ways = Vec::new();
    for kind in KINDS {
        for bits in 0..8 {
            ways.push(Setting {
                kind,
                is_streaming: bits & 1 > 0,
                takes_batches: bits & 2 > 0,
                reads_compressed: bits & 4 > 0,
                is_compacted: false,
                max_segment_bytes: 1 << 20,
                budget: 0,
            });
        }
    }
    ways.retain(|way| !way.is_streaming || STREAMED.contains(&way.kind));
    ways
}

/// Those for streaming consumers of messages whose size in the log is known here. A number would add to it.
fn streamed_ways() -> impl Iterator<Item = Setting> {
    let ways = ways().into_iter();
    ways.filter(|way| way.is_streaming && way.kind != NUMBERED)
}

impl Message {
    /// Its flags and its payload. No other message has the same.
    fn content(self, number: usize) -> (RecordFlags, Vec<u8>) {
        let mut random = SplitMix64::new(number as u64);
        let mut payload = random.next_u64().to_le_bytes().to_vec();
        let bytes = std::iter::repeat_with(|| random.next_u64().to_le_bytes()).flatten();
        match self.form {
            Form::Plain => {
                payload.extend(bytes.take(self.size));
                (RecordFlags::EMPTY, payload)
            }
            Form::Longer => {
                payload.extend(bytes.take(self.size + 7));
                // This is lz4 for: `15 + size` bytes come as they are.
                let mut stream = vec![0xf0];
                stream.extend(vec![255; self.size / 255]);
                stream.push(u8::try_from(self.size % 255).unwrap());
                stream.extend(&payload);
                let len = u32::try_from(payload.len()).unwrap();
                let stored = raw_descriptor(CODEC_ID_LZ4, 0, len, &stream);
                (RecordFlags::COMPRESSED, stored)
            }
            Form::Compressed => {
                payload.resize(500 + 5 * self.size, 7);
                let compressed = compress_payload(&payload, &CompressConfig::default()).unwrap();
                assert!(compressed.compressed);
                (compressed.flag(), compressed.stored)
            }
            Form::Unreadable => {
                let mut stored = unreadable_payload();
                stored.extend(payload);
                (RecordFlags::COMPRESSED, stored)
            }
        }
    }
}

impl Rig<InMemoryFs> {
    fn new(setting: Setting, portions: Portions) -> Self {
        let disk = InMemoryFs::new();
        Rig::open(setting, portions, &disk, disk.clone())
    }
}

impl<F: Filesystem + Clone + 'static> Rig<F> {
    /// `fs` stores everything on `disk`.
    fn open(setting: Setting, portions: Portions, disk: &InMemoryFs, fs: F) -> Self {
        let mut config = EngineConfig {
            consumer_credit_bytes: setting.budget,
            max_in_flight: 40,
            ..test_config()
        };
        config.log.max_segment_bytes = setting.max_segment_bytes;
        let clock = Arc::new(ManualClock::new());
        let mut engine = engine_with_stream(setting.kind, fs, Arc::clone(&clock), config);
        if setting.is_compacted {
            engine.set_compaction_config(CompactionConfig::enabled());
        }
        let scopes = &[Scope::Subscribe, Scope::Publish];
        let auth = mt_auth(&[(TOKEN, scopes, "acme")], &[]);
        let (session, connect) = new_session(setting.kind, &auth);
        let mut rig = Rig {
            setting,
            disk: disk.clone(),
            clock,
            e: DirectEngine::new(engine),
            session,
            published: 0,
            longest: 100,
            fresh_damage: None,
            old_damage: None,
            tokens: Vec::new(),
            next: 0,
        };
        answers(&mut rig.session, &rig.e, &connect);
        rig.session.portions = portions;
        rig.session.deliver_batch_enabled = setting.takes_batches;
        rig.session.compressed_delivery_enabled = setting.reads_compressed;
        if setting.is_streaming {
            rig.session.streaming_enabled = true;
            rig.session.default_tier = ConsumeTier::Streaming;
        }
        let subscribe = if setting.kind.starts_with("default") {
            frame(FrameType::Sub, b"w")
        } else {
            subscribe_frame(setting.kind, 1)
        };
        let reply = answers(&mut rig.session, &rig.e, &subscribe);
        assert_eq!(one_response(&reply).0, FrameType::Ok, "{setting:?}");
        rig
    }

    fn publish(&mut self, message: Message) {
        let (flags, payload) = message.content(self.published);
        let len = match message.form {
            Form::Compressed => 500 + 5 * message.size,
            _ => payload.len(),
        };
        self.longest = self.longest.max(len + 100);
        let mut headers = b"hd".to_vec();
        if message.ttl_ms > 0 {
            headers = encode_ttl_headers(Ttl::from_millis(message.ttl_ms), &headers);
        }
        let stored = Append {
            timestamp_ms: self.published as u64 * 10,
            flags,
            key: &key_for(1, message.key),
            headers: &headers,
            payload: &payload,
        };
        let mut engine = self.e.engine_mut();
        publish_as_it_is(&mut engine, self.setting.kind, message.level, &stored);
        // The log finds damage when somebody reads there, which can be earlier if messages are read in parts. This decides
        // whether a compaction leaves out the segment, and whether the client is told about this message together with a
        // damaged one before it.
        let follows_old_damage = self.old_damage.is_some_and(|old| old + 1 == self.published);
        if message.is_damaged && !self.setting.is_compacted && !follows_old_damage {
            assert!(damage(&self.disk, &payload), "it is on the disk");
            self.fresh_damage = Some(self.published);
        }
        self.published += 1;
    }

    /// The bytes of a request.
    fn encode(&self, request: Request) -> Vec<u8> {
        if !self.setting.is_streaming {
            return match request {
                Request::Next { count, .. } => super::consumer::request(FrameType::Flow, count),
                Request::Other {
                    count, max_bytes, ..
                } => fetch_frame(count, max_bytes, 0, false),
                Request::Settle(number, op) if !self.tokens.is_empty() => {
                    ack_frame(op, self.tokens[number % self.tokens.len()])
                }
                _ => frame(FrameType::Ping, b""),
            };
        }
        let mut fetch = StreamFetchBody {
            max_records: 100,
            ..Default::default()
        };
        match request {
            Request::Next { count, max_bytes } => {
                fetch.start_offset = self.next;
                (fetch.max_records, fetch.max_bytes) = (count, max_bytes);
            }
            Request::Other {
                start,
                count,
                max_bytes,
            } => {
                fetch.start_offset = start % (self.published as u64 + 1);
                (fetch.max_records, fetch.max_bytes) = (count, max_bytes);
            }
            Request::Span { first, last } => {
                fetch.start_time_ms = Some(first * 10);
                fetch.end_time_ms = Some(last * 10);
            }
            _ => return frame(FrameType::Ping, b""),
        }
        let mut body = Vec::new();
        encode_stream_fetch(&fetch, &mut body);
        frame(FrameType::StreamFetch, &body)
    }

    /// Sends these requests at once, and returns what the client takes from the answers.
    fn send(&mut self, requests: &[Request]) -> Vec<Got> {
        let answers = self.answers(requests);
        self.take(&answers)
    }

    /// Sends these requests at once, and returns the answers.
    fn answers(&mut self, requests: &[Request]) -> Vec<u8> {
        self.old_damage = self.fresh_damage.take().or(self.old_damage);
        let sent: Vec<_> = requests.iter().flat_map(|r| self.encode(*r)).collect();
        let passes = passes(&mut self.session, &self.e, &sent);
        self.check_lengths(&passes);
        passes.into_iter().flat_map(|pass| pass.frames).collect()
    }

    /// Sends a request that is answered with one frame.
    fn send_frame(&mut self, request: &[u8]) -> (FrameType, Vec<u8>) {
        one_response(&answers(&mut self.session, &self.e, request))
    }

    /// No pass has much more to send than it should.
    fn check_lengths(&self, passes: &[Pass]) {
        let Portions { pass, part } = self.session.portions;
        let most = pass.saturating_add(part).saturating_add(self.longest);
        let most = most.saturating_mul(2);
        for pass in passes {
            assert!(pass.frames.len() < most, "{} bytes", pass.frames.len());
        }
    }

    /// Goes through the answers like a client. It cannot use what comes after a damaged message in a batch.
    fn take(&mut self, answers: &[u8]) -> Vec<Got> {
        let (mut taken, mut count, mut is_cut) = (Vec::new(), 0u32, false);
        for (frame_type, body) in decode_all(answers) {
            match frame_type {
                FrameType::FlowEnd => {
                    let end = ironbus_proto::message::decode_flow_end(&body).unwrap();
                    assert!(is_cut || end.delivered == count, "{count}: {end:?}");
                    (count, is_cut) = (0, false);
                    taken.push(Got::End);
                }
                FrameType::Err => {
                    assert_eq!(
                        count, 0,
                        "a client does not look at messages before an error"
                    );
                    is_cut = false;
                    taken.push(Got::Other(frame_type, body));
                }
                _ if is_cut => {}
                FrameType::Deliver => {
                    count += 1;
                    let one = decode_deliver(&body).unwrap();
                    self.tokens.push((one.offset, one.generation));
                    self.next = one.offset + 1;
                    taken.push(Got::Message {
                        offset: one.offset,
                        flags: one.flags,
                        timestamp_ms: one.timestamp_ms,
                        key: one.key.to_vec(),
                        headers: one.headers.to_vec(),
                        payload: one.payload.to_vec(),
                    });
                }
                FrameType::DeliverBatch => {
                    let (header, mut rest) =
                        ironbus_proto::message::decode_deliver_batch(&body).unwrap();
                    let mut offset = header.first_offset;
                    while !rest.is_empty() {
                        let Ok((record, len)) = ironbus_core::codec::decode(rest) else {
                            is_cut = true;
                            break;
                        };
                        count += 1;
                        self.tokens.push((offset, header.generation));
                        self.next = offset + 1;
                        taken.push(Got::Message {
                            offset,
                            flags: record.flags.bits(),
                            timestamp_ms: record.timestamp_ms,
                            key: record.key.to_vec(),
                            headers: record.headers.to_vec(),
                            payload: record.payload.to_vec(),
                        });
                        (offset, rest) = (offset + 1, &rest[len..]);
                    }
                }
                _ => {
                    if frame_type == FrameType::Truncated {
                        self.next = decode_truncated(&body).unwrap().earliest_retained;
                    }
                    taken.push(Got::Other(frame_type, body));
                }
            }
        }
        taken
    }
}

fn offsets(got: &[Got]) -> Vec<u64> {
    let offset = |got: &Got| match got {
        Got::Message { offset, .. } => Some(*offset),
        _ => None,
    };
    got.iter().filter_map(offset).collect()
}

/// Changes a byte in this payload, wherever it is on the disk.
fn damage(dir: &InMemoryFs, payload: &[u8]) -> bool {
    for name in dir.list().unwrap() {
        if !name.starts_with("seg-") {
            continue;
        }
        let file = dir.open(&name).unwrap();
        let bytes = file.snapshot();
        let mut places = bytes.windows(payload.len());
        if let Some(place) = places.position(|found| found == payload) {
            let changed = [payload[0] ^ 1];
            file.write_all_at(&changed, place as u64).unwrap();
            return true;
        }
    }
    let mut dirs = dir.list_subdirs().unwrap().into_iter();
    dirs.any(|name| damage(&dir.subdir(&name).unwrap(), payload))
}

fn settings() -> impl Strategy<Value = Setting> {
    // Only the default stream has batches for groups, so it comes more often.
    let for_groups = prop_oneof![
        prop::sample::select(vec!["default", NUMBERED]),
        prop::sample::select(KINDS.to_vec()),
    ];
    let for_streaming = prop::sample::select(STREAMED.to_vec());
    let kinds = prop_oneof![
        for_groups.prop_map(|kind| (kind, false)),
        for_streaming.prop_map(|kind| (kind, true)),
    ];
    let sizes = (
        prop::sample::select(vec![160, 1_000, 1 << 20]),
        prop::sample::select(vec![0, 0, 700, 5_000]),
    );
    let flags = (any::<bool>(), any::<bool>(), any::<bool>());
    (kinds, sizes, flags).prop_map(|((kind, is_streaming), sizes, flags)| Setting {
        kind,
        is_streaming,
        takes_batches: flags.0,
        reads_compressed: flags.1,
        is_compacted: flags.2,
        max_segment_bytes: sizes.0,
        budget: sizes.1,
    })
}

fn message() -> impl Strategy<Value = Message> {
    let form = prop_oneof![
        6 => Just(Form::Plain),
        2 => Just(Form::Compressed),
        1 => Just(Form::Longer),
        1 => Just(Form::Unreadable),
    ];
    let ttl_ms = prop::sample::select(vec![0, 0, 0, 0, 5]);
    let is_damaged = prop::sample::select(vec![false, false, false, false, false, false, true]);
    let size = prop_oneof![0..50usize, 0..400usize];
    (form, size, 0..3usize, 0..2u32, ttl_ms, is_damaged).prop_map(
        |(form, size, key, level, ttl_ms, is_damaged)| Message {
            form,
            size,
            key,
            level,
            ttl_ms,
            is_damaged,
        },
    )
}

fn requests() -> impl Strategy<Value = Request> {
    let count = || prop::sample::select(vec![0u32, 1, 2, 3, 10, 100, 100, 100]);
    let max_bytes = || prop_oneof![Just(0u64), 1..3_000u64];
    let op = prop::sample::select(vec![
        AckOp::Ack,
        AckOp::Ack,
        AckOp::Nack,
        AckOp::Term,
        AckOp::Progress,
    ]);
    prop_oneof![
        5 => (count(), max_bytes()).prop_map(|(count, max_bytes)| Request::Next { count, max_bytes }),
        3 => (any::<u64>(), count(), max_bytes()).prop_map(|(start, count, max_bytes)| {
            Request::Other { start, count, max_bytes }
        }),
        1 => (0..50u64, 0..50u64).prop_map(|(first, last)| Request::Span { first, last }),
        4 => (any::<usize>(), op).prop_map(|(number, op)| Request::Settle(number, op)),
        1 => Just(Request::Ping),
    ]
}

fn steps() -> impl Strategy<Value = Vec<Step>> {
    let step = prop_oneof![
        4 => prop::collection::vec(message(), 1..12).prop_map(Step::Publish),
        8 => prop::collection::vec(requests(), 1..5).prop_map(Step::Send),
        3 => (1..60u64).prop_map(Step::Wait),
        1 => (1..10u64).prop_map(Step::Age),
    ];
    prop::collection::vec(step, 1..30)
}

proptest! {
    /// Whatever a client asks for, it gets the same messages, notices and errors in the same order as if each answer came in
    /// one go. And the broker never has much more to send at a time than it should.
    #[test]
    fn an_answer_in_parts_is_the_same_as_in_one_go(
        setting in settings(),
        pass in 1..1_000usize,
        part in 1..1_500usize,
        steps in steps(),
    ) {
        let rigs = [Portions { pass, part }, IN_ONE_GO].map(|p| Rig::new(setting, p));
        check_the_same(rigs, &steps, |in_parts, in_one_go| {
            let [in_parts, in_one_go] = [in_parts, in_one_go].map(|(rig, answers)| rig.take(&answers));
            prop_assert_eq!(in_parts, in_one_go);
            Ok(())
        })?;
    }

    /// Nobody can tell from a message whether its producer has given it a number. The answers are the same to the byte if all
    /// messages are in one segment. Otherwise, those with numbers fill their segments earlier, so batches can end elsewhere.
    #[test]
    fn a_message_does_not_show_its_number(setting in settings(), mut steps in steps()) {
        let kinds = ["default", NUMBERED];
        // The bytes of an answer to a streaming consumer are counted as they are in the log. And what a compaction leaves
        // depends on the segments.
        let budget = if setting.is_streaming { 0 } else { setting.budget };
        let is_compacted = false;
        let setting = Setting { is_compacted, budget, ..setting };
        let is_one_segment = setting.max_segment_bytes == 1 << 20;
        // A damaged message in a batch is as it is on the disk.
        let mut is_same = is_one_segment;
        for step in &mut steps {
            match step {
                Step::Publish(messages) => for message in messages {
                    // There is a notice for each segment that has lost something.
                    message.is_damaged &= is_one_segment;
                    is_same &= !message.is_damaged;
                },
                Step::Send(requests) if setting.is_streaming => {
                    for request in requests {
                        if let Request::Next { max_bytes, .. } | Request::Other { max_bytes, .. } = request {
                            *max_bytes = 0;
                        }
                    }
                }
                _ => {}
            }
        }
        let rigs = kinds.map(|kind| Rig::new(Setting { kind, ..setting }, IN_ONE_GO));
        check_the_same(rigs, &steps, |without, with| {
            prop_assert!(!is_same || without.1 == with.1);
            let [without, with] = [without, with].map(|(rig, answers)| rig.take(&answers));
            prop_assert_eq!(without, with);
            Ok(())
        })?;
    }
}

/// The two rigs do the same. `check` compares their answers to the same requests.
fn check_the_same(
    mut rigs: [Rig<InMemoryFs>; 2],
    steps: &[Step],
    check: impl Fn(Answered<'_>, Answered<'_>) -> Result<(), TestCaseError>,
) -> Result<(), TestCaseError> {
    let end = [Step::Send(vec![EVERYTHING; 3])];
    for step in steps.iter().chain(&end) {
        match step {
            Step::Publish(messages) => {
                for rig in &mut rigs {
                    messages.iter().copied().for_each(|m| rig.publish(m));
                }
            }
            Step::Send(requests) => {
                let [first, second] = rigs.each_mut().map(|rig| {
                    let answers = rig.answers(requests);
                    (rig, answers)
                });
                check(first, second)?;
            }
            Step::Wait(nanos) => rigs.iter().for_each(|rig| {
                rig.clock.advance_monotonic_nanos(*nanos);
            }),
            Step::Age(ms) => rigs.iter().for_each(|rig| {
                let now = rig.clock.now_unix_millis();
                rig.clock.set_unix_millis(now + ms);
            }),
        }
    }
    let [first, second] = rigs.map(|rig| rig.e.engine_mut().counters());
    prop_assert_eq!(first.acks, second.acks);
    prop_assert_eq!(first.dead_lettered, second.dead_lettered);
    prop_assert_eq!(first.expired, second.expired);
    Ok(())
}

/// A rig, and its answers to some requests.
type Answered<'a> = (&'a mut Rig<InMemoryFs>, Vec<u8>);

/// The limit for the bytes of an answer is about messages as they are stored, with their numbers. What is left of it after a part has to be
/// about the same. Here, two of the messages are much longer for the client than on the disk, so they end a part earlier than the disk
/// would. With segments of 600 bytes, that also happens between messages that follow a batch.
#[test]
fn all_parts_of_an_answer_together_keep_to_its_limit() {
    let way = |takes_batches, max_segment_bytes| Setting {
        kind: NUMBERED,
        is_streaming: true,
        takes_batches,
        reads_compressed: false,
        is_compacted: false,
        max_segment_bytes,
        budget: 4_000,
    };
    let portions = Portions {
        pass: 1,
        part: 1_000,
    };
    let number = Message { size: 0, ..SHORT };
    let long = Message {
        form: Form::Compressed,
        ..number
    };
    for (takes_batches, max_segment_bytes) in [
        (false, 1 << 20),
        (false, 1_000),
        (true, 1 << 20),
        (true, 1_000),
        (true, 600),
    ] {
        for at in 0..30 {
            let setting = way(takes_batches, max_segment_bytes);
            let is_long = |n| n == at || n == at + 1;
            let [in_parts, in_one_go] = [portions, IN_ONE_GO].map(|portions| {
                let mut rig = Rig::new(setting, portions);
                (0..80).for_each(|n| rig.publish(if is_long(n) { long } else { number }));
                offsets(&rig.send(&[EVERYTHING]))
            });
            // It is this limit that ends the answer.
            assert!(in_one_go.len() > 30 && in_one_go.len() < 80);
            assert_eq!(in_parts, in_one_go, "{setting:?}, {at}");
        }
    }
}

/// What a consumer can hold is about what it gets, so the numbers of messages do not count there. These are much longer for the consumer
/// than on the disk, so the limit for stored messages is never the one that ends the answer.
#[test]
fn numbers_do_not_count_for_what_a_consumer_can_hold() {
    let message = Message {
        form: Form::Compressed,
        size: 0,
        ..SHORT
    };
    for takes_batches in [false, true] {
        for budget in (1_000..4_000).step_by(20) {
            let [without, with] = ["default", NUMBERED].map(|kind| {
                let setting = Setting {
                    kind,
                    is_streaming: true,
                    takes_batches,
                    reads_compressed: false,
                    is_compacted: false,
                    max_segment_bytes: 1 << 20,
                    budget,
                };
                let mut rig = Rig::new(setting, IN_ONE_GO);
                (0..10).for_each(|_| rig.publish(message));
                offsets(&rig.send(&[EVERYTHING]))
            });
            assert!((1..8).contains(&with.len()), "{with:?}");
            assert_eq!(without, with, "{takes_batches}, {budget}");
        }
    }
}

/// The broker needs memory for a part of an answer, and not for all of it.
#[test]
fn a_long_answer_takes_little_memory() {
    let portions = Portions {
        pass: 16 * 1024,
        part: 64 * 1024,
    };
    for way in ways() {
        // Each message has 25 kB, also if it takes less on the disk.
        for (form, size) in [(Form::Plain, 25_000), (Form::Compressed, 4_900)] {
            let mut rig = Rig::new(way, portions);
            let message = Message {
                form,
                size,
                ..SHORT
            };
            (0..40).for_each(|_| rig.publish(message));
            let request = rig.encode(EVERYTHING);
            let mut sent = 0;
            let most = most_bytes(|| {
                each_pass(&mut rig.session, &rig.e, &request, |_, pass| {
                    sent += pass.frames.len();
                });
            });
            let is_short = matches!(form, Form::Compressed) && way.reads_compressed;
            assert_eq!(sent > 1_000_000, !is_short, "{way:?}, {form:?}: {sent}");
            assert!(most < 300_000, "{way:?}, {form:?}: {most} bytes");
        }
    }
}

/// A short message is read together with its neighbours, which can be 8 KiB. The broker does not keep that for each message
/// of an answer.
#[test]
fn many_short_messages_take_little_memory() {
    for way in ways() {
        let mut rig = Rig::new(way, Portions::default());
        (0..40).for_each(|_| rig.publish(SHORT));
        let request = rig.encode(EVERYTHING);
        let mut got = Vec::new();
        let most = most_bytes(|| got = passes(&mut rig.session, &rig.e, &request));
        assert_eq!(got.len(), 1, "{way:?}");
        assert!(most < 50_000, "{way:?}: {most} bytes");
    }
}

/// A long answer can take its time on a slow connection. When the client has got all of it, it still has time for each of
/// the messages. Those for which there would be too little come with the next answer.
#[test]
fn a_long_answer_ends_in_time() {
    for way in ways().into_iter().filter(|way| !way.is_streaming) {
        // How long each part is on its way. The client has 30 ns for a message.
        for nanos in [0, 2, 4, 7, 14, 15, 40] {
            let case = format!("{way:?}, {nanos}");
            let mut rig = Rig::new(way, SMALL);
            (0..30).for_each(|_| rig.publish(SHORT));
            let (mut got, mut answers) = (0, 0);
            while got < 30 {
                let took = check_slow_answer(&mut rig, nanos, &case);
                answers += 1;
                got += rig.tokens.len() as u64;
                // It goes on as long as there is enough time, which is half of the 30 ns.
                let is_over = took >= 15 && took - nanos < 15;
                assert!(got == 30 || is_over, "{case}: {took}");
                for token in std::mem::take(&mut rig.tokens) {
                    let reply = rig.send_frame(&ack_frame(AckOp::Ack, token));
                    assert_eq!(reply, (FrameType::AckStatus, vec![1]), "{case}, {token:?}");
                }
            }
            assert_eq!(answers == 1, nanos == 0, "{case}");
            assert_eq!(rig.e.engine_mut().counters().redelivered, 0, "{case}");
        }
    }
}

/// Asks for everything, and lets this much time go by after each part. Returns how long the client had to wait for the last
/// one.
fn check_slow_answer(rig: &mut Rig<InMemoryFs>, nanos: u64, case: &str) -> u64 {
    let request = rig.encode(EVERYTHING);
    let (e, clock) = (&rig.e, &rig.clock);
    let (began, mut last) = (clock.now_monotonic_nanos(), 0);
    let (mut frames, mut looks) = (Vec::new(), Vec::new());
    each_pass(&mut rig.session, e, &request, |session, pass| {
        let mut types = decode_all(&pass.frames).into_iter().map(|frame| frame.0);
        looks.push((
            pass.committed_progress,
            types.any(|ty| ty == FrameType::FlowEnd),
        ));
        frames.extend(pass.frames);
        if nanos == 0 {
            // The client only holds what it has got, and what comes with the next part.
            let sent = decode_all(&frames).into_iter().map(|(ty, body)| match ty {
                FrameType::Deliver => 1,
                FrameType::DeliverBatch => decode_batch_records(&body).len(),
                _ => 0,
            });
            let waiting = held(session, e).messages as usize - sent.sum::<usize>();
            let most = if session.tierw_batchable() { 2 } else { 0 };
            assert!(waiting <= most, "{case}: {waiting}");
        }
        last = clock.now_monotonic_nanos() - began;
        clock.advance_monotonic_nanos(nanos);
    });
    // The server looks after the answer if the position of the group has to be saved, and not after each part.
    let is_after_the_answer = looks.iter().all(|(looks, is_end)| looks == is_end);
    assert!(is_after_the_answer, "{case}: {looks:?}");
    let got = offsets(&rig.take(&frames));
    assert!(!got.is_empty(), "{case}");
    assert!(got.windows(2).all(|two| two[0] < two[1]), "{case}: {got:?}");
    last
}

/// A client can also say how long an answer may take. The answer ends with the first of the two limits.
#[test]
fn a_long_answer_ends_when_the_client_wants_it_to() {
    // The time for a message and the limit of the client in milliseconds, and how many messages are on time.
    for (lease_ms, limit_ms, expected) in [
        (100, 0, 5),
        (100, 30, 3),
        (100, 80, 5),
        (1000, 80, 8),
        (1000, 0, 10),
    ] {
        let clock = Arc::new(ManualClock::new());
        let config = EngineConfig {
            lease: LeaseConfig::from_millis(lease_ms, lease_ms),
            ..test_config()
        };
        let engine = Engine::open(InMemoryFs::new(), Arc::clone(&clock), config).unwrap();
        let e = DirectEngine::new(engine);
        (0..10).for_each(|_| produce(&e, b"message"));
        let mut session = connected_session(&e);
        // Each message is sent alone, and is on its way for 10 ms.
        session.portions.pass = 1;
        let request = fetch_frame(10, 0, limit_ms, false);
        let mut answer = Vec::new();
        each_pass(&mut session, &e, &request, |_, pass| {
            answer.extend(pass.frames);
            clock.advance_millis(10);
        });
        let case = format!("{lease_ms} ms, {limit_ms} ms");
        assert_eq!(flow_end_count(&answer), expected, "{case}");
        assert_eq!(
            delivered_offsets(&answer).len(),
            expected as usize,
            "{case}"
        );
    }
}

/// A client may not expect anything else in the middle of an answer. What the broker has to tell a producer comes after it.
#[test]
fn nothing_else_comes_in_the_middle_of_an_answer() {
    use ironbus_proto::message::{encode_txn_listen, TxnListenBody};
    // Only the default stream can tell a producer that its message is confirmed.
    for way in ways().into_iter().filter(|way| way.kind == "default") {
        let mut rig = Rig::new(way, SMALL);
        let level = AckLevel::ServerAndClientAck;
        let offset = pub_at_level(&mut rig.session, &rig.e, level, b"to be confirmed");
        assert_eq!(offset, Some(0));
        let mut body = Vec::new();
        encode_txn_listen(&TxnListenBody { group: b"svc" }, &mut body).unwrap();
        for request in [
            frame(FrameType::TxnListen, &body),
            txn_prepare_frame(b"t", b"half"),
        ] {
            assert_eq!(rig.send_frame(&request).0, FrameType::Ok, "{way:?}");
        }
        (0..10).for_each(|_| rig.publish(SHORT));
        let mut other = connected_session(&rig.e);
        for (offset, generation) in fetch(&mut other, &rig.e, 1) {
            let status = ack_reply(&mut other, &rig.e, AckOp::Ack, offset, generation);
            assert_eq!(status, [1], "{way:?}");
        }
        // The broker asks what became of the transaction.
        rig.clock.advance_monotonic_nanos(30_000_000_000);

        let request = rig.encode(EVERYTHING);
        let answer = answers(&mut rig.session, &rig.e, &request);
        let mut types: Vec<_> = decode_all(&answer).into_iter().map(|got| got.0).collect();
        types.retain(|ty| !matches!(ty, FrameType::Deliver | FrameType::DeliverBatch));
        let expected = [
            FrameType::FlowEnd,
            FrameType::ProduceConfirm,
            FrameType::TxnCheck,
        ];
        assert_eq!(types, expected, "{way:?}");
    }
}

/// Counts the jobs that a session gives to its engine.
struct Counted<'a> {
    e: &'a DirectEngine<InMemoryFs, Arc<ManualClock>>,
    jobs: std::cell::Cell<usize>,
}

impl EngineAccess<InMemoryFs, Arc<ManualClock>> for Counted<'_> {
    fn produce(&self, append: OwnedAppend) -> Result<ProduceOutcome, ActorGone> {
        self.e.produce(append)
    }

    fn with<R, J>(&self, job: J) -> Result<R, ActorGone>
    where
        R: Send + 'static,
        J: FnOnce(&mut Engine<InMemoryFs, Arc<ManualClock>>) -> R + Send + 'static,
    {
        self.jobs.set(self.jobs.get() + 1);
        self.e.with(job)
    }

    fn now_monotonic_nanos(&self) -> u64 {
        self.e.now_monotonic_nanos()
    }

    fn consumer_credit_caps(&self) -> (u32, u64) {
        self.e.consumer_credit_caps()
    }
}

/// The session does not ask the engine once more only to find out that an answer is complete.
#[test]
fn a_streaming_answer_takes_one_job_for_each_part() {
    // Each message is longer than a part.
    let tiny = Portions { pass: 1, part: 50 };
    // A message takes 108 bytes in its log.
    let cases = [
        // The answer has as many messages as it should, as many bytes, or all that there are.
        (SMALL, 10, 0, 10, 5),
        (SMALL, 100, 1_080, 10, 5),
        (SMALL, 100, 0, 30, 15),
        (tiny, 100, 216, 2, 2),
        // The first message has more bytes than the answer should have.
        (tiny, 100, 100, 1, 1),
        // It fits into one part.
        (Portions::default(), 10, 0, 10, 1),
        (Portions::default(), 100, 1_100, 10, 1),
        (Portions::default(), 100, 0, 30, 1),
    ];
    for way in streamed_ways() {
        for (portions, count, max_bytes, messages, jobs) in cases {
            let mut rig = Rig::new(way, portions);
            (0..30).for_each(|_| rig.publish(SHORT));
            let request = rig.encode(Request::Next { count, max_bytes });
            let counted = Counted {
                e: &rig.e,
                jobs: std::cell::Cell::new(0),
            };
            let answer = answers(&mut rig.session, &counted, &request);
            let done = counted.jobs.get();
            let got = offsets(&rig.take(&answer)).len();
            let case = format!("{way:?}, {portions:?}, {count}, {max_bytes}");
            assert_eq!((got, done), (messages, jobs), "{case}");
        }
    }
}

/// An answer ends with the last message from before its end time, and the broker does not go on to read. A compacted log can
/// have fewer messages until then than the client would get.
#[test]
fn an_answer_ends_at_its_end_time() {
    for way in streamed_ways() {
        let setting = Setting {
            is_compacted: true,
            max_segment_bytes: 1_000,
            ..way
        };
        let mut rig = Rig::new(setting, SMALL);
        for number in 0..60 {
            let key = number % 3;
            rig.publish(Message { key, ..SHORT });
        }
        let all = offsets(&rig.send(&[EVERYTHING]));
        assert!(all.len() < 30, "{way:?}: {all:?}");
        for (number, last) in all.iter().enumerate() {
            let request = rig.encode(Request::Span {
                first: 0,
                last: *last,
            });
            let counted = Counted {
                e: &rig.e,
                jobs: std::cell::Cell::new(0),
            };
            let answer = answers(&mut rig.session, &counted, &request);
            let jobs = counted.jobs.get();
            assert_eq!(offsets(&rig.take(&answer)), all[..=number], "{way:?}");
            // One job finds the end, and each of the others reads two messages.
            let most = 1 + (number + 2).div_ceil(2);
            assert!(jobs <= most, "{way:?}, {last}: {jobs}, {most}");
        }
    }
}

/// An answer has as many messages as the client wants, also if some of them come in a batch and others are decompressed.
#[test]
fn an_answer_has_as_many_messages_as_wanted() {
    let portions = Portions { pass: 1, part: 400 };
    let compressed = Message {
        form: Form::Compressed,
        size: 0,
        ..SHORT
    };
    for way in ways().into_iter().filter(|way| way.is_streaming) {
        // The first message is alone in its segment. The first part has more than that.
        let setting = Setting {
            max_segment_bytes: 160,
            ..way
        };
        let mut rig = Rig::new(setting, portions);
        rig.publish(SHORT);
        (0..10).for_each(|_| rig.publish(compressed));
        for count in 1..10 {
            rig.next = 0;
            let got = rig.send(&[Request::Next {
                count,
                max_bytes: 0,
            }]);
            let expected: Vec<_> = (0..u64::from(count)).collect();
            assert_eq!(offsets(&got), expected, "{way:?}");
        }
    }
}

/// The engine only returns messages for a later part that fit into the answer. The session cannot leave out any of those that
/// are sent straight from the disk.
#[test]
fn a_later_part_has_no_message_that_does_not_fit() {
    let way = Setting {
        is_streaming: true,
        ..ways()[0]
    };
    let mut rig = Rig::new(way, Portions::default());
    (0..10).for_each(|_| rig.publish(SHORT));
    let mut e = rig.e.engine_mut();
    let size = Size {
        messages: 1,
        notices: 0,
        bytes: 108,
    };
    for (left, expected) in [(1, 0), (107, 0), (108, 1), (215, 1), (216, 2)] {
        let window = Window::new(Offset::ZERO, 10, Some(108 + left));
        let rest = window.after(size, Offset::new(1)).unwrap();
        let (group, member) = ("w", MemberId::new(0));
        let batch = e.stream_fetch_in_stream("", group, member, rest).unwrap();
        assert_eq!(batch.records.len(), expected, "{left}");
        let batch = e.stream_fetch_raw_in_stream("", group, member, rest);
        assert_eq!(batch.unwrap().raw.record_count, expected as u64, "{left}");
    }
}

/// An answer has no more bytes than the client wants, neither as its messages are stored nor as the client gets them.
#[test]
fn an_answer_keeps_to_its_limit_in_both_sizes() {
    let message = |form| Message {
        form,
        size: 0,
        ..SHORT
    };
    let (first, other) = (message(Form::Compressed), message(Form::Longer));
    // With 4 bytes of a key and 2 of headers.
    let stored = |message: Message| 50 + message.content(0).1.len() as u64;
    // 61 messages are stored with this many bytes. The client gets hundreds of bytes more with the first one, and 11 bytes
    // less with each other one. So with this size, it could get 62.
    let max_bytes = stored(first) + 60 * stored(other);
    for way in streamed_ways().filter(|way| !way.reads_compressed) {
        for portions in [SMALL, Portions::default()] {
            let mut rig = Rig::new(way, portions);
            rig.publish(first);
            (0..63).for_each(|_| rig.publish(other));
            let count = 100;
            let got = rig.send(&[Request::Next { count, max_bytes }]);
            assert_eq!(offsets(&got).len(), 61, "{way:?}, {portions:?}");
        }
    }
}

/// If a long message does not fit into an answer any more, it is not even read.
#[test]
fn a_message_that_does_not_fit_is_not_read() {
    // Messages of 20,000 bytes take 20,058 bytes in their log, and each part has one of them.
    let same = [20_000; 10];
    check_reads(&same, &[0, 1, 2, 3], 82_000);
    // There is still room for more than a part, but not for the second message.
    check_reads(&[20_000, 80_000, 100], &[0], 22_000);
}

/// Reads messages with these sizes into an answer of at most 90,000 bytes. It should have those with the offsets `expected`,
/// and the broker should read less than `most` bytes for it.
fn check_reads(sizes: &[usize], expected: &[u64], most: u64) {
    let portions = Portions {
        pass: 1,
        part: 30_000,
    };
    for way in ways().into_iter().filter(|way| way.is_streaming) {
        // All messages are in one segment, or each is in one of its own. There, a batch ends after each of them.
        for max_segment_bytes in [1 << 20, 160] {
            if max_segment_bytes == 160 && !way.takes_batches {
                continue;
            }
            let setting = Setting {
                max_segment_bytes,
                ..way
            };
            let disk = InMemoryFs::new();
            let (fs, control) = FaultFs::new(disk.clone());
            let mut rig = Rig::open(setting, portions, &disk, fs);
            for &size in sizes {
                rig.publish(Message { size, ..SHORT });
            }
            // This also makes the indexes.
            let all = offsets(&rig.send(&[EVERYTHING]));
            assert_eq!(all.len(), sizes.len(), "{setting:?}");
            rig.next = 0;
            let before = control.read_bytes();
            let request = Request::Next {
                count: 100,
                max_bytes: 90_000,
            };
            assert_eq!(offsets(&rig.send(&[request])), expected, "{setting:?}");
            let read = control.read_bytes() - before;
            assert!(read < most, "{setting:?}, {sizes:?}: {read} bytes");
        }
    }
}

/// If a later part cannot be read, a streaming consumer gets the messages before it, and goes on there with its next
/// request.
#[test]
fn an_answer_ends_before_a_part_that_cannot_be_read() {
    for way in ways().into_iter().filter(|way| way.is_streaming) {
        let mut seen = [0; 3];
        for read in 1..100 {
            let case = format!("{way:?}, {read}");
            let disk = InMemoryFs::new();
            let (fs, control) = FaultFs::new(disk.clone());
            let mut rig = Rig::open(way, SMALL, &disk, fs);
            (0..10).for_each(|_| rig.publish(SHORT));
            control.fail_read_on(read);
            let got = rig.send(&[EVERYTHING]);
            let is_through = control.is_failure_pending();
            control.fail_read_on(0);
            let mut all = offsets(&got);
            let is_error = matches!(got.last(), Some(Got::Other(FrameType::Err, _)));
            assert_eq!(is_error, all.is_empty(), "{case}: {got:?}");
            if is_through {
                assert_eq!(all.len(), 10, "{case}");
                break;
            }
            seen[all.len().div_ceil(9)] += 1;
            all.extend(offsets(&rig.send(&[EVERYTHING])));
            assert_eq!(all, (0..10).collect::<Vec<_>>(), "{case}");
        }
        // The first part has failed, and a later one, too.
        assert!(seen[0] > 0 && seen[1] > 2, "{way:?}: {seen:?}");
    }
}

/// A part is much smaller than what a connection may hold, but not tiny.
#[test]
fn the_size_of_a_part_depends_on_the_budget() {
    const KIB: usize = 1024;
    let portions = Portions::default();
    for (budget, part) in [
        (0, 1024 * KIB),
        (u64::MAX, 1024 * KIB),
        (8 << 20, 1024 * KIB),
        (4 << 20, 1024 * KIB),
        (1 << 20, 256 * KIB),
        (256 << 10, 64 * KIB),
        (100_000, 25_000),
        (64 << 10, 16 * KIB),
        (1, 16 * KIB),
    ] {
        assert_eq!(portions.part_within(budget), part, "{budget}");
    }
    assert_eq!(SMALL.part_within(1), 250);
}

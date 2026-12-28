// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for where streaming consumers start, and for what they get if there are compressed, damaged or deleted messages
//! (#541, #544, #1066).

use super::consumer::{
    auth, engine_with_stream, new_session, publish_to, unreadable_payload, NUMBERED,
};
use super::*;
use ironbus_core::compress::{compress_payload, CompressConfig};
use ironbus_core::format::{RECORD_HEADER_LEN, RECORD_TRAILER_LEN};
use ironbus_core::producer_mark::ProducerMark;
use ironbus_proto::err::ServerErrorCode;
use ironbus_proto::message::{
    decode_flow_end, decode_gap_marker, encode_stream_commit, encode_stream_fetch, encode_sub_to,
    StreamCommitBody, StreamFetchBody, SubToBody,
};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::log::{Log, RetentionBounds};
use ironbus_storage::naming::stream_subdir_name;
use ironbus_storage::read_plane::RawSealedRead;

/// The kinds of streams that can be streamed.
const KINDS: [&str; 5] = [
    "default",
    NUMBERED,
    "named",
    "default of a tenant",
    "named of a tenant",
];

/// What a consumer gets.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Got {
    /// The offset of a message, its payload, and whether that is compressed.
    Message(u64, Vec<u8>, bool),
    /// The messages from this offset up to this one are lost.
    Lost(u64, u64),
    Error(String),
}

/// The payload of a message that is not compressed.
fn plain(offset: u64) -> Vec<u8> {
    format!("message {offset}").into_bytes()
}

/// Such a message, with all parts that a message can have.
fn append(flags: RecordFlags, payload: &[u8]) -> Append<'_> {
    Append {
        timestamp_ms: 7,
        flags,
        key: b"key!",
        headers: b"hd",
        payload,
    }
}

/// Checks the other parts of a delivered message. Streams choose the key themselves here, and some tests the time.
fn check_parts(timestamp_ms: u64, key: &[u8], headers: &[u8]) {
    assert_eq!((timestamp_ms % 10, key.len(), headers), (7, 4, &b"hd"[..]));
}

fn got_plain(offset: u64) -> Got {
    Got::Message(offset, plain(offset), false)
}

/// The answer for a message that the broker cannot decompress for a consumer.
fn unreadable(offset: u64) -> Got {
    let text = "is compressed, and the broker cannot decompress it for this client";
    Got::Error(format!("message {offset} {text}"))
}

/// Seven messages. The third one is compressed, and so is the fifth one, but nobody can decompress that one.
fn messages() -> Vec<(RecordFlags, Vec<u8>)> {
    let long = lz4_compressible_payload();
    let compressed = compress_payload(&long, &CompressConfig::default()).unwrap();
    let mut messages: Vec<_> = (0..7)
        .map(|offset| (RecordFlags::EMPTY, plain(offset)))
        .collect();
    messages[2] = (compressed.flag(), compressed.stored);
    messages[4] = (RecordFlags::COMPRESSED, unreadable_payload());
    messages
}

/// What a consumer gets that reads all of these messages, and goes on after an error.
fn expected(reads_compressed: bool) -> Vec<Got> {
    let mut expected: Vec<_> = (0..7).map(got_plain).collect();
    if reads_compressed {
        for offset in [2, 4] {
            let (_, stored) = messages().swap_remove(offset);
            expected[offset] = Got::Message(offset as u64, stored, true);
        }
    } else {
        expected[2] = Got::Message(2, lz4_compressible_payload(), false);
        expected[4] = unreadable(4);
    }
    expected
}

/// A broker with one stream.
struct Broker {
    kind: &'static str,
    disk: InMemoryFs,
    e: DirectEngine<InMemoryFs, ManualClock>,
}

impl Broker {
    fn new(kind: &'static str, max_segment_bytes: u64) -> Self {
        let mut config = test_config();
        config.consumer_credit = 192;
        config.log.max_segment_bytes = max_segment_bytes;
        let disk = InMemoryFs::new();
        let e = engine_with_stream(kind, disk.clone(), ManualClock::new(), config);
        let e = DirectEngine::new(e);
        Broker { kind, disk, e }
    }

    fn publish(&self, messages: &[(RecordFlags, Vec<u8>)]) {
        for (flags, payload) in messages {
            let message = append(*flags, payload);
            publish_to(&mut self.e.engine_mut(), self.kind, 0, &message);
        }
    }

    /// Deletes old messages, so that a bit more than this many are left.
    fn keep(&self, messages: u64) {
        let retention = RetentionBounds {
            max_messages: messages,
            ..RetentionBounds::default()
        };
        let mut e = self.e.engine_mut();
        e.apply_reloadable_config(retention, DiskFullPolicy::DropNew);
    }

    /// What the engine calls the stream.
    fn stream(&self) -> &'static str {
        match self.kind {
            "default" | NUMBERED => "",
            "default of a tenant" => "acme",
            "named of a tenant" => "acme/orders",
            _ => "orders",
        }
    }

    /// Changes a byte of this message.
    fn damage(&self, offset: u64) {
        let dir = if self.stream().is_empty() {
            self.disk.clone()
        } else {
            let streams = self.disk.subdir("streams").unwrap();
            streams.subdir(&stream_subdir_name(self.stream())).unwrap()
        };
        let payload = plain(offset);
        for name in dir.list().unwrap() {
            let file = dir.open(&name).unwrap();
            let bytes = file.snapshot();
            let mut places = bytes.windows(payload.len());
            if let Some(place) = places.position(|found| found == payload) {
                file.write_all_at(b"?", place as u64).unwrap();
                return;
            }
        }
        panic!("there is no message {offset}");
    }

    fn consumer(
        &self,
        takes_batches: bool,
        reads_compressed: bool,
    ) -> Consumer<'_, DirectEngine<InMemoryFs, ManualClock>> {
        Consumer::new(self.kind, &self.e, takes_batches, reads_compressed)
    }
}

/// A streaming consumer.
struct Consumer<'a, E> {
    e: &'a E,
    session: Session,
    /// So many messages were in each batch.
    batches: Vec<usize>,
    /// Where the last answer starts, if it says that.
    start: Option<u64>,
    /// Why messages were missing, if the consumer hears that.
    reasons: Vec<u8>,
}

impl<'a, E: EngineAccess<InMemoryFs, ManualClock>> Consumer<'a, E> {
    fn new(kind: &str, e: &'a E, takes_batches: bool, reads_compressed: bool) -> Self {
        let (session, connect) = new_session(kind, &auth());
        let mut consumer = Consumer {
            e,
            session,
            batches: Vec::new(),
            start: None,
            reasons: Vec::new(),
        };
        consumer.send(&connect);
        let session = &mut consumer.session;
        session.streaming_enabled = true;
        session.default_tier = ConsumeTier::Streaming;
        session.deliver_batch_enabled = takes_batches;
        session.compressed_delivery_enabled = reads_compressed;
        let subscribe = if kind.starts_with("default") {
            frame(FrameType::Sub, b"w")
        } else {
            sub_to_frame(b"orders", b"w")
        };
        let reply = consumer.send(&subscribe);
        assert_eq!(reply[0].0, FrameType::Ok, "{kind}");
        consumer
    }

    fn send(&mut self, requests: &[u8]) -> Vec<(FrameType, Vec<u8>)> {
        decode_all(&answers(&mut self.session, self.e, requests))
    }

    /// Asks once for so many messages from this offset on.
    fn fetch(&mut self, start: u64, count: u32) -> Vec<Got> {
        self.fetch_up_to(start, count, 0)
    }

    /// The same, but the answer should have no more than so many bytes. 0 is no limit.
    fn fetch_up_to(&mut self, start: u64, count: u32, max_bytes: u64) -> Vec<Got> {
        self.ask(&stream_fetch_frame(start, count, max_bytes))
    }

    /// Asks once for so many messages from the position of the group on.
    fn fetch_from_position(&mut self, count: u32) -> Vec<Got> {
        let fetch = StreamFetchBody {
            // This does not count.
            start_offset: 3,
            max_records: count,
            from_position: true,
            ..StreamFetchBody::default()
        };
        let mut body = Vec::new();
        encode_stream_fetch(&fetch, &mut body);
        self.ask(&frame(FrameType::StreamFetch, &body))
    }

    /// Commits everything before this offset. Returns why the broker refuses it, if it does.
    fn commit(&mut self, up_to: u64) -> Option<ServerErrorCode> {
        let mut body = Vec::new();
        let commit = StreamCommitBody { up_to, group: b"w" };
        encode_stream_commit(&commit, &mut body);
        self.refusal(&frame(FrameType::StreamCommit, &body))
    }

    /// Why the broker refuses this request, if it does.
    fn refusal(&mut self, request: &[u8]) -> Option<ServerErrorCode> {
        let answer = answers(&mut self.session, self.e, request);
        if one_response(&answer).0 == FrameType::Err {
            return err_code(&answer);
        }
        None
    }

    /// Sends one request for messages.
    fn ask(&mut self, request: &[u8]) -> Vec<Got> {
        let mut answer = self.send(request);
        let (last, end) = answer.pop().unwrap();
        if last == FrameType::Err {
            assert_eq!(answer, [], "an error is an answer of its own");
            return vec![Got::Error(String::from_utf8(end).unwrap())];
        }
        assert_eq!(last, FrameType::FlowEnd);
        let mut got = Vec::new();
        for (frame_type, body) in answer {
            match frame_type {
                FrameType::Truncated => {
                    let notice = ironbus_proto::message::decode_truncated(&body).unwrap();
                    let to = notice.earliest_retained;
                    got.push(Got::Lost(to - notice.skipped, to));
                }
                FrameType::GapMarker => {
                    let gap = decode_gap_marker(&body).unwrap();
                    self.reasons.push(gap.reason);
                    got.push(Got::Lost(gap.from, gap.to));
                }
                FrameType::DeliverBatch => {
                    let records = decode_batch_records(&body);
                    self.batches.push(records.len());
                    for (offset, _, flags, time, key, headers, payload) in records {
                        check_parts(time, &key, &headers);
                        got.push(Got::Message(offset, payload, is_compressed(flags)));
                    }
                }
                _ => {
                    let one = decode_deliver(&body).unwrap();
                    assert_eq!(one.generation, 0);
                    check_parts(one.timestamp_ms, one.key, one.headers);
                    let payload = one.payload.to_vec();
                    got.push(Got::Message(one.offset, payload, is_compressed(one.flags)));
                }
            }
        }
        let messages = got.iter().filter(|got| matches!(got, Got::Message(..)));
        let end = decode_flow_end(&end).unwrap();
        assert_eq!(end.delivered as usize, messages.count());
        self.start = end.start;
        got
    }

    /// Reads until there is nothing more, with requests for so many messages. After an error, it goes on with the next one.
    fn read(&mut self, count: u32) -> Vec<Got> {
        self.answers(count, 0).concat()
    }

    /// The same, answer by answer. None of them has more bytes than it should, unless it is a single message.
    fn answers(&mut self, count: u32, max_bytes: u64) -> Vec<Vec<Got>> {
        let (mut answers, mut start) = (Vec::new(), 0);
        for _ in 0..20 {
            let got = self.fetch_up_to(start, count, max_bytes);
            let sizes = got.iter().filter_map(|got| match got {
                // They all have a key with 4 bytes and headers with 2.
                Got::Message(_, payload, _) => Some(payload.len() as u64 + 6),
                _ => None,
            });
            let is_too_long = max_bytes > 0 && sizes.clone().sum::<u64>() > max_bytes;
            assert!(!is_too_long || sizes.count() == 1, "{max_bytes}: {got:?}");
            start = match got.last() {
                None => return answers,
                Some(Got::Message(offset, ..)) => offset + 1,
                Some(Got::Lost(_, to)) => *to,
                Some(Got::Error(_)) => start + 1,
            };
            answers.push(got);
        }
        panic!("there is no end: {answers:?}");
    }
}

fn is_compressed(flags: u8) -> bool {
    flags & RecordFlags::COMPRESSED.bits() != 0
}

/// A consumer that cannot read compressed messages gets them decompressed, in whatever way the others come. If the broker
/// cannot do that, the answer to a request for just this message is an error, and the consumer can go on after it.
#[test]
fn a_streaming_consumer_only_gets_messages_that_it_can_read() {
    for kind in KINDS {
        for takes_batches in [false, true] {
            for reads_compressed in [false, true] {
                let mut batches = 0;
                // The messages are in several segments, in two, or in one.
                for max_segment_bytes in [160, 450, 1 << 20] {
                    let broker = Broker::new(kind, max_segment_bytes);
                    broker.publish(&messages());
                    for count in [1, 2, 100] {
                        let mut consumer = broker.consumer(takes_batches, reads_compressed);
                        let got = consumer.read(count);
                        let case = format!(
                            "{kind}, {takes_batches}, {reads_compressed}, {max_segment_bytes}, {count}"
                        );
                        assert!(got == expected(reads_compressed), "{case}: {got:?}");
                        if max_segment_bytes == 1 << 20 && count == 100 {
                            // One batch can have all messages, or the two after the unreadable one.
                            let expected: &[usize] = match (takes_batches, reads_compressed) {
                                (false, _) => &[],
                                (true, true) => &[7],
                                (true, false) => &[2],
                            };
                            assert_eq!(consumer.batches, expected, "{case}");
                        }
                        batches += consumer.batches.len();
                    }
                }
                // Messages that the consumer can read as they are still come in batches.
                let has_batches = batches > 0;
                assert_eq!(has_batches, takes_batches, "{kind}, {reads_compressed}");
            }
        }
    }
}

/// An answer does not end where a segment ends, whichever way its messages are sent.
#[test]
fn an_answer_has_the_messages_of_several_segments() {
    for kind in KINDS {
        for takes_batches in [false, true] {
            for reads_compressed in [false, true] {
                // The first two are in one segment, and the others in one each.
                let broker = Broker::new(kind, 160);
                broker.publish(&messages()[..4]);
                let mut consumer = broker.consumer(takes_batches, reads_compressed);
                for start in 0..4 {
                    let count = consumer.fetch(start, 100).len();
                    let case = format!("{kind}, {takes_batches}, {reads_compressed}, {start}");
                    assert_eq!(count as u64, 4 - start, "{case}");
                }
            }
        }
    }
}

/// A limit for the bytes of an answer only decides how many messages come at once. If the broker decompresses them, they
/// count with the payload that the consumer gets.
#[test]
fn a_consumer_gets_the_same_messages_with_a_byte_limit() {
    for kind in KINDS {
        for takes_batches in [false, true] {
            for reads_compressed in [false, true] {
                for max_segment_bytes in [160, 450, 1 << 20] {
                    let broker = Broker::new(kind, max_segment_bytes);
                    broker.publish(&messages());
                    // The third message has 8 kB. As it is stored, it has a bit more than 100 bytes.
                    for max_bytes in [1, 100, 200, 300, 8_220, 8_260, 10_000] {
                        let mut consumer = broker.consumer(takes_batches, reads_compressed);
                        let got = consumer.answers(100, max_bytes).concat();
                        let case = format!(
                            "{kind}, {takes_batches}, {reads_compressed}, {max_segment_bytes}, {max_bytes}"
                        );
                        assert!(got == expected(reads_compressed), "{case}: {got:?}");
                    }
                }
            }
        }
    }
}

/// The byte limit of an answer is for all of it, whether its messages come in a batch, one by one, or both.
#[test]
fn an_answer_is_as_long_as_its_byte_limit_allows() {
    let record = RECORD_HEADER_LEN + RECORD_TRAILER_LEN + 6 + plain(0).len();
    let record = record as u64;
    // A number would take more bytes in the log.
    for kind in KINDS.into_iter().filter(|kind| *kind != NUMBERED) {
        for takes_batches in [false, true] {
            // There are two messages in a segment, or seven, or all of them.
            for max_segment_bytes in [160, 450, 1 << 20] {
                let broker = Broker::new(kind, max_segment_bytes);
                broker.publish(&vec![(RecordFlags::EMPTY, plain(0)); 10]);
                let mut consumer = broker.consumer(takes_batches, true);
                for start in 0..10 {
                    for whole in 1..=9 {
                        for (max_bytes, count) in [
                            (whole * record, whole),
                            (whole * record + record - 1, whole),
                        ] {
                            let got = consumer.fetch_up_to(start, 100, max_bytes);
                            let case =
                                format!("{kind}, {takes_batches}, {max_segment_bytes}, {start}");
                            let expected = count.min(10 - start);
                            assert_eq!(got.len() as u64, expected, "{case}, {max_bytes}");
                        }
                    }
                }
            }
        }
    }
}

/// This is true to the byte if the broker decompresses a message, too.
#[test]
fn an_answer_with_a_decompressed_message_is_as_long_as_its_byte_limit_allows() {
    for kind in KINDS {
        for takes_batches in [false, true] {
            for max_segment_bytes in [160, 450, 1 << 20] {
                let broker = Broker::new(kind, max_segment_bytes);
                let compressed = messages().swap_remove(2);
                broker.publish(&[compressed]);
                broker.publish(&vec![(RecordFlags::EMPTY, plain(0)); 3]);
                let mut consumer = broker.consumer(takes_batches, false);
                // Each message has a key with 4 bytes and headers with 2.
                let record = RECORD_HEADER_LEN + RECORD_TRAILER_LEN + 6;
                let mut size = record + lz4_compressible_payload().len();
                for count in 1..=4 {
                    let case = format!("{kind}, {takes_batches}, {max_segment_bytes}, {count}");
                    let got = consumer.fetch_up_to(0, 100, size as u64);
                    assert_eq!(got.len(), count, "{case}");
                    size += record + plain(0).len();
                    let got = consumer.fetch_up_to(0, 100, size as u64 - 1);
                    assert_eq!(got.len(), count, "{case}");
                }
            }
        }
    }
}

/// A damaged message is not passed over without a word if there is a compressed one before it.
#[test]
fn a_streaming_consumer_is_told_about_a_damaged_message() {
    for kind in KINDS {
        for takes_batches in [false, true] {
            // The first segment ends with the fifth message.
            let broker = Broker::new(kind, 450);
            let mut messages = messages();
            messages.swap(0, 2);
            messages[2] = (RecordFlags::EMPTY, plain(2));
            messages[4] = (RecordFlags::EMPTY, plain(4));
            broker.publish(&messages);
            broker.damage(3);
            let got = broker.consumer(takes_batches, false).read(100);
            let mut expected: Vec<_> = (0..7).map(got_plain).collect();
            expected[0] = Got::Message(0, lz4_compressible_payload(), false);
            expected[1] = Got::Message(1, plain(1), false);
            expected[3] = Got::Lost(3, 4);
            assert!(got == expected, "{kind}, {takes_batches}: {got:?}");
        }
    }
}

/// A notice about damage is not lost if there is an unreadable message after it. The error comes with the next answer.
#[test]
fn a_notice_comes_before_the_error() {
    for kind in KINDS {
        for takes_batches in [false, true] {
            let broker = Broker::new(kind, 160);
            broker.publish(&messages()[3..]);
            broker.publish(&messages()[..2]);
            broker.damage(3);
            let mut consumer = broker.consumer(takes_batches, false);
            let case = format!("{kind}, {takes_batches}");
            assert_eq!(consumer.fetch(0, 100), [Got::Lost(0, 1)], "{case}");
            assert_eq!(consumer.fetch(1, 100), [unreadable(1)], "{case}");
            let next = Got::Message(2, plain(5), false);
            assert_eq!(consumer.fetch(2, 1), [next], "{case}");
        }
    }
}

/// Where messages were compacted away, there are no batches. But an unreadable message gets the same answer.
#[test]
fn a_consumer_is_told_about_an_unreadable_message_after_a_compaction() {
    for kind in KINDS {
        for takes_batches in [false, true] {
            let broker = Broker::new(kind, 160);
            let compaction = CompactionConfig::enabled();
            broker.e.engine_mut().set_compaction_config(compaction);
            // They all have the same key, so the first ones are not kept.
            broker.publish(&vec![(RecordFlags::COMPRESSED, unreadable_payload()); 20]);
            let got = broker.consumer(takes_batches, false).fetch(0, 100);
            let is_told = (1..20).any(|offset| got == [unreadable(offset)]);
            assert!(is_told, "{kind}, {takes_batches}: {got:?}");
        }
    }
}

/// A consumer can ask for the messages of a time span. It gets just these, also if others were compacted away.
#[test]
fn a_time_span_has_only_its_own_messages() {
    for kind in KINDS {
        for is_compacted in [false, true] {
            let broker = Broker::new(kind, 160);
            if is_compacted {
                let compaction = CompactionConfig::enabled();
                broker.e.engine_mut().set_compaction_config(compaction);
            }
            // They all have the same key.
            for number in 0..20 {
                let message = Append {
                    timestamp_ms: 10 * number + 7,
                    ..append(RecordFlags::EMPTY, b"message")
                };
                publish_to(&mut broker.e.engine_mut(), kind, 0, &message);
            }
            let offset_of = |got: Got| match got {
                Got::Message(offset, ..) => offset,
                got => panic!("{got:?}"),
            };
            let mut consumer = broker.consumer(false, true);
            let kept: Vec<_> = consumer.read(100).into_iter().map(offset_of).collect();
            assert_eq!(kept.len() < 20, is_compacted, "{kind}: {kept:?}");
            for (first, last) in (0..20).flat_map(|first| (0..20).map(move |last| (first, last))) {
                // The time counts more than the position of the group. That is the first message.
                for (has_start, from_position) in [(true, false), (true, true), (false, true)] {
                    let span = StreamFetchBody {
                        max_records: 100,
                        start_time_ms: has_start.then_some(10 * first + 7),
                        end_time_ms: Some(10 * last + 7),
                        from_position,
                        ..StreamFetchBody::default()
                    };
                    let first = if has_start { first } else { 0 };
                    let mut body = Vec::new();
                    encode_stream_fetch(&span, &mut body);
                    let got = consumer.ask(&frame(FrameType::StreamFetch, &body));
                    let got: Vec<_> = got.into_iter().map(offset_of).collect();
                    let mut expected = kept.clone();
                    expected.retain(|offset| (first..=last).contains(offset));
                    assert_eq!(got, expected, "{kind}, {is_compacted}, {first} to {last}");
                    // The consumer hears where that is, also if there are no messages.
                    let start = consumer.start.unwrap();
                    assert!(is_compacted || start == first, "{kind}, {first}: {start}");
                }
            }
        }
    }
}

/// Such messages from this offset on up to this one.
fn plain_messages(offsets: std::ops::Range<u64>) -> Vec<(RecordFlags, Vec<u8>)> {
    offsets
        .map(|offset| (RecordFlags::EMPTY, plain(offset)))
        .collect()
}

/// Ten messages, of which the first ones are deleted. Returns the first one that is left.
fn broker_with_deleted_messages(kind: &'static str) -> (Broker, u64) {
    let broker = Broker::new(kind, 160);
    broker.publish(&plain_messages(0..10));
    broker.keep(4);
    let info = broker.e.engine_mut().stream_info(broker.stream());
    let first = info.unwrap().earliest;
    assert!((2..8).contains(&first), "{kind}: {first}");
    (broker, first)
}

/// A consumer that asks for deleted messages hears which ones they are, and gets those that are left.
#[test]
fn a_streaming_consumer_is_told_about_deleted_messages() {
    for kind in KINDS {
        for takes_batches in [false, true] {
            for wants_reasons in [false, true] {
                let (broker, first) = broker_with_deleted_messages(kind);
                let mut consumer = broker.consumer(takes_batches, true);
                consumer.session.gap_marker_enabled = wants_reasons;
                let case = format!("{kind}, {takes_batches}, {wants_reasons}, {first}");
                let left: Vec<_> = (first..10).map(got_plain).collect();
                let got = consumer.fetch(0, 100);
                assert_eq!(got[0], Got::Lost(0, first), "{case}");
                assert_eq!(got[1..], left, "{case}");
                // A client counts the notice like a message.
                let notice = Got::Lost(first - 1, first);
                assert_eq!(
                    consumer.fetch(first - 1, 1),
                    std::slice::from_ref(&notice),
                    "{case}"
                );
                let both = [notice, got_plain(first)];
                assert_eq!(consumer.fetch(first - 1, 2), both, "{case}");
                // Nothing asked for, nothing said. And there is nothing to say if the consumer starts right after them.
                assert_eq!(consumer.fetch(0, 0), [], "{case}");
                assert_eq!(consumer.fetch(first, 100), left, "{case}");
                let reasons = [gap_reason::TRIMMED; 3];
                let expected = if wants_reasons { &reasons[..] } else { &[] };
                assert_eq!(consumer.reasons, expected, "{case}");
                let counters = broker.e.engine_mut().counters();
                let counted = (counters.truncations, counters.truncated_records);
                assert_eq!(counted, (3, first + 2), "{case}");
            }
        }
    }
}

/// If the first message that is left is damaged, a consumer hears of both, one after the other.
#[test]
fn a_consumer_hears_of_damage_after_deleted_messages() {
    for kind in KINDS {
        for takes_batches in [false, true] {
            let (broker, first) = broker_with_deleted_messages(kind);
            broker.damage(first);
            let mut consumer = broker.consumer(takes_batches, true);
            let case = format!("{kind}, {takes_batches}, {first}");
            assert_eq!(consumer.fetch(0, 100), [Got::Lost(0, first)], "{case}");
            let got = consumer.fetch(first, 2);
            let expected = [Got::Lost(first, first + 1), got_plain(first + 1)];
            assert_eq!(got, expected, "{case}");
        }
    }
}

/// A consumer that starts after the end would miss the messages before that without a word.
#[test]
fn a_consumer_cannot_start_after_the_end() {
    for kind in KINDS {
        for takes_batches in [false, true] {
            let broker = Broker::new(kind, 160);
            let mut consumer = broker.consumer(takes_batches, true);
            let case = format!("{kind}, {takes_batches}");
            for (from, end) in [(0, 0), (0, 4), (4, 5)] {
                broker.publish(&plain_messages(from..end));
                assert_eq!(consumer.fetch(end, 9), [], "{case}, {end}");
                for start in [end + 1, u64::MAX] {
                    let refusal = consumer.refusal(&stream_fetch_frame(start, 9, 0));
                    let expected = Some(ServerErrorCode::OffsetOutOfRange);
                    assert_eq!(refusal, expected, "{case}, {end}, {start}");
                }
            }
        }
    }
}

/// A consumer that does not know how far its group is can start there. It hears where that is, also if there are no
/// messages.
#[test]
fn a_consumer_can_start_at_the_position_of_its_group() {
    for kind in KINDS {
        for takes_batches in [false, true] {
            let broker = Broker::new(kind, 160);
            broker.publish(&plain_messages(0..10));
            let mut first = broker.consumer(takes_batches, true);
            for position in [0, 4, 10] {
                assert_eq!(first.commit(position), None);
                let mut second = broker.consumer(takes_batches, true);
                for count in [0, 3, 100] {
                    let case = format!("{kind}, {takes_batches}, {position}, {count}");
                    let got = second.fetch_from_position(count);
                    let offsets = (position..10).take(count as usize);
                    let expected: Vec<_> = offsets.map(got_plain).collect();
                    assert_eq!(got, expected, "{case}");
                    assert_eq!(second.start, Some(position), "{case}");
                }
                // Whoever says where to start does not hear it again.
                second.fetch(position, 1);
                assert_eq!(second.start, None);
            }
        }
    }
}

/// Messages can be deleted while a consumer is at work on them. It can commit them all the same, and its group goes on from
/// there.
#[test]
fn a_consumer_can_commit_messages_that_were_deleted() {
    for kind in KINDS {
        for takes_batches in [false, true] {
            let (broker, first) = broker_with_deleted_messages(kind);
            let mut consumer = broker.consumer(takes_batches, true);
            let case = format!("{kind}, {takes_batches}, {first}");
            assert_eq!(consumer.commit(1), None, "{case}");
            let expected = [Got::Lost(1, first), got_plain(first)];
            assert_eq!(consumer.fetch_from_position(2), expected, "{case}");
            assert_eq!(consumer.start, Some(1), "{case}");
            // Nobody has read what does not exist.
            let refusal = Some(ServerErrorCode::CumulativeAckOutOfRange);
            assert_eq!(consumer.commit(11), refusal, "{case}");
        }
    }
}

/// A consumer can say that it wants to stream when it connects, or when it subscribes. If it does not, or if its group cannot
/// do that, it gets an error that says so, and in the second case already then.
#[test]
fn a_consumer_can_ask_for_streaming() {
    let cannot = ["partitioned", "priority", "shared"];
    for kind in KINDS.into_iter().chain(cannot) {
        for (at_connect, streaming) in [(false, false), (false, true), (true, false), (true, true)]
        {
            let broker = Broker::new(kind, 1 << 20);
            broker.publish(&plain_messages(0..3));
            let (session, connect) = new_session(kind, &auth());
            let mut consumer = Consumer {
                e: &broker.e,
                session,
                batches: Vec::new(),
                start: None,
                reasons: Vec::new(),
            };
            consumer.send(&connect);
            if at_connect {
                consumer.session.default_tier = ConsumeTier::Streaming;
            }
            let is_default = ["default", NUMBERED, "default of a tenant"].contains(&kind);
            let to = SubToBody {
                stream_id: if is_default { b"" } else { b"orders" },
                group: b"w",
                partition: (kind == "partitioned").then_some(0),
                streaming,
                ..SubToBody::default()
            };
            let mut body = Vec::new();
            encode_sub_to(&to, &mut body).unwrap();
            let case = format!("{kind}, {at_connect}, {streaming}");
            let can_stream = !cannot.contains(&kind);
            let refusal = consumer.refusal(&frame(FrameType::SubTo, &body));
            if streaming && !can_stream {
                let expected = Some(ServerErrorCode::UnsupportedSubscription);
                assert_eq!(refusal, expected, "{case}");
                continue;
            }
            assert_eq!(refusal, None, "{case}");
            if (streaming || at_connect) && can_stream {
                assert_eq!(consumer.fetch(0, 9).len(), 3, "{case}");
                assert_eq!(consumer.commit(3), None, "{case}");
                continue;
            }
            let refusal = Some(ServerErrorCode::CumulativeAckNotAllowed);
            let fetch = stream_fetch_frame(0, 9, 0);
            assert_eq!(consumer.refusal(&fetch), refusal, "{case}");
            assert_eq!(consumer.commit(3), refusal, "{case}");
        }
    }
}

/// An error is the answer to one request, also if the client has sent others with it.
#[test]
fn each_request_has_its_own_answer() {
    for kind in KINDS {
        for takes_batches in [false, true] {
            let broker = Broker::new(kind, 1 << 20);
            broker.publish(&messages());
            let mut consumer = broker.consumer(takes_batches, false);
            check_own_answers(&mut consumer, &format!("{kind}, {takes_batches}"));
        }
    }
}

/// Sends three requests at once. The second one is for the message that the consumer cannot read.
fn check_own_answers<E>(consumer: &mut Consumer<'_, E>, case: &str)
where
    E: EngineAccess<InMemoryFs, ManualClock>,
{
    let requests = [3, 4, 5].map(|start| stream_fetch_frame(start, 1, 0));
    let answers = consumer.send(&requests.concat()).into_iter();
    let types = answers.map(|(frame_type, _)| match frame_type {
        FrameType::DeliverBatch => FrameType::Deliver,
        other => other,
    });
    let expected = [
        FrameType::Deliver,
        FrameType::FlowEnd,
        FrameType::Err,
        FrameType::Deliver,
        FrameType::FlowEnd,
    ];
    assert_eq!(types.collect::<Vec<_>>(), expected, "{case}");
}

/// A consumer gets more at once after it has got as much as it may have, and only then.
#[test]
fn a_consumer_that_keeps_up_gets_more_at_once() {
    for kind in KINDS {
        for takes_batches in [false, true] {
            for reads_compressed in [false, true] {
                let broker = Broker::new(kind, 1 << 20);
                broker.publish(&vec![(RecordFlags::EMPTY, plain(0)); 10]);
                let mut consumer = broker.consumer(takes_batches, reads_compressed);
                let mut start = 0;
                let mut take = |count| {
                    let got = consumer.fetch(start, count).len();
                    start += got as u64;
                    got
                };
                assert_eq!([take(5), take(1000)], [5, 5]);
                broker.publish(&vec![(RecordFlags::EMPTY, plain(0)); 600]);
                let got = [1000; 5].map(take);
                let case = format!("{kind}, {takes_batches}, {reads_compressed}");
                assert_eq!(got, [64, 128, 192, 192, 24], "{case}");
            }
        }
    }
}

/// A broker that follows another one and answers from its copy of the default stream.
struct Follower {
    broker: Broker,
    copy: Log<InMemoryFs, ManualClock>,
    /// It stops to follow after so many reads.
    reads: std::cell::Cell<usize>,
}

impl EngineAccess<InMemoryFs, ManualClock> for Follower {
    fn produce(&self, append: OwnedAppend) -> Result<ProduceOutcome, ActorGone> {
        self.broker.e.produce(append)
    }

    fn with<R, J>(&self, job: J) -> Result<R, ActorGone>
    where
        R: Send + 'static,
        J: FnOnce(&mut Engine<InMemoryFs, ManualClock>) -> R + Send + 'static,
    {
        self.broker.e.with(job)
    }

    fn now_monotonic_nanos(&self) -> u64 {
        self.broker.e.now_monotonic_nanos()
    }

    fn consumer_credit_caps(&self) -> (u32, u64) {
        self.broker.e.consumer_credit_caps()
    }

    fn cluster_follower_consume(
        &self,
        _partition: u64,
        _tier: ReadTier,
        from: Offset,
        max_records: usize,
        max_bytes: Option<usize>,
    ) -> Option<FollowerReadOutcome> {
        self.reads.set(self.reads.get().checked_sub(1)?);
        let read = self.copy.read_range_raw(from, max_records, max_bytes);
        let (run, fallback_from) = read.unwrap();
        let fallback_from = fallback_from.map(Offset::get);
        Some(FollowerReadOutcome::Served(RawSealedRead {
            run,
            fallback_from,
        }))
    }
}

/// The consumers of a follower only get messages that they can read, too. It has no batches for them.
#[test]
fn a_follower_only_sends_messages_that_its_consumer_can_read() {
    // The first segment has two messages, or five.
    for max_segment_bytes in [160, 450] {
        check_follower(max_segment_bytes);
    }
}

/// A follower whose copy has all messages and one more. That one is only there to finish the segment before it.
fn follower(max_segment_bytes: u64) -> Follower {
    let config = LogConfig {
        max_segment_bytes,
        ..LogConfig::default()
    };
    let mut copy = Log::open(InMemoryFs::new(), ManualClock::new(), config).unwrap();
    let messages = messages();
    for (number, (flags, payload)) in messages.iter().chain(&messages[..1]).enumerate() {
        let message = append(*flags, payload);
        if number % 2 == 0 {
            copy.append(&message).unwrap();
            continue;
        }
        // The leader has stored it with a number. The copy has the same bytes.
        let checksums = BodyChecksums::compute(message.key, message.headers, message.payload);
        let mark = ProducerMark {
            producer_id: PRODUCER,
            epoch: 0,
            seq: number as u64,
        };
        let numbered = Append {
            flags: message.flags.with(RecordFlags::HAS_PRODUCER),
            headers: &mark.behind(message.headers, checksums),
            ..message
        };
        copy.append(&numbered).unwrap();
    }
    copy.sync().unwrap();
    Follower {
        broker: Broker::new("default", 160),
        copy,
        reads: std::cell::Cell::new(usize::MAX),
    }
}

/// If a node stops to follow in the middle of an answer, the answer ends there. What the node has in its own log can be
/// something else.
#[test]
fn an_answer_has_the_messages_of_one_node() {
    let follower = follower(160);
    let own: Vec<_> = (0..8)
        .map(|number| (RecordFlags::EMPTY, format!("own {number}").into_bytes()))
        .collect();
    follower.broker.publish(&own);
    for takes_batches in [false, true] {
        let mut consumer = Consumer::new("default", &follower, takes_batches, true);
        // Each part has one message.
        consumer.session.portions = Portions { pass: 1, part: 1 };
        for reads in 0..8 {
            follower.reads.set(reads);
            let got = consumer.fetch(0, 100);
            let expected = if reads == 0 {
                let own = own.iter().zip(0..);
                own.map(|((_, payload), offset)| Got::Message(offset, payload.clone(), false))
                    .collect()
            } else {
                expected(true)[..reads].to_vec()
            };
            assert!(got == expected, "{takes_batches}, {reads}: {got:?}");
        }
    }
}

/// A consumer that takes all it can get can get more with each request, whichever node answers.
#[test]
fn the_answers_of_a_follower_become_longer() {
    let mut follower = follower(160);
    let message = append(RecordFlags::EMPTY, b"one more");
    for _ in 8..700 {
        follower.copy.append(&message).unwrap();
    }
    follower.copy.sync().unwrap();
    let mut consumer = Consumer::new("default", &follower, false, true);
    consumer.session.credit_ceiling = Some(200);
    let (mut start, mut lengths) = (0, Vec::new());
    for _ in 0..5 {
        let length = consumer.fetch(start, 1_000).len();
        lengths.push(length);
        start += length as u64;
    }
    assert_eq!(lengths, [64, 128, 192, 200, 116]);
}

fn check_follower(max_segment_bytes: u64) {
    let follower = follower(max_segment_bytes);
    for takes_batches in [false, true] {
        for reads_compressed in [false, true] {
            let case = format!("{max_segment_bytes}, {takes_batches}, {reads_compressed}");
            let mut consumer = Consumer::new("default", &follower, takes_batches, reads_compressed);
            for max_bytes in [0, 1, 100, 200, 300, 8_220, 8_260, 10_000] {
                // It is the same if the answer is sent in small parts.
                let parts = [(1, 1), (100, 150), (200, 100)].map(|(pass, part)| {
                    consumer.session.portions = Portions { pass, part };
                    consumer.answers(100, max_bytes)
                });
                consumer.session.portions = Portions::default();
                let answers = consumer.answers(100, max_bytes);
                assert!(
                    parts.iter().all(|parts| *parts == answers),
                    "{case}: {parts:?}"
                );
                let mut got = answers.concat();
                got.truncate(7);
                assert!(got == expected(reads_compressed), "{case}: {got:?}");
            }
            assert!(consumer.batches.is_empty(), "{case}");
            if !reads_compressed {
                check_own_answers(&mut consumer, &case);
            }
        }
    }
}

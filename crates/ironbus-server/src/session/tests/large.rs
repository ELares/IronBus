// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for large messages and long answers. Every frame has to be small enough for the client, and no message may be left
//! out because of that.

use super::consumer::{auth, engine_with_stream, messages_and_batches, new_session, Received};
use super::*;
use ironbus_core::format::RECORD_XXH3_LEN;
use ironbus_core::format::{RECORD_HEADER_LEN, RECORD_TRAILER_LEN};
use ironbus_proto::frame::MAX_FRAME_LEN;
use ironbus_proto::message::{
    encode_pub_subject, encode_pub_to, PubSubjectBody, PubToBody, MAX_BATCH_LEN,
};
#[cfg(target_os = "linux")]
use ironbus_storage::fs::StdFs;

const MIB: usize = 1 << 20;

/// The most bytes that a message without key and headers can have if it has to fit into a batch.
const LARGEST_IN_A_BATCH: usize =
    MAX_BATCH_LEN - RECORD_HEADER_LEN - RECORD_XXH3_LEN - RECORD_TRAILER_LEN;

/// How a consumer gets messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Way {
    is_streaming: bool,
    takes_batches: bool,
}

const WAYS: [Way; 4] = [
    way(false, false),
    way(false, true),
    way(true, false),
    way(true, true),
];

const fn way(is_streaming: bool, takes_batches: bool) -> Way {
    Way {
        is_streaming,
        takes_batches,
    }
}

/// A broker without a limit for the bytes that a consumer can hold. All messages are in one segment.
struct Broker<F: Filesystem> {
    kind: &'static str,
    e: DirectEngine<F, ManualClock>,
}

impl<F: Filesystem + Clone + 'static> Broker<F> {
    fn new(kind: &'static str, fs: F) -> Self {
        let mut config = test_config();
        config.log.max_segment_bytes = 1 << 30;
        config.max_in_flight = 64;
        let e = engine_with_stream(kind, fs, ManualClock::new(), config);
        let e = DirectEngine::new(e);
        Broker { kind, e }
    }

    /// Stores a message, however large it is.
    fn store(&self, payload: &[u8]) {
        let stream = match self.kind {
            "default" => "",
            _ => "orders",
        };
        let message = Append {
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload,
        };
        let mut engine = self.e.engine_mut();
        engine.produce_in_stream(stream, &message).unwrap();
    }

    fn consumer(&self, way: Way) -> Consumer<'_, F> {
        let (mut session, connect) = new_session(self.kind, &auth());
        let mut out = Vec::new();
        session.process(&self.e, &connect, &mut out).unwrap();
        session.deliver_batch_enabled = way.takes_batches;
        session.compressed_delivery_enabled = true;
        session.streaming_enabled = way.is_streaming;
        if way.is_streaming {
            session.default_tier = ConsumeTier::Streaming;
        }
        #[cfg(target_os = "linux")]
        {
            session.splice_enabled = true;
        }
        let group = format!("{way:?}").replace(' ', "");
        let subscribe = match self.kind {
            "default" => frame(FrameType::Sub, group.as_bytes()),
            _ => sub_to_frame(b"orders", group.as_bytes()),
        };
        out.clear();
        session.process(&self.e, &subscribe, &mut out).unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        let e = &self.e;
        Consumer { e, session, way }
    }
}

/// What a consumer has got with several answers.
#[derive(Default)]
struct Read {
    messages: Vec<Received>,
    /// How many messages each batch has.
    batches: Vec<usize>,
    /// So many batches came straight from the disk.
    spliced: usize,
    /// The length of the largest frame.
    largest_frame: usize,
}

struct Consumer<'a, F: Filesystem> {
    e: &'a DirectEngine<F, ManualClock>,
    session: Session,
    way: Way,
}

impl<F: Filesystem + Clone + 'static> Consumer<'_, F> {
    /// Asks until it has so many messages. A streaming consumer goes on after the last one that it got.
    fn read(&mut self, count: usize) -> Read {
        let mut read = Read::default();
        while read.messages.len() < count {
            let answer = self.ask(read.messages.len() as u64);
            let (messages, batches) = messages_and_batches(&answer.frames);
            assert!(!messages.is_empty(), "{:?}: there is more", self.way);
            let frames = decode_all(&answer.frames).into_iter();
            let largest = frames.map(|(_, body)| 1 + body.len()).max();
            read.largest_frame = read.largest_frame.max(largest.unwrap());
            read.messages.extend(messages);
            read.batches.extend(batches);
            read.spliced += answer.spliced;
        }
        read
    }

    /// Asks for a hundred messages. A streaming consumer gets those from this offset on.
    fn ask(&mut self, start: u64) -> Pass {
        if self.way.is_streaming {
            self.send(&stream_fetch_frame(start, 100, 0))
        } else {
            self.send(&frame(FrameType::Flow, &100u32.to_le_bytes()))
        }
    }

    /// The answer can take several passes. This puts them together.
    fn send(&mut self, request: &[u8]) -> Pass {
        let passes = passes(&mut self.session, self.e, request).into_iter();
        let add = |mut all: Pass, next: Pass| {
            all.frames.extend(next.frames);
            all.spliced += next.spliced;
            all
        };
        passes.reduce(add).unwrap()
    }
}

/// Calls a check with a disk in memory. On Linux it also calls it with a real one, from which batches are spliced.
macro_rules! on_each_disk {
    ($check:ident, $case:expr) => {
        $check($case, InMemoryFs::new(), false);
        #[cfg(target_os = "linux")]
        {
            let dir = tempfile::tempdir().unwrap();
            $check($case, StdFs::new(dir.path().into()), true);
        }
    };
}

/// There can be more to send than fits into one frame. Long messages come one by one.
#[test]
fn a_long_answer_is_complete() {
    for kind in ["default", "named"] {
        on_each_disk!(check_long_answers, kind);
    }
}

fn check_long_answers<F>(kind: &'static str, fs: F, is_spliced: bool)
where
    F: Filesystem + Clone + 'static,
{
    let broker = Broker::new(kind, fs);
    for number in 0..18 {
        broker.store(&vec![number; MIB]);
    }
    for way in WAYS {
        let read = broker.consumer(way).read(18);
        assert_eq!(read.messages.len(), 18, "{kind}, {way:?}");
        for (number, (offset, _, payload)) in (0..18).zip(read.messages) {
            assert_eq!(offset, u64::from(number), "{kind}, {way:?}");
            assert!(payload == vec![number; MIB], "{kind}, {way:?}, {number}");
        }
        // A consumer of a group gets no batch with only one message.
        let is_batched = way.takes_batches && way.is_streaming;
        let expected = if is_batched { vec![1; 18] } else { vec![] };
        assert_eq!(read.batches, expected, "{kind}, {way:?}");
        let spliced = if is_spliced { expected.len() } else { 0 };
        assert_eq!(read.spliced, spliced, "{kind}, {way:?}");
    }
}

/// A batch is no longer than a part of an answer, so that the broker does not have to hold more than that.
#[test]
fn a_long_answer_has_several_batches() {
    for kind in ["default", "named"] {
        // A part has 1 MiB. 8 of the longer messages take exactly that in their log.
        on_each_disk!(check_batches, (kind, 80_000, [13, 13, 4]));
        on_each_disk!(check_batches, (kind, 131_020, [8, 8, 4]));
    }
}

fn check_batches<F>(case: (&'static str, usize, [u8; 3]), fs: F, is_spliced: bool)
where
    F: Filesystem + Clone + 'static,
{
    let (kind, size, expected) = case;
    let broker = Broker::new(kind, fs);
    let count = expected.iter().sum();
    for number in 0..count {
        broker.store(&vec![number; size]);
    }
    for way in WAYS {
        let read = broker.consumer(way).read(usize::from(count));
        for (number, (offset, _, payload)) in (0..count).zip(read.messages) {
            assert_eq!(offset, u64::from(number), "{case:?}, {way:?}");
            assert!(payload == vec![number; size], "{case:?}, {way:?}, {number}");
        }
        // Only the default stream has batches for groups.
        let is_batched = way.takes_batches && (way.is_streaming || kind == "default");
        let batches = if is_batched { &expected[..] } else { &[] };
        let batches: Vec<_> = batches.iter().map(|count| usize::from(*count)).collect();
        assert_eq!(read.batches, batches, "{case:?}, {way:?}");
        let spliced = if is_spliced { batches.len() } else { 0 };
        assert_eq!(read.spliced, spliced, "{case:?}, {way:?}");
    }
}

/// A record is larger than its message, so the largest messages do not fit into a batch.
#[test]
fn the_largest_message_can_be_delivered() {
    for size in [LARGEST_IN_A_BATCH, LARGEST_IN_A_BATCH + 1, MAX_MESSAGE_LEN] {
        on_each_disk!(check_large_message, size);
    }
}

fn check_large_message<F>(size: usize, fs: F, is_spliced: bool)
where
    F: Filesystem + Clone + 'static,
{
    let broker = Broker::new("default", fs);
    broker.store(&vec![1; size]);
    broker.store(&[2]);
    for way in WAYS {
        let read = broker.consumer(way).read(2);
        let messages = read.messages.iter();
        let sizes: Vec<_> = messages.map(|message| message.2.len()).collect();
        assert_eq!(sizes, [size, 1], "{way:?}");
        // A consumer of a group gets no batch with only one message.
        let is_batched = way.takes_batches && way.is_streaming;
        let is_large_one_batched = is_batched && size == LARGEST_IN_A_BATCH;
        let expected = vec![1; usize::from(is_batched) + usize::from(is_large_one_batched)];
        assert_eq!(read.batches, expected, "{way:?}, {size}");
        let spliced = if is_spliced { expected.len() } else { 0 };
        assert_eq!(read.spliced, spliced, "{way:?}, {size}");
        // The largest message fills its frame, and so does the largest one in a batch.
        let fills_a_frame = read.largest_frame == MAX_FRAME_LEN as usize;
        let expected = is_large_one_batched || size == MAX_MESSAGE_LEN;
        assert_eq!(fills_a_frame, expected, "{way:?}, {size}");
    }
}

/// If the consumer asks for less than fits into a frame, a batch has no more than that.
#[test]
fn a_batch_keeps_to_the_limit_of_the_request() {
    for kind in ["default", "named"] {
        on_each_disk!(check_limit, kind);
    }
}

fn check_limit<F>(kind: &'static str, fs: F, is_spliced: bool)
where
    F: Filesystem + Clone + 'static,
{
    let broker = Broker::new(kind, fs);
    for number in 0..10 {
        broker.store(&[number; 1000]);
    }
    let record = 1000 + RECORD_HEADER_LEN + RECORD_TRAILER_LEN;
    // At least one message is always sent.
    for (max_bytes, count) in [(1, 1), (3 * record - 1, 2), (3 * record, 3)] {
        let request = stream_fetch_frame(0, 100, max_bytes as u64);
        let answer = broker.consumer(way(true, true)).send(&request);
        let (_, batches) = messages_and_batches(&answer.frames);
        assert_eq!(batches, [count], "{kind}, {max_bytes}");
        assert_eq!(answer.spliced, usize::from(is_spliced), "{kind}");
    }
}

/// Turns a message into the body of the request that publishes it.
type Encode = fn(&[u8], &mut Vec<u8>);

/// A message that could not be delivered is refused, in whichever way it is published.
#[test]
fn a_message_that_is_too_large_is_refused() {
    let requests: [(FrameType, Encode); 4] = [
        (FrameType::Pub, |pub_body, out| {
            out.extend_from_slice(pub_body);
        }),
        (FrameType::PubTo, |pub_body, out| {
            let request = PubToBody {
                stream_id: b"orders",
                priority: 0,
                pub_body,
            };
            encode_pub_to(&request, out).unwrap();
        }),
        (FrameType::PubSubject, |pub_body, out| {
            let subject = b"a.b";
            encode_pub_subject(&PubSubjectBody { subject, pub_body }, out).unwrap();
        }),
        (FrameType::TxnPrepare, |pub_body, out| {
            let request = TxnPrepareBody {
                txn_id: b"t",
                stream_id: b"orders",
                pub_body,
            };
            encode_txn_prepare(&request, out).unwrap();
        }),
    ];
    for (verb, encode) in requests {
        let kind = if verb == FrameType::Pub {
            "default"
        } else {
            "named"
        };
        let broker = Broker::new(kind, InMemoryFs::new());
        if kind == "named" {
            let mut engine = broker.e.engine_mut();
            engine.bind_subject("orders", "a.*").unwrap();
        }
        let mut producer = broker.consumer(way(false, false));
        let mut send = |request: &[u8]| {
            let mut out = Vec::new();
            producer
                .session
                .process(&broker.e, request, &mut out)
                .unwrap();
            let (frame_type, body) = one_response(&out);
            (frame_type, String::from_utf8_lossy(&body).into_owned())
        };
        // The size is that of the key, the headers and the payload together.
        let mut publish = |size: usize| {
            let message = PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"key!",
                headers: b"hd",
                dedup: None,
                fire_and_forget: false,
                payload: &vec![1; size - 6],
            };
            let (mut pub_body, mut body) = (Vec::new(), Vec::new());
            encode_pub(&message, &mut pub_body).unwrap();
            encode(&pub_body, &mut body);
            send(&frame(verb, &body))
        };
        let (refused, why) = publish(MAX_MESSAGE_LEN + 1);
        assert_eq!(refused, FrameType::Err, "{verb:?}");
        let expected = "message too large: key, headers and payload have 16842723 bytes, and at most 16842722 can be delivered";
        assert_eq!(why, expected, "{verb:?}");
        let (accepted, why) = publish(MAX_MESSAGE_LEN);
        assert_ne!(accepted, FrameType::Err, "{verb:?}: {why}");
        if verb == FrameType::TxnPrepare {
            let (done, why) = send(&txn_resolve_frame(FrameType::TxnCommit, b"t"));
            assert_ne!(done, FrameType::Err, "{why}");
        }
        for way in WAYS {
            let answer = broker.consumer(way).ask(0);
            let (messages, _) = messages_and_batches(&answer.frames);
            let sizes: Vec<_> = messages.iter().map(|message| message.2.len()).collect();
            assert_eq!(sizes, [MAX_MESSAGE_LEN - 6], "{verb:?}, {way:?}");
        }
    }
}

/// A stream can have a message from the time when such large ones were accepted. It does not hold up those after it, and
/// the consumer of a group does not hold it.
#[test]
fn an_old_message_that_is_too_large_is_left_out() {
    let broker = Broker::new("default", InMemoryFs::new());
    broker.store(&vec![1; MAX_MESSAGE_LEN + 1]);
    broker.store(&[2]);
    for way in WAYS {
        let mut consumer = broker.consumer(way);
        let mut start = 0;
        if way.is_streaming {
            let text = b"message 0 is too large to be delivered";
            let answer = decode_all(&consumer.ask(start).frames);
            assert_eq!(answer, [(FrameType::Err, text.to_vec())], "{way:?}");
            start = 1;
        }
        let (messages, _) = messages_and_batches(&consumer.ask(start).frames);
        assert_eq!(messages, [(1, 0, vec![2])], "{way:?}");
        if !way.is_streaming {
            let held = held(&consumer.session, &broker.e);
            assert_eq!((held.messages, held.bytes), (1, 1), "{way:?}");
        }
    }
}

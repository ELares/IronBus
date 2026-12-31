// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for the subjects of messages: a consumer hears with which one each message was published, if it wants to know that.
//! A client of a tenant only gets names that it can use itself. And a producer can name both the stream and the subject.

use super::consumer::{engine_with_stream, key_for, new_session, request, TOKEN};
use super::*;
use ironbus_core::codec::decode_with_names;
use ironbus_core::compress::{compress_payload, CompressConfig};
use ironbus_proto::err::{decode_err_body, ServerErrorCode};
use ironbus_proto::message::{
    decode_deliver_batch, decode_deliver_subject, decode_info, encode_pub_subject, encode_pub_to,
    encode_sub_to, PubSubjectBody, PubToBody, SubToBody, MAX_PUB_TO_SUBJECT_LEN, MAX_STREAM_ID_LEN,
};
#[cfg(target_os = "linux")]
use ironbus_storage::fs::StdFs;
use std::sync::OnceLock;

/// The kinds of streams that have subjects for their messages.
const KINDS: [&str; 6] = [
    "default",
    "named",
    "partitioned",
    "priority",
    "default of a tenant",
    "named of a tenant",
];

/// The subjects of the messages in each of the streams. Some have none, because their producer has named the stream.
const SUBJECTS: [&str; 6] = [
    "orders.new",
    "",
    "orders.eu.paid",
    "orders.new",
    "",
    "orders.äöü",
];

/// The message with this offset is compressed.
const COMPRESSED: usize = 2;

/// A message as a consumer gets it.
#[derive(Debug, PartialEq, Eq)]
struct Received {
    offset: u64,
    payload: Vec<u8>,
    subject: String,
}

/// How a consumer gets messages.
#[derive(Clone, Copy, Debug)]
struct Way {
    /// The request with which it asks for them.
    verb: FrameType,
    takes_batches: bool,
    reads_compressed: bool,
    wants_subjects: bool,
}

impl Way {
    fn is_streaming(self) -> bool {
        self.verb == FrameType::StreamFetch
    }
}

/// All ways in which a consumer of such a stream can get messages.
fn ways(kind: &str) -> impl Iterator<Item = Way> {
    let has_parts = kind == "partitioned" || kind == "priority";
    let verbs = [FrameType::Flow, FrameType::Fetch, FrameType::StreamFetch];
    let count = if has_parts { 2 } else { 3 };
    (0..count * 8).map(move |number| Way {
        verb: verbs[number / 8],
        takes_batches: number & 1 != 0,
        reads_compressed: number & 2 != 0,
        wants_subjects: number & 4 != 0,
    })
}

/// The ones of a client that wants to know the subjects, and can read all messages.
fn ways_with_subjects(kind: &str) -> impl Iterator<Item = Way> {
    ways(kind).filter(|way| way.wants_subjects && way.reads_compressed)
}

/// A broker with one stream. The subjects below `orders` are bound to it.
struct Broker<F: Filesystem> {
    kind: &'static str,
    e: DirectEngine<F, ManualClock>,
    auth: Arc<AuthConfig>,
}

impl<F: Filesystem + Clone + 'static> Broker<F> {
    fn new(kind: &'static str, fs: F) -> Self {
        let mut config = test_config();
        config.max_in_flight = 64;
        config.log.max_segment_bytes = 1 << 30;
        let mut e = engine_with_stream(kind, fs, ManualClock::new(), config);
        let (stream, pattern) = match kind {
            "default" => ("", "orders.>"),
            "default of a tenant" => ("acme", "acme.orders.>"),
            "named of a tenant" => ("acme/orders", "acme.orders.>"),
            _ => ("orders", "orders.>"),
        };
        e.bind_subject(stream, pattern).unwrap();
        Broker {
            kind,
            e: DirectEngine::new(e),
            auth: mt_auth(&[(TOKEN, &[Scope::Publish, Scope::Subscribe], "acme")], &[]),
        }
    }

    /// Lets a new client publish a message with this subject. Without one, the message goes to the stream by its name.
    fn publish(&self, subject: &[u8], flags: RecordFlags, payload: &[u8]) -> (FrameType, Vec<u8>) {
        self.publish_as(None, subject, flags, payload)
    }

    fn publish_as(
        &self,
        dedup: Option<PubDedup<'_>>,
        subject: &[u8],
        flags: RecordFlags,
        payload: &[u8],
    ) -> (FrameType, Vec<u8>) {
        let (mut client, connect) = new_session(self.kind, &self.auth);
        answers(&mut client, &self.e, &connect);
        let message = PubBody {
            flags: flags.bits(),
            timestamp_ms: 7,
            // It goes to the partition that the consumers read.
            key: &key_for(1, 0),
            headers: b"hd",
            payload,
            dedup,
            fire_and_forget: false,
        };
        let (mut pub_body, mut body) = (Vec::new(), Vec::new());
        encode_pub(&message, &mut pub_body).unwrap();
        let verb = if subject.is_empty() {
            let to = PubToBody {
                stream_id: self.stream(),
                pub_body: &pub_body,
                ..PubToBody::default()
            };
            encode_pub_to(&to, &mut body).unwrap();
            FrameType::PubTo
        } else {
            let pub_body = &pub_body;
            encode_pub_subject(&PubSubjectBody { subject, pub_body }, &mut body).unwrap();
            FrameType::PubSubject
        };
        one_response(&answers(&mut client, &self.e, &frame(verb, &body)))
    }

    /// Publishes a message for each of the subjects. They can have numbers from their producer.
    fn publish_all(&self, are_numbered: bool) {
        for (number, subject) in SUBJECTS.into_iter().enumerate() {
            let (flags, stored) = stored(number);
            let subject = subject.as_bytes();
            let dedup = are_numbered.then_some(PubDedup {
                producer_id: PRODUCER,
                epoch: 0,
                msg_id: b"",
                seq: Some(number as u64),
            });
            let (reply, why) = self.publish_as(dedup, subject, flags, &stored);
            assert_eq!(reply, FrameType::PubAck, "{}: {why:?}", self.kind);
        }
    }

    fn consumer(&self, way: Way) -> Consumer<'_, F> {
        let (session, connect) = new_session(self.kind, &self.auth);
        let e = &self.e;
        let mut consumer = Consumer { e, session, way };
        answers(&mut consumer.session, e, &connect);
        let session = &mut consumer.session;
        session.deliver_batch_enabled = way.takes_batches;
        session.compressed_delivery_enabled = way.reads_compressed;
        session.subjects_enabled = way.wants_subjects;
        if way.is_streaming() {
            session.streaming_enabled = true;
            session.default_tier = ConsumeTier::Streaming;
        }
        #[cfg(target_os = "linux")]
        {
            session.splice_enabled = true;
        }
        // Each consumer reads all messages, in a group of its own.
        let group = format!("{way:?}").replace(' ', "");
        let to = SubToBody {
            stream_id: self.stream(),
            group: group.as_bytes(),
            partition: (self.kind == "partitioned").then_some(1),
            ..SubToBody::default()
        };
        let mut body = Vec::new();
        encode_sub_to(&to, &mut body).unwrap();
        let reply = answers(&mut consumer.session, e, &frame(FrameType::SubTo, &body));
        assert_eq!(one_response(&reply).0, FrameType::Ok, "{}", self.kind);
        consumer
    }

    /// What a client calls the stream.
    fn stream(&self) -> &'static [u8] {
        if self.kind.starts_with("default") {
            b""
        } else {
            b"orders"
        }
    }

    fn producer(&self) -> Producer<'_, F> {
        let (mut session, connect) = new_session(self.kind, &self.auth);
        answers(&mut session, &self.e, &connect);
        Producer {
            e: &self.e,
            session,
        }
    }

    /// The names that only the broker uses for the subjects of this stream begin like this.
    fn prefix(&self) -> Option<&'static [u8]> {
        let is_tenant = self.kind.ends_with("of a tenant");
        is_tenant.then_some(b"acme.")
    }
}

/// The payload of a message as it was before anybody has compressed it.
fn plain(number: usize) -> Vec<u8> {
    if number == COMPRESSED {
        return lz4_compressible_payload();
    }
    format!("message {number}").into_bytes()
}

/// The same as its producer sends it.
fn stored(number: usize) -> (RecordFlags, Vec<u8>) {
    let plain = plain(number);
    if number != COMPRESSED {
        return (RecordFlags::EMPTY, plain);
    }
    let compressed = compress_payload(&plain, &CompressConfig::default()).unwrap();
    (compressed.flag(), compressed.stored)
}

/// A client that names the stream of each message.
struct Producer<'a, F: Filesystem> {
    e: &'a DirectEngine<F, ManualClock>,
    session: Session,
}

/// Why a message was refused.
#[derive(Debug, PartialEq, Eq)]
struct Refused {
    code: Option<ServerErrorCode>,
    message: String,
}

impl<F: Filesystem + Clone + 'static> Producer<'_, F> {
    /// Publishes a message there, and returns its offset, and whether it was there already.
    fn publish(
        &mut self,
        to: &PubToBody<'_>,
        message: &PubBody<'_>,
    ) -> Result<(u64, bool), Refused> {
        let mut pub_body = Vec::new();
        encode_pub(message, &mut pub_body).unwrap();
        let to = PubToBody {
            pub_body: &pub_body,
            ..*to
        };
        let mut body = Vec::new();
        encode_pub_to(&to, &mut body).unwrap();
        let request = frame(FrameType::PubTo, &body);
        let (reply, body) = one_response(&answers(&mut self.session, self.e, &request));
        if reply == FrameType::Err {
            let error = decode_err_body(&body);
            return Err(Refused {
                code: error.code,
                message: error.message.into_owned(),
            });
        }
        let offset = decode_pub_ack(&body).unwrap().offset;
        Ok((offset, reply == FrameType::PubAckDuplicate))
    }
}

/// A message with a key that puts it into the partition that the consumers read.
fn message(payload: &[u8]) -> PubBody<'_> {
    static KEY: OnceLock<[u8; 4]> = OnceLock::new();
    PubBody {
        flags: 0,
        timestamp_ms: 7,
        key: KEY.get_or_init(|| key_for(1, 0)),
        headers: b"hd",
        dedup: None,
        fire_and_forget: false,
        payload,
    }
}

struct Consumer<'a, F: Filesystem> {
    e: &'a DirectEngine<F, ManualClock>,
    session: Session,
    way: Way,
}

/// What a consumer gets with one answer.
struct Answer {
    messages: Vec<Received>,
    /// The kind of frame in which each of them came.
    frames: Vec<FrameType>,
    batches: usize,
    /// So many batches came straight from the disk.
    spliced: usize,
    bytes: Vec<u8>,
}

impl<F: Filesystem + Clone + 'static> Consumer<'_, F> {
    /// Asks once for a hundred messages.
    fn ask(&mut self) -> Answer {
        let request = match self.way.verb {
            FrameType::StreamFetch => stream_fetch_frame(0, 100, 0),
            verb => request(verb, 100),
        };
        let passes = passes(&mut self.session, self.e, &request);
        let spliced = passes.iter().map(|pass| pass.spliced).sum();
        let bytes: Vec<u8> = passes.into_iter().flat_map(|pass| pass.frames).collect();
        let (mut messages, mut frames, mut batches) = (Vec::new(), Vec::new(), 0);
        for (frame_type, body) in decode_all(&bytes) {
            match frame_type {
                FrameType::Deliver => {
                    let message = decode_deliver(&body).unwrap();
                    messages.push(received(&message, b""));
                }
                FrameType::DeliverSubject => {
                    let (subject, message) = decode_deliver_subject(&body).unwrap();
                    assert!(!subject.is_empty(), "this is what `Deliver` is for");
                    messages.push(received(&message, subject));
                }
                FrameType::DeliverBatch => {
                    messages.extend(messages_in_batch(&body));
                    batches += 1;
                }
                _ => assert_eq!(frame_type, FrameType::FlowEnd),
            }
            frames.resize(messages.len(), frame_type);
        }
        assert_eq!(flow_end_count(&bytes) as usize, messages.len());
        Answer {
            messages,
            frames,
            batches,
            spliced,
            bytes,
        }
    }
}

fn received(message: &DeliverBody<'_>, subject: &[u8]) -> Received {
    let (time, key, headers) = (message.timestamp_ms, message.key, message.headers);
    assert_eq!((time, key, headers), (7, &key_for(1, 0)[..], &b"hd"[..]));
    Received {
        offset: message.offset,
        payload: message.payload.to_vec(),
        subject: String::from_utf8(subject.to_vec()).unwrap(),
    }
}

fn messages_in_batch(body: &[u8]) -> Vec<Received> {
    let (header, mut rest) = decode_deliver_batch(body).unwrap();
    let mut messages = Vec::new();
    for offset in header.first_offset.. {
        if rest.is_empty() {
            break;
        }
        let (record, subject, _, len) = decode_with_names(rest).unwrap();
        let message = DeliverBody {
            offset,
            generation: header.generation,
            flags: record.flags.bits(),
            timestamp_ms: record.timestamp_ms,
            key: record.key,
            headers: record.headers,
            payload: record.payload,
        };
        messages.push(received(&message, subject));
        rest = &rest[len..];
    }
    messages
}

fn contains(bytes: &[u8], text: &[u8]) -> bool {
    bytes.windows(text.len()).any(|found| found == text)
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

/// It does not matter how a consumer gets its messages, and in what kind of stream they are.
#[test]
fn a_consumer_hears_the_subject_of_each_message() {
    for kind in KINDS {
        for are_numbered in [false, true] {
            on_each_disk!(check_each_way, (kind, are_numbered));
        }
    }
}

fn check_each_way<F>((kind, are_numbered): (&'static str, bool), fs: F, is_spliced: bool)
where
    F: Filesystem + Clone + 'static,
{
    let broker = Broker::new(kind, fs);
    broker.publish_all(are_numbered);
    for way in ways(kind) {
        // What a message has as a mark of its producer must not be sent.
        check_way(&broker, way, is_spliced && !are_numbered);
    }
}

fn check_way<F: Filesystem + Clone + 'static>(broker: &Broker<F>, way: Way, is_spliced: bool) {
    let case = format!("{}, {way:?}", broker.kind);
    let answer = broker.consumer(way).ask();
    let is_in_batch = |number: usize| answer.frames.get(number) == Some(&FrameType::DeliverBatch);
    let hears = |number| way.wants_subjects || is_in_batch(number);
    let subjects = SUBJECTS.into_iter().enumerate();
    let expected: Vec<_> = subjects
        .map(|(number, subject)| Received {
            offset: number as u64,
            payload: if way.reads_compressed {
                stored(number).1
            } else {
                plain(number)
            },
            // A batch has the records as they are on the disk. A client that does not know subjects does not look at them.
            subject: (if hears(number) { subject } else { "" }).to_owned(),
        })
        .collect();
    assert_eq!(answer.messages, expected, "{case}");
    // A client that has not asked for it may not know the frame.
    let has_subjects = answer.frames.contains(&FrameType::DeliverSubject);
    assert!(way.wants_subjects || !has_subjects, "{case}");
    // Work groups only get batches from the default stream, and also of what is around a message that the client cannot read.
    let has_batches = match (broker.kind, way.is_streaming()) {
        ("default" | "named", true) => way.reads_compressed,
        ("default", false) => true,
        _ => false,
    };
    assert_eq!(
        answer.batches > 0,
        way.takes_batches && has_batches,
        "{case}"
    );
    let expected = if is_spliced { answer.batches } else { 0 };
    assert_eq!(answer.spliced, expected, "{case}");
    if let Some(prefix) = broker.prefix() {
        assert!(!contains(&answer.bytes, prefix), "{case}: a foreign name");
    }
}

/// The names of the subjects are the only reason to send the messages of a tenant one by one.
#[test]
fn a_tenant_still_gets_batches_without_subjects() {
    for kind in ["default of a tenant", "named of a tenant"] {
        on_each_disk!(check_batches_of_a_tenant, kind);
    }
}

fn check_batches_of_a_tenant<F>(kind: &'static str, fs: F, is_spliced: bool)
where
    F: Filesystem + Clone + 'static,
{
    let broker = Broker::new(kind, fs);
    let way = Way {
        verb: FrameType::StreamFetch,
        takes_batches: true,
        reads_compressed: true,
        wants_subjects: true,
    };
    for number in 0..3 {
        broker.publish(b"", RecordFlags::EMPTY, &plain(number));
        let answer = broker.consumer(way).ask();
        assert_eq!(
            (answer.batches, answer.messages.len()),
            (1, number + 1),
            "{kind}"
        );
        assert!(!answer.frames.contains(&FrameType::Deliver), "{kind}");
        assert_eq!(answer.spliced, usize::from(is_spliced), "{kind}");
    }
}

/// The subjects come only if the client has asked for them, and the broker says that it knows them.
#[test]
fn a_client_asks_for_subjects_when_it_connects() {
    for wants_subjects in [false, true] {
        let broker = Broker::new("default", InMemoryFs::new());
        broker.publish(b"orders.new", RecordFlags::EMPTY, b"1");
        let connect = ConnectBody {
            wants_subjects,
            ..ConnectBody::default()
        };
        let mut body = Vec::new();
        encode_connect(&connect, &mut body);
        let mut session = Session::new();
        let mut ask = |request: &[u8]| answers(&mut session, &broker.e, request);
        let (_, info) = one_response(&ask(&frame(FrameType::Connect, &body)));
        let info = decode_info(&info).unwrap();
        assert!(info.subjects && info.pub_to_subject);
        ask(&frame(FrameType::Sub, b"g"));
        let (delivered, _) = one_response(&ask(&request(FrameType::Flow, 1)));
        let expected = if wants_subjects {
            FrameType::DeliverSubject
        } else {
            FrameType::Deliver
        };
        assert_eq!(delivered, expected);
    }
}

/// A consumer that only wants some of the messages also hears their subjects.
#[test]
fn a_consumer_with_a_filter_hears_which_subject_it_was() {
    for kind in [
        "default",
        "named",
        "default of a tenant",
        "named of a tenant",
    ] {
        let broker = Broker::new(kind, InMemoryFs::new());
        broker.publish_all(false);
        let (mut session, connect) = new_session(kind, &broker.auth);
        answers(&mut session, &broker.e, &connect);
        session.subject_filter_enabled = true;
        session.subjects_enabled = true;
        let filter = subsub_frame(b"orders.*", b"g", 1);
        let reply = answers(&mut session, &broker.e, &filter);
        assert_eq!(one_response(&reply).0, FrameType::Ok, "{kind}");
        let answer = answers(&mut session, &broker.e, &request(FrameType::Flow, 100));
        let subjects: Vec<_> = decode_all(&answer)
            .iter()
            .filter(|(frame_type, _)| *frame_type == FrameType::DeliverSubject)
            .map(|(_, body)| decode_deliver_subject(body).unwrap().0.to_vec())
            .collect();
        let expected = ["orders.new", "orders.new", "orders.äöü"];
        assert_eq!(
            subjects,
            expected.map(|text| text.as_bytes().to_vec()),
            "{kind}"
        );
        assert_eq!(flow_end_count(&answer), 3, "{kind}");
    }
}

/// A consumer that reads the stream of another tenant only hears of subjects that its own tenant has imported, with the names
/// that they have there.
#[test]
fn a_consumer_of_another_tenant_hears_the_names_of_its_own_one() {
    const PRODUCER_TOKEN: &[u8] = b"token of acme";
    const READER: &[u8] = b"token of globex";
    const STREAM_READER: &[u8] = b"token of initech";
    let both = &[Scope::Publish, Scope::Subscribe][..];
    let auth = share_auth(
        &[
            (PRODUCER_TOKEN, both, "acme"),
            (READER, both, "globex"),
            (STREAM_READER, both, "initech"),
        ],
        &[
            (
                "acme",
                export_stream("orders", aud(&["globex", "initech"]), true, false),
            ),
            (
                "acme",
                export_subject("orders.eu.>", aud(&["globex"]), true, false),
            ),
        ],
        &[
            ("globex", import_stream("acme", "orders", "theirs")),
            ("globex", import_subject("acme", "orders.eu", "europe")),
            ("initech", import_stream("acme", "orders", "theirs")),
        ],
    );
    let e = DirectEngine::new(engine());
    e.engine_mut().declare_stream("acme/orders").unwrap();
    e.engine_mut()
        .bind_subject("acme/orders", "acme.orders.>")
        .unwrap();
    let mut producer = mt_session(&e, &auth, 1, PRODUCER_TOKEN, true);
    for subject in [&b"orders.eu.new"[..], b"orders.us.new", b"orders.eu"] {
        let reply = answers(&mut producer, &e, &pubsub_frame(subject, b"m"));
        assert_eq!(one_response(&reply).0, FrameType::PubAck);
    }
    let subjects = |token: &[u8], stream: &[u8]| {
        let mut consumer = mt_session(&e, &auth, 2, token, true);
        consumer.subjects_enabled = true;
        consumer.streaming_enabled = true;
        consumer.deliver_batch_enabled = true;
        consumer.default_tier = ConsumeTier::Streaming;
        let reply = answers(&mut consumer, &e, &sub_to_frame(stream, b"g"));
        assert_eq!(one_response(&reply).0, FrameType::Ok);
        let answer = answers(&mut consumer, &e, &stream_fetch_frame(0, 100, 0));
        assert_eq!(flow_end_count(&answer), 3);
        assert!(!contains(&answer, b"acme"));
        let frames = decode_all(&answer).into_iter();
        frames
            .take(3)
            .map(|(frame_type, body)| match frame_type {
                FrameType::DeliverSubject => {
                    let (subject, _) = decode_deliver_subject(&body).unwrap();
                    String::from_utf8(subject.to_vec()).unwrap()
                }
                _ => String::new(),
            })
            .collect::<Vec<_>>()
    };
    let all = ["orders.eu.new", "orders.us.new", "orders.eu"];
    assert_eq!(subjects(PRODUCER_TOKEN, b"orders"), all);
    // The export has the subjects below this one, but not this one itself.
    assert_eq!(subjects(READER, b"theirs"), ["europe.new", "", ""]);
    assert_eq!(subjects(STREAM_READER, b"theirs"), ["", "", ""]);
}

/// Each message that the broker accepts can be delivered with its subject.
#[test]
fn a_message_has_to_fit_into_a_frame_with_its_subject() {
    let subject = b"orders.new";
    for kind in ["default", "partitioned", "named of a tenant"] {
        let broker = Broker::new(kind, InMemoryFs::new());
        // A client without a tenant gets the name that the broker uses. The key has 4 bytes, and the headers have 2.
        let prefix = broker.prefix().map_or(0, <[u8]>::len);
        let most = MAX_MESSAGE_LEN - 2 - prefix - subject.len() - 6;
        let (reply, why) = broker.publish(subject, RecordFlags::EMPTY, &vec![1; most + 1]);
        assert_eq!(reply, FrameType::Err, "{kind}");
        let expected = "message too large: subject, key, headers and payload have 16842723 bytes, and at most 16842722 can be delivered";
        assert_eq!(String::from_utf8(why).unwrap(), expected, "{kind}");
        let (reply, _) = broker.publish(subject, RecordFlags::EMPTY, &vec![1; most]);
        assert_eq!(reply, FrameType::PubAck, "{kind}");
        for way in ways_with_subjects(kind) {
            let answer = broker.consumer(way).ask();
            let messages = answer.messages.iter();
            let got: Vec<_> = messages
                .map(|it| (it.payload.len(), &it.subject[..]))
                .collect();
            assert_eq!(got, [(most, "orders.new")], "{kind}, {way:?}");
        }
    }
}

/// A request that names the stream, too, has less room for the message than a delivery. But the broker can put the name of a
/// tenant in front of the subject.
#[test]
fn the_name_of_a_tenant_can_make_a_message_too_large() {
    let tenant = "t".repeat(64);
    let e = DirectEngine::new(engine());
    let auth = mt_auth(&[(TOKEN, &[Scope::Publish], &tenant)], &[]);
    let mut producer = Producer {
        e: &e,
        session: mt_session(&e, &auth, 1, TOKEN, true),
    };
    let to = PubToBody {
        subject: b"a",
        ..PubToBody::default()
    };
    // The key has 4 bytes, the headers have 2, and the subject has 66 and their number.
    let most = MAX_MESSAGE_LEN - 6 - 2 - 66;
    let refused = producer.publish(&to, &message(&vec![1; most + 1]));
    let expected = "message too large: subject, key, headers and payload have 16842723 bytes, and at most 16842722 can be delivered";
    assert_eq!(refused.unwrap_err().message, expected);
    let stored = producer.publish(&to, &message(&vec![1; most]));
    assert_eq!(stored, Ok((0, false)));
}

/// A stream can have a message from the time when such large ones were accepted. Then a consumer gets the message without its
/// subject.
#[test]
fn an_old_message_that_does_not_fit_with_its_subject_comes_without_it() {
    let broker = Broker::new("named", InMemoryFs::new());
    for payload in [vec![1; MAX_MESSAGE_LEN - 6], vec![2]] {
        let message = Append {
            timestamp_ms: 7,
            flags: RecordFlags::EMPTY,
            key: &key_for(1, 0),
            headers: b"hd",
            payload: &payload,
        };
        let mut e = broker.e.engine_mut();
        e.produce_in_stream_with_subject("orders", &message, b"orders.new")
            .unwrap();
    }
    for way in ways_with_subjects("named") {
        let answer = broker.consumer(way).ask();
        let messages = answer.messages.iter();
        let got: Vec<_> = messages
            .map(|it| (it.payload.len(), &it.subject[..]))
            .collect();
        assert_eq!(
            got,
            [(MAX_MESSAGE_LEN - 6, ""), (1, "orders.new")],
            "{way:?}"
        );
    }
}

/// The name of the tenant comes on top of the most bytes that a client can send as a subject.
#[test]
fn the_longest_subject_comes_back_in_full() {
    let longest = [b"orders.", &[b'x'; MAX_STREAM_ID_LEN - 7][..]].concat();
    let too_long = [&longest[..], b"x"].concat();
    for kind in KINDS {
        let broker = Broker::new(kind, InMemoryFs::new());
        let (reply, _) = broker.publish(&too_long, RecordFlags::EMPTY, b"m");
        assert_eq!(reply, FrameType::Err, "{kind}");
        let (reply, _) = broker.publish(&longest, RecordFlags::EMPTY, b"m");
        assert_eq!(reply, FrameType::PubAck, "{kind}");
        for way in ways_with_subjects(kind) {
            let messages = broker.consumer(way).ask().messages;
            assert_eq!(messages.len(), 1, "{kind}, {way:?}");
            assert_eq!(messages[0].subject.as_bytes(), longest, "{kind}, {way:?}");
        }
    }
}

/// If a message names the stream and the subject, it does not matter where the subject leads to. All else is as with other
/// messages: they can have numbers, which can leave some out, and a level.
#[test]
fn a_message_goes_to_the_stream_that_it_names_with_any_subject() {
    const SUBJECTS: [&str; 5] = [
        "orders.new",
        "others.new",
        "nobody.knows.this",
        "",
        "orders.äöü",
    ];
    for kind in KINDS {
        let broker = Broker::new(kind, InMemoryFs::new());
        let (stream, pattern) = match broker.prefix() {
            Some(_) => ("acme/others", "acme.others.>"),
            None => ("others", "others.>"),
        };
        broker.e.engine_mut().declare_stream(stream).unwrap();
        broker.e.engine_mut().bind_subject(stream, pattern).unwrap();
        let mut producer = broker.producer();
        for (number, subject) in SUBJECTS.into_iter().enumerate() {
            let number = number as u64;
            let to = PubToBody {
                stream_id: broker.stream(),
                // The second level is the highest one.
                priority: 1,
                subject: subject.as_bytes(),
                after: (number > 0).then(|| number * 10 - 10),
                ..PubToBody::default()
            };
            let identity = PubDedup {
                producer_id: PRODUCER,
                epoch: 0,
                msg_id: b"",
                seq: Some(number * 10),
            };
            let payload = number.to_le_bytes();
            let message = PubBody {
                dedup: Some(identity),
                ..message(&payload)
            };
            let first = producer.publish(&to, &message).unwrap();
            assert_eq!(first, (first.0, false), "{kind}, {subject}");
            // The producer has not got the answer, and sends the message again.
            let second = producer.publish(&to, &message);
            assert_eq!(second, Ok((first.0, true)), "{kind}, {subject}");
        }
        if kind == "priority" {
            // This one is the last in the stream, but it comes from the lowest level.
            let to = PubToBody {
                stream_id: broker.stream(),
                subject: b"low",
                ..PubToBody::default()
            };
            producer.publish(&to, &message(b"low")).unwrap();
        }
        for way in ways_with_subjects(kind) {
            let answer = broker.consumer(way).ask();
            let got: Vec<_> = answer.messages.iter().map(|it| &it.subject[..]).collect();
            let low = if kind == "priority" {
                &["low"][..]
            } else {
                &[]
            };
            assert_eq!(got, [&SUBJECTS[..], low].concat(), "{kind}, {way:?}");
        }
    }
}

/// What the broker does not take. The connection goes on.
#[test]
fn a_subject_in_a_named_stream_has_to_be_a_subject() {
    let level = |level: u8| level << PUB_FLAG_ACK_LEVEL_SHIFT;
    let deep = ["x"; 33].join(".");
    let long = vec![b'x'; MAX_PUB_TO_SUBJECT_LEN];
    for kind in KINDS {
        let broker = Broker::new(kind, InMemoryFs::new());
        let mut producer = broker.producer();
        let mut publish = |subject: &[u8], flags| {
            let to = PubToBody {
                stream_id: broker.stream(),
                subject,
                ..PubToBody::default()
            };
            let message = PubBody {
                flags,
                ..message(b"m")
            };
            producer.publish(&to, &message)
        };
        // The name of the tenant is one more part of the subject.
        let deepest = deep.len() - if broker.prefix().is_some() { 4 } else { 2 };
        for wrong in [
            "orders.*",
            ">",
            "orders..new",
            ".",
            "a\tb",
            &deep[..deepest + 2],
        ] {
            let refused = publish(wrong.as_bytes(), 0).unwrap_err();
            let code = Some(ServerErrorCode::InvalidSubject);
            assert_eq!(refused.code, code, "{kind}, {wrong}: {refused:?}");
        }
        for (subject, flags, why) in [
            (&b"\xff"[..], 0, "subject must be valid UTF-8"),
            (b"a", level(1), "supports only server-ack (level 1)"),
            (b"a", level(2), "supports only server-ack (level 1)"),
        ] {
            let refused = publish(subject, flags).unwrap_err();
            assert_eq!(refused.code, None, "{kind}: {refused:?}");
            assert!(refused.message.ends_with(why), "{kind}: {refused:?}");
        }
        for (offset, right) in [&deep.as_bytes()[..deepest], &long].into_iter().enumerate() {
            assert_eq!(publish(right, 0), Ok((offset as u64, false)), "{kind}");
        }
    }
}

/// The subject of a message has to belong to the same tenant as the stream. For a stream of another tenant, both have to be
/// imported, and the other tenant finds its own name of the subject there.
#[test]
fn a_stream_and_a_subject_belong_to_the_same_tenant() {
    const ACME: &[u8] = b"token of acme";
    const GLOBEX: &[u8] = b"token of globex";
    let both = &[Scope::Publish, Scope::Subscribe][..];
    let to_globex = || aud(&["globex"]);
    let auth = share_auth(
        &[(ACME, both, "acme"), (GLOBEX, both, "globex")],
        &[
            ("acme", export_stream("orders", to_globex(), true, true)),
            ("acme", export_subject("orders.>", to_globex(), true, true)),
            ("acme", export_subject("news.>", to_globex(), true, false)),
            ("initech", export_subject("jobs.>", to_globex(), true, true)),
        ],
        &[
            ("globex", import_stream("acme", "orders", "theirs")),
            ("globex", import_subject("acme", "orders", "sold")),
            ("globex", import_subject("acme", "news", "news")),
            ("globex", import_subject("initech", "jobs", "jobs")),
        ],
    );
    let e = DirectEngine::new(engine());
    let session = mt_session(&e, &auth, 1, GLOBEX, true);
    let mut globex = Producer { e: &e, session };
    let mut publish = |stream: &[u8], subject: &[u8]| {
        let to = PubToBody {
            stream_id: stream,
            subject,
            ..PubToBody::default()
        };
        let published = globex.publish(&to, &message(b"m"));
        published.map_err(|refused| {
            assert_eq!(refused.code, Some(ServerErrorCode::ImportNotGranted));
            refused.message
        })
    };
    let not_granted = Err(IMPORT_NOT_GRANTED.to_owned());
    let not_the_same =
        Err("the stream and the subject of a message have to belong to the same tenant".to_owned());
    for (stream, subject, expected) in [
        (&b"theirs"[..], &b"sold.new"[..], Ok((0, false))),
        (b"theirs", b"news.today", not_granted.clone()),
        (b"theirs", b"jobs.new", not_the_same.clone()),
        (b"theirs", b"own.new", not_the_same.clone()),
        (b"theirs", b"", Ok((1, false))),
        (b"own", b"own.new", Ok((0, false))),
        (b"own", b"sold.new", not_the_same.clone()),
        (b"own", b"news.today", not_granted),
        (b"", b"own.new", Ok((0, false))),
        (b"", b"sold.new", not_the_same),
    ] {
        let case = format!("{stream:?}, {subject:?}");
        assert_eq!(publish(stream, subject), expected, "{case}");
    }
    // Nobody finds a name there that it does not use itself.
    let subjects = |token, stream| {
        let mut session = mt_session(&e, &auth, 2, token, true);
        session.subjects_enabled = true;
        answers(&mut session, &e, &sub_to_frame(stream, b"g"));
        let answer = answers(&mut session, &e, &request(FrameType::Flow, 10));
        let frames = decode_all(&answer).into_iter();
        let subjects = frames.filter(|(kind, _)| *kind == FrameType::DeliverSubject);
        subjects
            .map(|(_, body)| decode_deliver_subject(&body).unwrap().0.to_vec())
            .collect::<Vec<_>>()
    };
    assert_eq!(subjects(ACME, b"orders"), [b"orders.new"]);
    assert_eq!(subjects(GLOBEX, b"theirs"), [b"sold.new"]);
    assert_eq!(subjects(GLOBEX, b"own"), [b"own.new"]);
}

/// In a log that streams share, a message can have the name of its stream or a subject. So only the default stream has subjects
/// there. The broker says so instead of losing them.
#[test]
fn a_named_stream_in_a_shared_log_has_no_subjects() {
    let broker = Broker {
        kind: "shared",
        e: DirectEngine::new(engine_with_stream(
            "shared",
            InMemoryFs::new(),
            ManualClock::new(),
            test_config(),
        )),
        auth: mt_auth(&[], &[]),
    };
    let mut producer = broker.producer();
    let mut publish = |stream_id, subject| {
        let to = PubToBody {
            stream_id,
            subject,
            ..PubToBody::default()
        };
        producer.publish(&to, &message(b"m"))
    };
    let refused = publish(&b"orders"[..], &b"orders.new"[..]).unwrap_err();
    assert_eq!(refused.code, Some(ServerErrorCode::Storage));
    let why = "a subject for a message of a named stream (#594) is not supported in the shared-WAL";
    assert!(refused.message.contains(why), "{refused:?}");
    assert_eq!(publish(b"orders", b""), Ok((0, false)));
    assert_eq!(publish(b"", b"orders.new"), Ok((0, false)));
}

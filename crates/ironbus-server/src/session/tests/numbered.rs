// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for producers that give their messages numbers, and for the ids that a producer can have.

use super::consumer::{auth, engine_with_stream, new_session, subscribe_frame, TOKEN};
use super::*;
use ironbus_core::compress::Codec;
use ironbus_core::delay::{encode_delay_headers, Delay};
use ironbus_core::ttl::{encode_ttl_headers, Ttl};
use ironbus_proto::message::{encode_pub_subject, encode_pub_to, PubSubjectBody, PubToBody};

/// A `producer_id`, a `msg_id` and a number.
type Identity<'a> = (&'a [u8], &'a [u8], Option<u64>);

/// Turns a message into the body of the request that publishes it.
type Encode = fn(&[u8], &mut Vec<u8>);

/// All requests that publish a message. It goes to the default stream or to `orders`.
pub(super) const PUBLISHES: [(FrameType, Encode); 4] = [
    (FrameType::Pub, |pub_body, out| {
        out.extend_from_slice(pub_body);
    }),
    (FrameType::PubTo, |pub_body, out| {
        let request = PubToBody {
            stream_id: b"orders",
            pub_body,
            ..PubToBody::default()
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

/// The id of the producer that stores the message of the transaction `t`.
const TXN_PRODUCER: &[u8] = b"\0ironbus-txn:t";

type TestEngine<C> = DirectEngine<InMemoryFs, C>;

fn message(payload: &[u8]) -> PubBody<'_> {
    PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"key!",
        headers: b"hd",
        dedup: None,
        fire_and_forget: false,
        payload,
    }
}

fn number(producer_id: &[u8], seq: u64) -> PubDedup<'_> {
    PubDedup {
        producer_id,
        epoch: 0,
        msg_id: b"",
        seq: Some(seq),
    }
}

fn encoded(message: &PubBody<'_>) -> Vec<u8> {
    let mut body = Vec::new();
    encode_pub(message, &mut body).unwrap();
    body
}

/// A client that has connected.
fn client<C: Clock + Clone + 'static>(kind: &str, e: &TestEngine<C>) -> Session {
    let (mut session, connect) = new_session(kind, &auth());
    answers(&mut session, e, &connect);
    session
}

/// The answer to one request. That of an error is its text.
fn ask<C: Clock + Clone + 'static>(
    session: &mut Session,
    e: &TestEngine<C>,
    verb: FrameType,
    body: &[u8],
) -> (FrameType, Vec<u8>) {
    one_response(&answers(session, e, &frame(verb, body)))
}

/// The broker has to remember the ids, so they are not too long. A number needs an id to count for. And clients cannot use
/// the ids of the broker itself. This is so in whichever way a message is published.
#[test]
fn a_producer_needs_an_id_that_it_can_have() {
    let (long, reserved) = (
        [b'x'; 257],
        "this producer_id is reserved for the broker itself",
    );
    let without_id = "idempotent sequence requires a non-empty producer_id";
    let without_msg_id = "a message without a sequence requires a non-empty msg_id";
    let refused: [(Identity<'_>, &str); 9] = [
        ((b"p", b"", None), without_msg_id),
        ((b"", b"", None), without_msg_id),
        ((&long, b"", None), "producer_id too long"),
        ((&long, b"", Some(0)), "producer_id too long"),
        ((b"p", &long, None), "msg_id too long"),
        ((b"", b"", Some(0)), without_id),
        ((TXN_PRODUCER, b"", Some(0)), reserved),
        ((TXN_PRODUCER, b"id", None), reserved),
        ((b"\0ironbus-", b"", Some(0)), reserved),
    ];
    let accepted: [Identity<'_>; 6] = [
        (&long[1..], b"", Some(0)),
        (b"p", &long[1..], None),
        (b"", b"id", None),
        (b"\0ironbus", b"", Some(0)),
        (b"ironbus-txn:t", b"", Some(0)),
        (b"\0", b"", Some(0)),
    ];
    for (verb, encode) in PUBLISHES {
        let kind = if verb == FrameType::Pub {
            "default"
        } else {
            "named"
        };
        let mut engine =
            engine_with_stream(kind, InMemoryFs::new(), ManualClock::new(), test_config());
        engine.bind_subject("orders", "a.*").unwrap();
        let e = DirectEngine::new(engine);
        let mut session = client(kind, &e);
        let mut publish = |(producer_id, msg_id, seq): Identity<'_>| {
            let dedup = PubDedup {
                producer_id,
                epoch: 0,
                msg_id,
                seq,
            };
            let message = PubBody {
                dedup: Some(dedup),
                ..message(b"x")
            };
            let mut body = Vec::new();
            encode(&encoded(&message), &mut body);
            ask(&mut session, &e, verb, &body)
        };
        let count = || {
            let mut e = e.engine_mut();
            let is_prepared = e.open_transactions() as u64;
            is_prepared + e.stream_head("").get() + e.stream_head("orders").get()
        };
        for (identity, why) in refused {
            let answer = publish(identity);
            assert_eq!(
                answer,
                (FrameType::Err, why.as_bytes().to_vec()),
                "{verb:?}"
            );
        }
        assert_eq!(count(), 0, "{verb:?}");
        for identity in accepted {
            let (frame_type, body) = publish(identity);
            assert_ne!(
                frame_type,
                FrameType::Err,
                "{verb:?}, {identity:?}: {body:?}"
            );
        }
        // Each request to prepare the transaction is the same one.
        let expected = if verb == FrameType::TxnPrepare { 1 } else { 6 };
        assert_eq!(count(), expected, "{verb:?}");
    }
}

/// Whichever way a message is published, and to whichever stream: it is stored once, and the producer gets the same answers.
#[test]
fn a_message_that_comes_again_is_confirmed_but_not_stored() {
    let [publish, publish_to, publish_subject, _] = PUBLISHES;
    for ((verb, encode), kind, stream) in [
        (publish, "default", ""),
        (publish_to, "named", "orders"),
        (publish_subject, "named", "orders"),
        (publish, "default of a tenant", "acme"),
        (publish_to, "named of a tenant", "acme/orders"),
        (publish_subject, "named of a tenant", "acme/orders"),
    ] {
        let mut engine =
            engine_with_stream(kind, InMemoryFs::new(), ManualClock::new(), test_config());
        // The subjects of a tenant begin with its name.
        engine.bind_subject("orders", "a.*").unwrap();
        engine.bind_subject("acme/orders", "acme.a.*").unwrap();
        let e = DirectEngine::new(engine);
        let auth = mt_auth(&[(TOKEN, &[Scope::Publish], "acme")], &[]);
        let (mut session, connect) = new_session(kind, &auth);
        answers(&mut session, &e, &connect);
        let mut publish = |dedup: PubDedup<'_>| {
            let mut body = Vec::new();
            let message = PubBody {
                dedup: Some(dedup),
                ..message(b"x")
            };
            encode(&encoded(&message), &mut body);
            ask(&mut session, &e, verb, &body)
        };
        let mut send = |epoch, seq| {
            publish(PubDedup {
                epoch,
                ..number(PRODUCER, seq)
            })
        };
        let what = format!("{verb:?}, {kind}");
        let stored = |offset: u64| (FrameType::PubAck, offset.to_le_bytes().to_vec());
        let is_there = |offset: u64| (FrameType::PubAckDuplicate, offset.to_le_bytes().to_vec());
        assert_eq!(send(1, 0), stored(0), "{what}");
        assert_eq!(send(1, 1), stored(1), "{what}");
        // The answer says where the last message of the producer is.
        assert_eq!(send(1, 0), is_there(1), "{what}");
        assert_eq!(send(1, 1), is_there(1), "{what}");
        let (frame_type, text) = send(1, 3);
        assert_eq!(frame_type, FrameType::Err, "{what}");
        assert!(text.ends_with(b"the next one is 2"), "{what}");
        assert_eq!(send(2, 0), stored(2), "{what}");
        let (frame_type, text) = send(1, 2);
        assert_eq!(frame_type, FrameType::Err, "{what}");
        assert!(text.ends_with(b"stale producer epoch"), "{what}");

        // The same for messages with ids. Here, the answer says where the message itself is.
        let mut send = |epoch, msg_id: &[u8]| {
            publish(PubDedup {
                producer_id: PRODUCER,
                epoch,
                msg_id,
                seq: None,
            })
        };
        assert_eq!(send(1, b"a"), stored(3), "{what}");
        assert_eq!(send(1, b"b"), stored(4), "{what}");
        assert_eq!(send(1, b"a"), is_there(3), "{what}");
        assert_eq!(send(1, b"b"), is_there(4), "{what}");
        assert_eq!(send(2, b"a"), stored(5), "{what}");
        let (frame_type, text) = send(1, b"c");
        assert_eq!(frame_type, FrameType::Err, "{what}");
        assert!(text.ends_with(b"stale producer epoch"), "{what}");

        let mut e = e.engine_mut();
        assert_eq!(e.stream_head(stream).get(), 6, "{what}");
        // The metric says how many messages have been stored. For the default stream, the append actor counts them.
        if kind != "default" {
            let count = e.registry().ack_levels().count(AckLevel::ServerAck);
            assert_eq!(count, 6, "{what}");
        }
    }
}

/// A message can say which one of its producer was before it. Then the numbers between the two can be left out, in the default
/// stream, too.
#[test]
fn a_message_can_say_which_one_was_before() {
    for (kind, stream, log) in [
        ("default", "", ""),
        ("named", "orders", "orders"),
        ("default of a tenant", "", "acme"),
        ("named of a tenant", "orders", "acme/orders"),
    ] {
        let engine = engine_with_stream(kind, InMemoryFs::new(), ManualClock::new(), test_config());
        let e = DirectEngine::new(engine);
        let auth = mt_auth(&[(TOKEN, &[Scope::Publish], "acme")], &[]);
        let (mut session, connect) = new_session(kind, &auth);
        answers(&mut session, &e, &connect);
        let mut send = |seq, after| {
            let dedup = PubDedup {
                producer_id: PRODUCER,
                epoch: 0,
                msg_id: b"id",
                seq,
            };
            let message = PubBody {
                dedup: Some(dedup),
                ..message(b"x")
            };
            let request = PubToBody {
                stream_id: stream.as_bytes(),
                after,
                pub_body: &encoded(&message),
                ..PubToBody::default()
            };
            let mut body = Vec::new();
            encode_pub_to(&request, &mut body).unwrap();
            let (answer, body) = ask(&mut session, &e, FrameType::PubTo, &body);
            let text = match answer {
                FrameType::Err => ironbus_proto::err::decode_err_body(&body)
                    .message
                    .into_owned(),
                _ => u64::from_le_bytes(body.try_into().unwrap()).to_string(),
            };
            (answer, text)
        };
        let stored = |offset: u64| (FrameType::PubAck, offset.to_string());
        let refused = |why: &str| (FrameType::Err, why.to_owned());
        let gap = |next: u64| {
            refused(&format!(
                "out-of-order producer sequence: the next one is {next}"
            ))
        };
        assert_eq!(send(Some(9), Some(4)), gap(0), "{kind}");
        assert_eq!(send(Some(4), None), stored(0), "{kind}");
        assert_eq!(send(Some(9), None), gap(5), "{kind}");
        assert_eq!(send(Some(9), Some(4)), stored(1), "{kind}");
        assert_eq!(
            send(Some(9), Some(4)),
            (FrameType::PubAckDuplicate, "1".to_owned()),
            "{kind}"
        );
        assert_eq!(send(Some(30), Some(20)), gap(10), "{kind}");

        for after in [9, 10, u64::MAX] {
            let why = format!("message 9 cannot come after message {after}");
            assert_eq!(send(Some(9), Some(after)), refused(&why), "{kind}");
        }
        let without_number = refused("only a message with a number can come after another one");
        assert_eq!(send(None, Some(9)), without_number, "{kind}");
        assert_eq!(e.engine_mut().stream_head(log).get(), 2, "{kind}");
    }
}

/// Two tenants can have producers with the same id. If one of them may publish to a stream of the other, each of the two
/// producers has numbers and message ids of its own there.
#[test]
fn producers_of_two_tenants_do_not_count_as_one() {
    use FrameType::{PubAck, PubAckDuplicate};
    const ACME: &[u8] = b"acme-token";
    const GLOBEX: &[u8] = b"globex-token";
    let to = || aud(&["globex"]);
    let auth = share_auth(
        &[
            (ACME, &[Scope::Publish], "acme"),
            (GLOBEX, &[Scope::Publish], "globex"),
        ],
        &[
            ("acme", export_stream("orders", to(), false, true)),
            ("acme", export_subject("a.*", to(), false, true)),
        ],
        // Under the same names, so that both can send the same requests.
        &[
            ("globex", import_stream("acme", "orders", "orders")),
            ("globex", import_subject("acme", "a", "a")),
        ],
    );
    let [_, by_stream, by_subject, _] = PUBLISHES;
    for (verb, encode) in [by_stream, by_subject] {
        let mut engine = engine();
        engine.declare_stream("acme/orders").unwrap();
        engine.bind_subject("acme/orders", "acme.a.*").unwrap();
        let e = DirectEngine::new(engine);
        let mut clients = [(1, ACME), (2, GLOBEX)]
            .map(|(member, token)| mt_session(&e, &auth, member, token, true));
        let mut publish = |client: usize, dedup| {
            let mut body = Vec::new();
            encode(
                &encoded(&PubBody {
                    dedup: Some(dedup),
                    ..message(b"x")
                }),
                &mut body,
            );
            ask(&mut clients[client], &e, verb, &body).0
        };
        let with_id = PubDedup {
            producer_id: PRODUCER,
            epoch: 0,
            msg_id: b"id",
            seq: None,
        };
        for expected in [PubAck, PubAckDuplicate] {
            for client in [0, 1] {
                assert_eq!(publish(client, with_id), expected, "{verb:?}, {client}");
            }
        }
        let mut send = |client, epoch, seq| {
            let dedup = PubDedup {
                epoch,
                ..number(PRODUCER, seq)
            };
            publish(client, dedup)
        };
        for expected in [PubAck, PubAckDuplicate] {
            for client in [0, 1] {
                assert_eq!(send(client, 0, 0), expected, "{verb:?}, {client}");
            }
        }
        // One of them begins again with a new epoch. The other one does not notice.
        assert_eq!(send(1, 1, 0), PubAck, "{verb:?}");
        assert_eq!(send(0, 0, 1), PubAck, "{verb:?}");
        assert_eq!(e.engine_mut().stream_head("acme/orders").get(), 6);
    }
}

/// The commit of a transaction stores its message as the first one of a producer. If a client could publish under the id of
/// that, the commit would take the message of the client for its own.
#[test]
fn nobody_can_publish_in_place_of_a_transaction() {
    for fire_and_forget in [false, true] {
        let e = DirectEngine::new(engine());
        let [mut producer, mut other] = [(); 2].map(|()| client("default", &e));
        let prepared = answers(&mut producer, &e, &txn_prepare_frame(b"t", b"half"));
        assert_eq!(one_response(&prepared).0, FrameType::Ok);
        let body = encoded(&PubBody {
            dedup: Some(number(TXN_PRODUCER, 0)),
            fire_and_forget,
            ..message(b"of somebody else")
        });
        let answer = answers(&mut other, &e, &frame(FrameType::Pub, &body));
        assert_eq!(answer.is_empty(), fire_and_forget);
        let commit = txn_resolve_frame(FrameType::TxnCommit, b"t");
        let committed = one_response(&answers(&mut producer, &e, &commit));
        assert_ne!(committed.0, FrameType::Err);
        let got = answers(&mut other, &e, &frame(FrameType::Flow, &9u32.to_le_bytes()));
        assert_eq!(delivered_payloads(&got), [b"half"]);
    }
}

/// The connection's thread computes the checksums, and the number counts there. A body of 64 KiB and more has a second one,
/// and here it is the number that makes some of the messages so long.
#[test]
fn long_messages_with_a_number_can_be_read() {
    let e = DirectEngine::new(engine());
    let mut session = client("default", &e);
    let payloads: Vec<_> = (0..64u8)
        .map(|n| vec![n; 64 * 1024 - usize::from(n)])
        .collect();
    for (seq, payload) in (0..).zip(&payloads) {
        let body = encoded(&PubBody {
            dedup: Some(number(PRODUCER, seq)),
            ..message(payload)
        });
        let answer = ask(&mut session, &e, FrameType::Pub, &body);
        assert_eq!(answer.0, FrameType::PubAck);
    }
    session.streaming_enabled = true;
    session.default_tier = ConsumeTier::Streaming;
    let subscribed = ask(&mut session, &e, FrameType::Sub, b"w");
    assert_eq!(subscribed.0, FrameType::Ok);
    let got = answers(&mut session, &e, &stream_fetch_frame(0, 100, 0));
    assert!(delivered_payloads(&got) == payloads, "not all came back");
}

/// How a consumer gets the messages.
#[derive(Clone, Copy, Debug)]
struct Way {
    is_streaming: bool,
    takes_batches: bool,
    reads_compressed: bool,
}

/// A message can expire, come later than others, or be compressed by the broker. All of this goes on as if it had no number.
#[test]
fn a_number_changes_nothing_else_about_a_message() {
    let ways: Vec<_> = (0..8)
        .map(|bits| Way {
            is_streaming: bits & 1 > 0,
            takes_batches: bits & 2 > 0,
            reads_compressed: bits & 4 > 0,
        })
        .collect();
    for (kind, way) in ["default", "named"]
        .iter()
        .flat_map(|kind| ways.iter().map(move |way| (*kind, *way)))
    {
        let [without, with] = [false, true].map(|has_numbers| all_answers(kind, way, has_numbers));
        assert!(without == with, "{kind}, {way:?}");
    }
}

/// Publishes messages of all kinds, and lets a consumer ask for them for a while. Returns all answers.
fn all_answers(kind: &str, way: Way, has_numbers: bool) -> Vec<Vec<u8>> {
    let clock = Arc::new(ManualClock::new());
    clock.set_unix_millis(1_000);
    let config = EngineConfig {
        compression: Codec::Lz4,
        max_delay_ms: 1_000,
        max_in_flight: 100,
        ..test_config()
    };
    let engine = engine_with_stream(kind, InMemoryFs::new(), Arc::clone(&clock), config);
    let e = DirectEngine::new(engine);
    let mut producer = client(kind, &e);
    let (verb, encode) = PUBLISHES[usize::from(kind == "named")];
    let has_ttl = |ms| move |headers: &[u8]| encode_ttl_headers(Ttl::from_millis(ms), headers);
    let is_later = |ms| move |headers: &[u8]| encode_delay_headers(Delay::from_millis(ms), headers);
    let headers = [
        b"hd".to_vec(),
        vec![],
        has_ttl(5)(b"hd"),
        has_ttl(1_000)(b"hd"),
        is_later(3)(b"hd"),
        has_ttl(8)(&is_later(3)(b"hd")),
        has_ttl(2)(&is_later(3)(b"hd")),
    ];
    let payloads = [b"short".to_vec(), lz4_compressible_payload()];
    let messages = headers
        .iter()
        .flat_map(|h| payloads.iter().map(move |p| (h, p)));
    for (seq, (headers, payload)) in (0..).zip(messages) {
        let message = encoded(&PubBody {
            timestamp_ms: 1_000,
            headers,
            dedup: has_numbers.then(|| number(PRODUCER, seq)),
            ..message(payload)
        });
        let mut body = Vec::new();
        encode(&message, &mut body);
        for expected in [FrameType::PubAck, FrameType::PubAckDuplicate] {
            assert_eq!(ask(&mut producer, &e, verb, &body).0, expected);
            if !has_numbers {
                break;
            }
        }
    }
    let mut session = client(kind, &e);
    session.deliver_batch_enabled = way.takes_batches;
    session.compressed_delivery_enabled = way.reads_compressed;
    if way.is_streaming {
        session.streaming_enabled = true;
        session.default_tier = ConsumeTier::Streaming;
    }
    let subscribe = if kind == "named" {
        subscribe_frame(kind, 0)
    } else {
        frame(FrameType::Sub, b"w")
    };
    let subscribed = one_response(&answers(&mut session, &e, &subscribe));
    assert_eq!(subscribed.0, FrameType::Ok);
    let request = if way.is_streaming {
        stream_fetch_frame(0, 100, 0)
    } else {
        frame(FrameType::Flow, &100u32.to_le_bytes())
    };
    let mut all = Vec::new();
    for _ in 0..12 {
        all.push(answers(&mut session, &e, &request));
        clock.advance_millis(1);
    }
    let answers_with_messages = all.iter().filter(|answer| flow_end_count(answer) > 0);
    assert!(answers_with_messages.count() > 1, "{way:?}");
    let expired = e.engine_mut().counters().expired;
    assert_eq!(expired > 0, !way.is_streaming, "{way:?}");
    all
}

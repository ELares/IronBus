// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for how a connection joins a group and leaves it. How the client says what it wants to read makes no difference.

use super::*;
use ironbus_proto::err::ServerErrorCode;
use ironbus_proto::message::{
    decode_info, decode_sub_subject, decode_sub_to, encode_connect, encode_sub_subject,
    encode_sub_to, ConnectBody, SubSubjectBody, SubToBody,
};

type Broker = DirectEngine<InMemoryFs, ManualClock>;

/// A way to subscribe: its name, what the client sends, and the stream and the group that it reads then.
type Way = (&'static str, Vec<u8>, &'static str, &'static str);

fn ways() -> [Way; 6] {
    let by_subject =
        |subject: &str, group: &str, mode| subsub_frame(subject.as_bytes(), group.as_bytes(), mode);
    [
        ("Sub", frame(FrameType::Sub, b"a"), "", "a"),
        ("SubTo", sub_to("orders", "b", None, false), "orders", "b"),
        (
            "ephemeral",
            sub_to("orders", "c", None, true),
            "orders",
            "c",
        ),
        (
            "SubSubject",
            by_subject("orders.new", "d", 0),
            "orders",
            "d",
        ),
        ("filter", by_subject("orders.*", "e", 1), "orders", "e"),
        (
            "filter of the default stream",
            by_subject("x.*", "f", 1),
            "",
            "f",
        ),
    ]
}

fn sub_to(stream: &str, group: &str, partition: Option<u32>, ephemeral: bool) -> Vec<u8> {
    let mut body = Vec::new();
    let to = SubToBody {
        stream_id: stream.as_bytes(),
        group: group.as_bytes(),
        partition,
        ephemeral,
        ..SubToBody::default()
    };
    encode_sub_to(&to, &mut body).unwrap();
    frame(FrameType::SubTo, &body)
}

/// A broker where all groups of [`ways`] share keys. The subjects that begin with `orders.` belong to the stream `orders`, and
/// those with `x.` to the default stream.
fn broker() -> Broker {
    let config = EngineConfig {
        max_groups: 7,
        max_in_flight: 100,
        ..test_config()
    };
    let e = Engine::open(InMemoryFs::new(), ManualClock::new(), config).unwrap();
    let e = DirectEngine::new(e);
    let groups = ways().map(|(_, _, _, group)| group.to_string());
    e.engine_mut().set_configured_key_shared_groups(groups);
    e.engine_mut().bind_subject("orders", "orders.>").unwrap();
    e.engine_mut().bind_subject("", "x.>").unwrap();
    e.engine_mut().declare_stream("other").unwrap();
    e.engine_mut()
        .declare_partitioned_stream("parts", 2)
        .unwrap();
    e.engine_mut().declare_priority_stream("levels", 2).unwrap();
    e
}

/// A client that knows everything.
fn client(e: &Broker, member: u64) -> Session {
    let mut session = Session::with_member_id(MemberId::new(member));
    let mut body = Vec::new();
    let connect = ConnectBody {
        understands_streams: true,
        understands_streaming: true,
        default_tier: Some(1),
        wants_subject_filter: true,
        wants_ephemeral_groups: true,
        ..ConnectBody::default()
    };
    encode_connect(&connect, &mut body);
    let answer = answers(&mut session, e, &frame(FrameType::Connect, &body));
    assert_eq!(one_response(&answer).0, FrameType::Info);
    session
}

fn answers(session: &mut Session, e: &Broker, request: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    session.process(e, request, &mut out).unwrap();
    out
}

fn is_ok(session: &mut Session, e: &Broker, request: &[u8]) -> bool {
    one_response(&answers(session, e, request)).0 == FrameType::Ok
}

/// Which groups of [`ways`] have consumers, and how many.
fn consumers(e: &Broker) -> Vec<(&'static str, usize)> {
    let count = |stream, group| e.engine_mut().subscriber_count_in_stream(stream, group);
    ways()
        .iter()
        .map(|&(_, _, stream, group)| (group, count(stream, group)))
        .filter(|(_, count)| *count > 0)
        .collect()
}

/// Publishes a message with each of these keys to `stream`. Every filter of [`ways`] matches its subject there.
fn publish(e: &Broker, stream: &str, keys: std::ops::Range<u8>) {
    for key in keys {
        let message = Append {
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key: &[key],
            headers: b"",
            payload: &[key],
        };
        let subject: &[u8] = if stream.is_empty() {
            b"x.y"
        } else {
            b"orders.new"
        };
        let mut e = e.engine_mut();
        e.produce_in_stream_with_subject(stream, &message, subject)
            .unwrap();
    }
}

/// The payloads of all messages that the client can get now.
fn get_all(session: &mut Session, e: &Broker) -> Vec<Vec<u8>> {
    let request = frame(FrameType::Flow, &100u32.to_le_bytes());
    delivered_payloads(&answers(session, e, &request))
}

#[test]
fn a_connection_is_in_one_group_at_a_time() {
    for (old_name, old, _, old_group) in ways() {
        for (name, request, stream, group) in ways() {
            let e = broker();
            let mut session = client(&e, 1);
            assert!(is_ok(&mut session, &e, &old), "{old_name}");
            assert_eq!(consumers(&e), [(old_group, 1)], "{old_name}");
            for _ in 0..2 {
                assert!(is_ok(&mut session, &e, &request), "{name}");
                assert_eq!(consumers(&e), [(group, 1)], "{old_name}, {name}");
                assert_eq!((session.stream(), session.subscription()), (stream, group));
            }
        }
        // Without having read anything, it leaves nothing behind.
        for request in [Some(frame(FrameType::Unsub, b"")), None] {
            let e = broker();
            let mut session = client(&e, 1);
            assert!(is_ok(&mut session, &e, &old), "{old_name}");
            match &request {
                Some(unsubscribe) => assert!(is_ok(&mut session, &e, unsubscribe)),
                None => session.leave_group(&e).unwrap(),
            }
            assert_eq!(consumers(&e), [], "{old_name}, {request:?}");
        }
    }
}

/// The messages with the keys of a consumer go to the others as soon as it has left, whichever way it does that.
#[test]
fn a_consumer_that_leaves_takes_no_keys_with_it() {
    let unsubscribe = ("Unsub", frame(FrameType::Unsub, b""));
    for (name, join, stream, _) in ways() {
        let other_ways = ways().into_iter().map(|(name, way, _, _)| (name, way));
        let exits = other_ways.filter(|(_, way)| *way != join);
        for (exit, leave) in exits.chain([unsubscribe.clone()]) {
            let e = broker();
            let [mut leaves, mut stays] = [1, 2].map(|member| client(&e, member));
            for session in [&mut leaves, &mut stays] {
                assert!(is_ok(session, &e, &join), "{name}");
            }
            publish(&e, stream, 0..20);
            let counts = [&mut leaves, &mut stays].map(|session| get_all(session, &e).len());
            assert!(counts[0] > 0 && counts[1] > 0, "{name}: {counts:?}");
            assert_eq!(counts[0] + counts[1], 20, "{name}");

            assert!(is_ok(&mut leaves, &e, &leave), "{name}, {exit}");
            publish(&e, stream, 20..40);
            let expected: Vec<Vec<u8>> = (20..40).map(|key| vec![key]).collect();
            assert_eq!(get_all(&mut stays, &e), expected, "{name}, {exit}");
        }
    }
}

/// The client learns at once that it cannot read this, and goes on with what it has read before.
#[test]
fn a_refused_subscription_changes_nothing() {
    use ServerErrorCode as Code;
    let e = broker();
    let mut others = [2, 3].map(|member| client(&e, member));
    e.engine_mut().set_broadcast_in("single", true).unwrap();
    assert!(is_ok(&mut others[0], &e, &frame(FrameType::Sub, b"single")));
    assert!(is_ok(
        &mut others[1],
        &e,
        &sub_to("orders", "brief", None, true)
    ));
    let mut session = client(&e, 1);
    assert!(is_ok(&mut session, &e, &sub_to("orders", "b", None, false)));

    let by_subject = |subject: &[u8], group: &[u8], mode| subsub_frame(subject, group, mode);
    let refusals = [
        (sub_to("none", "g", None, false), Code::UnknownStream),
        (
            sub_to("orders", "g", Some(0), false),
            Code::UnsupportedSubscription,
        ),
        (
            sub_to("", "g", Some(0), false),
            Code::UnsupportedSubscription,
        ),
        (
            sub_to("parts", "g", None, false),
            Code::UnsupportedSubscription,
        ),
        (
            sub_to("parts", "g", Some(2), false),
            Code::UnsupportedSubscription,
        ),
        (
            sub_to("parts", "g", Some(1), true),
            Code::UnsupportedSubscription,
        ),
        (
            sub_to("levels", "g", Some(0), false),
            Code::UnsupportedSubscription,
        ),
        (
            sub_to("levels", "g", None, true),
            Code::UnsupportedSubscription,
        ),
        (sub_to("parts", "", Some(1), false), Code::InvalidGroupName),
        (sub_to("orders", "", None, false), Code::InvalidGroupName),
        (sub_to("orders", "", None, true), Code::InvalidGroupName),
        (sub_to("orders", "a/b", None, false), Code::InvalidGroupName),
        (by_subject(b"orders.new", b"", 0), Code::InvalidGroupName),
        (by_subject(b"orders.*", b"", 1), Code::InvalidGroupName),
        (
            sub_to("orders", "brief", None, false),
            Code::EphemeralGroupConflict,
        ),
        (
            by_subject(b"orders.*", b"brief", 1),
            Code::EphemeralGroupConflict,
        ),
        (
            sub_to("", "single", None, true),
            Code::EphemeralGroupConflict,
        ),
        (frame(FrameType::Sub, b"single"), Code::BroadcastGroupBusy),
        (by_subject(b"x.*", b"single", 1), Code::BroadcastGroupBusy),
        (by_subject(b"none", b"g", 0), Code::NoStreamForSubject),
    ];
    for (request, code) in refusals {
        let answer = answers(&mut session, &e, &request);
        assert_eq!(err_code(&answer), Some(code), "{answer:?}");
        assert_eq!((session.stream(), session.subscription()), ("orders", "b"));
        assert_eq!(consumers(&e), [("b", 1)], "{code:?}");
    }
    assert!(!e.engine_mut().stream_exists("none"));
    publish(&e, "orders", 0..20);
    assert_eq!(get_all(&mut session, &e).len(), 20);
}

/// If there are too many groups, a client hears that when it subscribes, not that a fetch has failed.
#[test]
fn a_client_hears_that_there_are_too_many_groups() {
    let e = broker();
    // The default stream has one more, without a name.
    for (stream, room) in [("", 6), ("orders", 7)] {
        let mut sessions: Vec<Session> = (0..=room).map(|member| client(&e, member)).collect();
        for (i, session) in sessions.iter_mut().enumerate() {
            let answer = answers(session, &e, &sub_to(stream, &format!("g{i}"), None, false));
            if u64::try_from(i).unwrap() < room {
                assert_eq!(one_response(&answer).0, FrameType::Ok, "{stream}, {i}");
            } else {
                assert_eq!(err_code(&answer), Some(ServerErrorCode::TooManyGroups));
            }
        }
        // A group that nobody has read makes room as soon as its consumer leaves.
        sessions[0].leave_group(&e).unwrap();
        let last = sessions.last_mut().unwrap();
        assert!(is_ok(last, &e, &sub_to(stream, "late", None, false)));
    }
}

/// A client that reads many messages at once can also subscribe by subject. But if there is a filter, it would get
/// messages that it must not have.
#[test]
fn a_streaming_client_can_subscribe_by_subject() {
    for (name, request, stream, _) in ways() {
        let e = broker();
        publish(&e, stream, 0..20);
        let mut session = client(&e, 1);
        assert!(is_ok(&mut session, &e, &request), "{name}");
        let answer = answers(&mut session, &e, &stream_fetch_frame(0, 100, 0));
        if name.starts_with("filter") {
            let code = err_code(&answer);
            assert_eq!(
                code,
                Some(ServerErrorCode::CumulativeAckNotAllowed),
                "{name}"
            );
        } else {
            assert_eq!(delivered_offsets(&answer).len(), 20, "{name}");
        }
    }
}

/// The same request, but for the new messages only.
fn only_new(request: &[u8]) -> Vec<u8> {
    let (kind, body) = one_response(request);
    let mut out = Vec::new();
    match kind {
        FrameType::SubTo => {
            let to = decode_sub_to(&body).unwrap();
            encode_sub_to(
                &SubToBody {
                    only_new: true,
                    ..to
                },
                &mut out,
            )
        }
        FrameType::SubSubject => {
            let to = decode_sub_subject(&body).unwrap();
            encode_sub_subject(
                &SubSubjectBody {
                    only_new: true,
                    ..to
                },
                &mut out,
            )
        }
        other => panic!("{other:?} cannot say that"),
    }
    .unwrap();
    frame(kind, &out)
}

/// The broker tells every client that it knows this wish, because an older one ignores it.
#[test]
fn a_consumer_can_ask_for_the_new_messages_only() {
    for (name, request, stream, _) in ways().into_iter().skip(1) {
        let e = broker();
        publish(&e, stream, 0..2);
        let mut session = client(&e, 1);
        assert!(is_ok(&mut session, &e, &only_new(&request)), "{name}");
        publish(&e, stream, 2..4);
        assert_eq!(get_all(&mut session, &e), [[2], [3]], "{name}");
    }
    let e = broker();
    let answer = answers(&mut Session::new(), &e, &frame(FrameType::Connect, b""));
    let (_, info) = one_response(&answer);
    assert!(decode_info(&info).unwrap().only_new);
}

/// Also if its consumer subscribes by subject, a group can go with it (#771).
#[test]
fn a_group_by_subject_can_be_ephemeral() {
    for filter_mode in [0, 1] {
        let e = broker();
        publish(&e, "orders", 0..1);
        let mut body = Vec::new();
        let to = SubSubjectBody {
            subject: b"orders.new",
            group: b"brief",
            filter_mode,
            ephemeral: true,
            ..SubSubjectBody::default()
        };
        encode_sub_subject(&to, &mut body).unwrap();
        let request = frame(FrameType::SubSubject, &body);
        for _ in 0..2 {
            let mut session = client(&e, 1);
            assert!(is_ok(&mut session, &e, &request), "{filter_mode}");
            assert_eq!(get_all(&mut session, &e), [[0]], "{filter_mode}");
            session.leave_group(&e).unwrap();
        }
        let mut old = client(&e, 1);
        old.ephemeral_enabled = false;
        assert!(!is_ok(&mut old, &e, &request), "{filter_mode}");
    }
}
